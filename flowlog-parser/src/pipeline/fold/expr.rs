//! Value-fold one expression: collapse a fully-constant `Arithmetic` to a
//! single pinned literal, recursing through groups and call/tuple arguments.
//! A read out of a variant the rule itself wrote folds to what was written.

use crate::Arithmetic;
use crate::Constant;
use crate::DataType;
use crate::Factor;
use crate::VariantPart;
use crate::VariantRead;
use crate::pipeline::fold::eval::eval_arith;

/// Post-order: fold each sub-expression, then collapse a fully-constant
/// multi-term `Arithmetic` into one `Const`.
pub(super) fn fold_arith(a: &mut Arithmetic) {
    for f in a.factors_mut() {
        fold_factor(f);
    }
    if let Some(folded) = try_eval(a) {
        debug_assert!(
            !folded.is_polymorphic(),
            "fold produced a polymorphic literal"
        );
        *a = Arithmetic::new(Factor::Const(folded), Vec::new());
    }
}

/// Value-fold every `Arithmetic` nested inside a factor.
fn fold_factor(f: &mut Factor) {
    match f {
        Factor::Group(inner) => {
            fold_arith(inner);
            // Unwrap a group that folded to a lone constant so the enclosing
            // expression can fold through it.
            if inner.rest().is_empty()
                && let Factor::Const(c) = inner.init()
            {
                *f = Factor::Const(c.clone());
            }
        }
        Factor::Builtin(bc) => {
            for arg in bc.args_mut() {
                fold_arith(arg);
            }
        }
        Factor::FnCall(fc) => {
            for arg in fc.args_mut() {
                fold_arith(arg);
            }
        }
        Factor::Variant(variant) => {
            for arg in variant.args_mut() {
                fold_arith(arg);
            }
        }
        Factor::Tuple(fields) => {
            for a in fields {
                fold_arith(a);
            }
        }
        Factor::TupleProj { tuple, .. } => fold_arith(tuple),
        Factor::VariantRead(read) => {
            fold_arith(read.value_mut());
            if let Some(written) = read_of_written_variant(read) {
                *f = written;
            }
        }
        // Casts are stripped by the subtype pass before folding runs, and
        // rule construction hoisted every aggregate into a binding. A
        // placeholder it left is an argument of a pattern in an atom.
        Factor::Var(_)
        | Factor::Const(_)
        | Factor::Cast(_)
        | Factor::Placeholder
        | Factor::Aggregate(_) => {}
    }
}

/// Returns what `read` reads when its value is a variant the rule wrote
/// out: for the test, whether that is the variant tested, and for a field,
/// the argument written for it. `None` for any other value, and for a field
/// of another variant than the one written: no row reaches that read, as
/// the test beside it is false.
// The type check has run, so the value is of the read's type and each
// argument has the type of its field.
fn read_of_written_variant(read: &VariantRead) -> Option<Factor> {
    let written = read.value().as_variant()?;
    let same_variant = written.name() == read.name();
    match read.part() {
        VariantPart::Is => {
            let text = if same_variant { "True" } else { "False" };
            Some(Factor::Const(Constant::new(DataType::Bool, text)))
        }
        VariantPart::Field(index) if same_variant => {
            let arg = written.args().get(index)?;
            Some(arg.clone().into_factor())
        }
        VariantPart::Field(_) => None,
    }
}

/// Evaluate a fully-constant multi-term `Arithmetic` left-to-right after
/// folding its precedence groups. `None` if it isn't
/// fully constant or any step can't be folded (see [`eval_arith`]).
fn try_eval(a: &Arithmetic) -> Option<Constant> {
    if a.rest().is_empty() {
        return None; // a lone factor has nothing to combine
    }
    let Factor::Const(init) = a.init() else {
        return None;
    };
    let mut acc = init.clone();
    for (op, f) in a.rest() {
        let Factor::Const(rhs) = f else {
            return None;
        };
        acc = eval_arith(op, &acc, rhs)?;
    }
    Some(acc)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::Constant;
    use crate::DataType;
    use crate::Factor;
    use crate::HeadArg;
    use crate::Program;
    use crate::test_harness::folded;

    #[rstest]
    #[case("1 + 2 * 3", "7")]
    #[case("1 + 8 / 2", "5")]
    #[case("1 + 8 % 3", "3")]
    #[case("10 - 2 * 3", "4")]
    #[case("20 / 2 * 3", "30")]
    #[case("20 - 5 - 3", "12")]
    #[case("(1 + 2) * 3", "9")]
    #[case("24 / (2 * 3)", "4")]
    #[case("20 - (5 - 3)", "18")]
    #[case("-3 + 2 * -4", "-11")]
    fn constant_folding_respects_precedence(#[case] expr: &str, #[case] expected: &str) {
        let src = format!(
            ".decl Item(x: int32)\n.input Item\n\
             .decl Out(x: int32)\n.output Out\nOut({expr}) :- Item(_).\n"
        );
        let program = folded(&src).expect("program type-checks");
        let HeadArg::Arith(expr) = &program.rules()[0].head().head_arguments()[0] else {
            panic!("expected arithmetic head");
        };
        assert!(expr.rest().is_empty());
        assert_eq!(
            expr.init(),
            &Factor::Const(Constant::new(DataType::Int32, expected))
        );
    }

    /// The program over `Val` and `Wrap` that ends in `rule`, folded.
    fn folded_with(rule: &str) -> Program {
        let src = format!(
            ".type Val = Top {{}} | Cst {{ v: int32 }} | Pair {{ a: int32, s: string }}\n\
             .type Wrap = W {{ inner: Val }}\n\
             .decl Item(x: int32)\n\
             .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
             .decl Out(x: int32)\n.output Out\n{rule}\n"
        );
        folded(&src).expect("program type-checks")
    }

    /// An expression that is an argument of a pattern in an atom folds
    /// like any other.
    #[test]
    fn an_argument_of_a_pattern_in_an_atom_is_folded() {
        let rule = "Out(x) :- Item(x), Held($Cst(1 + 2)), !Held($Cst(x * (2 + 2))).";
        let program = folded_with(&format!(
            ".decl Held(v: Val)\nHeld($Cst(x)) :- Item(x).\n{rule}"
        ));
        let rule = program.rules().last().expect("a rule");
        assert_eq!(
            rule.to_string(),
            "out(x) :- Item(x), Held($Cst(3)), !Held($Cst(x * 4))."
        );
    }

    /// A read out of a variant the rule itself wrote is what was written:
    /// the test of that variant holds, so it is dropped, and a field is
    /// the argument written for it.
    // Cases: rule, folded.
    #[rstest]
    #[case::a_variable("Out(n) :- Item(x), v = $Cst(x), v = $Cst(n).", "out(x) :- Item(x).")]
    #[case::two_written_variants_equated(
        "Out(n) :- Item(x), $Cst(x) = $Cst(n).",
        "out(x) :- Item(x)."
    )]
    #[case::a_computed_argument(
        "Out(n) :- Item(x), v = $Cst(x + 1), v = $Cst(n), n * 2 > 3.",
        "out((x + 1)) :- Item(x), (x + 1) * 2 > 3."
    )]
    #[case::a_variant_in_a_variant(
        "Out(n) :- Item(x), w = $W($Cst(x)), w = $W($Cst(n)).",
        "out(x) :- Item(x)."
    )]
    #[case::a_field_equated_with_the_constant_written(
        "Out(n) :- Item(x), v = $Pair(x, \"a\"), v = $Pair(n, \"a\").",
        "out(x) :- Item(x)."
    )]
    #[case::a_field_for_a_negated_atom(
        "Out(x) :- Item(x), v = $Cst(x + 1), v = $Cst(n), !Item(n).",
        "out(x) :- Item(x), !Item(n), n = (x + 1)."
    )]
    fn a_read_out_of_a_written_variant_folds_to_what_was_written(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        let program = folded_with(rule);
        assert_eq!(program.rules()[0].to_string(), expected);
    }

    /// A pattern over a variant written from constants leaves no test and
    /// a constant head: the rule is a fact.
    #[test]
    fn a_pattern_over_a_constant_variant_becomes_a_fact() {
        let program = folded_with("Out(n) :- v = $Cst(42), v = $Cst(n).");
        assert!(program.rules().is_empty());
        let facts = program.facts().get("out").expect("Out has a fact");
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0].columns, vec![Constant::new(DataType::Int32, "42")]);
    }

    /// A value written as one variant is never another: the test is false
    /// and eliminates the rule, whether its field meets a variable or a
    /// constant other than the one written.
    #[rstest]
    #[case::another_variant("Out(n) :- Item(x), v = $Cst(x), v = $Pair(n, _).")]
    #[case::another_constant("Out(n) :- Item(x), v = $Pair(x, \"a\"), v = $Pair(n, \"b\").")]
    fn a_pattern_a_written_variant_never_matches_eliminates_the_rule(#[case] rule: &str) {
        let program = folded_with(rule);
        assert!(program.rules().is_empty());
        assert!(!program.facts().contains_key("out"));
    }

    /// A read out of a value an atom binds is known only at run time.
    #[test]
    fn a_read_out_of_a_bound_value_is_left_in_place() {
        let program = folded_with(
            ".decl Held(v: Val)\nHeld($Cst(x)) :- Item(x).\n\
             Out(n) :- Held(v), v = $Cst(n).",
        );
        let rule = program.rules().last().expect("a rule");
        assert_eq!(
            rule.to_string(),
            "out((v).$Cst.0) :- Held(v), (v) is $Cst = True."
        );
    }
}
