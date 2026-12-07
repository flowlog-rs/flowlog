//! Value-fold one expression: collapse a fully-constant `Arithmetic` to a
//! single pinned literal, recursing through groups and call/tuple arguments.

use crate::Arithmetic;
use crate::Constant;
use crate::Factor;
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
        Factor::VariantRead(read) => fold_arith(read.value_mut()),
        // Casts are stripped by the subtype pass before folding runs, and
        // rule construction hoisted every aggregate into a binding and
        // named every placeholder.
        Factor::Var(_)
        | Factor::Const(_)
        | Factor::Cast(_)
        | Factor::Placeholder
        | Factor::Aggregate(_) => {}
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
}
