//! Pass 1: primitive `DataType` checking and literal pinning. Subtype-blind;
//! [`crate::pipeline::typecheck::subtype`] is Pass 2.
//!
//! A module per construct, built on the literal-typing algebra on [`DataType`]
//! (`merge`/`fits`/`defaulted`): `expr`, `atom`, `fact`, `compare`,
//! `aggregate`, and `rule` (the composer). [`check_and_pin`] runs the pass.
//!
//! Function names read `<verb>_<node>`, where the verb is one of:
//!
//! - **bind**: record a variable's type: that of the atom column it fills, in
//!   a positive atom, or in a negative atom for a variable an assignment
//!   defines; for the variable of an aggregate, that of the aggregate's
//!   value. The only place a variable's type is introduced.
//! - **ask**: find the width a node gives an aggregate's variable that has
//!   none of its own, recording nothing.
//! - **infer**: compute an expression's `DataType` from its parts.
//! - **check**: verify a site's types agree (variables with their bindings,
//!   constants with their column family), introducing nothing.
//! - **pin**: rewrite each polymorphic literal (an `Int`/`Float` placeholder)
//!   to its concrete `DataType`, in place.
//! - **check_and_pin**: `check` then `pin` in one walk.

mod aggregate;
mod atom;
mod compare;
mod expr;
mod fact;
mod rule;

use std::collections::HashMap;

use flowlog_common::Config;
use flowlog_common::Span;

use crate::Arithmetic;
use crate::BuiltinOperator;
use crate::DataType;
use crate::Factor;
use crate::FlowLogRule;
use crate::HeadArg;
use crate::ParseError;
use crate::Predicate;
use crate::Program;
use crate::Variable;
use crate::pipeline::typecheck::env::PrimitiveEnv;

/// Var -> (first-seen type, first-seen span). Later uses must agree.
/// Private, so it stays confined to the `primitive` subtree; the subtype
/// pass keeps its own `TypeId`-keyed map.
type Bindings = HashMap<Variable, (DataType, Span)>;

/// Runs Pass 1 over `program`: checks every primitive `DataType`, pins each
/// polymorphic literal to its concrete width, and checks `ord` usage (which
/// may set [`Config::serialize_load`]).
pub(crate) fn check_and_pin(
    program: &mut Program,
    env: &PrimitiveEnv,
    config: &mut Config,
) -> Result<(), ParseError> {
    rule::check_and_pin_rules(program, env)?;
    check_ord(program, config)?;
    fact::check_and_pin_facts(program.facts_mut(), env)?;
    Ok(())
}

/// Checks `ord(_)` usage across every rule: rejects it without
/// `--str-intern` ([`ParseError::OrdRequiresStrIntern`]), and otherwise sets
/// [`Config::serialize_load`] if a rule computes one, so the loader interns
/// serially and `ord` stays deterministic across worker counts.
fn check_ord(program: &Program, config: &mut Config) -> Result<(), ParseError> {
    #[must_use]
    fn ord_in_expr(expr: &Arithmetic) -> Option<Span> {
        expr.factors().find_map(ord_in_factor)
    }
    #[must_use]
    fn ord_in_factor(factor: &Factor) -> Option<Span> {
        match factor {
            Factor::Var(_) | Factor::Const(_) => None,
            Factor::FnCall(call) => call.args().iter().find_map(ord_in_expr),
            Factor::Builtin(call) if call.op() == BuiltinOperator::Ord => Some(call.span()),
            Factor::Builtin(call) => call.args().iter().find_map(ord_in_expr),
            Factor::Cast(cast) => ord_in_factor(cast.inner()),
            Factor::Variant(variant) => variant.args().iter().find_map(ord_in_expr),
            Factor::Group(expr) => ord_in_expr(expr),
            Factor::Tuple(fields) => fields.iter().find_map(ord_in_expr),
            Factor::TupleProj { tuple, .. } => ord_in_expr(tuple),
            Factor::VariantRead(read) => ord_in_expr(read.value()),
            // Rule construction hoisted every aggregate into a binding. A
            // placeholder it left is an argument of a pattern in an atom.
            Factor::Placeholder | Factor::Aggregate(_) => None,
        }
    }
    #[must_use]
    fn ord_in_predicates(predicates: &[Predicate]) -> Option<Span> {
        predicates.iter().find_map(|predicate| match predicate {
            Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => atom
                .patterns()
                .find_map(|pattern| pattern.args().iter().find_map(ord_in_expr)),
            Predicate::Compare(comparison) => {
                ord_in_expr(comparison.left()).or_else(|| ord_in_expr(comparison.right()))
            }
            Predicate::Aggregate(aggregate) => aggregate
                .target()
                .and_then(ord_in_expr)
                .or_else(|| ord_in_predicates(aggregate.body())),
        })
    }

    let computed: Option<Span> = program.rules().iter().find_map(|rule| {
        ord_in_predicates(rule.rhs()).or_else(|| {
            rule.head()
                .head_arguments()
                .iter()
                .find_map(|head_arg| match head_arg {
                    HeadArg::Var(_) => None,
                    HeadArg::Arith(expr) => ord_in_expr(expr),
                })
        })
    });

    let mut unread_values = program.rules().iter().flat_map(FlowLogRule::unread_values);
    let unread: Option<Span> = unread_values.find_map(ord_in_expr);

    if let Some(span) = computed.or(unread)
        && !config.str_intern_enabled()
    {
        return Err(ParseError::OrdRequiresStrIntern { span });
    }
    // A value that nothing reads is never computed, so its `ord` asks
    // nothing of the load.
    config.serialize_load |= computed.is_some();
    Ok(())
}

#[cfg(test)]
mod tests {
    use flowlog_common::Config;
    use rstest::rstest;

    use crate::DataType;
    use crate::ParseError;
    use crate::Predicate;
    use crate::Program;
    use crate::assert_err;
    use crate::test_harness::assembled;
    use crate::test_harness::checked;

    /// Type-checks `src` as `--str-intern` compiles it, so `ord` is allowed.
    fn checked_interned(src: &str) -> Result<Program, ParseError> {
        let mut program = assembled(src)?;
        let mut config = Config {
            str_intern: true,
            ..Config::default()
        };
        crate::check_program(&mut program, &mut config)?;
        Ok(program)
    }

    /// `ord` accepts a tuple operand whether it is a variable, built in place,
    /// or nested.
    #[rstest]
    #[case::variable("Out(ord(p)) :- In(x, y), p = (x, y).")]
    #[case::construct("Out(ord((x, y))) :- In(x, y).")]
    #[case::nested("Out(ord((x, (y, x)))) :- In(x, y).")]
    fn ord_accepts_a_tuple(#[case] rule: &str) {
        let src = format!(
            ".decl In(x: symbol, y: symbol)\n\
             .decl Out(n: int32)\n\
             .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        );
        checked_interned(&src).expect("ord takes a tuple");
    }

    /// A tuple has a type of its own, so a count read only as a field of
    /// `ord`'s operand takes the width of the column it fills, not the
    /// `int32` that `ord` returns.
    #[test]
    fn a_count_in_an_ord_operand_takes_the_width_of_its_column() {
        let src = "\
            .decl In(x: int32)\n\
            .decl Out(n: int32, c: int64)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(ord((c,)), c) :- c = count : { In(x) }.\n";
        let program = checked_interned(src).expect("the count fills an int64 column");
        let Some(Predicate::Aggregate(count)) = program.rules()[0].rhs().first() else {
            panic!("the rule's body is its count");
        };
        assert_eq!(count.var_type(), Some(&DataType::Int64));
    }

    /// `ord` refuses a literal that nothing gives a width, wherever it sits
    /// in the operand: written in it, assigned to a variable in it, or taken
    /// out of an assigned tuple.
    #[rstest]
    #[case::a_field("Out(ord((x, 1))) :- In(x, y).")]
    #[case::a_float_field("Out(ord((x, 1.5))) :- In(x, y).")]
    #[case::a_nested_field("Out(ord((x, (y, 1)))) :- In(x, y).")]
    #[case::an_expression_of_literals("Out(ord((x, 1 + 2))) :- In(x, y).")]
    #[case::an_assigned_tuple("Out(ord(p)) :- In(x, y), p = (x, 1).")]
    #[case::an_assigned_literal("Out(ord((x, i))) :- In(x, y), i = 1.")]
    #[case::a_destructured_tuple("Out(ord(q)) :- In(x, y), p = ((1,),), p = (q,).")]
    #[case::a_destructured_field("Out(ord((a,))) :- In(x, y), p = (1,), p = (a,).")]
    fn ord_refuses_a_literal_of_unknown_width(#[case] rule: &str) {
        let src = format!(
            ".type T = ( a: int64 )\n\
             .decl In(x: symbol, y: symbol)\n\
             .decl Out(n: int32)\n\
             .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        );
        assert_err!(checked_interned(&src), ParseError::OrdLiteralWidth { .. });
    }

    /// A literal in `ord`'s operand has a width when a cast states one, of
    /// the literal or of the tuple it is a field of, or a typed term of its
    /// expression fixes one.
    #[rstest]
    #[case::a_cast("Out(ord((n, as(1, int64)))) :- In(n).")]
    #[case::a_cast_in_an_assigned_tuple("Out(ord(p)) :- In(n), p = (n, as(1, int8)).")]
    #[case::a_field_under_a_tuple_cast("Out(ord(as(p, T))) :- In(n), p = (1,).")]
    #[case::a_typed_term("Out(ord((n + 1,))) :- In(n).")]
    #[case::a_typed_term_of_a_field_destructured_under_a_cast(
        "Out(ord((a,))) :- In(n), p = as((n + 1,), T), p = (a,)."
    )]
    #[case::a_field_destructured_under_a_cast(
        "Out(ord((a,))) :- In(n), p = as((1,), T), p = (a,)."
    )]
    #[case::a_typed_term_of_a_destructured_field(
        "Out(ord((a + n,))) :- In(n), p = (n + 1,), p = (a,)."
    )]
    #[case::a_cast_of_a_destructured_field(
        "Out(ord((as(a, int32),))) :- In(n), p = (1,), p = (a,)."
    )]
    #[case::beside_a_destructured_field_ord_does_not_number(
        "Out(ord((s,))) :- In(n), p = (1, \"x\"), p = (a, s)."
    )]
    fn ord_accepts_a_literal_given_a_width(#[case] rule: &str) {
        let src = format!(
            ".type T = ( v: int64 )\n\
             .decl In(n: int64)\n\
             .decl Out(n: int32)\n\
             .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        );
        checked_interned(&src).expect("every literal has a width");
    }

    /// In a value that nothing reads, `ord` numbers an aggregate at the
    /// width it takes by default, as it would if the rule read the value.
    // Cases: value.
    #[rstest]
    #[case::a_count("ord((c,))")]
    #[case::a_count_beside_a_typed_field("ord((c, n))")]
    #[case::a_count_in_a_field_of_the_value("(ord((c,)), n)")]
    fn ord_in_an_unread_value_numbers_an_aggregate_at_its_default_width(#[case] value: &str) {
        let src = format!(
            ".decl In(n: int64)\n\
             .decl Out(n: int32)\n\
             .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
             .output Out\n\
             Out(1) :- In(n), c = count : {{ In(m) }}, unused = {value}.\n"
        );
        checked_interned(&src).expect("the count is an int32 by default");
    }

    /// The default width of the aggregate holds the literal beside it.
    #[test]
    fn ord_in_an_unread_value_holds_a_literal_to_the_default_width_of_its_aggregate() {
        let src = "\
            .decl In(n: int64)\n\
            .decl Out(n: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(1) :- c = count : { In(m) }, unused = ord((c + 3000000000,)).\n";
        assert_err!(
            checked_interned(src),
            ParseError::LiteralOutOfRange {
                target: DataType::Int32,
                ..
            }
        );
    }

    /// An aggregate beside it gives a literal field no width.
    #[test]
    fn ord_in_an_unread_value_refuses_a_literal_field_beside_an_aggregate() {
        let src = "\
            .decl In(n: int64)\n\
            .decl Out(n: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(1) :- c = count : { In(m) }, unused = ord((c, 1)).\n";
        assert_err!(checked_interned(src), ParseError::OrdLiteralWidth { .. });
    }

    /// Each copy of an assigned value takes the width its own context asks:
    /// beside an `int64` column, a copy in an operand that fixes its own
    /// width, here `substr`'s `int32` index, an `int8` parameter, and a cast
    /// to `int8`, keeps that width.
    #[rstest]
    #[case::builtin_parameter("R(i, substr(\"abcd\", i, 1)) :- Seed(n), i = 1 + 1.")]
    #[case::function_parameter("R(i, to_string(narrow(i))) :- Seed(n), i = 1 + 1.")]
    #[case::cast("R(i, to_string(as(i, int8))) :- Seed(n), i = 1 + 1.")]
    #[case::cast_in_ord("R(i, to_string(ord((as(i, int8),)))) :- Seed(n), i = 1 + 1.")]
    fn an_operand_that_fixes_its_width_ignores_the_column_of_its_copy(#[case] rule: &str) {
        let src = format!(
            ".extern fn narrow(a: int8) -> int8\n\
             .decl Seed(n: int32)\n\
             .decl R(i: int64, s: symbol)\n\
             .input Seed(IO=\"file\", filename=\"Seed.csv\", delimiter=\",\")\n\
             .output R\n\
             {rule}\n"
        );
        checked_interned(&src).expect("each copy takes the width its own context asks");
    }

    #[test]
    fn ord_rejects_a_scalar_other_than_a_symbol() {
        let src = "\
            .decl In(n: int32)\n\
            .decl Out(n: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(ord(n)) :- In(n).\n";
        assert_err!(
            checked_interned(src),
            ParseError::BuiltinArgType { arg_index: 0, .. }
        );
    }

    /// Only `ord` takes a tuple; a string built-in still refuses one.
    #[test]
    fn strlen_rejects_a_tuple() {
        let src = "\
            .decl In(x: symbol, y: symbol)\n\
            .decl Out(n: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(strlen((x, y))) :- In(x, y).\n";
        assert_err!(
            checked_interned(src),
            ParseError::BuiltinArgType { arg_index: 0, .. }
        );
    }

    /// The `--str-intern` gate covers a tuple operand as it does a symbol.
    #[test]
    fn ord_of_a_tuple_requires_str_intern() {
        let src = "\
            .decl In(x: symbol, y: symbol)\n\
            .decl Out(n: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(ord((x, y))) :- In(x, y).\n";
        assert_err!(checked(src), ParseError::OrdRequiresStrIntern { .. });
    }

    /// `ord()` needs `--str-intern`; the gate rejects it in a plain rule.
    #[test]
    fn ord_in_plain_rule_requires_str_intern() {
        let src = "\
            .decl In(s: symbol)\n\
            .decl Out(n: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(ord(s)) :- In(s).\n";
        assert_err!(checked(src), ParseError::OrdRequiresStrIntern { .. });
    }

    #[test]
    fn ord_in_a_value_that_nothing_reads_requires_str_intern() {
        let src = "\
            .decl In(s: symbol)\n\
            .decl Out(s: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(s) :- In(s), t = ord(s).\n";
        assert_err!(checked(src), ParseError::OrdRequiresStrIntern { .. });
    }

    // Cases: rule, serialize_load.
    #[rstest]
    #[case::computed("Out(s) :- In(s), ord(s) > 0.", true)]
    #[case::read_by_nothing("Out(s) :- In(s), t = ord(s).", false)]
    fn only_an_ord_the_program_computes_serializes_the_load(
        #[case] rule: &str,
        #[case] expected: bool,
    ) {
        let src = format!(
            ".decl In(s: symbol)\n\
             .decl Out(s: symbol)\n\
             .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        );
        let mut program = assembled(&src).expect("assembles");
        let mut config = Config {
            str_intern: true,
            ..Config::default()
        };
        crate::check_program(&mut program, &mut config).expect("type-checks");
        assert_eq!(config.serialize_load, expected);
    }

    /// The `ord` gate looks inside aggregates too.
    #[test]
    fn ord_inside_an_aggregate_requires_str_intern() {
        let src = "\
            .decl In(s: symbol)\n\
            .decl Out(s: symbol, n: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(s, n) :- In(s), n = count : { In(t), ord(t) > 0 }.\n";
        assert_err!(checked(src), ParseError::OrdRequiresStrIntern { .. });
    }

    /// The `ord` gate looks inside the patterns in atoms too.
    #[test]
    fn ord_inside_a_pattern_in_an_atom_requires_str_intern() {
        let src = "\
            .type Val = Cst { v: int32 }\n\
            .decl In(s: symbol)\n\
            .decl Held(v: Val)\n\
            .decl Out(s: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Held($Cst(1)) :- In(_).\n\
            Out(s) :- In(s), Held($Cst(ord(s))).\n";
        assert_err!(checked(src), ParseError::OrdRequiresStrIntern { .. });
    }
}
