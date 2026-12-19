//! Check and pin every rule: its body predicates, then its head (the composer).

use std::collections::HashMap;

use flowlog_common::Span;

use crate::AggregationOperator;
use crate::Arithmetic;
use crate::DataType;
use crate::Factor;
use crate::FlowLogRule;
use crate::HeadArg;
use crate::ParseError;
use crate::Predicate;
use crate::Program;
use crate::error::grammar_bug;
use crate::pipeline::typecheck::env::DeclTypes;
use crate::pipeline::typecheck::env::PrimitiveEnv;
use crate::pipeline::typecheck::env::UdfSigs;
use crate::pipeline::typecheck::primitive::Bindings;
use crate::pipeline::typecheck::primitive::aggregate::bind_aggregate_vars;
use crate::pipeline::typecheck::primitive::aggregate::bind_aggregate_vars_for_value;
use crate::pipeline::typecheck::primitive::atom::bind_atom;
use crate::pipeline::typecheck::primitive::atom::bind_negated_atom;
use crate::pipeline::typecheck::primitive::atom::check_atom;
use crate::pipeline::typecheck::primitive::atom::pin_atom;
use crate::pipeline::typecheck::primitive::compare::check_and_pin_comparison;
use crate::pipeline::typecheck::primitive::expr::check_own_widths;
use crate::pipeline::typecheck::primitive::expr::infer_expr;
use crate::pipeline::typecheck::primitive::expr::pin_expr;

/// Checks and pins every rule (plain and loop-internal) against the
/// primitive type environment, and checks each value that a rule does not
/// read ([`FlowLogRule::unread_values`]) against the body of that rule.
pub(super) fn check_and_pin_rules(
    program: &mut Program,
    env: &PrimitiveEnv,
) -> Result<(), ParseError> {
    for rule in program.rules_mut() {
        // A value is checked against the body as written: a literal the
        // rule's own check has pinned would ask its width of an aggregate
        // beside it. The rule goes first, so that its own mistakes are
        // reported as if the values were not there.
        let written = (!rule.unread_values().is_empty()).then(|| rule.clone());
        check_and_pin_rule(rule, env)?;
        if let Some(written) = written {
            for value in written.unread_values() {
                check_unread_value(&written, value, env)?;
            }
        }
    }
    Ok(())
}

/// Checks and pins `rule`. Binds variables from positive atoms, then those
/// assignments define, then those of aggregates, first (so out-of-order
/// body predicates resolve), then checks and pins each predicate, then the
/// head.
fn check_and_pin_rule(rule: &mut FlowLogRule, env: &PrimitiveEnv) -> Result<(), ParseError> {
    let mut bindings = bind_body_vars(rule, &env.decls)?;
    bind_aggregate_vars(rule, env, &mut bindings)?;
    check_and_pin_predicates(rule.rhs_mut(), env, &bindings)?;
    check_and_pin_head(rule, env, &bindings)
}

/// Checks `value`, the value of an assignment whose variable `rule` does
/// not read, as if one more head of the rule read it: against the body
/// alone. The head of `rule` has no say in a value it does not read, so the
/// check does not depend on which heads the rule was written with, and the
/// types it settles never reach the rule.
///
/// The body is not checked again at the widths `value` asks: it may hold a
/// literal that only fits the width the head asks.
fn check_unread_value(
    rule: &FlowLogRule,
    value: &Arithmetic,
    env: &PrimitiveEnv,
) -> Result<(), ParseError> {
    let mut bindings = bind_body_vars(rule, &env.decls)?;
    let asked = bind_aggregate_vars_for_value(rule.rhs(), value, env, &mut bindings)?;
    check_own_widths(value, &asked, &bindings, &env.udfs)
}

/// The types of the variables that the positive atoms of `rule`'s body
/// bind, and of those its assignments define.
fn bind_body_vars(rule: &FlowLogRule, decls: &DeclTypes) -> Result<Bindings, ParseError> {
    let mut bindings: Bindings = HashMap::new();
    // Inside an aggregate a variable keeps its rule-wide name: one that
    // also occurs outside is the same variable, so its atoms bind it
    // like any other.
    bind_positive_atoms(rule.rhs(), decls, &mut bindings)?;
    bind_assigned_vars(rule, decls, &mut bindings)?;
    Ok(bindings)
}

/// Binds the variables of every positive atom in `predicates`, those in
/// aggregate bodies included.
fn bind_positive_atoms(
    predicates: &[Predicate],
    decls: &DeclTypes,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    for predicate in predicates {
        match predicate {
            Predicate::PositiveAtom(atom) => bind_atom(atom, decls, bindings)?,
            Predicate::Aggregate(aggregate) => {
                bind_positive_atoms(aggregate.body(), decls, bindings)?;
            }
            Predicate::NegativeAtom(_) | Predicate::Compare(_) => {}
        }
    }
    Ok(())
}

/// Binds each variable an assignment of `rule`'s body defines
/// ([`FlowLogRule::assigned_vars`]) to the type of a negated-atom column it
/// fills.
fn bind_assigned_vars(
    rule: &FlowLogRule,
    decls: &DeclTypes,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let assigned = rule.assigned_vars();
    for predicate in rule.rhs() {
        if let Predicate::NegativeAtom(atom) = predicate {
            bind_negated_atom(atom, &assigned, decls, bindings)?;
        }
    }
    Ok(())
}

/// Checks and pins every predicate in `predicates` against `bindings`,
/// aggregates included, and records on each aggregate the type `bindings`
/// holds for its variable.
fn check_and_pin_predicates(
    predicates: &mut [Predicate],
    env: &PrimitiveEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    for predicate in predicates {
        match predicate {
            Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => {
                check_atom(atom, &env.decls, bindings, &env.udfs)?;
                pin_atom(atom, &env.decls, bindings, &env.udfs)?;
            }
            Predicate::Compare(comparison) => {
                check_and_pin_comparison(comparison, bindings, &env.udfs)?
            }
            Predicate::Aggregate(aggregate) => {
                let op = aggregate.operator();
                let var_type = aggregate
                    .var()
                    .and_then(|var| bindings.get(var))
                    .map(|(ty, _)| ty.clone());
                // Unbound when the target has no type, for validation to
                // report.
                if let Some(var_type) = var_type {
                    if let Some(target) = aggregate.target_mut() {
                        // A mean's input is independent of its float result;
                        // the other operators answer in the input's type.
                        let mean_input: Option<DataType> = match op {
                            AggregationOperator::Mean => {
                                infer_expr(target, bindings, &env.udfs)?.map(|ty| ty.defaulted())
                            }
                            AggregationOperator::Count
                            | AggregationOperator::Sum
                            | AggregationOperator::Min
                            | AggregationOperator::Max => None,
                        };
                        let target_type = mean_input.as_ref().unwrap_or(&var_type);
                        pin_expr(target, target_type, bindings, &env.udfs)?;
                    }
                    aggregate.set_var_type(var_type);
                }
                check_and_pin_predicates(aggregate.body_mut(), env, bindings)?;
            }
        }
    }
    Ok(())
}

/// Checks the head's arity against its `.decl`, then each column against its
/// declared type: a bound variable's type, an arithmetic expression (pinning
/// its literals), or a tuple construct field-wise.
fn check_and_pin_head(
    rule: &mut FlowLogRule,
    env: &PrimitiveEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    let head = rule.head_mut();
    let (rel_name, arity, head_span) = (head.name().to_string(), head.arity(), head.span());
    let rel_display = head.raw_name().to_string();
    let col_types: Vec<DataType> = {
        let Some(decl) = env.decls.get(&rel_name) else {
            return Err(grammar_bug(format!(
                "head relation `{rel_name}` not declared"
            )));
        };
        decl.clone()
    };

    if arity != col_types.len() {
        return Err(ParseError::HeadArity {
            span: head_span,
            rel: rel_display,
            expected: col_types.len(),
            found: arity,
        });
    }

    let typed_args = head
        .head_arguments_mut()
        .iter_mut()
        .zip(col_types.iter().cloned())
        .enumerate();
    for (col, (arg, expected)) in typed_args {
        match arg {
            HeadArg::Var(var) => {
                if let Some((found, _)) = bindings.get(var)
                    && found != &expected
                {
                    return Err(ParseError::HeadColumnType {
                        span: head_span,
                        rel: rel_display,
                        col,
                        found: found.clone(),
                        expected,
                    });
                }
            }
            HeadArg::Arith(expr) => {
                // A bare tuple construct against a tuple column is checked
                // field by field, so that the error names the field.
                if expr.rest().is_empty()
                    && matches!(expr.init(), Factor::Tuple(_))
                    && let DataType::FixedTuple(field_types) = &expected
                {
                    let field_types = field_types.clone();
                    let span = expr.span();
                    if let Factor::Tuple(fields) = expr.init_mut() {
                        check_and_pin_tuple(fields, span, &field_types, &env.udfs, bindings)?;
                    }
                    continue;
                }
                if let Some(kind) = infer_expr(expr, bindings, &env.udfs)?
                    && !kind.fits(&expected)
                {
                    return Err(head_or_literal_mismatch(
                        expr,
                        &rel_display,
                        col,
                        expected,
                        kind,
                    ));
                }
                pin_expr(expr, &expected, bindings, &env.udfs)?;
            }
        }
    }
    Ok(())
}

/// Checks and pins, field-wise, a tuple construct `(e0, ...)`, the fields of
/// the literal at `span`, against a declared tuple column type. Each field
/// is checked like a scalar column (a polymorphic literal fits any
/// same-family width) and then pinned to its field type. Recurses for nested
/// tuple-literal fields.
fn check_and_pin_tuple(
    fields: &mut [Arithmetic],
    span: Span,
    expected_fields: &[DataType],
    udfs: &UdfSigs,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    if fields.len() != expected_fields.len() {
        return Err(ParseError::TupleConstruct {
            span,
            detail: format!(
                "tuple has {} field(s) but {} value(s) were given",
                expected_fields.len(),
                fields.len()
            ),
        });
    }
    let typed_fields = fields.iter_mut().zip(expected_fields.iter());
    for (field, field_type) in typed_fields {
        let field_span = field.span();
        // Nested tuple literal: recurse, so that the error names its field.
        if field.rest().is_empty()
            && let Factor::Tuple(inner) = field.init_mut()
        {
            let DataType::FixedTuple(sub) = field_type else {
                return Err(ParseError::TupleConstruct {
                    span,
                    detail: format!("a tuple literal does not fit field type `{field_type}`"),
                });
            };
            check_and_pin_tuple(inner, field_span, sub, udfs, bindings)?;
            continue;
        }
        if let Some(kind) = infer_expr(field, bindings, udfs)?
            && !kind.fits(field_type)
        {
            return Err(ParseError::TupleConstruct {
                span: field.span(),
                detail: format!(
                    "field value of type `{}` does not fit field type `{field_type}`",
                    kind.defaulted()
                ),
            });
        }
        pin_expr(field, field_type, bindings, udfs)?;
    }
    Ok(())
}

/// A bare literal yields `LiteralColumnMismatch` (cites the source text);
/// anything else yields `HeadColumnType` (cites the inferred type).
#[must_use]
fn head_or_literal_mismatch(
    expr: &Arithmetic,
    rel: &str,
    col: usize,
    expected: DataType,
    kind: DataType,
) -> ParseError {
    // A bare literal is a single constant factor with no operators.
    if let (true, Factor::Const(constant)) = (expr.is_const(), expr.init()) {
        return ParseError::LiteralColumnMismatch {
            span: expr.span(),
            literal: constant.to_string(),
            expected,
        };
    }
    ParseError::HeadColumnType {
        span: expr.span(),
        rel: rel.to_string(),
        col,
        expected,
        found: kind.defaulted(),
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::Constant;
    use crate::assert_err;
    use crate::test_harness::checked;

    /// Construct (`p = (x, y)`) and destructure (`p = (a, b)`) of a tuple
    /// column both type-check against the declared tuple type.
    #[test]
    fn tuple_construct_and_destructure_typecheck() {
        let src = "\
            .type Pair = ( a: symbol, b: symbol )\n\
            .decl In(x: symbol, y: symbol)\n\
            .decl Out(p: Pair)\n\
            .decl Back(a: symbol, b: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Back\n\
            Out(p) :- In(x, y), p = (x, y).\n\
            Back(a, b) :- Out(p), p = (a, b).\n";
        checked(src).expect("tuple construct + destructure must type-check");
    }

    /// A construct with the wrong number of fields is rejected (here a 3-field
    /// literal flowing into an arity-2 tuple column).
    #[test]
    fn tuple_construct_wrong_arity_rejected() {
        let src = "\
            .type Pair = ( a: symbol, b: symbol )\n\
            .decl In(x: symbol, y: symbol, z: symbol)\n\
            .decl Out(p: Pair)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(p) :- In(x, y, z), p = (x, y, z).\n";
        assert!(
            checked(src).is_err(),
            "3-field tuple into an arity-2 tuple column must be rejected"
        );
    }

    /// A field of the wrong type is rejected (a `number` field given a symbol).
    #[test]
    fn tuple_field_type_mismatch_rejected() {
        let src = "\
            .type Tv = ( t: symbol, v: number )\n\
            .decl In(s: symbol, n: symbol)\n\
            .decl Out(p: Tv)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(p) :- In(s, n), p = (s, n).\n";
        assert!(
            checked(src).is_err(),
            "a symbol in a `number` tuple field must be rejected"
        );
    }

    /// A tuple literal flowing into a scalar column (and vice-versa) is
    /// rejected: tuples are not interchangeable with their fields.
    #[test]
    fn tuple_vs_scalar_mismatch_rejected() {
        let src = "\
            .decl In(x: symbol, y: symbol)\n\
            .decl Out(p: symbol)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(p) :- In(x, y), p = (x, y).\n";
        assert!(
            checked(src).is_err(),
            "a tuple literal into a scalar column must be rejected"
        );
    }

    /// A polymorphic numeric literal in a tuple field whose declared width is
    /// not the family default (here `int64`) must be accepted and pinned: the
    /// same leniency a scalar `int64` column gets. (Regression: an earlier
    /// version collapsed the literal to `Int32` and rejected it.)
    #[test]
    fn tuple_field_non_default_width_literal_accepted() {
        let src = "\
            .type Tv = ( t: symbol, v: int64 )\n\
            .decl In(s: symbol)\n\
            .decl Out(p: Tv)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(p) :- In(s), p = (s, 5).\n";
        checked(src).expect("an int literal in an int64 tuple field must be accepted");
    }

    // --- Assigned variable types ---

    /// `rule` over declarations for the assigned variable tests,
    /// type-checked.
    fn assigned(rule: &str) -> Result<Program, ParseError> {
        checked(&format!(
            ".type Pair = (a: int16, b: int64)\n\
             .type Val = Cst {{ v: int16 }}\n\
             .decl Item(x: int16)\n\
             .decl Narrow(v: int16)\n\
             .decl Wide(v: int64)\n\
             .decl Name(s: symbol)\n\
             .decl Out(x: int16)\n\
             .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
             .input Narrow(IO=\"file\", filename=\"Narrow.csv\", delimiter=\",\")\n\
             .input Wide(IO=\"file\", filename=\"Wide.csv\", delimiter=\",\")\n\
             .input Name(IO=\"file\", filename=\"Name.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        ))
    }

    /// A variable an assignment defines for a negated atom takes the type
    /// of the column it fills there, so its value's literals take that
    /// width.
    #[test]
    fn an_assigned_variable_takes_the_type_of_its_negated_column() {
        let program = assigned("Out(x) :- Item(x), t = 1 + 2, !Wide(t).").unwrap();
        let Some(Predicate::Compare(assignment)) = program.rules()[0].rhs().last() else {
            panic!("expected the assignment last");
        };
        match assignment.right().init() {
            Factor::Const(c) => assert_eq!(c, &Constant::new(DataType::Int64, "1")),
            other => panic!("expected Const, got {other:?}"),
        }
    }

    #[test]
    fn an_assigned_value_of_another_type_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), t = x + 1, !Name(t)."),
            ParseError::ComparisonTypeMismatch { .. }
        );
    }

    /// The first column the variable fills types it; every other column
    /// must agree, as a positive atom's would.
    #[test]
    fn an_assigned_variable_in_columns_of_two_types_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), t = x + 1, !Narrow(t), !Wide(t)."),
            ParseError::TypeMismatch { var, .. } if var == "t"
        );
    }

    // --- Assigned values that nothing reads ---

    // Cases: rule.
    #[rstest]
    #[case::in_the_body("Out(x) :- Item(x), t = \"a\" + 1.")]
    #[case::in_braces("Out(x) :- Item(x), count : { Narrow(v), t = \"a\" + 1 } > 0.")]
    #[case::in_one_alternative("Out(x) :- Item(x), (t = x, t > 0 ; t = \"a\" + 1).")]
    #[case::in_the_alternative_that_does_not_read_it(
        "Out(x) :- Item(x), u = t + 1, (t = \"a\", Narrow(x) ; t = x, Wide(v), u > 0)."
    )]
    #[case::behind_an_assignment_that_one_alternative_reads(
        "Out(x) :- Item(x), u = t, (t = 1, u > 0 ; t = \"a\" + 1)."
    )]
    #[case::beside_a_count("Out(x) :- Item(x), c = count : Narrow(_), t = c + \"a\".")]
    #[case::in_a_rule_left_without_a_body("Out(1) :- t = \"a\" + 1.")]
    fn an_ill_typed_value_is_rejected_though_nothing_reads_it(#[case] rule: &str) {
        assert_err!(assigned(rule), ParseError::ArithmeticTypeMismatch { .. });
    }

    /// `x`, or the field a cast over the value declares, gives the literal
    /// the width `int16`, which 40000 exceeds.
    // Cases: value.
    #[rstest]
    #[case::scalar("x + 40000")]
    #[case::tuple_field("(x + 40000, 1)")]
    #[case::nested_tuple_field("((1, x + 40000), 1)")]
    #[case::field_under_a_cast("as((x + 40000, 1), Pair)")]
    #[case::literal_field_under_a_cast("as((40000, 1), Pair)")]
    fn an_unread_literal_beyond_the_width_of_its_value_is_rejected(#[case] value: &str) {
        assert_err!(
            assigned(&format!("Out(x) :- Item(x), t = {value}.")),
            ParseError::LiteralOutOfRange {
                target: DataType::Int16,
                ..
            }
        );
    }

    /// A count beside the literal leaves the width that the parameter or cast
    /// gives it.
    // Cases: value.
    #[rstest]
    #[case::of_a_parameter("substr(\"abc\", c, 3000000000)")]
    #[case::of_a_cast("as((c + 3000000000), int32)")]
    fn an_unread_literal_beyond_the_width_of_its_place_is_rejected(#[case] value: &str) {
        assert_err!(
            assigned(&format!(
                "Out(x) :- Item(x), c = count : Narrow(_), t = {value}."
            )),
            ParseError::LiteralOutOfRange {
                target: DataType::Int32,
                ..
            }
        );
    }

    /// What would read the value could give the literal a width that holds
    /// it.
    // Cases: value.
    #[rstest]
    #[case::scalar("3000000000")]
    #[case::tuple_field("(x, 3000000000)")]
    #[case::beside_a_count_without_a_width("(count : Narrow(_)) + 3000000000")]
    fn an_unread_literal_without_a_width_is_accepted(#[case] value: &str) {
        assigned(&format!("Out(x) :- Item(x), t = {value}."))
            .expect("nothing gives the literal a width");
    }

    /// The program computes with the default width of an aggregate, whatever
    /// width an unread value would ask of it.
    // Cases: the rule's body after `Item(x)`.
    #[rstest]
    #[case::beside_a_narrower_term("s = sum 100 : Narrow(_), t = s + x")]
    #[case::under_a_cast("s = sum 100 : Narrow(_), t = as(s, int64)")]
    fn an_unread_value_leaves_the_width_of_an_aggregate(#[case] body: &str) {
        let program = assigned(&format!("Out(x) :- Item(x), {body}.")).unwrap();
        let Predicate::Aggregate(sum) = &program.rules()[0].rhs()[1] else {
            panic!("expected the sum second");
        };
        assert_eq!(sum.var_type(), Some(&DataType::Int32));
        let literal = Factor::Const(Constant::new(DataType::Int32, "100"));
        assert_eq!(sum.target().map(Arithmetic::init), Some(&literal));
    }

    /// The head has no say in a value it does not read: its column holds the
    /// count as an `int16`, and the cast asks an `int64` of it.
    // Cases: rule.
    #[rstest]
    #[case::the_head("Out(c) :- c = count : Item(_), t = as(c, int64).")]
    #[case::each_of_two_heads("Out(c), Narrow(c) :- c = count : Item(_), t = as(c, int64).")]
    #[case::a_head_beside_the_one_that_reads_it(
        "Out(c), Wide(t) :- c = count : Item(_), t = as(c, int64)."
    )]
    #[case::the_head_through_the_aggregate_around_it(
        "Out(k) :- k = max c : { c = count : Item(_), t = as(c, int64) }."
    )]
    fn an_unread_value_is_checked_whatever_the_head_asks_of_its_aggregate(#[case] rule: &str) {
        assigned(rule).expect("the cast gives the count its width");
    }

    /// The body is what every head of the rule shares: the comparison holds
    /// the count to the `int16` of `x`.
    #[test]
    fn an_unread_value_at_another_width_than_the_body_asks_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), c = count : Item(_), c > x, t = as(c, int64)."),
            ParseError::IllegalCast { from, to, .. } if from == "int16" && to == "int64"
        );
    }

    /// The body holds the count to an `int16` through an aggregate that the
    /// value does not read.
    #[rstest]
    #[case::compared_with_it(
        "Out(x) :- Item(x), Wide(w), c = count : Item(_), m = max y : Item(y), c < m, t = c + w."
    )]
    #[case::compared_with_one_that_is(
        "Out(x) :- Item(x), Wide(w), c = count : Item(_), d = count : Item(_), \
         m = max y : Item(y), c < d, d < m, t = c + w."
    )]
    #[case::read_by_its_target(
        "Out(x) :- Item(x), Wide(w), \
         s = sum c : { Item(y), c = count : Narrow(y), c > x }, t = s + w."
    )]
    #[case::reading_it_in_its_target(
        "Out(x) :- Item(x), Narrow(s), \
         s = sum c : { Item(y), Wide(w), c = count : Narrow(y), t = c + w }."
    )]
    fn an_unread_value_is_held_to_what_the_body_asks_through_another_aggregate(#[case] rule: &str) {
        assert_err!(
            assigned(rule),
            ParseError::ArithmeticTypeMismatch {
                left: DataType::Int16,
                right: DataType::Int64,
                ..
            }
        );
    }

    /// A variant's field holds its argument to its type in a value that
    /// nothing reads, as in one that is read.
    #[test]
    fn an_unread_variant_given_another_type_than_its_field_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), Name(s), t = $Cst(s)."),
            ParseError::VariantFieldType {
                index: 0,
                expected: DataType::Int16,
                found: DataType::String,
                ..
            }
        );
    }

    /// The field, not the value around it, gives the literal its width.
    #[test]
    fn an_unread_variant_given_a_literal_beyond_its_fields_width_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), t = $Cst(40000)."),
            ParseError::LiteralOutOfRange {
                target: DataType::Int16,
                ..
            }
        );
    }

    /// Each could be meant for a head of its own.
    #[test]
    fn two_unread_values_may_ask_an_aggregate_different_widths() {
        assigned("Out(x) :- Item(x), c = count : Item(_), s = c + x, t = as(c, int64).")
            .expect("each value is checked by itself");
    }

    /// Neither the body nor the value asks the count a width, so the value
    /// holds it at its default, though the head asks an `int64`.
    #[test]
    fn an_unread_value_holds_an_aggregate_only_the_head_asks_at_its_default() {
        assert_err!(
            assigned("Wide(c) :- c = count : Item(_), t = to_string(c + 3000000000)."),
            ParseError::LiteralOutOfRange {
                target: DataType::Int32,
                ..
            }
        );
    }

    /// The body may hold a literal that only fits the width the head asks,
    /// so it is not checked again at the default the value is checked at.
    #[test]
    fn the_body_is_not_checked_again_for_an_unread_value() {
        assigned("Wide(c) :- c = count : Item(_), c > 3000000000, t = 1.")
            .expect("the literal fits the width the head asks");
    }

    /// A cast over a tuple that nothing reads holds each field to the type
    /// its target declares for it.
    #[test]
    fn an_unread_tuple_cast_across_primitive_roots_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), t = as((1, x), Pair)."),
            ParseError::IllegalCast { from, to, .. }
                if from == "(integer literal, int16)" && to == "Pair"
        );
    }

    /// A field taken out of a tuple under a cast keeps the width the target
    /// declares for it, though the rule reads only the other field. The
    /// error has a location: that of the tuple the pattern takes apart.
    #[test]
    fn an_unread_field_of_a_tuple_cast_beyond_its_width_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), Wide(w), p = as((40000, w), Pair), p = (a, b), b > 0."),
            ParseError::LiteralOutOfRange {
                target: DataType::Int16,
                span,
                ..
            } if *span != Span::DUMMY
        );
    }

    /// Such a field keeps the primitive the target declares for it as well.
    #[test]
    fn an_unread_field_of_a_tuple_cast_across_primitive_roots_is_rejected() {
        assert_err!(
            assigned("Out(x) :- Item(x), Wide(w), p = as((w, w), Pair), p = (a, b), b > 0."),
            ParseError::IllegalCast { from, to, .. } if from == "int64" && to == "int16"
        );
    }

    /// Each alternative is a rule of its own, and checks a value written
    /// outside the parentheses against its own body, whatever another
    /// alternative does with it: `v` is an `int16` in the second.
    // Cases: the first alternative.
    #[rstest]
    #[case::does_not_read_it("Wide(v)")]
    #[case::reads_it("Wide(v), t > 0")]
    #[case::tests_it("Wide(v), Wide(t)")]
    fn an_unread_value_ill_typed_in_one_alternative_is_rejected(#[case] first: &str) {
        assert_err!(
            assigned(&format!("Out(1) :- t = v + 40000, ({first} ; Narrow(v)).")),
            ParseError::LiteralOutOfRange {
                target: DataType::Int16,
                ..
            }
        );
    }

    #[test]
    fn a_value_written_in_the_alternative_that_reads_it_is_unchecked_in_the_other() {
        assigned("Out(1) :- (Wide(v), t = v + 40000, Wide(t) ; Narrow(v)).")
            .expect("the second alternative does not hold the assignment");
    }

    /// `inits` after a component whose rule gives `value` to `B` alone, and
    /// one that inherits it and overrides `B`, type-checked.
    fn with_an_overridden_reader(value: &str, inits: &str) -> Result<Program, ParseError> {
        checked(&format!(
            ".decl R(x: int32)\n\
             .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
             .comp Keeps {{\n\
                 .decl A(x: int32)\n\
                 .decl B(x: int64) overridable\n\
                 .output A\n\
                 A(c), B(t) :- c = count : R(_), t = {value}.\n\
             }}\n\
             .comp Overrides : Keeps {{\n\
                 .override B\n\
                 B(1).\n\
             }}\n\
             {inits}\n"
        ))
    }

    /// An instance that overrides `B` keeps the rule of `A`, which does not
    /// read the value. It is checked there as in any rule, whether or not
    /// another instance keeps the rule that reads it.
    // Cases: inits.
    #[rstest]
    #[case::alone(".init o = Overrides")]
    #[case::beside_an_instance_that_reads_it(".init o = Overrides\n.init k = Keeps")]
    fn a_value_is_accepted_in_an_instance_that_overrides_its_reader(#[case] inits: &str) {
        with_an_overridden_reader("as(c, int64)", inits).expect("the cast gives the count a width");
    }

    // Cases: inits.
    #[rstest]
    #[case::alone(".init o = Overrides")]
    #[case::beside_an_instance_that_reads_it(".init o = Overrides\n.init k = Keeps")]
    fn an_ill_typed_value_is_rejected_in_an_instance_that_overrides_its_reader(
        #[case] inits: &str,
    ) {
        assert_err!(
            with_an_overridden_reader("\"a\" + 1", inits),
            ParseError::ArithmeticTypeMismatch { .. }
        );
    }

    /// The projection is of a tuple the rule binds, so the error has a
    /// location.
    #[test]
    fn a_pattern_wider_than_its_tuple_is_rejected_though_nothing_reads_it() {
        assert_err!(
            assigned(
                "Out(x) :- Item(x), P(p), (a, b, c) = p.\n\
                 .decl P(p: Pair)\n\
                 P((x, 1)) :- Item(x)."
            ),
            ParseError::TupleDestructure { span, .. } if *span != Span::DUMMY
        );
    }
}
