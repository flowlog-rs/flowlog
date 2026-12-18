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
use crate::pipeline::typecheck::primitive::atom::bind_atom;
use crate::pipeline::typecheck::primitive::atom::bind_negated_atom;
use crate::pipeline::typecheck::primitive::atom::check_atom;
use crate::pipeline::typecheck::primitive::atom::pin_atom;
use crate::pipeline::typecheck::primitive::compare::check_and_pin_comparison;
use crate::pipeline::typecheck::primitive::expr::infer_expr;
use crate::pipeline::typecheck::primitive::expr::pin_expr;

/// Checks and pins every rule (plain and loop-internal) against the
/// primitive type environment. Per rule: binds variables from positive
/// atoms, then those assignments define, then those of aggregates, first (so
/// out-of-order body predicates resolve), then checks and pins each
/// predicate, then the head.
pub(super) fn check_and_pin_rules(
    program: &mut Program,
    env: &PrimitiveEnv,
) -> Result<(), ParseError> {
    for rule in program.rules_mut() {
        let mut bindings: Bindings = HashMap::new();
        // Inside an aggregate a variable keeps its rule-wide name: one that
        // also occurs outside is the same variable, so its atoms bind it
        // like any other.
        bind_positive_atoms(rule.rhs(), &env.decls, &mut bindings)?;
        bind_assigned_vars(rule, &env.decls, &mut bindings)?;
        bind_aggregate_vars(rule, env, &mut bindings)?;
        check_and_pin_predicates(rule.rhs_mut(), env, &bindings)?;
        check_and_pin_head(rule, env, &bindings)?;
    }
    Ok(())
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
                check_atom(atom, &env.decls, bindings)?;
                pin_atom(atom, &env.decls)?;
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
    use crate::Constant;
    use crate::DataType;
    use crate::Factor;
    use crate::ParseError;
    use crate::Predicate;
    use crate::Program;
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
            ".decl Item(x: int16)\n\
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
}
