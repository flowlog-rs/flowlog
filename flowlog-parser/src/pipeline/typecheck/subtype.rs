//! Subtype enforcement and `as()` validation. The primitive check works in
//! [`DataType`]s, so `UserId <: number` and `ProductId <: number` are
//! indistinguishable to it; this pass catches the subtype mismatches it
//! misses.
//!
//! It rejects:
//!
//! - a variable bound at two sibling subtypes,
//! - a head column, a variant's field, or a UDF's argument, narrowed
//!   (parent to subtype) without an `as()`, and
//! - an `as()` between types of different primitive roots.
//!
//! Function names read `<verb>_<node>`, with the verbs of the primitive
//! pass ([`crate::pipeline::typecheck::primitive`]): **bind**, **infer**
//! and **check**.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::Span;

use crate::AggregationOperator;
use crate::Arithmetic;
use crate::Atom;
use crate::AtomArg;
use crate::ComparisonExpr;
use crate::DataType;
use crate::ExternFn;
use crate::Factor;
use crate::FlowLogRule;
use crate::FnCall;
use crate::HeadArg;
use crate::ParseError;
use crate::Predicate;
use crate::TypeId;
use crate::Variable;
use crate::VariantExpr;
use crate::VariantPart;
use crate::error::grammar_bug;
use crate::pipeline::typecheck::env::SubtypeEnv;

/// Variable -> (the scalar types it may be, the span of the site that gave
/// it them). The types are those every binding site seen so far allows; a
/// union's column allows each type the union holds.
type Bindings = HashMap<Variable, (Vec<TypeId>, Span)>;

/// Checks the subtype rules of every rule in `rules`.
pub(super) fn check(rules: &[FlowLogRule], env: &SubtypeEnv) -> Result<(), ParseError> {
    rules.iter().try_for_each(|rule| check_rule(rule, env))
}

/// Checks one rule's subtype rules.
fn check_rule(rule: &FlowLogRule, env: &SubtypeEnv) -> Result<(), ParseError> {
    let mut bindings: Bindings = HashMap::new();

    // Bind via positive atoms first, aggregate bodies included, then the
    // variables assignments define, so out-of-order body predicates can
    // resolve their variables.
    bind_positive_atoms(rule.rhs(), env, &mut bindings)?;
    bind_assigned_vars(rule, env, &mut bindings)?;
    bind_aggregate_vars(rule.rhs(), env, &mut bindings)?;
    check_predicates(rule.rhs(), env, &bindings)?;
    // A value that the rule does not read stands in no place of a type, so
    // only what it holds is checked: a variant's arguments against their
    // fields.
    for value in rule.unread_values() {
        check_expr_casts(value, env, &bindings)?;
    }
    check_head(rule, env, &bindings)
}

/// Binds the variables of every positive atom in `predicates`, those in
/// aggregate bodies included.
fn bind_positive_atoms(
    predicates: &[Predicate],
    env: &SubtypeEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    for predicate in predicates {
        match predicate {
            Predicate::PositiveAtom(atom) => bind_atom(atom, env, bindings)?,
            Predicate::Aggregate(aggregate) => {
                bind_positive_atoms(aggregate.body(), env, bindings)?;
            }
            Predicate::NegativeAtom(_) | Predicate::Compare(_) => {}
        }
    }
    Ok(())
}

/// Binds each variable an assignment of `rule`'s body defines
/// ([`FlowLogRule::assigned_vars`]) where a negated atom reads it, as
/// [`bind_positive_atoms`] binds an atom's variables.
fn bind_assigned_vars(
    rule: &FlowLogRule,
    env: &SubtypeEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let assigned = rule.assigned_vars();
    for predicate in rule.rhs() {
        if let Predicate::NegativeAtom(atom) = predicate {
            bind_negated_atom(atom, &assigned, env, bindings)?;
        }
    }
    Ok(())
}

/// Binds the variable of each `min` or `max` over a single value to that
/// value's type: the extreme is one of the values. Every other aggregate
/// computes a new number, which carries no subtype, like arithmetic. Nested
/// aggregates are bound first, since a target may read their variables.
///
/// An atom in the braces of another aggregate may have bound the variable
/// already. It must allow one of the value's types but does not narrow
/// them: the aggregate has its answer whether or not the atom matches it.
///
/// # Errors
///
/// Returns [`ParseError::SubtypeMismatch`] when the atom allows none of them.
fn bind_aggregate_vars(
    predicates: &[Predicate],
    env: &SubtypeEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    for predicate in predicates {
        let Predicate::Aggregate(aggregate) = predicate else {
            continue;
        };
        bind_aggregate_vars(aggregate.body(), env, bindings)?;
        let keeps_identity = match aggregate.operator() {
            AggregationOperator::Min | AggregationOperator::Max => true,
            AggregationOperator::Count | AggregationOperator::Sum | AggregationOperator::Mean => {
                false
            }
        };
        if keeps_identity
            && let Some(var) = aggregate.var()
            && let Some(target) = aggregate.target()
            && let Some(held) = infer_expr(target, env, bindings)?
        {
            if let Some((filled, filled_span)) = bindings.get(var)
                && env.registry.meet(&held, filled).is_empty()
            {
                return Err(ParseError::SubtypeMismatch {
                    var: var.clone(),
                    first_ty: env.registry.name_of_held(&held),
                    first_span: aggregate.span(),
                    later_ty: env.registry.name_of_held(filled),
                    later_span: *filled_span,
                });
            }
            bindings.insert(var.clone(), (held, aggregate.span()));
        }
    }
    Ok(())
}

/// Checks every non-binding predicate in `predicates`, aggregates included.
fn check_predicates(
    predicates: &[Predicate],
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    for predicate in predicates {
        match predicate {
            Predicate::PositiveAtom(_) => {}
            Predicate::NegativeAtom(atom) => check_atom(atom, env, bindings)?,
            Predicate::Compare(comparison) => {
                check_expr_casts(comparison.left(), env, bindings)?;
                check_expr_casts(comparison.right(), env, bindings)?;
                check_comparison(comparison, env, bindings)?;
            }
            Predicate::Aggregate(aggregate) => {
                if let Some(target) = aggregate.target() {
                    check_expr_casts(target, env, bindings)?;
                }
                check_predicates(aggregate.body(), env, bindings)?;
            }
        }
    }
    Ok(())
}

// =============================================================================
// Atoms
// =============================================================================

/// Binds the variables of a positive atom: each takes the types its
/// column, or its field in a pattern, allows on first sight, and
/// afterwards those of them it may already be.
fn bind_atom(atom: &Atom, env: &SubtypeEnv, bindings: &mut Bindings) -> Result<(), ParseError> {
    let typed_args = atom.arguments().iter().zip(declared_columns(atom, env)?);
    for (arg, &col_id) in typed_args {
        match arg {
            AtomArg::Var(var) => bind_var(var, col_id, atom.span(), env, bindings)?,
            AtomArg::Pattern(pattern) => bind_pattern(pattern, atom.span(), env, bindings)?,
            AtomArg::Const(_) | AtomArg::Placeholder => {}
        }
    }
    Ok(())
}

/// Binds the variables of `pattern`, in the positive atom at `span`, each
/// as [`bind_var`] binds one that fills a column of its field's type.
fn bind_pattern(
    pattern: &VariantExpr,
    span: Span,
    env: &SubtypeEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let typed_args = pattern.args().iter().zip(variant_field_ids(pattern, env)?);
    for (arg, &field_id) in typed_args {
        if let Some(var) = arg.as_var() {
            bind_var(var, field_id, span, env, bindings)?;
        } else if let Some(inner) = arg.as_variant() {
            bind_pattern(inner, span, env, bindings)?;
        }
    }
    Ok(())
}

/// Binds the variables of a negative atom that `assigned` holds, as
/// [`bind_atom`] binds a positive atom's: no positive atom gives such a
/// variable a type. Any other variable is only checked, as [`check_atom`]
/// checks it.
fn bind_negated_atom(
    atom: &Atom,
    assigned: &HashSet<&Variable>,
    env: &SubtypeEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let typed_args = atom.arguments().iter().zip(declared_columns(atom, env)?);
    for (arg, &col_id) in typed_args {
        let AtomArg::Var(var) = arg else {
            continue;
        };
        if assigned.contains(var) {
            bind_var(var, col_id, atom.span(), env, bindings)?;
        } else {
            check_var(var, col_id, atom.span(), env, bindings)?;
        }
    }
    Ok(())
}

/// Checks the variables of a negative atom, which binds nothing: one
/// already bound must fit its column ([`check_var`]), and an unbound one
/// is left for the range-restriction pass.
fn check_atom(atom: &Atom, env: &SubtypeEnv, bindings: &Bindings) -> Result<(), ParseError> {
    let typed_args = atom.arguments().iter().zip(declared_columns(atom, env)?);
    for (arg, &col_id) in typed_args {
        if let AtomArg::Var(var) = arg {
            check_var(var, col_id, atom.span(), env, bindings)?;
        }
    }
    Ok(())
}

/// The declared column types of `atom`'s relation, one per argument. An
/// internal error if the relation is undeclared or its arity differs, both
/// of which the primitive pass rules out.
fn declared_columns<'a>(atom: &Atom, env: &'a SubtypeEnv) -> Result<&'a [TypeId], ParseError> {
    let col_ids = env
        .decls
        .get(atom.name())
        .ok_or_else(|| grammar_bug(format!("subtype pass: atom `{}` not declared", atom.name())))?;
    if atom.arity() != col_ids.len() {
        return Err(grammar_bug(format!(
            "subtype pass: atom `{}` has {} arguments, its relation {} columns",
            atom.name(),
            atom.arity(),
            col_ids.len()
        )));
    }
    Ok(col_ids)
}

/// Binds `var` to the types `col_id` allows, the type of a column it fills
/// at `span`, or, if it is bound already, to those of them it may already
/// be ([`meet_var`]).
fn bind_var(
    var: &Variable,
    col_id: TypeId,
    span: Span,
    env: &SubtypeEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    match bindings.get_mut(var) {
        Some((bound, bound_span)) => {
            let met = meet_var(var, (bound.as_slice(), *bound_span), col_id, span, env)?;
            // The span follows the types: the site that narrows them is
            // where the variable took them, for a later mismatch to name.
            if met != *bound {
                *bound = met;
                *bound_span = span;
            }
        }
        None => {
            bindings.insert(var.clone(), (env.registry.held(col_id), span));
        }
    }
    Ok(())
}

/// Checks that `var`, if bound, may also be a `col_id`, the type of a
/// column it fills at `span` ([`meet_var`]).
fn check_var(
    var: &Variable,
    col_id: TypeId,
    span: Span,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    match bindings.get(var) {
        Some((bound, bound_span)) => {
            meet_var(var, (bound, *bound_span), col_id, span, env).map(drop)
        }
        None => Ok(()),
    }
}

/// Returns the meet of the types `var` is bound at and `col_id`, the type
/// of a column it fills at `span`: the scalar types both allow.
///
/// # Errors
///
/// Returns [`ParseError::SubtypeMismatch`] when they allow none in common.
fn meet_var(
    var: &Variable,
    (bound, bound_span): (&[TypeId], Span),
    col_id: TypeId,
    span: Span,
    env: &SubtypeEnv,
) -> Result<Vec<TypeId>, ParseError> {
    let reg = env.registry;
    let met = reg.meet(bound, &reg.held(col_id));
    if met.is_empty() {
        return Err(ParseError::SubtypeMismatch {
            var: var.clone(),
            first_ty: reg.name_of_held(bound),
            first_span: bound_span,
            later_ty: reg.name_of(col_id).to_string(),
            later_span: span,
        });
    }
    Ok(met)
}

// =============================================================================
// Head
// =============================================================================

/// Checks that each head argument's type widens into its declared column:
/// narrowing (parent to subtype) needs an explicit `as()`, and every `as()`
/// cast is validated.
fn check_head(rule: &FlowLogRule, env: &SubtypeEnv, bindings: &Bindings) -> Result<(), ParseError> {
    let reg = env.registry;
    let head = rule.head();
    let rel_name = head.name();
    let col_ids = env.decls.get(rel_name).ok_or_else(|| {
        grammar_bug(format!(
            "subtype pass: head relation `{rel_name}` not declared"
        ))
    })?;
    let typed_args = head.head_arguments().iter().zip(col_ids.iter()).enumerate();
    for (col, (arg, &expected_id)) in typed_args {
        let mismatch = match arg {
            HeadArg::Var(var) => bindings
                .get(var)
                .filter(|(found, _)| !widens(found, expected_id, env))
                .map(|(found, _)| (found.clone(), expected_id)),
            // Widening rule only applies when a single value flows
            // through. Multi-factor arithmetic drops subtype identity.
            // Tuple constructs descend field-wise (see `widening_mismatch`).
            // The error is at the head, wherever in it the value is.
            HeadArg::Arith(expr) => widening_mismatch(expr, expected_id, env, bindings)?
                .map(|(found, expected_id, _)| (found, expected_id)),
        };
        if let Some((found, expected_id)) = mismatch {
            return Err(ParseError::HeadSubtypeMismatch {
                span: head.span(),
                rel: head.raw_name().to_string(),
                col,
                expected: reg.name_of(expected_id).to_string(),
                found: reg.name_of_held(&found),
            });
        }
        if let HeadArg::Arith(expr) = arg {
            check_expr_casts(expr, env, bindings)?;
        }
    }
    Ok(())
}

/// Returns the `(found, expected)` types of the first value of `expr`
/// that does not widen into `expected_id`, the declared type of the head
/// column, variant field or UDF parameter `expr` fills, and where that
/// value is written; `None` if every value widens. A tuple construct
/// flowing into a tuple type descends field-wise, so nominal field
/// identities (which the erased primitive pass collapses to bare roots)
/// are still validated, and the value is then a field of the tuple.
fn widening_mismatch(
    expr: &Arithmetic,
    expected_id: TypeId,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<Option<(Vec<TypeId>, TypeId, Span)>, ParseError> {
    if let Some(fields) = expr.as_tuple()
        && let Some(field_ids) = env.registry.tuple_field_ids(expected_id)
    {
        let typed_fields = fields.iter().zip(field_ids);
        for (field, &field_id) in typed_fields {
            if let Some(mismatch) = widening_mismatch(field, field_id, env, bindings)? {
                return Ok(Some(mismatch));
            }
        }
        return Ok(None);
    }
    if let Some(found) = infer_expr(expr, env, bindings)?
        && !widens(&found, expected_id, env)
    {
        return Ok(Some((found, expected_id, expr.span())));
    }
    Ok(None)
}

/// Returns `true` if a value of any type of `held`, the scalar types it
/// may be, widens into `expected_id`.
#[must_use]
fn widens(held: &[TypeId], expected_id: TypeId, env: &SubtypeEnv) -> bool {
    held.iter()
        .all(|&id| env.registry.is_widening(id, expected_id))
}

// =============================================================================
// Expressions
// =============================================================================

/// Infers the scalar types `expr` may be when it is a single factor that
/// carries a type identity: a bound variable, an `as()` cast, a UDF call,
/// or a field of a tuple or of a variant. `None` for multi-factor
/// arithmetic and unbound variables: arithmetic drops subtype identity, and
/// the primitive pass already validated the underlying types.
fn infer_expr(
    expr: &Arithmetic,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<Option<Vec<TypeId>>, ParseError> {
    if !expr.rest().is_empty() {
        return Ok(None);
    }
    let reg = env.registry;
    Ok(match expr.init() {
        Factor::Var(var) => bindings.get(var).map(|(held, _)| held.clone()),
        Factor::Cast(cast) => Some(reg.held(cast.target()?.id())),
        // A call's result is of the type its declaration names, as a
        // variable is of its column's.
        Factor::FnCall(call) => Some(reg.held(udf_decl(call, env)?.ret_type_id())),
        // A projection carries the declared identity of the indexed field:
        // resolve the base tuple's type, which is no union and so the one
        // type the tuple may be, then read its field's `TypeId`.
        Factor::TupleProj { tuple, index } => match infer_expr(tuple, env, bindings)?.as_deref() {
            Some([tuple_id]) => reg
                .tuple_field_ids(*tuple_id)
                .and_then(|field_ids| field_ids.get(*index))
                .map(|&field_id| reg.held(field_id)),
            Some(_) | None => None,
        },
        // A field read out of a variant carries the identity its field
        // declares, as a projection does. The test of the variant is a
        // boolean.
        Factor::VariantRead(read) => match read.part() {
            VariantPart::Field(index) => reg
                .variant_field_ids(read.name())
                .and_then(|field_ids| field_ids.get(index))
                .map(|&field_id| reg.held(field_id)),
            VariantPart::Is => None,
        },
        // A tuple construct has no single identity (validated field-wise by
        // `widening_mismatch`); constants, arithmetic and built-in calls
        // carry none either.
        Factor::Const(_)
        | Factor::Builtin(_)
        | Factor::Variant(_)
        | Factor::Group(_)
        | Factor::Placeholder
        | Factor::Tuple(_)
        | Factor::Aggregate(_) => None,
    })
}

/// Checks that the operands of `comparison`, when both carry a type
/// identity, may hold one value: some type one may be widens to one the
/// other may be.
/// Skipped when either side is a constant, arithmetic expression, or
/// built-in call (no subtype identity flows through those).
fn check_comparison(
    comparison: &ComparisonExpr,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    let (Some(left), Some(right)) = (
        infer_expr(comparison.left(), env, bindings)?,
        infer_expr(comparison.right(), env, bindings)?,
    ) else {
        return Ok(());
    };
    let reg = env.registry;
    if reg.meet(&left, &right).is_empty() {
        return Err(ParseError::ComparisonSubtypeMismatch {
            span: comparison.span(),
            left_ty: reg.name_of_held(&left),
            right_ty: reg.name_of_held(&right),
        });
    }
    Ok(())
}

/// Validates every `as()` cast inside an expression, and every argument
/// of a variant expression or of a UDF call inside it.
fn check_expr_casts(
    expr: &Arithmetic,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    for factor in expr.factors() {
        check_factor_casts(factor, env, bindings)?;
    }
    Ok(())
}

/// Checks each argument of a variant expression against the declared type
/// of its field, which it has to widen into as a head's value does into
/// its column, and validates the casts inside it.
fn check_variant_args(
    variant: &VariantExpr,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    let reg = env.registry;
    let field_ids = variant_field_ids(variant, env)?;
    let typed_args = variant.args().iter().zip(field_ids).enumerate();
    for (index, (arg, &field_id)) in typed_args {
        if let Some((found, expected_id, _)) = widening_mismatch(arg, field_id, env, bindings)? {
            return Err(ParseError::VariantFieldSubtype {
                span: arg.span(),
                variant: variant.name().to_string(),
                index,
                expected: reg.name_of(expected_id).to_string(),
                found: reg.name_of_held(&found),
            });
        }
        check_expr_casts(arg, env, bindings)?;
    }
    Ok(())
}

/// The declared type of each field of `variant`, in declaration order. An
/// internal error if no type declares the variant, which assembly rules out.
fn variant_field_ids<'a>(
    variant: &VariantExpr,
    env: &'a SubtypeEnv,
) -> Result<&'a [TypeId], ParseError> {
    env.registry
        .variant_field_ids(variant.name())
        .ok_or_else(|| grammar_bug(format!("subtype pass: variant `{variant}` is of no type")))
}

/// Checks each argument of a UDF call against the declared type of its
/// parameter, which it has to widen into as a head's value does into its
/// column, and validates the casts inside it.
fn check_fn_call_args(
    call: &FnCall,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    let reg = env.registry;
    let typed_args = call.args().iter().zip(udf_decl(call, env)?.params());
    for (arg, param) in typed_args {
        if let Some((found, expected_id, span)) =
            widening_mismatch(arg, param.type_id(), env, bindings)?
        {
            return Err(ParseError::UdfArgSubtype {
                span,
                name: call.name().to_string(),
                param: param.name().to_string(),
                expected: reg.name_of(expected_id).to_string(),
                found: reg.name_of_held(&found),
            });
        }
        check_expr_casts(arg, env, bindings)?;
    }
    Ok(())
}

/// The declaration of the UDF `call` names. An internal error if the
/// program declares none, which the primitive pass rules out.
fn udf_decl<'a>(call: &FnCall, env: &'a SubtypeEnv) -> Result<&'a ExternFn, ParseError> {
    env.udfs.get(call.name()).copied().ok_or_else(|| {
        grammar_bug(format!(
            "subtype pass: UDF `{}` is not declared",
            call.name()
        ))
    })
}

/// Validates every `as()` cast inside a factor, and every argument of a
/// variant expression or of a UDF call inside it.
fn check_factor_casts(
    factor: &Factor,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    match factor {
        Factor::Var(_) | Factor::Const(_) | Factor::Placeholder => Ok(()),
        Factor::FnCall(call) => check_fn_call_args(call, env, bindings),
        Factor::Builtin(call) => call
            .args()
            .iter()
            .try_for_each(|arg| check_expr_casts(arg, env, bindings)),
        Factor::Variant(variant) => check_variant_args(variant, env, bindings),
        Factor::Cast(cast) => {
            if let Some(inner) = factor_primitive_root(cast.inner(), env, bindings)?
                && &inner != cast.target()?.root()
            {
                return Err(ParseError::IllegalCast {
                    span: cast.span(),
                    from: inner.to_string(),
                    to: cast.target_type().to_string(),
                });
            }
            // Recurse for nested casts: `as(as(x, A), B)`.
            check_factor_casts(cast.inner(), env, bindings)
        }
        Factor::Group(expr) => check_expr_casts(expr, env, bindings),
        Factor::Tuple(fields) => fields
            .iter()
            .try_for_each(|field| check_expr_casts(field, env, bindings)),
        Factor::TupleProj { tuple, .. } => check_expr_casts(tuple, env, bindings),
        Factor::VariantRead(read) => check_expr_casts(read.value(), env, bindings),
        Factor::Aggregate(aggregate) => Err(grammar_bug(format!(
            "aggregate `{aggregate}` was not hoisted out of its expression"
        ))),
    }
}

/// The primitive root of `factor` where it can be read off: a bound
/// variable's, or a cast's target's. `None` for anything else (a UDF's
/// return, a constant, a computed value), which the primitive pass has
/// already validated.
fn factor_primitive_root(
    factor: &Factor,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<Option<DataType>, ParseError> {
    Ok(match factor {
        // Every type a variable may be has one primitive root.
        Factor::Var(var) => bindings
            .get(var)
            .and_then(|(held, _)| held.first())
            .map(|&id| env.registry.root_primitive(id)),
        Factor::Const(_) | Factor::FnCall(_) | Factor::Builtin(_) | Factor::Variant(_) => None,
        Factor::Cast(cast) => Some(cast.target()?.root().clone()),
        // A grouped expression drops subtype identity, like multi-factor
        // arithmetic; the primitive pass already validated its contents.
        // Tuples / projections likewise carry no single primitive root here.
        Factor::Group(_)
        | Factor::Tuple(_)
        | Factor::Placeholder
        | Factor::TupleProj { .. }
        | Factor::VariantRead(_)
        | Factor::Aggregate(_) => None,
    })
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_common::Span;
    use rstest::rstest;

    use crate::ParseError;
    use crate::assert_err;
    use crate::test_harness::checked;

    /// Two aliases of `number` join freely; aliases are transparent.
    #[test]
    fn alias_join_allowed() {
        let src = "\
            .type A = number\n\
            .type B = number\n\
            .decl R(x: A)\n\
            .decl S(x: B)\n\
            .decl Out(x: number)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- R(x), S(x).\n";
        checked(src).expect("alias join must be allowed");
    }

    /// Head narrowing with explicit `as()` is accepted.
    #[test]
    fn head_narrowing_with_cast_accepted() {
        let src = "\
            .type UserId <: number\n\
            .decl Plain(x: number)\n\
            .decl OnlyUsers(u: UserId)\n\
            .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
            .output OnlyUsers\n\
            OnlyUsers(as(x, UserId)) :- Plain(x).\n";
        checked(src).expect("explicit narrowing must be allowed");
    }

    /// Head narrowing without `as()` is rejected, and parentheses around the
    /// variable must not bypass the check (`OnlyUsers((x))` is the same
    /// pass-through as `OnlyUsers(x)`; the parser collapses the group).
    // Cases: rule head.
    #[rstest]
    #[case("OnlyUsers(x)")]
    #[case("OnlyUsers((x))")]
    fn head_narrowing_without_cast_rejected_even_parenthesized(#[case] head: &str) {
        let src = format!(
            ".type UserId <: number\n\
             .decl Plain(x: number)\n\
             .decl OnlyUsers(u: UserId)\n\
             .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
             .output OnlyUsers\n\
             {head} :- Plain(x).\n"
        );
        assert_err!(checked(&src), ParseError::HeadSubtypeMismatch { .. });
    }

    /// `as()` between two sibling subtypes of the same primitive is allowed:
    /// that's the escape hatch the rule exists for.
    #[test]
    fn sibling_subtype_cast_allowed() {
        let src = "\
            .type UserId    <: number\n\
            .type ProductId <: number\n\
            .decl Friend(a: UserId)\n\
            .decl ProductsForUsers(p: ProductId)\n\
            .input Friend(IO=\"file\", filename=\"Friend.csv\", delimiter=\",\")\n\
            .output ProductsForUsers\n\
            ProductsForUsers(as(x, ProductId)) :- Friend(x).\n";
        checked(src).expect("sibling-subtype cast must be allowed");
    }

    /// The program whose `Owner` holds a `UserId`, with `Users`,
    /// `Products` and `Plain` to build one from in `head`.
    fn owners_from(head: &str) -> String {
        owners_with(&format!("{head} :- Users(u), Products(p), Plain(x)."))
    }

    /// The program whose `Owner` holds a `UserId`, with `rule` over `Users`,
    /// `Products` and `Plain`.
    fn owners_with(rule: &str) -> String {
        format!(
            ".type UserId <: number\n\
             .type ProductId <: number\n\
             .type Owner = Nobody {{}} | User {{ id: UserId }}\n\
             .type Deed = D {{ owner: Owner }}\n\
             .decl Users(u: UserId)\n\
             .decl Products(p: ProductId)\n\
             .decl Plain(x: number)\n\
             .decl Owners(o: Owner)\n\
             .decl Deeds(d: Deed)\n\
             .input Users(IO=\"file\", filename=\"Users.csv\", delimiter=\",\")\n\
             .input Products(IO=\"file\", filename=\"Products.csv\", delimiter=\",\")\n\
             .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
             .output Owners\n\
             .output Deeds\n\
             {rule}\n"
        )
    }

    #[rstest]
    #[case::the_fields_type("Owners($User(u))")]
    #[case::a_cast_to_it("Owners($User(as(x, UserId)))")]
    #[case::an_expression("Owners($User(x + 1))")]
    fn a_variant_field_takes_a_value_that_widens_into_its_type(#[case] head: &str) {
        checked(&owners_from(head)).unwrap();
    }

    // Cases: head, the value's type as the registry names it.
    #[rstest]
    #[case::a_sibling_subtype("Owners($User(p))", "productid")]
    #[case::the_parent("Owners($User(x))", "int32")]
    #[case::inside_another_variant("Deeds($D($User(p)))", "productid")]
    fn a_variant_field_refuses_a_value_of_another_subtype(
        #[case] head: &str,
        #[case] value_type: &str,
    ) {
        assert_err!(
            checked(&owners_from(head)),
            ParseError::VariantFieldSubtype { variant, index: 0, expected, found, .. }
                if variant == "User" && expected == "userid" && found == value_type
        );
    }

    /// A field read out of a variant has the type its field declares: it
    /// fills a column of that type or of its parent, and compares with a
    /// value of that type.
    // Cases: rule.
    #[rstest]
    #[case::into_its_own_type("Users(n) :- Owners($User(n)).")]
    #[case::into_its_parent("Plain(n) :- Owners($User(n)).")]
    #[case::compared_with_its_own_type("Plain(1) :- Owners($User(n)), Users(u), n = u.")]
    fn a_field_read_out_of_a_variant_has_its_fields_type(#[case] rule: &str) {
        checked(&owners_with(rule)).unwrap();
    }

    // Cases: rule.
    #[rstest]
    #[case::read_in_an_atom("Products(n) :- Owners($User(n)).")]
    #[case::read_through_an_equality("Products(n) :- Owners(o), o = $User(n).")]
    fn a_field_read_out_of_a_variant_refuses_a_column_of_a_sibling_subtype(#[case] rule: &str) {
        assert_err!(
            checked(&owners_with(rule)),
            ParseError::HeadSubtypeMismatch { col: 0, expected, found, .. }
                if expected == "productid" && found == "userid"
        );
    }

    #[test]
    fn a_field_read_out_of_a_variant_refuses_a_comparison_with_a_sibling_subtype() {
        let src = owners_with("Plain(1) :- Owners($User(n)), Products(p), n = p.");
        assert_err!(
            checked(&src),
            ParseError::ComparisonSubtypeMismatch { left_ty, right_ty, .. }
                if left_ty == "userid" && right_ty == "productid"
        );
    }

    /// A variable that a pattern in an atom binds is bound to its field's
    /// type as a column binds one, so a column of a sibling subtype cannot
    /// bind it too.
    #[test]
    fn a_variable_a_pattern_binds_refuses_a_column_of_a_sibling_subtype() {
        let src = owners_with("Plain(1) :- Owners($User(n)), Products(n).");
        assert_err!(
            checked(&src),
            ParseError::SubtypeMismatch { var, first_ty, later_ty, .. }
                if var == "n" && first_ty == "userid" && later_ty == "productid"
        );
    }

    /// The extreme of an aggregate is a value a pattern's field equals, not
    /// one it binds: a field of a sibling subtype cannot be equal to it.
    #[test]
    fn an_aggregate_in_a_pattern_of_a_sibling_subtype_is_refused() {
        assert_err!(
            checked(&owners_with(
                "Plain(1) :- Owners($User(min p : { Products(p) }))."
            )),
            ParseError::ComparisonSubtypeMismatch { left_ty, right_ty, .. }
                if left_ty == "userid" && right_ty == "productid"
        );
    }

    /// A computed argument of a pattern in a positive atom is a value its
    /// field equals, so the two are held to what a comparison's sides are.
    #[test]
    fn a_computed_argument_of_a_pattern_may_be_of_its_fields_subtype() {
        let src = owners_with("Plain(x) :- Plain(x), Owners($User(as(x, UserId))).");
        checked(&src).unwrap();
    }

    #[test]
    fn a_computed_argument_of_a_pattern_of_a_sibling_subtype_is_refused() {
        let src = owners_with("Plain(x) :- Plain(x), Owners($User(as(x, ProductId))).");
        assert_err!(
            checked(&src),
            ParseError::ComparisonSubtypeMismatch { left_ty, right_ty, .. }
                if left_ty == "userid" && right_ty == "productid"
        );
    }

    /// Under a negation a variant is a value the rule writes, so each
    /// argument widens into its field.
    #[test]
    fn a_variant_in_a_negated_atom_refuses_a_value_of_another_subtype() {
        let src = owners_with("Plain(x) :- Plain(x), Products(p), !Owners($User(p)).");
        assert_err!(
            checked(&src),
            ParseError::VariantFieldSubtype { variant, index: 0, expected, found, .. }
                if variant == "User" && expected == "userid" && found == "productid"
        );
    }

    /// The subtype of a field holds an argument in a value that nothing
    /// reads, as in one that is read.
    #[test]
    fn an_unread_variant_refuses_a_value_of_another_subtype() {
        let src = owners_with("Owners($Nobody()) :- Products(p), unread = $User(p).");
        assert_err!(
            checked(&src),
            ParseError::VariantFieldSubtype { variant, index: 0, expected, found, .. }
                if variant == "User" && expected == "userid" && found == "productid"
        );
    }

    /// The program whose UDFs `rank`, `half` and `total` take a `UserId`,
    /// a number and a `Pair`, whose `mint` and `pair` return a `UserId` and
    /// a `Pair`, and whose `Owner` holds a `UserId`, with `rule` over
    /// `Users`, `Products`, `Plain`, `Pairs`, `Twins`, `Owners` and `Out`.
    fn ranks_with(rule: &str) -> String {
        format!(
            ".type UserId <: number\n\
             .type ProductId <: number\n\
             .type Pair = ( a: number, b: number )\n\
             .type Twin = ( a: number, b: number )\n\
             .type Owner = User {{ u: UserId }}\n\
             .extern fn rank(u: UserId) -> number\n\
             .extern fn half(x: number) -> number\n\
             .extern fn total(p: Pair) -> number\n\
             .extern fn mint(x: number) -> UserId\n\
             .extern fn pair(x: number) -> Pair\n\
             .decl Users(u: UserId)\n\
             .decl Products(p: ProductId)\n\
             .decl Plain(x: number)\n\
             .decl Pairs(p: Pair)\n\
             .decl Twins(t: Twin)\n\
             .decl Owners(o: Owner)\n\
             .decl Out(x: number)\n\
             .input Users(IO=\"file\", filename=\"Users.csv\", delimiter=\",\")\n\
             .input Products(IO=\"file\", filename=\"Products.csv\", delimiter=\",\")\n\
             .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
             .output Out\n\
             Pairs((x, x)) :- Plain(x).\n\
             Twins((x, x)) :- Plain(x).\n\
             {rule}\n"
        )
    }

    // Cases: rule.
    #[rstest]
    #[case::the_parameters_type("Out(rank(u)) :- Users(u).")]
    #[case::a_subtype_of_it("Out(half(u)) :- Users(u).")]
    #[case::a_cast_to_it("Out(rank(as(x, UserId))) :- Plain(x).")]
    #[case::an_expression("Out(rank(x + 1)) :- Plain(x).")]
    #[case::a_tuple_of_its_type("Out(total(p)) :- Pairs(p).")]
    #[case::a_written_tuple("Out(total((x, x))) :- Plain(x).")]
    fn a_udf_parameter_takes_a_value_that_widens_into_its_type(#[case] rule: &str) {
        checked(&ranks_with(rule)).unwrap();
    }

    // Cases: rule, (UDF, parameter, its type, the value's type), the types
    // as the registry names them.
    #[rstest]
    #[case::a_sibling_subtype(
        "Out(rank(p)) :- Products(p).",
        ("rank", "u", "userid", "productid")
    )]
    #[case::the_parent("Out(rank(x)) :- Plain(x).", ("rank", "u", "userid", "int32"))]
    #[case::another_tuple_of_the_same_fields(
        "Out(total(t)) :- Twins(t).",
        ("total", "p", "pair", "twin")
    )]
    #[case::inside_another_call(
        "Out(half(rank(p))) :- Products(p).",
        ("rank", "u", "userid", "productid")
    )]
    #[case::in_the_body(
        "Out(x) :- Plain(x), Products(p), rank(p) = x.",
        ("rank", "u", "userid", "productid")
    )]
    fn a_udf_parameter_refuses_a_value_of_another_type(
        #[case] rule: &str,
        #[case] (udf, param_name, param_type, value_type): (&str, &str, &str, &str),
    ) {
        assert_err!(
            checked(&ranks_with(rule)),
            ParseError::UdfArgSubtype { name, param, expected, found, .. }
                if name == udf
                    && param == param_name
                    && expected == param_type
                    && found == value_type
        );
    }

    /// A field of a written tuple that does not widen is reported where
    /// the field is written, with the field's types, so the `as()` the
    /// error asks for goes around the field and not around the tuple.
    #[test]
    fn a_udf_argument_refused_for_a_field_of_a_tuple_is_reported_at_the_field() {
        let src = "\
            .type UserId <: number\n\
            .type Entry = ( u: UserId, n: number )\n\
            .extern fn score(e: Entry) -> number\n\
            .decl Plain(x: number)\n\
            .decl Out(x: number)\n\
            .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(score((x, x))) :- Plain(x).\n";
        let field = u32::try_from(src.find("(x, x)").unwrap() + 1).unwrap();
        assert_err!(
            checked(src),
            ParseError::UdfArgSubtype { span, param, expected, found, .. }
                if (span.start(), span.end()) == (field, field + 1)
                    && param == "e"
                    && expected == "userid"
                    && found == "int32"
        );
    }

    // Cases: rule.
    #[rstest]
    #[case::a_column_of_its_type("Users(mint(x)) :- Plain(x).")]
    #[case::a_column_of_its_parent("Out(mint(x)) :- Plain(x).")]
    #[case::a_variant_field_of_its_type("Owners($User(mint(x))) :- Plain(x).")]
    #[case::compared_with_its_type("Out(x) :- Plain(x), Users(u), mint(x) = u.")]
    #[case::as_the_extreme_of_an_aggregate("Users(m) :- m = max mint(x) : { Plain(x) }.")]
    fn a_udf_result_has_the_type_its_declaration_names(#[case] rule: &str) {
        checked(&ranks_with(rule)).unwrap();
    }

    // Cases: rule, (the column's type, the result's type), as the registry
    // names them.
    #[rstest]
    #[case::of_a_sibling_subtype("Products(mint(x)) :- Plain(x).", ("productid", "userid"))]
    #[case::of_a_subtype_of_it("Users(half(x)) :- Plain(x).", ("userid", "int32"))]
    #[case::of_another_tuple_of_the_same_fields(
        "Twins(pair(x)) :- Plain(x).",
        ("twin", "pair")
    )]
    #[case::as_the_extreme_of_an_aggregate(
        "Products(m) :- m = min mint(x) : { Plain(x) }.",
        ("productid", "userid")
    )]
    fn a_udf_result_refuses_a_column_of_another_type(
        #[case] rule: &str,
        #[case] (column_type, result_type): (&str, &str),
    ) {
        assert_err!(
            checked(&ranks_with(rule)),
            ParseError::HeadSubtypeMismatch { col: 0, expected, found, .. }
                if expected == column_type && found == result_type
        );
    }

    #[test]
    fn a_udf_result_refuses_a_variant_field_of_another_type() {
        let src = ranks_with("Owners($User(half(x))) :- Plain(x).");
        assert_err!(
            checked(&src),
            ParseError::VariantFieldSubtype { variant, index: 0, expected, found, .. }
                if variant == "User" && expected == "userid" && found == "int32"
        );
    }

    #[test]
    fn a_udf_result_refuses_a_comparison_with_a_sibling_subtype() {
        let src = ranks_with("Out(x) :- Plain(x), Products(p), mint(x) = p.");
        assert_err!(
            checked(&src),
            ParseError::ComparisonSubtypeMismatch { left_ty, right_ty, .. }
                if left_ty == "userid" && right_ty == "productid"
        );
    }

    fn users_from(rule: &str) -> String {
        format!(
            ".type UserId <: number\n\
             .type User = ( u: UserId )\n\
             .type Narrow = ( v: int32 )\n\
             .type Wide = ( v: int64 )\n\
             .decl Plain(x: number)\n\
             .decl OnlyUsers(u: UserId)\n\
             .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
             .output OnlyUsers\n\
             {rule}\n"
        )
    }

    /// A field taken out of a tuple cast to a tuple type has the subtype the
    /// tuple type declares for it, as a field cast in place has.
    #[test]
    fn a_field_of_a_cast_tuple_has_its_declared_subtype() {
        let src = users_from("OnlyUsers(a) :- Plain(x), p = as((x,), User), p = (a,).");
        checked(&src).expect("the cast narrows the field");
    }

    /// Taking a field out of a cast tuple keeps the check of every cast over
    /// it: the field must already have the primitive each target declares.
    #[rstest]
    #[case::one_cast("OnlyUsers(a) :- Plain(x), p = as((x,), Wide), p = (a,).")]
    #[case::a_chain_of_casts("OnlyUsers(a) :- Plain(x), p = as(as((x,), Narrow), Wide), p = (a,).")]
    fn a_field_of_a_cast_tuple_keeps_the_casts_check(#[case] rule: &str) {
        assert_err!(checked(&users_from(rule)), ParseError::IllegalCast { .. });
    }

    /// Aggregates a user-id column into an order-id column.
    fn order_ids_from(aggregate: &str) -> String {
        format!(
            ".type UserId <: number\n\
             .type OrderId <: number\n\
             .decl Users(x: UserId)\n\
             .decl Out(o: OrderId)\n\
             .input Users(IO=\"file\", filename=\"Users.csv\", delimiter=\",\")\n\
             .output Out\n\
             Out(v) :- v = {aggregate}.\n"
        )
    }

    /// `min` and `max` answer one of their values, so the answer keeps the
    /// value's subtype and cannot fill a sibling subtype's column.
    #[rstest]
    #[case("min x : Users(x)")]
    #[case("max x : Users(x)")]
    fn an_extreme_keeps_its_value_subtype(#[case] aggregate: &str) {
        assert_err!(
            checked(&order_ids_from(aggregate)),
            ParseError::HeadSubtypeMismatch { .. }
        );
    }

    /// An extreme keeps its value's subtype in the braces of another
    /// aggregate too: an atom there takes it in a column, or a pattern's
    /// field, of that subtype or of its parent.
    // Cases: the relation the extreme is of, the braces.
    #[rstest]
    #[case::a_column("Products", "Products(m)")]
    #[case::a_column_of_the_parent("Products", "Plain(m)")]
    #[case::a_pattern_field("Users", "Owners($User(m))")]
    fn an_extreme_fills_a_place_of_its_subtype_in_braces(
        #[case] relation: &str,
        #[case] braces: &str,
    ) {
        let rule =
            format!("Plain(c) :- m = min v : {{ {relation}(v) }}, c = count : {{ {braces} }}.");
        checked(&owners_with(&rule)).unwrap();
    }

    // Cases: the braces.
    #[rstest]
    #[case::a_column("Users(m)")]
    #[case::a_pattern_field("Owners($User(m))")]
    fn an_extreme_refuses_a_place_of_a_sibling_subtype_in_braces(#[case] braces: &str) {
        let rule =
            format!("Plain(c) :- m = min p : {{ Products(p) }}, c = count : {{ {braces} }}.");
        assert_err!(
            checked(&owners_with(&rule)),
            ParseError::SubtypeMismatch { first_ty, later_ty, .. }
                if first_ty == "productid" && later_ty == "userid"
        );
    }

    /// An atom that looks an extreme up may match nothing, so it does not
    /// make the extreme a value of its column's subtype.
    #[test]
    fn an_extreme_looked_up_in_braces_keeps_its_own_type() {
        let rule = "Users(m) :- m = min x : { Plain(x) }, c = count : { Users(m) }, c = 0.";
        assert_err!(
            checked(&owners_with(rule)),
            ParseError::HeadSubtypeMismatch { expected, found, .. }
                if expected == "userid" && found == "int32"
        );
    }

    /// A name two aggregates each use as their own is two variables, so
    /// each takes the subtype of the column it is read from.
    #[test]
    fn a_name_of_sibling_aggregates_has_a_subtype_in_each() {
        let rule = ".decl Firsts(u: UserId, p: ProductId)\n\
                    Firsts(a, b) :- a = min n : { Users(n) }, b = min n : { Products(n) }.";
        checked(&owners_with(rule)).unwrap();
    }

    /// The subtype a name has in one aggregate does not reach the variable
    /// of that name in another.
    #[test]
    fn a_name_of_sibling_aggregates_does_not_share_its_subtype() {
        let rule = "Users(m) :- Plain(x), m = min n : { Plain(n), n = x + 1 }, \
                    c = count : { Users(n), n = x + 2 }, c = 0.";
        assert_err!(
            checked(&owners_with(rule)),
            ParseError::HeadSubtypeMismatch { expected, found, .. }
                if expected == "userid" && found == "int32"
        );
    }

    /// `count` computes a new number, which carries no subtype, as
    /// arithmetic does.
    #[test]
    fn a_count_carries_no_subtype() {
        checked(&order_ids_from("count : Users(_)")).unwrap();
    }

    /// `rule` over a plain relation and relations of two sibling subtypes.
    fn banned_from(rule: &str) -> String {
        format!(
            ".type UserId <: number\n\
             .type ProductId <: number\n\
             .decl Plain(x: number)\n\
             .decl Banned(u: UserId)\n\
             .decl Retired(p: ProductId)\n\
             .decl Out(x: number)\n\
             .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
             .input Banned(IO=\"file\", filename=\"Banned.csv\", delimiter=\",\")\n\
             .input Retired(IO=\"file\", filename=\"Retired.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        )
    }

    /// A variable an assignment defines for a negated atom takes the
    /// subtype of the column it fills there, so its value narrows to that
    /// subtype, not to a sibling.
    #[test]
    fn an_assigned_value_narrows_to_its_negated_column_subtype() {
        checked(&banned_from(
            "Out(x) :- Plain(x), t = as(x, UserId), !Banned(t).",
        ))
        .unwrap();
        assert_err!(
            checked(&banned_from(
                "Out(x) :- Plain(x), t = as(x, ProductId), !Banned(t).",
            )),
            ParseError::ComparisonSubtypeMismatch { .. }
        );
    }

    /// The first column the variable fills gives it its subtype, so a
    /// sibling subtype's column cannot take it too, in braces or out.
    // Cases: what reads the variable.
    #[rstest]
    #[case::negated_atoms("!Banned(t), !Retired(t)")]
    #[case::a_negated_atom_and_braces("!Banned(t), count : { Retired(t) } > 0")]
    #[case::two_braces("count : { Banned(t) } > 0, count : { Retired(t) } > 0")]
    fn an_assigned_variable_in_sibling_columns_is_rejected(#[case] readers: &str) {
        assert_err!(
            checked(&banned_from(&format!(
                "Out(x) :- Plain(x), t = x + 1, {readers}."
            ))),
            ParseError::SubtypeMismatch { var, .. } if var == "t"
        );
    }

    /// A rule with `body` over relations of `U = A | B` and `V = A | C`,
    /// which share `A` alone, and of `A` and `B`.
    fn overlapping_unions_with(body: &str) -> String {
        format!(
            ".type A <: number\n\
             .type B <: number\n\
             .type C <: number\n\
             .type U = A | B\n\
             .type V = A | C\n\
             .decl LeftU(x: U)\n.input LeftU\n\
             .decl RightV(x: V)\n.input RightV\n\
             .decl ExactA(x: A)\n.input ExactA\n\
             .decl ExactB(x: B)\n.input ExactB\n\
             .decl Out(x: A)\n.output Out\n\
             Out(x) :- {body}.\n"
        )
    }

    /// A variable joined at `U` and `V` is an `A`, the one type both hold,
    /// in whatever order its atoms stand and whether or not one of them
    /// says so: it fills the `A` head column without an `as()`.
    // Cases: body.
    #[rstest]
    #[case("LeftU(x), RightV(x)")]
    #[case("RightV(x), LeftU(x)")]
    #[case("LeftU(x), RightV(x), ExactA(x)")]
    #[case("LeftU(x), ExactA(x), RightV(x)")]
    #[case("ExactA(x), RightV(x), LeftU(x)")]
    #[case("x = min y : ExactA(y), c = count : { LeftU(x), RightV(x) }, c > 0")]
    fn a_variable_at_overlapping_unions_is_the_type_they_share(#[case] body: &str) {
        checked(&overlapping_unions_with(body)).expect("`x` is an `A`");
    }

    /// `B` is in `U` alone, so no value is in `U`, `V` and `B`, wherever
    /// the atom of `B` stands.
    // Cases: body.
    #[rstest]
    #[case("LeftU(x), RightV(x), ExactB(x)")]
    #[case("LeftU(x), ExactB(x), RightV(x)")]
    #[case("ExactB(x), RightV(x), LeftU(x)")]
    fn a_variable_at_overlapping_unions_cannot_be_what_one_holds_alone(#[case] body: &str) {
        assert_err!(
            checked(&overlapping_unions_with(body)),
            ParseError::SubtypeMismatch { var, .. } if var == "x"
        );
    }

    /// `head :- body.` over relations of `U = A | B | D` and
    /// `V = A | C | D`, which share `A` and `D`, and of `A` and `C`; `OutA`
    /// takes an `A` and `OutU` a `U`.
    fn unions_sharing_two_with(head: &str, body: &str) -> String {
        format!(
            ".type A <: number\n\
             .type B <: number\n\
             .type C <: number\n\
             .type D <: number\n\
             .type U = A | B | D\n\
             .type V = A | C | D\n\
             .decl LeftU(x: U)\n.input LeftU\n\
             .decl RightV(x: V)\n.input RightV\n\
             .decl ExactA(x: A)\n.input ExactA\n\
             .decl ExactC(x: C)\n.input ExactC\n\
             .decl OutA(x: A)\n.output OutA\n\
             .decl OutU(x: U)\n.output OutU\n\
             {head} :- {body}.\n"
        )
    }

    /// A variable joined at two unions that share two types may be either,
    /// so it fills a column of a union that holds both, and one of `A` once
    /// an atom of `A` narrows it, wherever that atom stands.
    // Cases: head, body.
    #[rstest]
    #[case("OutU(x)", "LeftU(x), RightV(x)")]
    #[case("OutA(x)", "LeftU(x), RightV(x), ExactA(x)")]
    #[case("OutA(x)", "ExactA(x), LeftU(x), RightV(x)")]
    fn a_variable_at_unions_sharing_two_types_may_be_either(
        #[case] head: &str,
        #[case] body: &str,
    ) {
        checked(&unions_sharing_two_with(head, body)).expect("`x` is an `A` or a `D`");
    }

    /// A variable that may be an `A` or a `D` fills no column of `A` alone,
    /// and the error names both.
    #[test]
    fn a_variable_of_two_types_fills_no_column_of_one() {
        assert_err!(
            checked(&unions_sharing_two_with("OutA(x)", "LeftU(x), RightV(x)")),
            ParseError::HeadSubtypeMismatch { expected, found, .. }
                if expected == "a" && found == "a | d"
        );
    }

    /// `C` is in `V` alone, so a variable joined at `U` and `V` is no `C`,
    /// and the error names the types the two left it.
    #[test]
    fn a_variable_at_unions_cannot_be_a_type_only_one_holds() {
        assert_err!(
            checked(&unions_sharing_two_with("OutU(x)", "LeftU(x), RightV(x), ExactC(x)")),
            ParseError::SubtypeMismatch { first_ty, later_ty, .. }
                if first_ty == "a | d" && later_ty == "c"
        );
    }

    /// Two operands compare when some type both may be exists, as for one
    /// of `U` and one of `V`.
    #[test]
    fn operands_at_unions_compare_through_a_type_both_may_be() {
        checked(&unions_sharing_two_with(
            "OutU(x)",
            "LeftU(x), RightV(y), x = y",
        ))
        .expect("`x` and `y` may both be an `A` or a `D`");
    }

    /// Operands that share no type do not compare, and the error names
    /// what each may be: the union it is bound at, or the types two unions
    /// leave it.
    // Cases: body, the left operand's types, the right operand's.
    #[rstest]
    #[case("LeftU(x), ExactC(y), x = y", "u", "c")]
    #[case("LeftU(x), RightV(x), ExactC(y), x = y", "a | d", "c")]
    fn operands_at_unions_that_share_no_type_do_not_compare(
        #[case] body: &str,
        #[case] left: &str,
        #[case] right: &str,
    ) {
        assert_err!(
            checked(&unions_sharing_two_with("OutU(x)", body)),
            ParseError::ComparisonSubtypeMismatch { left_ty, right_ty, .. }
                if left_ty == left && right_ty == right
        );
    }

    /// `rule` over `Visits`, of tuples whose first field is of the union
    /// `Place = City | Town`.
    fn visits_with(rule: &str) -> String {
        format!(
            ".type City <: symbol\n\
             .type Town <: symbol\n\
             .type Place = City | Town\n\
             .type Visit = (place: Place, n: number)\n\
             .decl In(c: City)\n.input In\n\
             .decl Visits(v: Visit)\n\
             .decl OutPlace(p: Place)\n.output OutPlace\n\
             .decl OutCity(c: City)\n.output OutCity\n\
             Visits((c, 1)) :- In(c).\n\
             {rule}\n"
        )
    }

    /// A field of a union type, taken out of its tuple, may be any type the
    /// union holds: it fills a column of the union, and one of a member
    /// only under an `as()`.
    #[test]
    fn a_tuple_field_of_a_union_type_may_be_any_member() {
        checked(&visits_with("OutPlace(p) :- Visits(v), v = (p, _)."))
            .expect("a `Place` fills a `Place` column");
        assert_err!(
            checked(&visits_with("OutCity(p) :- Visits(v), v = (p, _).")),
            ParseError::HeadSubtypeMismatch { expected, found, .. }
                if expected == "city" && found == "place"
        );
        checked(&visits_with(
            "OutCity(as(p, City)) :- Visits(v), v = (p, _).",
        ))
        .expect("the cast narrows the field");
    }

    /// A union may list a type beside one it refines; the refinement adds
    /// nothing, so `U = A | B | C`, with `B <: A`, joins `V = A | D` at `A`.
    #[test]
    fn a_union_member_that_refines_another_does_not_split_the_join() {
        let src = ".type A <: number\n\
             .type B <: A\n\
             .type C <: number\n\
             .type D <: number\n\
             .type U = A | B | C\n\
             .type V = A | D\n\
             .decl LeftU(x: U)\n.input LeftU\n\
             .decl RightV(x: V)\n.input RightV\n\
             .decl Out(x: A)\n.output Out\n\
             Out(x) :- LeftU(x), RightV(x).\n";
        checked(src).expect("`x` is an `A`");
    }

    /// A mismatch names the atom that narrowed the variable to the type it
    /// reports, not the first atom the variable stands in.
    #[test]
    fn a_mismatch_names_the_atom_that_gave_the_type() {
        let src = banned_from("Out(x) :- Plain(x), Banned(x), Retired(x).");
        let Err(ParseError::SubtypeMismatch {
            first_ty,
            first_span,
            later_span,
            ..
        }) = checked(&src)
        else {
            panic!("`x` is no `UserId` and `ProductId`");
        };
        let text = |span: Span| &src[span.start() as usize..span.end() as usize];
        assert_eq!(
            (first_ty.as_str(), text(first_span), text(later_span)),
            ("userid", "Banned(x)", "Retired(x)")
        );
    }
}
