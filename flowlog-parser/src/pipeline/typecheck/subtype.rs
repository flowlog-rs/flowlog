//! Subtype enforcement and `as()` validation. The primitive check works in
//! [`DataType`]s, so `UserId <: number` and `ProductId <: number` are
//! indistinguishable to it; this pass catches the subtype mismatches it
//! misses.
//!
//! It rejects, following Souffle 2.x:
//!
//! - a variable bound at two sibling subtypes,
//! - a head column narrowed (parent to subtype) without an `as()`, and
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
use crate::Factor;
use crate::FlowLogRule;
use crate::HeadArg;
use crate::ParseError;
use crate::Predicate;
use crate::TypeId;
use crate::Variable;
use crate::error::grammar_bug;
use crate::pipeline::typecheck::env::SubtypeEnv;

/// Variable -> (inferred TypeId, first-seen span). The TypeId is the most
/// specific of the binding-site types seen so far.
type Bindings = HashMap<Variable, (TypeId, Span)>;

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
            && let Some(id) = infer_expr(target, env, bindings)?
        {
            bindings.insert(var.clone(), (id, aggregate.span()));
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

/// Binds the variables of a positive atom: each takes its column's type on
/// first sight, and afterwards the more specific of that and the type it
/// has.
fn bind_atom(atom: &Atom, env: &SubtypeEnv, bindings: &mut Bindings) -> Result<(), ParseError> {
    let typed_args = atom.arguments().iter().zip(declared_columns(atom, env)?);
    for (arg, &col_id) in typed_args {
        if let AtomArg::Var(var) = arg {
            bind_var(var, col_id, atom.span(), env, bindings)?;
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

/// Binds `var` to `col_id`, the type of a column it fills at `span`, or,
/// if it is bound already, to the more specific of the two ([`meet_var`]).
fn bind_var(
    var: &Variable,
    col_id: TypeId,
    span: Span,
    env: &SubtypeEnv,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let binding = match bindings.get(var) {
        Some(&(bound_id, bound_span)) => {
            let meet = meet_var(var, (bound_id, bound_span), col_id, span, env)?;
            (meet, bound_span)
        }
        None => (col_id, span),
    };
    bindings.insert(var.clone(), binding);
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
        Some(&bound) => meet_var(var, bound, col_id, span, env).map(drop),
        None => Ok(()),
    }
}

/// Returns the meet of the type `var` is bound at and `col_id`, the type of
/// a column it fills at `span`: the more specific of the two.
///
/// # Errors
///
/// Returns [`ParseError::SubtypeMismatch`] when neither type widens to the
/// other.
fn meet_var(
    var: &Variable,
    (bound_id, bound_span): (TypeId, Span),
    col_id: TypeId,
    span: Span,
    env: &SubtypeEnv,
) -> Result<TypeId, ParseError> {
    let reg = env.registry;
    reg.meet(bound_id, col_id)
        .ok_or_else(|| ParseError::SubtypeMismatch {
            var: var.clone(),
            first_ty: reg.name_of(bound_id).to_string(),
            first_span: bound_span,
            later_ty: reg.name_of(col_id).to_string(),
            later_span: span,
        })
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
                .filter(|&&(found_id, _)| !reg.is_widening(found_id, expected_id))
                .map(|&(found_id, _)| (found_id, expected_id)),
            // Widening rule only applies when a single value flows
            // through. Multi-factor arithmetic drops subtype identity.
            // Tuple constructs descend field-wise (see `head_mismatch`).
            HeadArg::Arith(expr) => head_mismatch(expr, expected_id, env, bindings)?,
        };
        if let Some((found_id, expected_id)) = mismatch {
            return Err(ParseError::HeadSubtypeMismatch {
                span: head.span(),
                rel: head.raw_name().to_string(),
                col,
                expected: reg.name_of(expected_id).to_string(),
                found: reg.name_of(found_id).to_string(),
            });
        }
        if let HeadArg::Arith(expr) = arg {
            check_expr_casts(expr, env, bindings)?;
        }
    }
    Ok(())
}

/// Returns the `(found, expected)` types of the first value of the head
/// argument `expr` that does not widen into `expected_id`, its declared
/// column or field type; `None` if every value widens. A tuple construct
/// flowing into a tuple column descends field-wise, so nominal field
/// identities (which the erased primitive pass collapses to bare roots) are
/// still validated.
fn head_mismatch(
    expr: &Arithmetic,
    expected_id: TypeId,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<Option<(TypeId, TypeId)>, ParseError> {
    if let Some(fields) = expr.as_tuple()
        && let Some(field_ids) = env.registry.tuple_field_ids(expected_id)
    {
        let typed_fields = fields.iter().zip(field_ids);
        for (field, &field_id) in typed_fields {
            if let Some(mismatch) = head_mismatch(field, field_id, env, bindings)? {
                return Ok(Some(mismatch));
            }
        }
        return Ok(None);
    }
    if let Some(found_id) = infer_expr(expr, env, bindings)?
        && !env.registry.is_widening(found_id, expected_id)
    {
        return Ok(Some((found_id, expected_id)));
    }
    Ok(None)
}

// =============================================================================
// Expressions
// =============================================================================

/// Infers the type identity `expr` carries when it is a single factor that
/// has one: a bound variable, an `as()` cast, or a field of a tuple. `None`
/// for multi-factor arithmetic and unbound variables: arithmetic drops
/// subtype identity, and the primitive pass already validated the underlying
/// types.
fn infer_expr(
    expr: &Arithmetic,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<Option<TypeId>, ParseError> {
    if !expr.rest().is_empty() {
        return Ok(None);
    }
    Ok(match expr.init() {
        Factor::Var(var) => bindings.get(var).map(|&(id, _)| id),
        Factor::Cast(cast) => Some(cast.target()?.id()),
        // A projection carries the declared identity of the indexed field:
        // resolve the base tuple's type, then read its field's `TypeId`.
        Factor::TupleProj { tuple, index } => infer_expr(tuple, env, bindings)?
            .and_then(|tuple_id| env.registry.tuple_field_ids(tuple_id))
            .and_then(|field_ids| field_ids.get(*index).copied()),
        // A tuple construct has no single identity (validated field-wise by
        // `head_mismatch`); constants/arithmetic/calls carry none either.
        Factor::Const(_)
        | Factor::FnCall(_)
        | Factor::Builtin(_)
        | Factor::Group(_)
        | Factor::Placeholder
        | Factor::Tuple(_)
        | Factor::Aggregate(_) => None,
    })
}

/// Checks that the operands of `comparison`, when both carry a type
/// identity, may hold one value: one of the two types widens to the other.
/// Skipped when either side is a constant, arithmetic expression, or
/// UDF/builtin call (no subtype identity flows through those).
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
    if reg.meet(left, right).is_none() {
        return Err(ParseError::ComparisonSubtypeMismatch {
            span: comparison.span(),
            left_ty: reg.name_of(left).to_string(),
            right_ty: reg.name_of(right).to_string(),
        });
    }
    Ok(())
}

/// Validates every `as()` cast inside an expression.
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

/// Validates every `as()` cast inside a factor.
fn check_factor_casts(
    factor: &Factor,
    env: &SubtypeEnv,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    match factor {
        Factor::Var(_) | Factor::Const(_) | Factor::Placeholder => Ok(()),
        Factor::FnCall(call) => call
            .args()
            .iter()
            .try_for_each(|arg| check_expr_casts(arg, env, bindings)),
        Factor::Builtin(call) => call
            .args()
            .iter()
            .try_for_each(|arg| check_expr_casts(arg, env, bindings)),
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
        Factor::Var(var) => bindings
            .get(var)
            .map(|&(id, _)| env.registry.root_primitive(id)),
        Factor::Const(_) | Factor::FnCall(_) | Factor::Builtin(_) => None,
        Factor::Cast(cast) => Some(cast.target()?.root().clone()),
        // A grouped expression drops subtype identity, like multi-factor
        // arithmetic; the primitive pass already validated its contents.
        // Tuples / projections likewise carry no single primitive root here.
        Factor::Group(_)
        | Factor::Tuple(_)
        | Factor::Placeholder
        | Factor::TupleProj { .. }
        | Factor::Aggregate(_) => None,
    })
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::ParseError;
    use crate::assert_err;
    use crate::test_harness::checked;

    /// The primitive pass leaves a tuple operand its own type, so this pass
    /// rejects a tuple variable cast to a tuple of another primitive root.
    #[test]
    fn tuple_variable_cast_across_primitive_roots_rejected() {
        let src = "\
            .type Pair = (a: int32, b: int32)\n\
            .type Pair64 = (a: int64, b: int64)\n\
            .decl In(a: int32, b: int32)\n\
            .decl P(p: Pair)\n\
            .decl Out(v: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .output Out\n\
            P(p) :- In(a, b), p = (a, b).\n\
            Out(1) :- P(p), as(p, Pair64) = as(p, Pair64).\n";
        assert_err!(
            checked(src),
            ParseError::IllegalCast { from, to, .. }
                if from == "(int32, int32)" && to == "Pair64"
        );
    }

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
    /// sibling subtype's column cannot take it too.
    #[test]
    fn an_assigned_variable_in_sibling_columns_is_rejected() {
        assert_err!(
            checked(&banned_from(
                "Out(x) :- Plain(x), t = x + 1, !Banned(t), !Retired(t).",
            )),
            ParseError::SubtypeMismatch { var, .. } if var == "t"
        );
    }
}
