//! Subtype enforcement and `as()` validation. The primitive check works in
//! [`DataType`]s, so `UserId <: number` and `ProductId <: number` are
//! indistinguishable to it; this pass catches the subtype mismatches it
//! misses, then strips every `Factor::Cast` so downstream stages see none.
//!
//! It rejects, following Souffle 2.x:
//!
//! - a variable bound at two sibling subtypes,
//! - a head column narrowed (parent to subtype) without an `as()`, and
//! - an `as()` between types of different primitive roots.

use std::collections::HashMap;
use std::collections::HashSet;
use std::mem;

use flowlog_common::Span;

use crate::AggregateExpr;
use crate::AggregationOperator;
use crate::Arithmetic;
use crate::Atom;
use crate::AtomArg;
use crate::ComparisonExpr;
use crate::Constant;
use crate::DataType;
use crate::Factor;
use crate::FlowLogRule;
use crate::HeadArg;
use crate::ParseError;
use crate::Predicate;
use crate::Program;
use crate::TypeId;
use crate::TypeRegistry;
use crate::Variable;
use crate::error::grammar_bug;

type DeclIds = HashMap<String, Vec<TypeId>>;

/// Variable -> (inferred TypeId, the span of the atom that gave it). The
/// TypeId is the most specific of the types the variable is bound at
/// ([`bind_variable`]).
type Bindings = HashMap<Variable, (TypeId, Span)>;

/// Checks the program's subtype rules and lowers every `as()` cast.
pub(crate) fn check_and_lower(program: &mut Program) -> Result<(), ParseError> {
    let decls: DeclIds = program
        .relations()
        .iter()
        .map(|r| (r.name().to_string(), r.attribute_declared_ids()))
        .collect();

    let (registry, rules) = program.registry_and_rules_mut();
    for rule in rules.iter_mut() {
        check_and_lower_rule(rule, registry, &decls)?;
    }
    Ok(())
}

/// Checks one rule's subtype rules and lowers its `as()` casts.
fn check_and_lower_rule(
    rule: &mut FlowLogRule,
    reg: &TypeRegistry,
    decls: &DeclIds,
) -> Result<(), ParseError> {
    // Bind every variable before checking any predicate, so out-of-order
    // body predicates can resolve their variables. Binding refines and
    // never refuses, so a variable's type does not depend on the order of
    // the atoms that give it.
    let mut bindings = bind_scope(rule.rhs(), &Bindings::new(), decls, reg)?;
    bind_assigned_vars(rule, decls, reg, &mut bindings)?;
    check_scope(rule.rhs(), decls, reg, &bindings)?;
    check_head(rule, decls, reg, &bindings)?;
    lower_rule(rule);
    Ok(())
}

/// The types of the variables in scope within `predicates`, a rule's body
/// or an aggregate's braces: those of `outer`, the scope around it, refined
/// by the positive atoms of `predicates`, then the variable of each of its
/// aggregates.
///
/// Braces are a scope of their own. A column inside them narrows a variable
/// for what the braces read and no further: in `c = count : { RA(t) }` the
/// braces match `t` only where it is an `A`, but the `count` answers `0`
/// where nothing matches, so `t` outside them is whatever it was. Only the
/// aggregate's own variable leaves the braces.
fn bind_scope(
    predicates: &[Predicate],
    outer: &Bindings,
    decls: &DeclIds,
    reg: &TypeRegistry,
) -> Result<Bindings, ParseError> {
    let mut bindings = outer.clone();
    for predicate in predicates {
        if let Predicate::PositiveAtom(atom) = predicate {
            for (var, col_id) in variable_columns(atom, decls)? {
                bind_variable(&mut bindings, var, col_id, atom.span(), reg);
            }
        }
    }
    // After the atoms: braces read the variables of the scope around them.
    for predicate in predicates {
        if let Predicate::Aggregate(aggregate) = predicate
            && let Some(var) = aggregate.var()
        {
            let braces = bind_scope(aggregate.body(), &bindings, decls, reg)?;
            // No atom binds `var`: rule lowering made it for the aggregate.
            if let Some(id) = extreme_type(aggregate, reg, &braces)? {
                bindings.insert(var.clone(), (id, aggregate.span()));
            }
        }
    }
    Ok(bindings)
}

/// The type of the value `aggregate` answers, given the types within its
/// braces: for a `min` or `max` over a single value, that value's type,
/// the extreme being one of the values. Every other aggregate computes a
/// new number, which carries no subtype, like arithmetic.
fn extreme_type(
    aggregate: &AggregateExpr,
    reg: &TypeRegistry,
    braces: &Bindings,
) -> Result<Option<TypeId>, ParseError> {
    match aggregate.operator() {
        AggregationOperator::Min | AggregationOperator::Max => {}
        AggregationOperator::Count | AggregationOperator::Sum | AggregationOperator::Mean => {
            return Ok(None);
        }
    }
    match aggregate.target() {
        Some(target) => single_var_type(target, reg, braces),
        None => Ok(None),
    }
}

/// Binds `var` at `id`, the type of a column of the atom at `span`, when
/// `var` is unbound or `id` is more specific than the type it is bound at.
///
/// A variable's type so only grows more specific. When one of the types it
/// is bound at refines all the others, the variable ends at that one in
/// whatever order they come: under `U = A | B` and `V = A | C`, a variable
/// bound at `U`, `V` and `A` ends at `A`. A type that neither refines the
/// bound one nor is refined by it is passed over, for [`check_scope`] to
/// refuse.
fn bind_variable(
    bindings: &mut Bindings,
    var: &Variable,
    id: TypeId,
    span: Span,
    reg: &TypeRegistry,
) {
    let refines = bindings
        .get(var)
        .is_none_or(|&(bound, _)| reg.is_widening(id, bound) && !reg.is_widening(bound, id));
    if refines {
        bindings.insert(var.clone(), (id, span));
    }
}

/// Binds each variable an assignment of `rule`'s body defines
/// ([`FlowLogRule::assigned_vars`]): at its value's type when the value
/// carries one, as `t = as(x, A)` does, and where a negated atom reads it,
/// as [`bind_scope`] binds a positive atom's variables.
fn bind_assigned_vars(
    rule: &FlowLogRule,
    decls: &DeclIds,
    reg: &TypeRegistry,
    bindings: &mut Bindings,
) -> Result<(), ParseError> {
    let bound = rule.bound_vars();
    let mut assigned = HashSet::new();
    for predicate in rule.rhs() {
        if let Predicate::Compare(cmp) = predicate
            && let Some((var, value)) = cmp.as_assignment(|v| bound.contains(v))
        {
            assigned.insert(var);
            if let Some(id) = single_var_type(value, reg, bindings)? {
                bind_variable(bindings, var, id, cmp.span(), reg);
            }
        }
    }
    for predicate in rule.rhs() {
        if let Predicate::NegativeAtom(atom) = predicate {
            for (var, col_id) in variable_columns(atom, decls)? {
                if assigned.contains(var) {
                    bind_variable(bindings, var, col_id, atom.span(), reg);
                }
            }
        }
    }
    Ok(())
}

/// Checks every predicate in `predicates` against `bindings`, the types
/// of the variables in scope within them, and each aggregate's braces
/// against the types within those ([`bind_scope`]).
fn check_scope(
    predicates: &[Predicate],
    decls: &DeclIds,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    for predicate in predicates {
        match predicate {
            Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => {
                check_atom(atom, decls, reg, bindings)?;
            }
            Predicate::Compare(cmp) => {
                check_arith_casts(cmp.left(), reg, bindings)?;
                check_arith_casts(cmp.right(), reg, bindings)?;
                check_comparison(cmp, reg, bindings)?;
            }
            Predicate::Aggregate(aggregate) => {
                let braces = bind_scope(aggregate.body(), bindings, decls, reg)?;
                if let Some(target) = aggregate.target() {
                    check_arith_casts(target, reg, &braces)?;
                }
                check_scope(aggregate.body(), decls, reg, &braces)?;
            }
        }
    }
    Ok(())
}

/// Each variable among `atom`'s arguments, with the declared type of the
/// column it fills.
fn variable_columns<'a>(
    atom: &'a Atom,
    decls: &'a DeclIds,
) -> Result<impl Iterator<Item = (&'a Variable, TypeId)>, ParseError> {
    let col_ids = decls
        .get(atom.name())
        .ok_or_else(|| grammar_bug(format!("subtype pass: atom `{}` not declared", atom.name())))?;
    if atom.arity() != col_ids.len() {
        return Err(grammar_bug(format!(
            "subtype pass: atom `{}` has {} arguments for {} declared columns",
            atom.name(),
            atom.arity(),
            col_ids.len()
        )));
    }
    let columns = atom.arguments().iter().zip(col_ids);
    Ok(columns.filter_map(|(arg, &col_id)| match arg {
        AtomArg::Var(var) => Some((var, col_id)),
        AtomArg::Const(_) | AtomArg::Placeholder => None,
    }))
}

/// Checks each bound variable of `atom` against the column it fills: the
/// variable's type and the column's must be one type, or one a refinement
/// of the other. A variable no atom bound is skipped.
fn check_atom(
    atom: &Atom,
    decls: &DeclIds,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    for (var, col_id) in variable_columns(atom, decls)? {
        if let Some(&bound) = bindings.get(var)
            && reg.meet(bound.0, col_id).is_none()
        {
            // The earlier use in the source is reported first: the
            // variable's binding may come from an atom after this one.
            let column = (col_id, atom.span());
            let (first, later) = if column.1.start() < bound.1.start() {
                (column, bound)
            } else {
                (bound, column)
            };
            return Err(ParseError::SubtypeMismatch {
                var: var.clone(),
                first_ty: reg.name_of(first.0).to_string(),
                first_span: first.1,
                later_ty: reg.name_of(later.0).to_string(),
                later_span: later.1,
            });
        }
    }
    Ok(())
}

/// Checks that each head argument's type widens into its declared column:
/// narrowing (parent to subtype) needs an explicit `as()`, and every `as()`
/// cast is validated.
fn check_head(
    rule: &FlowLogRule,
    decls: &DeclIds,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    let head = rule.head();
    let rel_name = head.name();
    let rel_display = head.raw_name().to_string();
    let col_ids = decls.get(rel_name).ok_or_else(|| {
        grammar_bug(format!(
            "subtype pass: head relation `{rel_name}` not declared"
        ))
    })?;
    for (col, (arg, &expected_id)) in head.head_arguments().iter().zip(col_ids.iter()).enumerate() {
        match arg {
            HeadArg::Var(v) => {
                if let Some(&(found_id, _)) = bindings.get(v)
                    && !reg.is_widening(found_id, expected_id)
                {
                    return Err(ParseError::HeadSubtypeMismatch {
                        span: head.span(),
                        rel: rel_display,
                        col,
                        expected: reg.name_of(expected_id).to_string(),
                        found: reg.name_of(found_id).to_string(),
                    });
                }
            }
            HeadArg::Arith(a) => {
                // Widening rule only applies when a single value flows
                // through. Multi-factor arithmetic drops subtype identity.
                // Tuple constructs descend field-wise (see `check_head_widen`).
                if let Some((found_id, expected_field)) =
                    check_head_widen(a, expected_id, reg, bindings)?
                {
                    return Err(ParseError::HeadSubtypeMismatch {
                        span: head.span(),
                        rel: rel_display,
                        col,
                        expected: reg.name_of(expected_field).to_string(),
                        found: reg.name_of(found_id).to_string(),
                    });
                }
                check_arith_casts(a, reg, bindings)?;
            }
        }
    }
    Ok(())
}

/// If `a` is a single-factor expression that carries a determinate
/// type identity (a bound variable, or an `as()` cast), returns its TypeId.
/// Multi-factor arithmetic and unbound vars return `None`: arithmetic drops
/// subtype identity, and the primitive pass already validated the underlying
/// types.
fn single_var_type(
    a: &Arithmetic,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<Option<TypeId>, ParseError> {
    if !a.rest().is_empty() {
        return Ok(None);
    }
    Ok(match a.init() {
        Factor::Var(v) => bindings.get(v).map(|&(id, _)| id),
        Factor::Cast(c) => Some(c.target()?.id()),
        // A projection carries the declared identity of the indexed field:
        // resolve the base tuple's type, then read its field's `TypeId`.
        Factor::TupleProj { tuple, index } => single_var_type(tuple, reg, bindings)?
            .and_then(|rec_id| reg.tuple_field_ids(rec_id))
            .and_then(|field_ids| field_ids.get(*index).copied()),
        // A tuple construct has no single identity (validated field-wise by
        // `check_head_widen`); constants/arithmetic/calls carry none either.
        Factor::Const(_)
        | Factor::FnCall(_)
        | Factor::Builtin(_)
        | Factor::Group(_)
        | Factor::Placeholder
        | Factor::Tuple(_)
        | Factor::Aggregate(_) => None,
    })
}

/// Recursively checks that the value produced by head-arg `a` widens into the
/// declared column/field type `expected_id`. A tuple construct flowing into a
/// tuple column descends field-wise, so nominal field identities (which the
/// erased primitive pass collapses to bare roots) are still validated.
/// Returns the `(found, expected)` pair on the first mismatch, `None` if
/// every value widens.
fn check_head_widen(
    a: &Arithmetic,
    expected_id: TypeId,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<Option<(TypeId, TypeId)>, ParseError> {
    if let Some(fields) = a.as_tuple()
        && let Some(field_ids) = reg.tuple_field_ids(expected_id)
    {
        for (fa, &fid) in fields.iter().zip(field_ids) {
            if let Some(mismatch) = check_head_widen(fa, fid, reg, bindings)? {
                return Ok(Some(mismatch));
            }
        }
        return Ok(None);
    }
    if let Some(found_id) = single_var_type(a, reg, bindings)?
        && !reg.is_widening(found_id, expected_id)
    {
        return Ok(Some((found_id, expected_id)));
    }
    Ok(None)
}

/// Checks that comparison operands with determinate type identity have a
/// meet. Skipped when either side is a constant, arithmetic expression, or
/// UDF/builtin call (no subtype identity flows through those).
fn check_comparison(
    cmp: &ComparisonExpr,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    let (Some(l), Some(r)) = (
        single_var_type(cmp.left(), reg, bindings)?,
        single_var_type(cmp.right(), reg, bindings)?,
    ) else {
        return Ok(());
    };
    if reg.meet(l, r).is_none() {
        return Err(ParseError::ComparisonSubtypeMismatch {
            span: cmp.span(),
            left_ty: reg.name_of(l).to_string(),
            right_ty: reg.name_of(r).to_string(),
        });
    }
    Ok(())
}

/// Validates every `as()` cast inside an arithmetic expression.
fn check_arith_casts(
    a: &Arithmetic,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    for f in a.factors() {
        check_factor_casts(f, reg, bindings)?;
    }
    Ok(())
}

/// Validates every `as()` cast inside a factor.
fn check_factor_casts(
    f: &Factor,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<(), ParseError> {
    match f {
        Factor::Var(_) | Factor::Const(_) | Factor::Placeholder => Ok(()),
        Factor::FnCall(fc) => fc
            .args()
            .iter()
            .try_for_each(|a| check_arith_casts(a, reg, bindings)),
        Factor::Builtin(bc) => bc
            .args()
            .iter()
            .try_for_each(|a| check_arith_casts(a, reg, bindings)),
        Factor::Cast(c) => {
            if let Some(inner) = inner_factor_primitive_root(c.inner(), reg, bindings)?
                && &inner != c.target()?.root()
            {
                return Err(ParseError::IllegalCast {
                    span: c.span(),
                    from: inner.to_string(),
                    to: c.target_type().to_string(),
                });
            }
            // Recurse for nested casts: `as(as(x, A), B)`.
            check_factor_casts(c.inner(), reg, bindings)
        }
        Factor::Group(a) => check_arith_casts(a, reg, bindings),
        Factor::Tuple(fields) => fields
            .iter()
            .try_for_each(|a| check_arith_casts(a, reg, bindings)),
        Factor::TupleProj { tuple, .. } => check_arith_casts(tuple, reg, bindings),
        Factor::Aggregate(agg) => Err(grammar_bug(format!(
            "aggregate `{agg}` was not hoisted out of its expression"
        ))),
    }
}

/// Best-effort primitive root of `f` for the same-root check. `None`
/// for cases we can't resolve locally (UDF return, constant); the
/// primitive pass has already validated those, so they are skipped.
fn inner_factor_primitive_root(
    f: &Factor,
    reg: &TypeRegistry,
    bindings: &Bindings,
) -> Result<Option<DataType>, ParseError> {
    Ok(match f {
        Factor::Var(v) => bindings.get(v).map(|&(id, _)| reg.root_primitive(id)),
        Factor::Const(_) | Factor::FnCall(_) | Factor::Builtin(_) => None,
        Factor::Cast(c) => Some(c.target()?.root().clone()),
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
// Cast lowering: strip every `Factor::Cast(c)` after the subtype
// check has approved it. Downstream stages never see a cast.
// =============================================================================

fn lower_rule(rule: &mut FlowLogRule) {
    lower_predicates(rule.rhs_mut());
    for arg in rule.head_mut().head_arguments_mut() {
        match arg {
            HeadArg::Var(_) => {}
            HeadArg::Arith(a) => lower_arith(a),
        }
    }
}

fn lower_predicates(predicates: &mut [Predicate]) {
    for pred in predicates {
        match pred {
            Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) => {}
            Predicate::Compare(cmp) => {
                lower_arith(cmp.left_mut());
                lower_arith(cmp.right_mut());
            }
            Predicate::Aggregate(aggregate) => {
                if let Some(target) = aggregate.target_mut() {
                    lower_arith(target);
                }
                lower_predicates(aggregate.body_mut());
            }
        }
    }
}

fn lower_arith(a: &mut Arithmetic) {
    for f in a.factors_mut() {
        lower_factor(f);
    }
}

fn lower_factor(f: &mut Factor) {
    match f {
        Factor::Var(_) | Factor::Const(_) => {}
        Factor::FnCall(fc) => {
            for a in fc.args_mut() {
                lower_arith(a);
            }
        }
        Factor::Builtin(bc) => {
            for a in bc.args_mut() {
                lower_arith(a);
            }
        }
        Factor::Group(a) => lower_arith(a),
        Factor::Tuple(fields) => {
            for a in fields {
                lower_arith(a);
            }
        }
        Factor::TupleProj { tuple, .. } => lower_arith(tuple),
        // Rule construction hoisted every aggregate into a binding and
        // named every placeholder.
        Factor::Placeholder | Factor::Aggregate(_) => {}
        // Drop the cast (`as(as(x, A), B)` collapses to `x`) and re-lower the
        // inner factor, so nested casts unwrap through the recursion.
        Factor::Cast(c) => {
            let inner = mem::replace(
                c.inner_mut(),
                Factor::Const(Constant::new(DataType::IntLit, "0")),
            );
            *f = inner;
            lower_factor(f);
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::Factor;
    use crate::HeadArg;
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

    /// A program over `U = A | B` and `V = A | C`, which share `A` and
    /// refine neither the other, with a relation of each type, then `rule`.
    fn overlapping_unions_with(rule: &str) -> String {
        format!(
            "\
            .type A <: number\n\
            .type B <: number\n\
            .type C <: number\n\
            .type U = A | B\n\
            .type V = A | C\n\
            .decl LeftU(x: U)\n\
            .decl RightV(x: V)\n\
            .decl ExactA(x: A)\n\
            .decl Out(x: A)\n\
            .input LeftU(IO=\"file\", filename=\"LeftU.csv\", delimiter=\",\")\n\
            .input RightV(IO=\"file\", filename=\"RightV.csv\", delimiter=\",\")\n\
            .input ExactA(IO=\"file\", filename=\"ExactA.csv\", delimiter=\",\")\n\
            .output Out\n\
            {rule}\n"
        )
    }

    /// A variable bound at `U`, `V` and `A` is an `A`, wherever the atom
    /// binding it at `A` stands among the others.
    // Cases: rule.
    #[rstest]
    #[case::refined_last("Out(x) :- LeftU(x), RightV(x), ExactA(x).")]
    #[case::refined_between("Out(x) :- LeftU(x), ExactA(x), RightV(x).")]
    #[case::refined_first("Out(x) :- ExactA(x), RightV(x), LeftU(x).")]
    fn a_variables_type_does_not_depend_on_atom_order(#[case] rule: &str) {
        checked(&overlapping_unions_with(rule)).expect("`x` is an `A` in any order");
    }

    /// An extreme's type settles overlapping unions inside another
    /// aggregate's braces as an atom's does.
    // Cases: rule.
    #[rstest]
    #[case("Out(as(t, A)) :- t = min y : ExactA(y), c = count : { LeftU(t), RightV(t) }, c > 0.")]
    #[case("Out(as(t, A)) :- c = count : { LeftU(t), RightV(t) }, t = max y : ExactA(y), c > 0.")]
    fn an_extreme_types_the_braces_reading_it(#[case] rule: &str) {
        checked(&overlapping_unions_with(rule)).expect("`t` is an `A`");
    }

    /// Bound only at `U` and `V`, a variable has no type: neither refines
    /// the other, and the rule names no type that refines both. The two
    /// are reported in the order their atoms stand.
    // Cases: rule, the type reported first, the type reported later.
    #[rstest]
    #[case("Out(as(x, A)) :- LeftU(x), RightV(x).", "u", "v")]
    #[case("Out(as(x, A)) :- RightV(x), LeftU(x).", "v", "u")]
    fn a_variable_bound_at_overlapping_unions_alone_is_rejected(
        #[case] rule: &str,
        #[case] first: &str,
        #[case] later: &str,
    ) {
        assert_err!(
            checked(&overlapping_unions_with(rule)),
            ParseError::SubtypeMismatch { first_ty, later_ty, .. }
                if first_ty == first && later_ty == later
        );
    }

    /// The two types are reported in source order even when the variable
    /// ends bound by an atom after the one that fails against it: `x` ends
    /// at `B`, bound last, and it is `RightV` that cannot hold a `B`.
    #[test]
    fn a_mismatch_is_reported_in_source_order() {
        let src = overlapping_unions_with(
            ".decl ExactB(x: B)\n\
             .input ExactB(IO=\"file\", filename=\"ExactB.csv\", delimiter=\",\")\n\
             Out(as(x, A)) :- LeftU(x), RightV(x), ExactB(x).",
        );
        assert_err!(
            checked(&src),
            ParseError::SubtypeMismatch { first_ty, later_ty, .. }
                if first_ty == "v" && later_ty == "b"
        );
    }

    /// A cast gives an assigned variable its type, which then settles the
    /// negated atoms reading it as a positive atom at `A` would.
    // Cases: rule.
    #[rstest]
    #[case("Out(as(x, A)) :- LeftU(x), t = as(x, A), !LeftU(t), !RightV(t).")]
    #[case("Out(as(x, A)) :- LeftU(x), t = as(x, A), !RightV(t), !LeftU(t).")]
    fn a_cast_assignment_types_the_negated_atoms_reading_it(#[case] rule: &str) {
        checked(&overlapping_unions_with(rule)).expect("`t` is an `A`");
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
    #[test]
    fn head_narrowing_without_cast_rejected_even_parenthesized() {
        for head in ["OnlyUsers(x)", "OnlyUsers((x))"] {
            let src = format!(
                ".type UserId <: number\n\
                 .decl Plain(x: number)\n\
                 .decl OnlyUsers(u: UserId)\n\
                 .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
                 .output OnlyUsers\n\
                 {head} :- Plain(x).\n"
            );
            assert!(
                checked(&src).is_err(),
                "implicit narrowing must be rejected for {head}"
            );
        }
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

    /// After typechecking, every `Factor::Cast` has been lowered to its inner
    /// factor. Downstream stages never see a cast wrapper.
    #[test]
    fn cast_is_lowered_after_typecheck() {
        let src = "\
            .type UserId <: number\n\
            .decl Plain(x: number)\n\
            .decl OnlyUsers(u: UserId)\n\
            .input Plain(IO=\"file\", filename=\"Plain.csv\", delimiter=\",\")\n\
            .output OnlyUsers\n\
            OnlyUsers(as(x, UserId)) :- Plain(x).\n";
        let program = checked(src).expect("typecheck must succeed");
        let rule = &program.rules()[0];
        for arg in rule.head().head_arguments() {
            if let HeadArg::Arith(a) = arg {
                assert!(
                    !matches!(a.init(), Factor::Cast(_)),
                    "cast should have been lowered after typecheck"
                );
            }
        }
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

    /// `rule` over a plain relation and relations of two sibling subtypes,
    /// each read into an aggregate.
    fn sibling_columns_with(rule: &str) -> String {
        format!(
            ".type A <: number\n\
             .type B <: number\n\
             .decl N(y: number)\n\
             .decl RA(t: A)\n\
             .decl RB(t: B)\n\
             .decl Out(v: number)\n\
             .decl Narrow(t: A, c: number)\n\
             .input N(IO=\"file\", filename=\"N.csv\", delimiter=\",\")\n\
             .input RA(IO=\"file\", filename=\"RA.csv\", delimiter=\",\")\n\
             .input RB(IO=\"file\", filename=\"RB.csv\", delimiter=\",\")\n\
             .output Out\n\
             {rule}\n"
        )
    }

    /// An extreme's type does not hide the columns its variable joins:
    /// they still have to agree with one another, and with the extreme.
    // Cases: rule.
    #[rstest]
    #[case::sibling_columns("Out(v) :- t = min y : N(y), v = count : { RA(t), RB(t) }.")]
    #[case::extreme_of_a_sibling("Out(v) :- t = min y : RA(y), v = count : { RB(t) }.")]
    fn an_extreme_does_not_hide_a_sibling_join(#[case] rule: &str) {
        assert_err!(
            checked(&sibling_columns_with(rule)),
            ParseError::SubtypeMismatch { .. }
        );
    }

    /// A column inside braces narrows a variable for the braces alone: a
    /// `count` answers `0` where nothing matches, so the variable reaches
    /// the head whether or not it is an `A`. So it is wherever the
    /// aggregate stands, and whatever binds the variable outside.
    // Cases: body.
    #[rstest]
    #[case::an_extreme("t = min y : N(y), c = count : { RA(t) }")]
    #[case::an_extreme_bound_later("c = count : { RA(t) }, t = min y : N(y)")]
    #[case::an_atom("N(t), c = count : { RA(t) }")]
    #[case::inside_an_extreme("N(t), c = min y : { RA(t), N(y) }")]
    fn a_column_inside_braces_narrows_nothing_outside(#[case] body: &str) {
        checked(&sibling_columns_with(&format!("Out(c) :- {body}."))).unwrap();
        assert_err!(
            checked(&sibling_columns_with(&format!("Narrow(t, c) :- {body}."))),
            ParseError::HeadSubtypeMismatch { found, .. } if found == "int32"
        );
    }

    /// A variable local to one aggregate's braces is no variable of
    /// another's, though they share a name.
    #[test]
    fn braces_do_not_share_their_local_variables() {
        checked(&sibling_columns_with(
            "Out(a + b) :- a = count : { RA(y) }, b = count : { RB(y) }.",
        ))
        .unwrap();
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

    /// A variable an assignment defines for a negated atom is typed by its
    /// value and by the column it fills there, so a value cast to the
    /// column's subtype fills it and one cast to a sibling does not.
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
            ParseError::SubtypeMismatch { first_ty, later_ty, .. }
                if first_ty == "productid" && later_ty == "userid"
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
