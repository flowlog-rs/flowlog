//! Substitute away assignment literals. When a body `t = expr` is the only
//! thing that defines `t`, every use of `t` is replaced by `expr` and the
//! literal is dropped; later stages read a variable's value from body atoms
//! and aggregates, never from `=`. A `t = expr` whose `t` is already defined
//! by an atom is an ordinary equality test, kept.
//!
//! An atom's argument is a variable or a constant, so an atom that reads `t`
//! keeps it when `expr` is computed, and `t = expr` stays beside the atom:
//!
//! - in an aggregate's braces, a positive atom binds `t`, so the braces gain
//!   `t = expr` as an ordinary test;
//! - in the rule body, a negated atom binds nothing, so the body keeps
//!   `t = expr`, the one `=` past this pass that defines a variable. The
//!   planner computes `t` as a column for the antijoin to read.
//!
//! ```text
//! R(t) :- A(x), t = x + 1.                =>  R(x + 1) :- A(x).
//! R(t) :- A(x), t = x + 1, t < 10.        =>  R(x + 1) :- A(x), x + 1 < 10.
//! R(a, b) :- A(x), a = x + 1, b = a + 2.  =>  R(x + 1, (x + 1) + 2) :- A(x).
//! R(t) :- A(t), B(x), t = x + 1.          =>  unchanged: t is bound by A(t)
//! R(x) :- A(x), t = x + 1, !B(t).         =>  R(x) :- A(x), !B(t), t = x + 1.
//! R(c) :- A(x), t = x + 1, c = count : B(t, y).
//!     =>  R(c) :- A(x), c = count : { B(t, y), t = x + 1 }.
//! P(x) :- x = 1 + 2.                      =>  body empties; fold makes P(3)
//! ```
//!
//! A tuple or a variant with fields equated with a bound variable is a
//! pattern, taken apart the same way: each variable it binds becomes the
//! field it faces, read out of the bound value, and a variant also leaves
//! the test that the value is that variant.
//!
//! ```text
//! R(a) :- A(p), p = (a, _).     =>  R((p).0) :- A(p).
//! R(n) :- A(v), v = $Cst(n).    =>  R((v).$Cst.0) :- A(v), (v) is $Cst = True.
//! ```
//!
//! [`substitute_assignments`] drives [`substitute_rule`] per rule; a rule left
//! with an empty body becomes a fact in the fold stage.

use std::collections::HashSet;
use std::sync::Arc;

use flowlog_common::Span;

use crate::Arithmetic;
use crate::Atom;
use crate::AtomArg;
use crate::ComparisonExpr;
use crate::ComparisonOperator;
use crate::Constant;
use crate::DataType;
use crate::Factor;
use crate::FlowLogRule;
use crate::HeadArg;
use crate::Predicate;
use crate::Variable;
use crate::VariantExpr;
use crate::VariantPart;
use crate::VariantRead;
use crate::error::ParseError;
use crate::error::grammar_bug;

/// Rewrites every rule in `rules`, removing equality assignments by
/// substitution. A rule that reduces to an empty body (all its literals were
/// assignments) is left in place for the fold stage to convert to a fact.
pub(crate) fn substitute_assignments(rules: &mut [FlowLogRule]) -> Result<(), ParseError> {
    for rule in rules.iter_mut() {
        substitute_rule(rule)?;
    }
    Ok(())
}

/// Eliminates a single rule's equality assignments by substitution, in place.
/// A rule left with an empty body was all assignments and is a ground fact;
/// the fold stage materializes it.
fn substitute_rule(rule: &mut FlowLogRule) -> Result<(), ParseError> {
    let bound: HashSet<Variable> = rule.bound_vars().into_iter().cloned().collect();
    let mut rhs = rule.rhs().to_vec();
    let resolved = substitute_body(&mut rhs, bound)?;
    for (var, value) in &resolved {
        subst_head(rule, var, value);
    }
    rule.set_rhs(rhs);
    Ok(())
}

/// Eliminates the assignments of one body, given the variables `bound`
/// before it: the rule's binders for the rule body, the enclosing bodies'
/// plus its own for an aggregate's. Returns the substitutions made, in
/// order, for the caller to apply to what reads the body's variables: the
/// head, or the aggregate's target. An assignment of a computed value to a
/// variable that a negated atom of the body reads is substituted everywhere
/// but in those atoms, and kept, resolved, at the end of the body; an atom
/// in braces that reads it keeps it too ([`subst_predicate`]). Each
/// aggregate of the body then gets the same treatment, so an assignment
/// inside braces is substituted within them.
fn substitute_body(
    body: &mut Vec<Predicate>,
    mut bound: HashSet<Variable>,
) -> Result<Vec<(Variable, Arithmetic)>, ParseError> {
    // Discover assignment comparisons to a fixpoint. `assignment_idx` records
    // which `body` slots are consumed (assignments and destructures, dropped
    // later); `order` preserves discovery order so chains resolve correctly,
    // each binding with the span of the literal it came from.
    // `destructure_filters` holds synthesized `proj(x,i) = field` predicates
    // for tuple destructure fields that were already bound.
    let mut assignment_idx: HashSet<usize> = HashSet::new();
    let mut order: Vec<(Variable, Arithmetic, Span)> = Vec::new();
    let mut destructure_filters: Vec<Predicate> = Vec::new();
    loop {
        let mut progressed = false;
        for (i, pred) in body.iter().enumerate() {
            if assignment_idx.contains(&i) {
                continue;
            }
            let Predicate::Compare(expr) = pred else {
                continue;
            };
            if *expr.operator() != ComparisonOperator::Equal {
                continue;
            }
            if let Some((var, value)) = expr.as_assignment(|v| bound.contains(v)) {
                let (var, value) = (var.clone(), value.clone());
                bound.insert(var.clone());
                assignment_idx.insert(i);
                order.push((var, value, expr.span()));
                progressed = true;
            } else if let Some((var, pattern)) = as_pattern(expr.left(), expr.right(), &bound) {
                expand_pattern(
                    Arithmetic::var(var),
                    &pattern,
                    expr.span(),
                    &mut bound,
                    &mut order,
                    &mut destructure_filters,
                )?;
                assignment_idx.insert(i);
                progressed = true;
            } else if let Some((rec_var, lit)) = as_destructure(expr.left(), expr.right(), &bound) {
                expand_destructure(
                    &rec_var,
                    &lit,
                    expr.span(),
                    &mut bound,
                    &mut order,
                    &mut destructure_filters,
                )?;
                assignment_idx.insert(i);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }

    // Back-substitute so each binding is expressed only over variables that
    // positive atoms or aggregates bind, and constants.
    let mut resolved: Vec<(Variable, Arithmetic, Span)> = Vec::with_capacity(order.len());
    for (var, mut value, span) in order {
        for (prior, prior_value, _) in &resolved {
            subst_arith(&mut value, prior, prior_value);
        }
        resolved.push((var, value, span));
    }

    // The variables a negated atom reads a computed value of: they stay in
    // the atom, and their assignments stay in the body.
    let kept: HashSet<Variable> = {
        let negated: HashSet<&Variable> = body
            .iter()
            .filter_map(|pred| match pred {
                Predicate::NegativeAtom(atom) => Some(atom),
                Predicate::PositiveAtom(_) | Predicate::Compare(_) | Predicate::Aggregate(_) => {
                    None
                }
            })
            .flat_map(Atom::vars)
            .collect();
        resolved
            .iter()
            .filter(|(var, value, _)| negated.contains(var) && atom_arg_from_value(value).is_none())
            .map(|(var, ..)| var.clone())
            .collect()
    };

    if !resolved.is_empty() || !assignment_idx.is_empty() {
        let mut new_body: Vec<Predicate> = Vec::with_capacity(body.len());
        for (i, mut pred) in std::mem::take(body).into_iter().enumerate() {
            if assignment_idx.contains(&i) {
                continue;
            }
            for (var, value, span) in &resolved {
                let keeps_var = match pred {
                    Predicate::NegativeAtom(_) => kept.contains(var),
                    Predicate::PositiveAtom(_)
                    | Predicate::Compare(_)
                    | Predicate::Aggregate(_) => false,
                };
                if !keeps_var {
                    subst_predicate(&mut pred, var, value, *span)?;
                }
            }
            new_body.push(pred);
        }
        // Append destructure filters (i.e., `proj(x, i) = field` for
        // already-bound fields), substituting any resolved variables first.
        for mut filt in destructure_filters {
            for (var, value, span) in &resolved {
                subst_predicate(&mut filt, var, value, *span)?;
            }
            new_body.push(filt);
        }
        // Each kept variable keeps its assignment, its value resolved over
        // the binders like every other use.
        for (var, value, span) in resolved.iter().filter(|(var, ..)| kept.contains(var)) {
            new_body.push(Predicate::Compare(ComparisonExpr::new(
                Arithmetic::var(var.clone()),
                ComparisonOperator::Equal,
                value.clone(),
                *span,
            )));
        }
        *body = new_body;
    }

    for pred in body.iter_mut() {
        let Predicate::Aggregate(aggregate) = pred else {
            continue;
        };
        let mut inner_bound = bound.clone();
        inner_bound.extend(aggregate.bound_vars().into_iter().cloned());
        let mut inner = std::mem::take(aggregate.body_mut());
        let inner_resolved = substitute_body(&mut inner, inner_bound)?;
        *aggregate.body_mut() = inner;
        if let Some(target) = aggregate.target_mut() {
            for (var, value) in &inner_resolved {
                subst_arith(target, var, value);
            }
        }
    }
    Ok(resolved
        .into_iter()
        .map(|(var, value, _)| (var, value))
        .collect())
}

/// Recognizes a tuple **destructure**: `x = (a, b, c)` (or `(a, b, c) = x`)
/// where `x` is a single **bound** variable and the other side is a bare
/// tuple literal. Returns the bound tuple variable and the literal's fields.
fn as_destructure(
    lhs: &Arithmetic,
    rhs: &Arithmetic,
    bound: &HashSet<Variable>,
) -> Option<(Variable, Vec<Arithmetic>)> {
    let try_side = |var_side: &Arithmetic, lit_side: &Arithmetic| {
        if !var_side.is_var() {
            return None;
        }
        let var = var_side.vars().into_iter().next()?.clone();
        if !bound.contains(&var) {
            return None;
        }
        Some((var, lit_side.as_tuple()?.to_vec()))
    };
    try_side(lhs, rhs).or_else(|| try_side(rhs, lhs))
}

/// Recognizes a variant **pattern**: `v = $Cst(x)` (or `$Cst(x) = v`)
/// where `v` is a single **bound** variable and the other side is a bare
/// variant with fields, one of which holds a variable nothing binds yet.
/// With every variable bound the comparison is an equality of two values,
/// left as it stands. Returns the variable and the pattern.
fn as_pattern(
    lhs: &Arithmetic,
    rhs: &Arithmetic,
    bound: &HashSet<Variable>,
) -> Option<(Variable, VariantExpr)> {
    let try_side = |var_side: &Arithmetic, pattern_side: &Arithmetic| {
        if !var_side.is_var() {
            return None;
        }
        let var = var_side.vars().into_iter().next()?.clone();
        if !bound.contains(&var) {
            return None;
        }
        let pattern = pattern_side.as_variant()?;
        has_unbound_var(pattern, bound).then(|| (var, pattern.clone()))
    };
    try_side(lhs, rhs).or_else(|| try_side(rhs, lhs))
}

/// Returns `true` if `pattern` holds a variable that `bound` lacks: one
/// the pattern is to bind, which makes it a pattern and not a value.
fn has_unbound_var(pattern: &VariantExpr, bound: &HashSet<Variable>) -> bool {
    pattern.vars().into_iter().any(|var| !bound.contains(var))
}

/// Expands the match of `value` against `pattern`: a filter keeps the
/// rows where `value` is the pattern's variant, and each field of that
/// variant is read out of it. A fresh variable is assigned its field; a
/// `_` reads nothing; a variant that binds a variable of its own is
/// matched against the field in turn; an already-bound variable, a
/// constant, or an expression becomes a filter `field = value's field`.
fn expand_pattern(
    value: Arithmetic,
    pattern: &VariantExpr,
    span: Span,
    bound: &mut HashSet<Variable>,
    order: &mut Vec<(Variable, Arithmetic, Span)>,
    filters: &mut Vec<Predicate>,
) -> Result<(), ParseError> {
    let adt = pattern.adt()?;
    let declared = pattern.field_types()?.len();
    if pattern.fields().len() != declared {
        return Err(ParseError::VariantArity {
            span: pattern.span(),
            variant: pattern.variant().to_string(),
            expected: declared,
            found: pattern.fields().len(),
        });
    }
    let read = |part| {
        let read = VariantRead::new(
            value.clone(),
            Arc::clone(adt),
            pattern.variant().to_string(),
            part,
            pattern.span(),
        );
        Arithmetic::new(Factor::VariantRead(read), vec![])
    };
    let equal = |lhs, rhs| {
        Predicate::Compare(ComparisonExpr::new(
            lhs,
            ComparisonOperator::Equal,
            rhs,
            span,
        ))
    };
    let is_variant = Factor::Const(Constant::new(DataType::Bool, "True"));
    filters.push(equal(
        read(VariantPart::Is),
        Arithmetic::new(is_variant, vec![]),
    ));
    for (index, field) in pattern.fields().iter().enumerate() {
        let field_value = read(VariantPart::Field(index));
        if let Some(inner) = field.as_variant()
            && has_unbound_var(inner, bound)
        {
            expand_pattern(field_value, inner, span, bound, order, filters)?;
            continue;
        }
        let fresh: Option<&Variable> = field
            .is_var()
            .then(|| field.vars()[0])
            .filter(|var| !bound.contains(*var));
        match fresh {
            Some(Variable::Anonymous(_)) => {}
            Some(var) => {
                bound.insert(var.clone());
                order.push((var.clone(), field_value, span));
            }
            None => filters.push(equal(field_value, field.clone())),
        }
    }
    Ok(())
}

/// Expands a destructure of bound tuple `rec_var` against `fields`. Each
/// field: a fresh variable becomes an assignment `field := proj(rec_var, i)`;
/// an already-bound variable, a constant, or an expression becomes a filter
/// `proj(rec_var, i) = field`.
fn expand_destructure(
    rec_var: &Variable,
    fields: &[Arithmetic],
    span: Span,
    bound: &mut HashSet<Variable>,
    order: &mut Vec<(Variable, Arithmetic, Span)>,
    filters: &mut Vec<Predicate>,
) -> Result<(), ParseError> {
    for (idx, field) in fields.iter().enumerate() {
        let proj = Arithmetic::new(
            Factor::TupleProj {
                tuple: Box::new(Arithmetic::var(rec_var.clone())),
                index: idx,
            },
            vec![],
        );
        let fresh: Option<&Variable> = field
            .is_var()
            .then(|| field.vars()[0])
            .filter(|var| !bound.contains(*var));
        let (lhs, rhs) = match fresh {
            // An anonymous variable (a `_`) is read by nothing, so its
            // assignment would be dropped and the type-checker, which runs
            // after this pass, would never see the field. The filter
            // `proj = proj` is trivially true at runtime but keeps the field
            // in view, so a `_` past the tuple's width is rejected rather
            // than silently dropped.
            // TODO: remove once type checking runs before this pass, which
            // then sees the pattern as written.
            Some(Variable::Anonymous(_)) => (proj.clone(), proj),
            Some(var) => {
                bound.insert(var.clone());
                order.push((var.clone(), proj, span));
                continue;
            }
            None => (proj, field.clone()),
        };
        filters.push(Predicate::Compare(ComparisonExpr::new(
            lhs,
            ComparisonOperator::Equal,
            rhs,
            span,
        )));
    }
    Ok(())
}

/// `Factor` form of a resolved value: a lone factor is inlined directly; a
/// multi-term expression is wrapped in a group so left-to-right folding keeps
/// its meaning when spliced into a larger expression.
fn value_factor(value: &Arithmetic) -> Factor {
    if value.rest().is_empty() {
        value.init().clone()
    } else {
        Factor::Group(Box::new(value.clone()))
    }
}

fn subst_head(rule: &mut FlowLogRule, var: &Variable, value: &Arithmetic) {
    for arg in rule.head_mut().head_arguments_mut() {
        match arg {
            HeadArg::Var(v) if v == var => {
                *arg = if value.is_var() {
                    HeadArg::Var(value.vars()[0].clone())
                } else {
                    HeadArg::Arith(value.clone())
                };
            }
            HeadArg::Var(_) => {}
            HeadArg::Arith(a) => subst_arith(a, var, value),
        }
    }
}

/// Replaces `var` by `value` in `pred`. `span` is the assignment's, for an
/// equality the substitution adds.
fn subst_predicate(
    pred: &mut Predicate,
    var: &Variable,
    value: &Arithmetic,
    span: Span,
) -> Result<(), ParseError> {
    match pred {
        // The assignment variable is never grounded by a positive atom, so it
        // cannot appear in one.
        Predicate::PositiveAtom(_) => {}
        // The body's negated atoms keep a variable assigned a computed
        // value (see `substitute_body`), and braces hold no negated atom, so
        // only a variable or a constant reaches one here.
        Predicate::NegativeAtom(atom) => {
            if !subst_atom(atom, var, value) {
                return Err(grammar_bug(format!(
                    "computed value of `{var}` reached negated atom `!{atom}`"
                )));
            }
        }
        Predicate::Compare(expr) => {
            subst_arith(expr.left_mut(), var, value);
            subst_arith(expr.right_mut(), var, value);
        }
        // The aggregate's variable is bound, so never assigned. The assigned
        // variable is shared with the aggregate when it occurs inside. A
        // positive atom there binds what it reads, so one that cannot take a
        // computed value keeps the variable, and the braces gain
        // `var = value`, a test of what the atom binds.
        Predicate::Aggregate(aggregate) => {
            if let Some(target) = aggregate.target_mut() {
                subst_arith(target, var, value);
            }
            let braces = aggregate.body_mut();
            let mut keeps_var = false;
            for inner in braces.iter_mut() {
                match inner {
                    Predicate::PositiveAtom(atom) => keeps_var |= !subst_atom(atom, var, value),
                    Predicate::NegativeAtom(_)
                    | Predicate::Compare(_)
                    | Predicate::Aggregate(_) => subst_predicate(inner, var, value, span)?,
                }
            }
            if keeps_var {
                braces.push(Predicate::Compare(ComparisonExpr::new(
                    Arithmetic::var(var.clone()),
                    ComparisonOperator::Equal,
                    value.clone(),
                    span,
                )));
            }
        }
    }
    Ok(())
}

/// Replaces `var` in `atom`'s arguments by `value`. Returns `false`, leaving
/// `atom` as is, when `atom` reads `var` and `value` is computed, which no
/// atom argument can hold.
fn subst_atom(atom: &mut Atom, var: &Variable, value: &Arithmetic) -> bool {
    if !atom.vars().any(|v| v == var) {
        return true;
    }
    let Some(replacement) = atom_arg_from_value(value) else {
        return false;
    };
    for arg in atom.arguments_mut() {
        if let AtomArg::Var(v) = arg
            && v == var
        {
            *arg = replacement.clone();
        }
    }
    true
}

/// An atom argument can only receive a bare variable or constant: not a
/// computed expression. Returns `None` for anything else.
fn atom_arg_from_value(value: &Arithmetic) -> Option<AtomArg> {
    if !value.rest().is_empty() {
        return None;
    }
    match value.init() {
        Factor::Var(v) => Some(AtomArg::Var(v.clone())),
        Factor::Const(c) => Some(AtomArg::Const(c.clone())),
        Factor::FnCall(_)
        | Factor::Builtin(_)
        | Factor::Cast(_)
        | Factor::Variant(_)
        | Factor::Group(_)
        | Factor::Tuple(_)
        | Factor::Placeholder
        | Factor::TupleProj { .. }
        | Factor::VariantRead(_)
        | Factor::Aggregate(_) => None,
    }
}

fn subst_arith(arith: &mut Arithmetic, var: &Variable, value: &Arithmetic) {
    for factor in arith.factors_mut() {
        subst_factor(factor, var, value);
    }
}

/// Returns field `index` of the tuple `expr` writes out; `None` when it is
/// anything else or the tuple is narrower. A cast over the tuple becomes a
/// cast of the field to the type its target declares for that field, so the
/// field keeps the type and the check the cast gave it. A cast to anything
/// but a tuple type as wide as the tuple yields `None`: the projection
/// stays, and the type check refuses the cast.
fn written_field(expr: &Arithmetic, index: usize) -> Option<Factor> {
    if !expr.rest().is_empty() {
        return None;
    }
    let (field, _) = written_factor_field(expr.init(), index)?;
    Some(field)
}

/// [`written_field`] for a factor, with the width of the tuple it writes.
fn written_factor_field(factor: &Factor, index: usize) -> Option<(Factor, usize)> {
    match factor {
        Factor::Tuple(fields) => Some((value_factor(fields.get(index)?), fields.len())),
        Factor::Cast(cast) => {
            let (field, width) = written_factor_field(cast.inner(), index)?;
            let cast = cast.of_field(index, width, field)?;
            Some((Factor::Cast(Box::new(cast)), width))
        }
        Factor::Var(_)
        | Factor::Const(_)
        | Factor::FnCall(_)
        | Factor::Builtin(_)
        | Factor::Variant(_)
        | Factor::Group(_)
        | Factor::TupleProj { .. }
        | Factor::VariantRead(_)
        | Factor::Placeholder
        | Factor::Aggregate(_) => None,
    }
}

fn subst_factor(factor: &mut Factor, var: &Variable, value: &Arithmetic) {
    match factor {
        Factor::Var(v) if v == var => *factor = value_factor(value),
        Factor::Var(_) | Factor::Const(_) => {}
        Factor::FnCall(fc) => {
            for arg in fc.args_mut() {
                subst_arith(arg, var, value);
            }
        }
        Factor::Builtin(bc) => {
            for arg in bc.args_mut() {
                subst_arith(arg, var, value);
            }
        }
        Factor::Cast(c) => subst_factor(c.inner_mut(), var, value),
        Factor::Variant(variant) => {
            for field in variant.fields_mut() {
                subst_arith(field, var, value);
            }
        }
        Factor::Group(a) => subst_arith(a, var, value),
        Factor::Tuple(fields) => {
            for a in fields {
                subst_arith(a, var, value);
            }
        }
        Factor::VariantRead(read) => subst_arith(read.value_mut(), var, value),
        Factor::TupleProj { tuple, index } => {
            subst_arith(tuple, var, value);
            // A field of a tuple the rule itself wrote is that field as
            // written, so every literal sits where its context can give it
            // a type, and a projection the type check accepts is only of a
            // variable an atom binds. A field past the tuple's width, or
            // under a cast of another shape, stays for the type check to
            // refuse.
            if let Some(field) = written_field(tuple, *index) {
                *factor = field;
            }
        }
        // Rule construction hoisted every aggregate into a binding and
        // named every placeholder.
        Factor::Placeholder | Factor::Aggregate(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::test_harness::assembled;
    use crate::test_harness::parse_rule;

    /// A negated atom's argument is a variable or a constant, so a negated
    /// atom keeps a variable assigned a computed value, and the body keeps
    /// the assignment, resolved, after its other predicates. Every other use
    /// of the variable takes the value, and a variable or constant value
    /// reaches the negated atom too.
    // Cases: rule, substituted.
    #[rstest]
    #[case::computed("R(x) :- A(x), !B(t), t = x + 1.", "r(x) :- A(x), !B(t), t = x + 1.")]
    #[case::read_by_the_head_and_a_test(
        "R(t) :- A(x), t = x + 1, t < 9, !B(t).",
        "r(x + 1) :- A(x), (x + 1) < 9, !B(t), t = x + 1."
    )]
    #[case::chained(
        "R(x) :- A(x), u = t * 2, t = x + 1, !B(u).",
        "r(x) :- A(x), !B(u), u = (x + 1) * 2."
    )]
    #[case::destructured(
        "R(x) :- A(p), p = (x, y), !B(y).",
        "r((p).0) :- A(p), !B(y), y = (p).1."
    )]
    #[case::variable("R(x) :- A(x), t = x, !B(t).", "r(x) :- A(x), !B(x).")]
    #[case::constant("R(x) :- A(x), t = 1, !B(t).", "r(x) :- A(x), !B(1).")]
    fn a_negated_atom_keeps_a_variable_assigned_a_computed_value(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        let mut rule = parse_rule(rule);
        substitute_rule(&mut rule).expect("substitutes");
        assert_eq!(rule.to_string(), expected);
    }

    /// The last rule of the program over `Val` and `Wrap` that ends in
    /// `rule`, assembled.
    fn pattern_rule(rule: &str) -> Result<String, ParseError> {
        let source = format!(
            ".type Val = Top {{}} | Cst {{ v: int32 }} | Pair {{ a: int32, s: string }}\n\
             .type Wrap = W {{ inner: Val }}\n\
             .decl N(x: int32)\n\
             .decl A(x: int32, v: Val)\n\
             .decl B(w: Wrap)\n\
             .decl R(x: int32)\n\
             .input N(IO=\"file\", filename=\"N.csv\", delimiter=\",\")\n\
             .output R\n\
             A(x, $Cst(x)) :- N(x).\n\
             B($W(v)) :- A(_, v).\n\
             {rule}\n"
        );
        let program = assembled(&source)?;
        let rule = program.rules().last().expect("a rule");
        Ok(rule.to_string())
    }

    /// A pattern tests that its value is the variant, and each field
    /// reads out of the value: a fresh variable takes the field, a `_`
    /// reads nothing, a pattern in a field is matched against it, and
    /// anything else is equated with it. With every variable bound it is
    /// a value like any other, compared whole or looked up.
    // Cases: rule, substituted.
    #[rstest]
    #[case::a_fresh_variable(
        "R(n) :- A(_, $Cst(n)).",
        "r((@pat_0).$Cst.0) :- A(_, @pat_0), (@pat_0) is $Cst = True."
    )]
    #[case::through_an_equality(
        "R(n) :- A(_, v), $Cst(n) = v.",
        "r((v).$Cst.0) :- A(_, v), (v) is $Cst = True."
    )]
    #[case::a_bound_variable_and_a_placeholder(
        "R(x) :- A(x, v), v = $Pair(x, _).",
        "r(x) :- A(x, v), (v) is $Pair = True, (v).$Pair.0 = x."
    )]
    #[case::a_pattern_in_a_field(
        "R(n) :- B($W($Cst(n))).",
        "r(((@pat_0).$W.0).$Cst.0) :- B(@pat_0), (@pat_0) is $W = True, \
         ((@pat_0).$W.0) is $Cst = True."
    )]
    #[case::every_variable_bound("R(x) :- A(x, v), v = $Cst(x).", "r(x) :- A(x, v), v = $Cst(x).")]
    #[case::under_a_negation(
        "R(x) :- N(x), !A(x, $Cst(x)).",
        "r(x) :- N(x), !A(x, @pat_0), @pat_0 = $Cst(x)."
    )]
    fn a_pattern_tests_the_variant_and_reads_its_fields(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(pattern_rule(rule).unwrap(), expected);
    }

    #[test]
    fn a_pattern_of_another_number_of_fields_is_rejected() {
        assert!(matches!(
            pattern_rule("R(n) :- A(_, $Cst(n, m))."),
            Err(ParseError::VariantArity { variant, expected: 1, found: 2, .. }) if variant == "Cst"
        ));
    }

    /// Taking apart a tuple the rule itself wrote leaves each field as
    /// written, with no projection; a tuple an atom binds keeps its
    /// projections, and so does a field past the written tuple's width,
    /// which the type check reports.
    // Cases: rule, substituted.
    #[rstest]
    #[case::a_written_tuple(
        "R(a, b) :- A(x), p = (x + 1, \"s\"), p = (a, b).",
        "r((x + 1), \"s\") :- A(x)."
    )]
    #[case::a_nested_written_tuple(
        "R(a) :- A(x), p = ((x, 1),), p = (q,), q = (a, b).",
        "r(x) :- A(x)."
    )]
    #[case::a_bound_tuple("R(a) :- A(p), p = (a, b).", "r((p).0) :- A(p).")]
    #[case::past_the_width("R(b) :- A(x), p = (x,), p = (a, b).", "r(((x,)).1) :- A(x).")]
    fn a_destructured_written_tuple_yields_its_fields(#[case] rule: &str, #[case] expected: &str) {
        let mut rule = parse_rule(rule);
        substitute_rule(&mut rule).expect("substitutes");
        assert_eq!(rule.to_string(), expected);
    }

    /// A field taken out of a tuple written under a cast is cast to the type
    /// the cast's target declares for it, once for each cast over the tuple.
    /// A cast to anything but a tuple type as wide as the tuple keeps the
    /// projection, and the type check refuses the cast.
    // Cases: rule, substituted.
    #[rstest]
    #[case::one_cast(
        "R(a) :- A(x), p = as((x + 1, x), T), p = (a, b).",
        "r(as((x + 1), int64)) :- A(x)."
    )]
    #[case::a_field_of_a_subtype(
        "R(b) :- A(x), p = as((x, x), T), p = (a, b).",
        "r(as(x, id)) :- A(x)."
    )]
    #[case::a_chain_of_casts(
        "R(a) :- A(x), p = as(as((x, x), T), U), p = (a, b).",
        "r(as(as(x, int64), int32)) :- A(x)."
    )]
    #[case::a_target_that_is_no_tuple(
        "R(a) :- A(x), p = as((x,), int64), p = (a,).",
        "r((as((x,), int64)).0) :- A(x)."
    )]
    #[case::a_narrower_target(
        "R(b) :- A(x), p = as((x, x), V), p = (a, b).",
        "r((as((x, x), V)).1) :- A(x)."
    )]
    #[case::a_narrower_target_with_the_field(
        "R(a) :- A(x), p = as((x, x), V), p = (a, b).",
        "r((as((x, x), V)).0) :- A(x)."
    )]
    #[case::a_chain_through_a_narrower_target(
        "R(a) :- A(x), p = as(as((x, x), V), T), p = (a, b).",
        "r((as(as((x, x), V), T)).0) :- A(x)."
    )]
    fn a_field_of_a_cast_tuple_takes_the_cast_of_its_field(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        let src = format!(
            ".type Id <: int64\n\
             .type T = ( v: int64, i: Id )\n\
             .type U = ( v: int32, w: int32 )\n\
             .type V = ( v: int64 )\n\
             .decl A(x: int64)\n\
             .decl R(x: int64)\n\
             .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
             .output R\n\
             {rule}\n"
        );
        let program = assembled(&src).expect("assembles");
        assert_eq!(program.rules()[0].to_string(), expected);
    }

    /// Chained assignments resolve to a fixpoint regardless of source order
    /// (`b = a + 2` is discovered only after `a = x + 1` grounds `a`), and the
    /// resolved values substitute into the remaining comparison filter.
    #[test]
    fn chained_assignments_resolve_and_substitute_into_filters() {
        let mut rule = parse_rule("R(a, b) :- A(x), b = a + 2, a = x + 1, b < 10.");
        substitute_rule(&mut rule).expect("substitutes");
        // Both assignments eliminated; only the `< 10` filter survives, and it
        // no longer mentions the assignment variables.
        let mut compare_vars = Vec::new();
        let mut compares = 0;
        for pred in rule.rhs() {
            if let Predicate::Compare(e) = pred {
                compares += 1;
                compare_vars.extend(e.left().vars().into_iter().cloned());
                compare_vars.extend(e.right().vars().into_iter().cloned());
            }
        }
        assert_eq!(compares, 1, "only the filter comparison remains");
        assert!(
            compare_vars.iter().all(|v| v == "x"),
            "assignment vars must be fully substituted away: {rule}"
        );
    }

    /// A variable equated to an aggregate's variable is replaced by it, as
    /// for any assignment.
    #[test]
    fn a_variable_equated_to_an_aggregate_takes_its_variable() {
        let mut rule = parse_rule("R(x, c) :- A(x), c = count : B(x, _).");
        substitute_rule(&mut rule).expect("substitutes");
        assert_eq!(
            rule.to_string(),
            "r(x, @agg_0) :- A(x), @agg_0 = count : { B(x, _) }."
        );
    }

    /// An assigned variable shared with an aggregate reaches its atoms and
    /// comparisons, so they filter on the assigned value.
    #[test]
    fn an_assignment_reaches_inside_an_aggregate() {
        let mut rule = parse_rule("R(t, c) :- A(x), t = x, c = count : { B(t, y), y > t }.");
        substitute_rule(&mut rule).expect("substitutes");
        assert_eq!(
            rule.to_string(),
            "r(x, @agg_0) :- A(x), @agg_0 = count : { B(x, y), y > x }."
        );
    }

    /// An assignment inside braces is substituted within them, the target
    /// included, as the rule's own are in the head.
    // Cases: rule, substituted.
    #[rstest]
    #[case(
        "R(s) :- s = sum t : { D(d), t = d + 1 }.",
        "r(@agg_0) :- @agg_0 = sum (d + 1) : { D(d) }."
    )]
    #[case(
        "R(c) :- c = count : { D(d), s = sum w : E(d, w), s > 2 }.",
        "r(@agg_0) :- @agg_0 = count : { D(d), @agg_1 = sum w : { E(d, w) }, @agg_1 > 2 }."
    )]
    fn an_assignment_inside_an_aggregate_is_substituted_there(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        let mut rule = parse_rule(rule);
        substitute_rule(&mut rule).expect("substitutes");
        assert_eq!(rule.to_string(), expected);
    }

    /// An atom in braces binds what it reads, so it keeps a variable
    /// assigned a computed value, and its braces gain the assignment as a
    /// test; a test there takes the value as before. A variable value is
    /// substituted into the atom.
    // Cases: rule, substituted.
    #[rstest]
    #[case::computed(
        "R(t, c) :- A(x), t = x + 1, c = count : B(t, _).",
        "r(x + 1, @agg_0) :- A(x), @agg_0 = count : { B(t, _), t = x + 1 }."
    )]
    #[case::read_by_a_test(
        "R(x, c) :- A(x), t = x + 1, c = count : { B(t, y), t > 3 }.",
        "r(x, @agg_0) :- A(x), @agg_0 = count : { B(t, y), (x + 1) > 3, t = x + 1 }."
    )]
    #[case::nested(
        "R(x, c) :- A(x), t = x + 1, c = count : { B(x, y), d = count : { C(t) } }.",
        "r(x, @agg_0) :- A(x), @agg_0 = count : { B(x, y), @agg_1 = count : { C(t), t = x + 1 } }."
    )]
    #[case::kept_for_a_negated_atom(
        "R(x, c) :- A(x), t = x + 1, !N(t), c = count : { B(t, y) }.",
        "r(x, @agg_0) :- A(x), !N(t), @agg_0 = count : { B(t, y), t = x + 1 }, t = x + 1."
    )]
    #[case::variable(
        "R(x, c) :- A(x), t = x, c = count : { B(t, y) }.",
        "r(x, @agg_0) :- A(x), @agg_0 = count : { B(x, y) }."
    )]
    fn an_atom_in_braces_keeps_a_variable_assigned_a_computed_value(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        let mut rule = parse_rule(rule);
        substitute_rule(&mut rule).expect("substitutes");
        assert_eq!(rule.to_string(), expected);
    }
}
