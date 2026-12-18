//! Substitute away assignment literals. When a body `t = expr` is the only
//! thing that defines `t`, every use of `t` is replaced by `expr` and the
//! literal is dropped; later stages read a variable's value from body atoms
//! and aggregates, never from `=`. A `t = expr` whose `t` is already defined
//! by an atom is an ordinary equality test, kept.
//!
//! A pattern in an atom, `B($Cst(t + 1))`, holds expressions, and `t` in
//! one takes `expr`. An argument that is `t` alone takes only a variable or
//! a constant, so an atom with one keeps `t` when `expr` is computed, and
//! `t = expr` stays beside the atom:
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
//! R(x) :- A(x), t = x + 1, !B($Cst(t)).   =>  R(x) :- A(x), !B($Cst(x + 1)).
//! P(x) :- x = 1 + 2.                      =>  body empties; fold makes P(3)
//! ```
//!
//! A tuple or a variant with arguments equated with a bound variable is a
//! pattern, taken apart the same way: each variable it binds becomes the
//! field it faces, read out of the bound value, and a variant also leaves
//! the test that the value is that variant. A variant is matched against
//! any value whose variables are all bound, one the rule wrote out
//! included; the fold stage then reads what was written.
//!
//! ```text
//! R(a) :- A(p), p = (a, _).     =>  R((p).0) :- A(p).
//! R(n) :- A(v), v = $Cst(n).    =>  R((v).$Cst.0) :- A(v), (v) is $Cst = True.
//! R(n) :- A(x), $Cst(x) = $Cst(n).
//!     =>  R(($Cst(x)).$Cst.0) :- A(x), ($Cst(x)) is $Cst = True.
//! ```
//!
//! The type check runs later and meets a value where a copy of it landed. One
//! that the rule does not read has no copy in it, so it is set aside for
//! that check ([`FlowLogRule::unread_values`]).
//!
//! [`substitute_assignments`] drives [`substitute_rule`] per rule; a rule left
//! with an empty body becomes a fact in the fold stage.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::Span;

use crate::Arithmetic;
use crate::Atom;
use crate::AtomArg;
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
use crate::error::ParseError;
use crate::error::grammar_bug;

/// An assignment `var = value` that substitution removes.
struct Assignment {
    var: Variable,
    value: Arithmetic,
    /// The equality, or the tuple pattern, it was written as.
    span: Span,
}

impl Assignment {
    /// The equality `var = value`, for a body that keeps it as a test.
    #[must_use]
    fn to_predicate(&self) -> Predicate {
        Predicate::equality(
            Arithmetic::var(self.var.clone()),
            self.value.clone(),
            self.span,
        )
    }
}

/// Rewrites every rule in `rules`, removing equality assignments by
/// substitution. A rule that reduces to an empty body (all its literals were
/// assignments) is left in place for the fold stage to convert to a fact.
pub(crate) fn substitute_assignments(rules: &mut [FlowLogRule]) -> Result<(), ParseError> {
    for rule in rules.iter_mut() {
        substitute_rule(rule)?;
    }
    Ok(())
}

/// Eliminates a single rule's equality assignments by substitution, in place,
/// and sets aside the values that the rule does not read. A rule left with
/// an empty body was all assignments and is a ground fact; the fold stage
/// materializes it.
// One written rule becomes a rule per head and alternative, and each sets
// aside what it does not read itself, whatever another of them reads: the
// type check holds such a value to the body alone, which every head of an
// alternative shares.
fn substitute_rule(rule: &mut FlowLogRule) -> Result<(), ParseError> {
    let bound: HashSet<Variable> = rule.bound_vars().into_iter().cloned().collect();
    let head_args = rule.head().head_arguments().iter();
    let head_vars: HashSet<Variable> = head_args.flat_map(HeadArg::vars).cloned().collect();
    let mut rhs = rule.rhs().to_vec();
    let mut unread = Vec::new();
    let removed = substitute_body(&mut rhs, bound, head_vars, &mut unread)?;
    for Assignment { var, value, .. } in &removed {
        subst_head(rule, var, value);
    }
    rule.set_rhs(rhs);
    rule.set_unread_values(unread);
    Ok(())
}

/// Eliminates the assignments of one body, given the variables `bound`
/// before it: the rule's binders for the rule body, the enclosing bodies'
/// plus its own for an aggregate's. Returns the assignments, in order, for
/// the caller to substitute in what else reads the body's variables: the
/// head, or the aggregate's target, whose variables `read` holds. An
/// assignment of a computed value to a variable that a negated atom of the
/// body reads is substituted everywhere but in those atoms, and kept,
/// resolved, at the end of the body; an atom in braces that reads it keeps
/// it too ([`subst_predicate`]). Each aggregate of the body then gets the
/// same treatment, so an assignment inside braces is substituted within
/// them. `unread` takes the value of each assignment, of this body or of
/// those braces, whose variable nothing reads.
fn substitute_body(
    body: &mut Vec<Predicate>,
    mut bound: HashSet<Variable>,
    mut read: HashSet<Variable>,
    unread: &mut Vec<Arithmetic>,
) -> Result<Vec<Assignment>, ParseError> {
    // Discover assignment comparisons to a fixpoint. `replaced` records
    // which `body` slots are consumed, and what each leaves where it stood:
    // nothing for an assignment, and for a destructure the test of its
    // variant and `field = value` for each field already bound. `order`
    // preserves discovery order so chains resolve correctly.
    let mut replaced: HashMap<usize, Vec<Predicate>> = HashMap::new();
    let mut order: Vec<Assignment> = Vec::new();
    loop {
        let mut progressed = false;
        for (i, pred) in body.iter().enumerate() {
            if replaced.contains_key(&i) {
                continue;
            }
            let Predicate::Compare(expr) = pred else {
                continue;
            };
            if *expr.operator() != ComparisonOperator::Equal {
                continue;
            }
            if let Some((var, value)) = expr.as_assignment(|v| bound.contains(v)) {
                bound.insert(var.clone());
                replaced.insert(i, Vec::new());
                order.push(Assignment {
                    var: var.clone(),
                    value: value.clone(),
                    span: expr.span(),
                });
                progressed = true;
            } else if let Some((value, pattern)) = as_pattern(expr.left(), expr.right(), &bound) {
                let filters = replaced.entry(i).or_default();
                expand_pattern(
                    value,
                    &pattern,
                    expr.span(),
                    &mut bound,
                    &mut order,
                    filters,
                )?;
                progressed = true;
            } else if let Some((tuple, fields)) = as_destructure(expr.left(), expr.right(), &bound)
            {
                let filters = replaced.entry(i).or_default();
                expand_destructure(
                    &tuple,
                    &fields,
                    expr.span(),
                    &mut bound,
                    &mut order,
                    filters,
                )?;
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }

    // What the body keeps reads its variables. Before any substitution,
    // which leaves no occurrence of a variable it replaces.
    let written = body.iter().enumerate();
    let kept = written
        .filter(|(i, _)| !replaced.contains_key(i))
        .map(|(_, pred)| pred)
        .chain(replaced.values().flatten());
    for pred in kept {
        read.extend(pred.vars().into_iter().cloned());
    }
    let assigned_values = order.iter().map(|assignment| &assignment.value);
    read.extend(assigned_values.flat_map(Arithmetic::vars).cloned());

    // Back-substitute so each binding is expressed only over variables that
    // positive atoms or aggregates bind, and constants.
    let mut resolved: Vec<Assignment> = Vec::with_capacity(order.len());
    for mut assignment in order {
        for prior in &resolved {
            subst_arith(&mut assignment.value, &prior.var, &prior.value);
        }
        if !read.contains(&assignment.var) {
            unread.push(assignment.value.clone());
        }
        resolved.push(assignment);
    }

    // The variables a negated atom reads a computed value of as an
    // argument by itself: they stay in the atom, and their assignments stay
    // in the body. A pattern holds expressions, so it takes the value.
    let kept: HashSet<Variable> = {
        let negated: HashSet<&Variable> = body
            .iter()
            .filter_map(|pred| match pred {
                Predicate::NegativeAtom(atom) => Some(atom),
                Predicate::PositiveAtom(_) | Predicate::Compare(_) | Predicate::Aggregate(_) => {
                    None
                }
            })
            .flat_map(Atom::arguments)
            .filter_map(|arg| match arg {
                AtomArg::Var(var) => Some(var),
                AtomArg::Const(_) | AtomArg::Placeholder | AtomArg::Pattern(_) => None,
            })
            .collect();
        resolved
            .iter()
            .filter(|Assignment { var, value, .. }| {
                negated.contains(var) && atom_arg_from_value(value).is_none()
            })
            .map(|assignment| assignment.var.clone())
            .collect()
    };

    if !replaced.is_empty() {
        let mut new_body: Vec<Predicate> = Vec::with_capacity(body.len());
        for (i, pred) in std::mem::take(body).into_iter().enumerate() {
            // What a destructure leaves stands where it was written, so
            // its test runs before a comparison written after it.
            let in_place = replaced.remove(&i).unwrap_or_else(|| vec![pred]);
            for mut pred in in_place {
                for assignment in &resolved {
                    match &mut pred {
                        Predicate::NegativeAtom(atom) if kept.contains(&assignment.var) => {
                            subst_patterns(atom, &assignment.var, &assignment.value);
                        }
                        Predicate::NegativeAtom(_)
                        | Predicate::PositiveAtom(_)
                        | Predicate::Compare(_)
                        | Predicate::Aggregate(_) => subst_predicate(&mut pred, assignment)?,
                    }
                }
                new_body.push(pred);
            }
        }
        // Each kept variable keeps its assignment, its value resolved over
        // the binders like every other use.
        for assignment in &resolved {
            if kept.contains(&assignment.var) {
                new_body.push(assignment.to_predicate());
            }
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
        let target_vars = aggregate.target().into_iter().flat_map(Arithmetic::vars);
        let inner_read: HashSet<Variable> = target_vars.cloned().collect();
        let inner_resolved = substitute_body(&mut inner, inner_bound, inner_read, unread)?;
        *aggregate.body_mut() = inner;
        if let Some(target) = aggregate.target_mut() {
            for Assignment { var, value, .. } in &inner_resolved {
                subst_arith(target, var, value);
            }
        }
    }
    Ok(resolved)
}

/// Recognizes a tuple **destructure**: `x = (a, b, c)` (or `(a, b, c) = x`)
/// where `x` is a single **bound** variable and the other side is a bare
/// tuple literal. Returns `x` as written and the literal's fields.
fn as_destructure(
    lhs: &Arithmetic,
    rhs: &Arithmetic,
    bound: &HashSet<Variable>,
) -> Option<(Arithmetic, Vec<Arithmetic>)> {
    let try_side = |var_side: &Arithmetic, lit_side: &Arithmetic| {
        if !var_side.is_var() {
            return None;
        }
        let var = var_side.vars().into_iter().next()?;
        if !bound.contains(var) {
            return None;
        }
        Some((var_side.clone(), lit_side.as_tuple()?.to_vec()))
    };
    try_side(lhs, rhs).or_else(|| try_side(rhs, lhs))
}

/// Recognizes a variant **pattern**: `v = $Cst(x)` (or `$Cst(x) = v`)
/// where every variable of `v` is **bound** and the other side is a bare
/// variant with arguments, one of which holds a variable nothing binds yet.
/// `v` is a variable or any other value, `$Cst(y) = $Cst(x)` under a bound
/// `y` included. With every variable of both sides bound the comparison is
/// an equality of two values, left as it stands, and with an unbound
/// variable on both sides neither is a value to match. Returns the value
/// and the pattern.
fn as_pattern(
    lhs: &Arithmetic,
    rhs: &Arithmetic,
    bound: &HashSet<Variable>,
) -> Option<(Arithmetic, VariantExpr)> {
    let try_side = |value_side: &Arithmetic, pattern_side: &Arithmetic| {
        if value_side
            .vars()
            .into_iter()
            .any(|var| !bound.contains(var))
        {
            return None;
        }
        let pattern = pattern_side.as_variant()?;
        has_unbound_var(pattern, bound).then(|| (value_side.clone(), pattern.clone()))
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
/// variant is read out of it for the argument that faces it. A fresh
/// variable is assigned its field; a `_` reads nothing; a variant that
/// binds a variable of its own is matched against the field in turn; an
/// already-bound variable, a constant, or an expression becomes a filter
/// `argument = value's field`.
fn expand_pattern(
    value: Arithmetic,
    pattern: &VariantExpr,
    span: Span,
    bound: &mut HashSet<Variable>,
    order: &mut Vec<Assignment>,
    filters: &mut Vec<Predicate>,
) -> Result<(), ParseError> {
    let is_variant = Factor::Const(Constant::new(DataType::Bool, "True"));
    filters.push(Predicate::equality(
        pattern.read_of(value.clone(), VariantPart::Is)?,
        Arithmetic::new(is_variant, vec![]),
        span,
    ));
    // Name resolution left the pattern one argument per field.
    let args = pattern.args().iter().enumerate();
    for (index, arg) in args {
        let field_value = pattern.read_of(value.clone(), VariantPart::Field(index))?;
        if let Some(inner) = arg.as_variant()
            && has_unbound_var(inner, bound)
        {
            expand_pattern(field_value, inner, span, bound, order, filters)?;
            continue;
        }
        let fresh: Option<&Variable> = arg
            .is_var()
            .then(|| arg.vars()[0])
            .filter(|var| !bound.contains(*var));
        match fresh {
            Some(Variable::Anonymous(_)) => {}
            Some(var) => {
                bound.insert(var.clone());
                order.push(Assignment {
                    var: var.clone(),
                    value: field_value,
                    span,
                });
            }
            None => filters.push(Predicate::equality(field_value, arg.clone(), span)),
        }
    }
    Ok(())
}

/// Expands a destructure of the bound variable `tuple` against `fields`. Each
/// field: a fresh variable becomes an assignment `field := proj(tuple, i)`;
/// an already-bound variable, a constant, or an expression becomes a filter
/// `proj(tuple, i) = field`. A projection has the location of `tuple`, for
/// an error in the field it stands for: one that `tuple` does not have, or
/// one whose value is ill-typed.
fn expand_destructure(
    tuple: &Arithmetic,
    fields: &[Arithmetic],
    span: Span,
    bound: &mut HashSet<Variable>,
    order: &mut Vec<Assignment>,
    filters: &mut Vec<Predicate>,
) -> Result<(), ParseError> {
    for (idx, field) in fields.iter().enumerate() {
        let proj = Arithmetic::new_with_span(
            Factor::TupleProj {
                tuple: Box::new(tuple.clone()),
                index: idx,
            },
            vec![],
            tuple.span(),
        );
        let fresh: Option<&Variable> = field
            .is_var()
            .then(|| field.vars()[0])
            .filter(|var| !bound.contains(*var));
        let (lhs, rhs) = match fresh {
            // An anonymous variable (a `_`) is read by nothing. The filter
            // `proj = proj` is trivially true at runtime but keeps the tuple
            // read where the pattern stands: braces that take a tuple of the
            // rule apart by `_` alone read nothing else. It also keeps the
            // field in the rule, so a `_` past the tuple's width is rejected.
            Some(Variable::Anonymous(_)) => (proj.clone(), proj),
            Some(var) => {
                bound.insert(var.clone());
                order.push(Assignment {
                    var: var.clone(),
                    value: proj,
                    span,
                });
                continue;
            }
            None => (proj, field.clone()),
        };
        filters.push(Predicate::equality(lhs, rhs, span));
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

/// Replaces the variable of `assignment` by its value in `pred`.
fn subst_predicate(pred: &mut Predicate, assignment: &Assignment) -> Result<(), ParseError> {
    let Assignment { var, value, .. } = assignment;
    match pred {
        // A positive atom binds each variable that is an argument by
        // itself, so none of those is assigned: only its patterns read
        // one.
        Predicate::PositiveAtom(atom) => subst_patterns(atom, var, value),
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
                    | Predicate::Aggregate(_) => subst_predicate(inner, assignment)?,
                }
            }
            if keeps_var {
                braces.push(assignment.to_predicate());
            }
        }
    }
    Ok(())
}

/// Replaces `var` in `atom`'s arguments by `value`. Returns `false`, leaving
/// `atom` as is, when `var` is an argument of `atom` by itself and `value`
/// is computed: only a pattern can hold a computed value.
fn subst_atom(atom: &mut Atom, var: &Variable, value: &Arithmetic) -> bool {
    let is_var = |arg: &AtomArg| matches!(arg, AtomArg::Var(v) if v == var);
    if atom.arguments().iter().any(is_var) {
        let Some(replacement) = atom_arg_from_value(value) else {
            return false;
        };
        for arg in atom.arguments_mut() {
            if is_var(arg) {
                *arg = replacement.clone();
            }
        }
    }
    subst_patterns(atom, var, value);
    true
}

/// Replaces `var` in the patterns among `atom`'s arguments by `value`.
fn subst_patterns(atom: &mut Atom, var: &Variable, value: &Arithmetic) {
    for pattern in atom.patterns_mut() {
        for arg in pattern.args_mut() {
            subst_arith(arg, var, value);
        }
    }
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
            for arg in variant.args_mut() {
                subst_arith(arg, var, value);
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
        // Rule construction hoisted every aggregate into a binding. A
        // placeholder it left is an argument of a pattern in an atom.
        Factor::Placeholder | Factor::Aggregate(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use rstest::rstest;

    use super::*;
    use crate::Rule;
    use crate::test_harness::assembled;
    use crate::test_harness::parse_pair;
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

    /// A pattern equated with a value tests that the value is the
    /// variant, and each field reads out of the value: a fresh variable
    /// takes the field, a `_` reads nothing, a pattern as an argument is
    /// matched against it, and anything else is equated with it. With
    /// every variable bound it is a value like any other, compared whole.
    // Cases: rule, substituted.
    #[rstest]
    #[case::a_fresh_variable(
        "R(n) :- A(_, v), v = $Cst(n).",
        "r((v).$Cst.0) :- A(_, v), (v) is $Cst = True."
    )]
    #[case::the_pattern_on_the_left(
        "R(n) :- A(_, v), $Cst(n) = v.",
        "r((v).$Cst.0) :- A(_, v), (v) is $Cst = True."
    )]
    #[case::a_bound_variable_and_a_placeholder(
        "R(x) :- A(x, v), v = $Pair(x, _).",
        "r(x) :- A(x, v), (v) is $Pair = True, (v).$Pair.0 = x."
    )]
    #[case::a_pattern_as_an_argument(
        "R(n) :- B(w), w = $W($Cst(n)).",
        "r(((w).$W.0).$Cst.0) :- B(w), (w) is $W = True, ((w).$W.0) is $Cst = True."
    )]
    #[case::every_variable_bound("R(x) :- A(x, v), v = $Cst(x).", "r(x) :- A(x, v), v = $Cst(x).")]
    fn a_pattern_tests_the_variant_and_reads_its_fields(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(pattern_rule(rule).unwrap(), expected);
    }

    /// The test a pattern leaves stands where the pattern was written, so
    /// it holds before a comparison written after it is evaluated.
    #[test]
    fn a_patterns_test_stands_where_the_pattern_was_written() {
        assert_eq!(
            pattern_rule("R(x) :- A(x, v), x != 0, v = $Cst(_), 10 / x > 0.").unwrap(),
            "r(x) :- A(x, v), x != 0, (v) is $Cst = True, 10 / x > 0."
        );
    }

    /// A pattern in an atom holds expressions, so an assigned variable in
    /// one takes its value, computed or not. A negated atom still keeps
    /// one that is its argument alone.
    // Cases: rule, substituted.
    #[rstest]
    #[case::in_a_positive_atom(
        "R(x) :- N(x), k = x + 1, A(_, $Cst(k * 2)).",
        "r(x) :- N(x), A(_, $Cst((x + 1) * 2))."
    )]
    #[case::in_a_negated_atom(
        "R(x) :- N(x), k = x + 1, !A(x, $Cst(k)).",
        "r(x) :- N(x), !A(x, $Cst((x + 1)))."
    )]
    #[case::beside_the_variable_alone(
        "R(x) :- N(x), k = x + 1, !A(k, $Cst(k)).",
        "r(x) :- N(x), !A(k, $Cst((x + 1))), k = x + 1."
    )]
    #[case::in_the_braces_of_an_aggregate(
        "R(x) :- N(x), k = x + 1, c = count : { A(_, $Cst(k)) }, c > 0.",
        "r(x) :- N(x), @agg_0 = count : { A(_, $Cst((x + 1))) }, @agg_0 > 0."
    )]
    fn an_assigned_variable_in_a_pattern_in_an_atom_takes_its_value(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        assert_eq!(pattern_rule(rule).unwrap(), expected);
    }

    /// A variable that is an argument alone of a pattern in a positive
    /// atom is bound there, so an `=` on it is a test, kept.
    #[test]
    fn a_variable_a_pattern_in_an_atom_binds_is_not_assigned() {
        assert_eq!(
            pattern_rule("R(n) :- N(x), A(_, $Cst(n)), n = x + 1.").unwrap(),
            "r(n) :- N(x), A(_, $Cst(n)), n = x + 1."
        );
    }

    /// A pattern is matched against any value whose variables are all
    /// bound: one the rule wrote out stands where a bound variable would,
    /// on either side, and so does the value of a variable assigned
    /// outside the braces that match it.
    // Cases: rule, substituted.
    #[rstest]
    #[case::a_written_value(
        "R(n) :- N(x), $Cst(x) = $Cst(n).",
        "r(($Cst(x)).$Cst.0) :- N(x), ($Cst(x)) is $Cst = True."
    )]
    #[case::the_pattern_on_the_left(
        "R(n) :- N(x), $Cst(n) = $Cst(x).",
        "r(($Cst(x)).$Cst.0) :- N(x), ($Cst(x)) is $Cst = True."
    )]
    #[case::a_variable_assigned_outside_the_braces(
        "R(c) :- N(x), v = $Cst(x), c = count : { N(y), v = $Cst(n), n > y }.",
        "r(@agg_0) :- N(x), @agg_0 = count : { N(y), ($Cst(x)) is $Cst = True, \
         ($Cst(x)).$Cst.0 > y }."
    )]
    fn a_pattern_is_matched_against_a_written_value(#[case] rule: &str, #[case] expected: &str) {
        assert_eq!(pattern_rule(rule).unwrap(), expected);
    }

    /// With a variable that nothing binds on both sides, neither variant
    /// is a value to match the other against: the equality is left as
    /// written, for validation to report the variable.
    #[test]
    fn two_variants_that_each_hold_an_unbound_variable_are_left_as_written() {
        let rule = pattern_rule("R(n) :- N(x), $Pair(x, m) = $Pair(n, \"a\").");
        assert_eq!(
            rule.unwrap(),
            "r(n) :- N(x), $Pair(x, m) = $Pair(n, \"a\")."
        );
    }

    /// A field of a tuple that is already bound is tested where the tuple
    /// was taken apart, before a comparison written after it.
    #[test]
    fn a_tuples_field_test_stands_where_the_tuple_was_taken_apart() {
        let mut rule = parse_rule("R(a) :- A(p, x), p = (a, x), 10 / x > 0.");
        substitute_rule(&mut rule).expect("substitutes");
        assert_eq!(
            rule.to_string(),
            "r((p).0) :- A(p, x), (p).1 = x, 10 / x > 0."
        );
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

    /// Resolved over the binders, and only the last of a chain, whose value
    /// holds the others.
    // Cases: rule, the values set aside.
    #[rstest]
    #[case::unread("R(x) :- A(x), t = x + 1.", &["x + 1"])]
    #[case::read_by_the_head("R(t) :- A(x), t = x + 1.", &[])]
    #[case::read_by_a_comparison("R(x) :- A(x), t = x + 1, t > 2.", &[])]
    #[case::read_by_a_second_equality("R(x) :- A(x), t = x + 1, t = 2.", &[])]
    #[case::read_by_a_negated_atom("R(x) :- A(x), t = x + 1, !B(t).", &[])]
    #[case::read_in_braces("R(x) :- A(x), t = x + 1, count : B(t) > 0.", &[])]
    #[case::chained("R(x) :- A(x), u = t * 2, t = x + 1.", &["(x + 1) * 2"])]
    #[case::one_field_of_a_pattern("R(a) :- A(p), p = (a, b).", &["(p).1"])]
    #[case::one_field_of_a_written_tuple(
        "R(a) :- A(x), p = (x, x + 1), p = (a, b).",
        &["(x + 1)"]
    )]
    #[case::unread_in_braces("R(x) :- A(x), count : { B(y), t = y + x } > 0.", &["y + x"])]
    #[case::read_by_the_target("R(x) :- A(x), sum t : { B(y), t = y + x } > 0.", &[])]
    #[case::one_name_in_two_braces(
        "R(x) :- A(x), count : { B(y), t = y } > 0, count : { B(z), t = z + 1 } > 0.",
        &["y", "z + 1"]
    )]
    fn a_value_that_nothing_reads_is_set_aside(#[case] rule: &str, #[case] expected: &[&str]) {
        let mut rules = [parse_rule(rule)];
        substitute_assignments(&mut rules).expect("substitutes");
        assert_eq!(unread_values(&rules[0]), expected);
    }

    /// A written rule becomes one per head and alternative, and each sets
    /// aside what it does not read itself, whatever another of them reads.
    // Cases: rule, the values set aside in each.
    #[rstest]
    #[case::read_by_one_head("R(x), S(t) :- A(x), t = x + 1.", [vec!["x + 1"], vec![]])]
    #[case::read_in_one_alternative(
        "R(x) :- A(x), t = x + 1, (B(x), t > 0 ; C(x)).",
        [vec![], vec!["x + 1"]]
    )]
    #[case::tested_in_one_alternative(
        "R(x) :- A(x), t = x + 1, (B(t) ; C(x)).",
        [vec![], vec!["x + 1"]]
    )]
    #[case::read_in_none("R(x), S(x) :- A(x), t = x + 1.", [vec!["x + 1"], vec!["x + 1"]])]
    #[case::one_name_assigned_in_each_alternative(
        "R(x) :- A(x), u = t + 1, (t = 2, B(x) ; t = x, C(x), u > 0).",
        [vec!["2 + 1"], vec![]]
    )]
    fn a_value_is_set_aside_in_each_rule_that_does_not_read_it(
        #[case] rule: &str,
        #[case] expected: [Vec<&str>; 2],
    ) {
        let parsed = parse_pair(Rule::rule, rule);
        let mut rules = FlowLogRule::expand_from_parsed_rule(parsed, FileId::new(0)).unwrap();
        substitute_assignments(&mut rules).expect("substitutes");
        let values: Vec<Vec<String>> = rules.iter().map(unread_values).collect();
        assert_eq!(values, expected);
    }

    fn unread_values(rule: &FlowLogRule) -> Vec<String> {
        let values = rule.unread_values().iter();
        values.map(Arithmetic::to_string).collect()
    }

    /// The error for a pattern that does not fit its tuple, or for a field
    /// whose value is ill-typed, points at the tuple.
    #[test]
    fn a_field_taken_out_of_a_tuple_has_the_location_of_the_tuple() {
        let mut rules = [parse_rule("R(x) :- A(x), x=(a, b).")];
        substitute_assignments(&mut rules).expect("substitutes");
        let field = &rules[0].unread_values()[0];
        let Factor::TupleProj { tuple, .. } = field.init() else {
            panic!("the first field is a projection");
        };
        let written = Span::new(FileId::new(0), 14, 15);
        assert_eq!((field.span(), tuple.span()), (written, written));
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
