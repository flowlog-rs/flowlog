//! Lowers a checked program by stripping its `as()` casts. A cast converts
//! nothing at run time: it only tells the type checker which type a value
//! is taken as, a literal's width in the primitive pass and a declared type
//! in the subtype pass. Once both have approved a program, later stages see
//! no cast, but for one in a rule that validation then refuses.

use std::collections::HashSet;
use std::mem;

use crate::Arithmetic;
use crate::ComparisonExpr;
use crate::Constant;
use crate::DataType;
use crate::Factor;
use crate::FlowLogRule;
use crate::HeadArg;
use crate::Predicate;
use crate::Program;
use crate::Variable;

/// Replaces every `as(e, T)` in `program`'s rules by `e`, except where
/// [`lower_rule`] keeps it.
pub(super) fn lower_casts(program: &mut Program) {
    for rule in program.rules_mut() {
        lower_rule(rule);
    }
}

/// Strips the casts of `rule`, but for a comparison that would become an
/// assignment without them. A cast reads its operand, so `x = as(z, T)`
/// gives `z` no value, which `x = z` would: left as written, it is refused
/// by validation for the unbound `z`.
fn lower_rule(rule: &mut FlowLogRule) {
    let mut with_value: HashSet<Variable> = rule.bound_vars().into_iter().cloned().collect();
    with_value.extend(rule.assigned_vars().into_iter().cloned());
    for predicate in rule.rhs_mut() {
        let Predicate::Compare(comparison) = predicate else {
            lower_predicate(predicate);
            continue;
        };
        let mut lowered = comparison.clone();
        lower_comparison(&mut lowered);
        let assignment = lowered.as_assignment(|var| with_value.contains(var));
        if assignment.is_none() {
            *comparison = lowered;
        }
    }
    for arg in rule.head_mut().head_arguments_mut() {
        match arg {
            HeadArg::Var(_) => {}
            HeadArg::Arith(expr) => lower_expr(expr),
        }
    }
}

fn lower_predicate(predicate: &mut Predicate) {
    match predicate {
        Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) => {}
        Predicate::Compare(comparison) => lower_comparison(comparison),
        Predicate::Aggregate(aggregate) => {
            if let Some(target) = aggregate.target_mut() {
                lower_expr(target);
            }
            for inner in aggregate.body_mut() {
                lower_predicate(inner);
            }
        }
    }
}

fn lower_comparison(comparison: &mut ComparisonExpr) {
    lower_expr(comparison.left_mut());
    lower_expr(comparison.right_mut());
}

fn lower_expr(expr: &mut Arithmetic) {
    for factor in expr.factors_mut() {
        lower_factor(factor);
    }
}

fn lower_factor(factor: &mut Factor) {
    match factor {
        Factor::Var(_) | Factor::Const(_) => {}
        Factor::FnCall(call) => {
            for arg in call.args_mut() {
                lower_expr(arg);
            }
        }
        Factor::Builtin(call) => {
            for arg in call.args_mut() {
                lower_expr(arg);
            }
        }
        Factor::Variant(variant) => {
            for arg in variant.args_mut() {
                lower_expr(arg);
            }
        }
        Factor::Group(expr) => lower_expr(expr),
        Factor::Tuple(fields) => {
            for field in fields {
                lower_expr(field);
            }
        }
        Factor::TupleProj { tuple, .. } => lower_expr(tuple),
        Factor::VariantRead(read) => lower_expr(read.value_mut()),
        // Rule construction hoisted every aggregate into a binding, and
        // left a placeholder only in an atom, which holds no cast.
        Factor::Placeholder | Factor::Aggregate(_) => {}
        // Drop the cast (`as(as(x, A), B)` collapses to `x`) and re-lower the
        // inner factor, so nested casts unwrap through the recursion.
        Factor::Cast(cast) => {
            let inner = mem::replace(
                cast.inner_mut(),
                Factor::Const(Constant::new(DataType::IntLit, "0")),
            );
            *factor = inner;
            lower_factor(factor);
        }
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::lower_casts;
    use crate::test_harness::assembled;

    /// Declarations for the rules each case lowers.
    const DECLS: &str = "\
        .type UserId <: number\n\
        .type Pair = (a: number, b: number)\n\
        .extern fn bump(x: number) -> number\n\
        .decl Plain(x: number)\n.input Plain\n\
        .decl Pairs(p: Pair)\n.output Pairs\n";

    /// A cast gives way to its operand wherever a rule holds one, a cast
    /// of a cast included, and a rule without one is left as written.
    // Cases: rule, the rule once lowered.
    #[rstest]
    #[case::head("Plain(as(x, UserId)) :- Plain(x).", "plain(x) :- Plain(x).")]
    #[case::cast_of_a_cast(
        "Plain(as(as(x, UserId), number)) :- Plain(x).",
        "plain(x) :- Plain(x)."
    )]
    #[case::group(
        "Plain((as(x, UserId) + 1) * 2) :- Plain(x).",
        "plain((x + 1) * 2) :- Plain(x)."
    )]
    #[case::comparison(
        "Plain(x) :- Plain(x), as(x, UserId) != as(1, UserId).",
        "plain(x) :- Plain(x), x != 1."
    )]
    #[case::function_argument(
        "Plain(bump(as(x, UserId))) :- Plain(x).",
        "plain(bump(x)) :- Plain(x)."
    )]
    #[case::builtin_argument(
        "Plain(strlen(to_string(as(x, UserId)))) :- Plain(x).",
        "plain(strlen(to_string(x))) :- Plain(x)."
    )]
    #[case::tuple_field("Pairs((as(x, number), x)) :- Plain(x).", "pairs((x, x)) :- Plain(x).")]
    #[case::tuple_projection(
        "Plain(a) :- Pairs(p), q = as(p, Pair), q = (a, b).",
        "plain((p).0) :- Pairs(p)."
    )]
    #[case::aggregate(
        "Plain(m) :- m = max as(x, UserId) : { Plain(x), as(x, UserId) > 0 }.",
        "plain(@agg_0) :- @agg_0 = max x : { Plain(x), x > 0 }."
    )]
    #[case::an_assignment(
        "Plain(x) :- Plain(x), t = as(x, UserId) + 1, !Plain(t).",
        "plain(x) :- Plain(x), !Plain(t), t = x + 1."
    )]
    #[case::no_cast("Plain(x + 1) :- Plain(x), x > 0.", "plain(x + 1) :- Plain(x), x > 0.")]
    fn lower_casts_replaces_each_cast_by_its_operand(#[case] rule: &str, #[case] lowered: &str) {
        let mut program = assembled(&format!("{DECLS}{rule}\n")).expect("assembles");
        lower_casts(&mut program);
        assert_eq!(program.rules()[0].to_string(), lowered);
    }

    /// Without its cast, `z` would stand alone beside a value and so be
    /// assigned it.
    // Cases: comparison.
    #[rstest]
    #[case::on_the_right("x = as(z, UserId)")]
    #[case::on_the_left("as(z, UserId) = x + 1")]
    #[case::a_cast_of_a_cast("x = as(as(z, UserId), number)")]
    fn a_comparison_that_would_become_an_assignment_keeps_its_cast(#[case] comparison: &str) {
        let written = format!("plain(x) :- Plain(x), {comparison}.");
        let source = format!("{DECLS}Plain(x) :- Plain(x), {comparison}.\n");
        let mut program = assembled(&source).expect("assembles");
        lower_casts(&mut program);
        assert_eq!(program.rules()[0].to_string(), written);
    }
}
