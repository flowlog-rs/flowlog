//! Semantic validation: the final pipeline stage, rejecting rules and
//! declarations that parse and type-check but are semantically broken. Each
//! check's rule is documented on the [`ParseError`] variant it raises:
//!
//! - an aggregate's braces read a relation or a variable of the rule;
//! - every variable an aggregate reads is bound: one it shares with the
//!   rest of the rule by a body around it, a local one by its own body,
//!   and the target reads at least one local;
//! - every head variable is bound;
//! - every variable of a negated atom or a comparison is bound (range
//!   restriction);
//! - only an EDB declares a mutability;
//! - no two SQLite outputs of one database are named `X` and `_X`, and
//!   none is named `_SymbolTable`.
//!
//! It also warns on a `count` in whose braces only `_` varies: one is
//! always 0 or 1, as a `_` never tells two matches apart.
//!
//! Covers every rule, loop-block rules included. The variable checks rely
//! on `assemble`'s substitution pass having already eliminated `x = expr`
//! assignments but those a negated atom reads: after it, positive body
//! atoms, aggregates, and those assignments are the only binders left.

use std::collections::BTreeMap;
use std::collections::HashSet;

use tracing::warn;

use crate::OutputSink;
use crate::Relation;
use crate::ast::AggregateExpr;
use crate::ast::AggregationOperator;
use crate::ast::AtomArg;
use crate::ast::FlowLogRule;
use crate::ast::Predicate;
use crate::ast::Variable;
use crate::error::ParseError;
use crate::error::UnsafePredicateKind;
use crate::program::Program;

/// Rejects semantically broken rules and declarations, and warns on a
/// `count` that is always 0 or 1; see the module docs for the checks.
pub(crate) fn validate(program: &Program) -> Result<(), ParseError> {
    for rule in program.rules() {
        // Aggregates first: a head variable bound only inside one is better
        // explained as a shared variable than as an unbound one.
        let head_vars: HashSet<&Variable> = rule
            .head()
            .head_arguments()
            .iter()
            .flat_map(|arg| arg.vars())
            .collect();
        // A negated atom or an aggregate may read an assigned variable too.
        let mut body_bound = rule.bound_vars();
        body_bound.extend(rule.assigned_vars());
        check_aggregate_vars_bound(rule, rule.rhs(), &head_vars, &body_bound)?;
        check_head_vars_bound(rule)?;
        check_body_vars_bound(rule, &body_bound)?;
    }
    check_mutability_on_edbs_only(program)?;
    check_sqlite_outputs_distinct(program)?;
    Ok(())
}

/// Checks each aggregate in `body`, nested ones included: its braces read
/// a relation or a variable, and its variables are bound. One the
/// aggregate shares with the rest of the rule is fixed outside it, so a
/// body around it must bind it: the rule's or an enclosing aggregate's.
/// One local to the aggregate must be bound by its own body. The target
/// must read a local variable, else it has one value per group. Warns on
/// a `count` that is always 0 or 1 ([`counts_at_most_one_match`]).
///
/// `outside_body` holds the variables the rule mentions outside `body`, and
/// `enclosing` those the bodies around the aggregates bind, `body` included.
fn check_aggregate_vars_bound(
    rule: &FlowLogRule,
    body: &[Predicate],
    outside_body: &HashSet<&Variable>,
    enclosing: &HashSet<&Variable>,
) -> Result<(), ParseError> {
    for (i, predicate) in body.iter().enumerate() {
        let Predicate::Aggregate(aggregate) = predicate else {
            continue;
        };
        if aggregate.body_atoms().is_empty() && aggregate.vars().is_empty() {
            return Err(ParseError::EmptyAggregateBraces {
                span: aggregate.span(),
                rule_span: rule.span(),
            });
        }
        let mut outside = vars_outside(body, i, outside_body);
        // This aggregate's own variables: a nested aggregate's are checked
        // with it.
        let mut inside = HashSet::new();
        if let Some(target) = aggregate.target() {
            inside.extend(target.vars());
        }
        for inner in aggregate.body() {
            if !matches!(inner, Predicate::Aggregate(_)) {
                predicate_vars(inner, &mut inside);
            }
        }
        let own = aggregate.bound_vars();

        // Sorted so the variable reported does not depend on hash order.
        let mut inside: Vec<&Variable> = inside.into_iter().collect();
        inside.sort_unstable();
        for var in inside {
            if outside.contains(var) {
                if !enclosing.contains(var) {
                    return Err(ParseError::UngroundedAggregateVariable {
                        span: aggregate.span(),
                        rule_span: rule.span(),
                        var: var.clone(),
                    });
                }
            } else if !own.contains(var) {
                return Err(ParseError::UnboundAggregateVariable {
                    span: aggregate.span(),
                    rule_span: rule.span(),
                    var: var.clone(),
                });
            }
        }

        if let Some(target) = aggregate.target() {
            let vars = target.vars();
            if !vars.is_empty() && vars.iter().all(|v| enclosing.contains(*v)) {
                return Err(ParseError::FixedAggregateTarget {
                    span: aggregate.span(),
                    rule_span: rule.span(),
                    target: target.to_string(),
                });
            }
        }

        if counts_at_most_one_match(aggregate, &outside) {
            warn!(
                "Count is always 0 or 1 (`{aggregate}`): only `_` varies in its braces, and \
                 `_` never tells two matches apart. Name the columns to count rows; Souffle \
                 counts rows for a lone atom.\n  Rule: {rule}"
            );
        }

        // The target sits outside the nested aggregates' braces, so a
        // variable it reads is one they share.
        if let Some(target) = aggregate.target() {
            outside.extend(target.vars());
        }
        let mut nested_enclosing = enclosing.clone();
        nested_enclosing.extend(own);
        check_aggregate_vars_bound(rule, aggregate.body(), &outside, &nested_enclosing)?;
    }
    Ok(())
}

/// Returns `true` if `aggregate` is a `count` whose braces hold a `_` in an
/// atom and vary in nothing else: every variable of their atoms is fixed
/// per group, being in `outside`, the variables mentioned outside the
/// aggregate, or set in the braces from fixed ones, by an assignment or by
/// a nested aggregate. As a `_` never tells two matches apart, the count is
/// then 0 or 1. Braces with no `_` are not reported: they test for one row,
/// as a count in Souffle does too. Nor is another operator, whose `_`s
/// beside a variable of the target are the distinct-value idiom:
/// `sum y : T(x, y, _)` adds each `y` once.
fn counts_at_most_one_match(aggregate: &AggregateExpr, outside: &HashSet<&Variable>) -> bool {
    match aggregate.operator() {
        AggregationOperator::Count => {}
        AggregationOperator::Min
        | AggregationOperator::Max
        | AggregationOperator::Sum
        | AggregationOperator::Mean => return false,
    }
    let body = aggregate.body();
    // The variable each nested aggregate binds, with the variables it shares
    // with the rest of the rule: it has one value per binding of them.
    let mut nested: Vec<(&Variable, HashSet<&Variable>)> = Vec::new();
    for (i, predicate) in body.iter().enumerate() {
        let Predicate::Aggregate(inner) = predicate else {
            continue;
        };
        let Some(var) = inner.var() else {
            continue;
        };
        let around = vars_outside(body, i, outside);
        let shared: HashSet<&Variable> = inner
            .vars()
            .into_iter()
            .filter(|v| around.contains(v))
            .collect();
        nested.push((var, shared));
    }
    // `assemble` moves an assignment into the braces when one of their
    // atoms reads its variable: `t = x + 1, count : Edge(t, _)` arrives as
    // `{ Edge(t, _), t = x + 1 }`, where `t` is as fixed as `x`. Lowering
    // binds a nested aggregate to a fresh variable: in
    // `{ @agg_1 = max z : { Edge(x, z) }, m = @agg_1, Edge(m, _) }`,
    // `@agg_1` and so `m` are as fixed as `x`.
    let mut fixed = outside.clone();
    let mut grew = true;
    while grew {
        grew = false;
        for predicate in body {
            let Predicate::Compare(comparison) = predicate else {
                continue;
            };
            if let Some((var, _)) = comparison.as_assignment(|v| fixed.contains(v)) {
                grew |= fixed.insert(var);
            }
        }
        for (var, shared) in &nested {
            if shared.iter().all(|v| fixed.contains(v)) {
                grew |= fixed.insert(var);
            }
        }
    }
    let mut placeholder = false;
    // A nested aggregate answers once per binding of the variables it
    // shares, so only an atom names a variable of the braces' own.
    for predicate in aggregate.body() {
        let Predicate::PositiveAtom(atom) = predicate else {
            continue;
        };
        for arg in atom.arguments() {
            match arg {
                AtomArg::Var(var) if !fixed.contains(var) => return false,
                AtomArg::Var(_) | AtomArg::Const(_) => {}
                AtomArg::Placeholder => placeholder = true,
            }
        }
    }
    placeholder
}

/// Adds every variable `predicate` mentions to `out`; for an aggregate, its
/// target's and body's, not the variable it binds.
fn predicate_vars<'a>(predicate: &'a Predicate, out: &mut HashSet<&'a Variable>) {
    match predicate {
        Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => out.extend(atom.vars()),
        Predicate::Compare(cmp) => out.extend(cmp.vars_set()),
        Predicate::Aggregate(aggregate) => out.extend(aggregate.vars()),
    }
}

/// The variables mentioned outside `body[i]`: in `outside_body`, those the
/// rule mentions outside `body`, or in another predicate of `body`, the
/// variable another aggregate binds included.
fn vars_outside<'a>(
    body: &'a [Predicate],
    i: usize,
    outside_body: &HashSet<&'a Variable>,
) -> HashSet<&'a Variable> {
    let mut outside = outside_body.clone();
    for (j, other) in body.iter().enumerate() {
        if j == i {
            continue;
        }
        predicate_vars(other, &mut outside);
        if let Predicate::Aggregate(other) = other {
            outside.extend(other.var());
        }
    }
    outside
}

/// Checks every head variable against the rule's grounded set
/// ([`FlowLogRule::bound_vars`]).
fn check_head_vars_bound(rule: &FlowLogRule) -> Result<(), ParseError> {
    let bound = rule.bound_vars();
    for arg in rule.head().head_arguments() {
        for var in arg.vars() {
            if !bound.contains(var) {
                return Err(ParseError::UnknownHeadVariable {
                    head_span: rule.head().span(),
                    rule_span: rule.span(),
                    var: var.clone(),
                });
            }
        }
    }
    Ok(())
}

/// Checks every variable of a negated atom or a comparison against `bound`:
/// the rule's grounded set ([`FlowLogRule::bound_vars`]) and the variables
/// its assignments define ([`FlowLogRule::assigned_vars`]). Reports the
/// first unbound one in source order: Datalog's range restriction.
/// Variables inside an aggregate are [`check_aggregate_vars_bound`]'s.
fn check_body_vars_bound(rule: &FlowLogRule, bound: &HashSet<&Variable>) -> Result<(), ParseError> {
    for predicate in rule.rhs() {
        match predicate {
            Predicate::PositiveAtom(_) | Predicate::Aggregate(_) => {}
            Predicate::NegativeAtom(atom) => {
                if let Some(var) = atom.vars().find(|v| !bound.contains(v)) {
                    return Err(ParseError::UnsafeVariable {
                        kind: UnsafePredicateKind::Negation,
                        predicate: format!("!{atom}"),
                        predicate_span: atom.span(),
                        rule_span: rule.span(),
                        var: var.clone(),
                    });
                }
            }
            Predicate::Compare(cmp) => {
                let mut vars = cmp.left().vars().into_iter().chain(cmp.right().vars());
                if let Some(var) = vars.find(|v| !bound.contains(*v)) {
                    return Err(ParseError::UnsafeVariable {
                        kind: UnsafePredicateKind::Comparison,
                        predicate: cmp.to_string(),
                        predicate_span: cmp.span(),
                        rule_span: rule.span(),
                        var: var.clone(),
                    });
                }
            }
        }
    }
    Ok(())
}

/// Rejects a declared mutability on a relation that is not an EDB. Runs
/// after prune, so an orphan it materialized counts as an EDB.
fn check_mutability_on_edbs_only(program: &Program) -> Result<(), ParseError> {
    for rel in program.relations() {
        if let Some(mutability) = rel.mutability()
            && !program.is_edb_relation(rel)
        {
            return Err(ParseError::MutabilityOnDerivedRelation {
                span: rel.span(),
                name: rel.raw_name().to_string(),
                mutability,
            });
        }
    }
    Ok(())
}

/// Rejects SQLite outputs whose dictionary-layout table would replace
/// another object: `X` and `_X` to one database, as `X` is stored in a table
/// named `_X`, which `_X`'s view would replace; and `_SymbolTable`, stored
/// in a table named `__SymbolTable`, the symbol table itself.
fn check_sqlite_outputs_distinct(program: &Program) -> Result<(), ParseError> {
    // Keyed by database and canonical name, as SQLite compares table names
    // without case, and ordered so that the first collision reported is the
    // same whatever the declaration order.
    let mut outputs: BTreeMap<(&str, &str), &Relation> = BTreeMap::new();
    for rel in program.relations() {
        if let Some(OutputSink::Sqlite { filename, .. }) = rel.output_sink() {
            outputs.insert((filename, rel.name()), rel);
        }
    }
    for (&(filename, shadow), rel) in &outputs {
        // The runtime's `intern::dictionary::TABLE`, in canonical case; the
        // grammar admits one leading underscore, so this is the only
        // relation name whose table is the symbol table's.
        if shadow == "_symboltable" {
            return Err(ParseError::SqliteOutputReserved {
                span: rel.span(),
                name: rel.raw_name().to_owned(),
                filename: filename.to_owned(),
            });
        }
        if let Some(name) = shadow.strip_prefix('_')
            && let Some(prior) = outputs.get(&(filename, name))
        {
            return Err(ParseError::SqliteOutputCollision {
                span: rel.span(),
                prior: prior.span(),
                name: prior.raw_name().to_owned(),
                shadow: rel.raw_name().to_owned(),
                filename: filename.to_owned(),
            });
        }
    }
    Ok(())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use tracing_test::traced_test;

    use super::*;
    use crate::assert_err;
    use crate::test_harness::pruned;

    /// Drive `validate` on the pruned program, the rung below this stage.
    fn validated(src: &str) -> Result<(), ParseError> {
        validate(&pruned(src).expect("earlier stages should accept"))
    }

    // --- Aggregate variables ---

    /// Shared declarations for the aggregate variable tests.
    const AGGREGATE_DECLS: &str = "\
        .decl Node(x: int32)\n\
        .decl Edge(x: int32, y: int32)\n\
        .decl Deg(x: int32, c: int32)\n\
        .decl Total(c: int32)\n\
        .input Node(IO=\"file\", filename=\"Node.csv\", delimiter=\",\")\n\
        .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
        .output Deg\n\
        .output Total\n";

    // Cases: rule.
    #[rstest]
    #[case("Deg(x, c) :- Node(x), c = count : { Edge(x, _) }.")]
    #[case("Deg(x, count : Edge(x, _)) :- Node(x).")]
    #[case("Deg(x, s) :- Node(x), s = sum y : { Edge(x, y), y > 0 }.")]
    #[case("Deg(x, d) :- Node(x), c = count : Edge(x, _), d = sum y + c : { Edge(x, y) }.")]
    #[case("Total(c) :- c = count : { Edge(_, _) }.")]
    #[case("Total(c) :- c = count : { Node(x), count : Edge(x, y) > 1 }.")]
    #[case("Deg(x, s) :- Node(x), s = sum count : Edge(y, _) : Edge(x, y).")]
    #[case("Deg(x, c) :- Node(x), c = count : { Edge(x, y), s = sum z : Edge(y, z), s > 0 }.")]
    #[case("Deg(x, s) :- Edge(x, y), s = sum z + y : Edge(x, z).")]
    #[case("Deg(x, s) :- Node(x), s = sum 1 : Edge(x, _).")]
    #[case("Deg(x, c) :- Node(x), c = count : { x > 3 }.")]
    fn aggregates_with_bound_variables_are_accepted(#[case] rule: &str) {
        validated(&format!("{AGGREGATE_DECLS}{rule}\n")).unwrap();
    }

    /// Braces reading no relation and no variable of the rule match
    /// nothing, so there is nothing to aggregate over.
    // Cases: rule.
    #[rstest]
    #[case("Total(c) :- c = count : { 1 < 2 }.")]
    #[case("Total(c) :- c = sum 5 : { 1 < 2 }.")]
    #[case("Total(c) :- c = count : { count : { 1 < 2 } > 0 }.")]
    fn braces_reading_nothing_are_rejected(#[case] rule: &str) {
        assert_err!(
            validated(&format!("{AGGREGATE_DECLS}{rule}\n")),
            ParseError::EmptyAggregateBraces { .. }
        );
    }

    /// A variable the aggregate shares with the rest of the rule selects
    /// its group, so a body around the aggregate must bind it.
    // Cases: rule, var.
    #[rstest]
    #[case("Deg(x, c) :- c = count : { Edge(x, _) }.", "x")]
    #[case("Total(c) :- c = count : { Edge(x, _) }, x > 1.", "x")]
    #[case(
        "Deg(x, a) :- Node(x), a = count : Edge(x, y), b = count : Edge(y, x), a = b.",
        "y"
    )]
    #[case(
        "Total(c) :- c = count : { Node(x), count : Edge(x, y) > 1, count : Edge(y, x) > 1 }.",
        "y"
    )]
    #[case(
        "Total(c) :- c = count : { Node(x), count : Edge(x, y) > 1 }, y > 0.",
        "y"
    )]
    fn a_shared_variable_bound_only_inside_is_rejected(#[case] rule: &str, #[case] expected: &str) {
        assert_err!(
            validated(&format!("{AGGREGATE_DECLS}{rule}\n")),
            ParseError::UngroundedAggregateVariable { var, .. } if var == expected
        );
    }

    /// A target whose every variable is fixed outside the aggregate has one
    /// value per group, so there is nothing to aggregate over.
    // Cases: rule, target.
    #[rstest]
    #[case("Deg(x, s) :- Edge(x, y), s = sum y : Edge(x, y).", "y")]
    #[case("Deg(x, s) :- Edge(x, y), s = sum y : Edge(x, _).", "y")]
    #[case("Deg(x, s) :- Edge(x, y), s = sum y * 2 : Edge(x, y).", "y * 2")]
    #[case("Total(c) :- c = count : { Edge(x, y), sum y : Edge(x, y) > 0 }.", "y")]
    fn a_target_fixed_outside_the_aggregate_is_rejected(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        assert_err!(
            validated(&format!("{AGGREGATE_DECLS}{rule}\n")),
            ParseError::FixedAggregateTarget { target, .. } if target == expected
        );
    }

    /// A variable local to the aggregate takes its values from the
    /// aggregate's own body, so it must bind it.
    // Cases: rule, var.
    #[rstest]
    #[case("Deg(x, s) :- Node(x), s = sum y : { Edge(x, _) }.", "y")]
    #[case("Deg(x, c) :- Node(x), c = count : { Edge(x, _), z > 1 }.", "z")]
    #[case("Total(c) :- c = count : { Node(x), count : Edge(x, y) > y }.", "y")]
    #[case("Total(c) :- c = count : { Node(x), sum z : Edge(x, _) > 1 }.", "z")]
    fn a_local_variable_no_atom_binds_is_rejected(#[case] rule: &str, #[case] expected: &str) {
        assert_err!(
            validated(&format!("{AGGREGATE_DECLS}{rule}\n")),
            ParseError::UnboundAggregateVariable { var, .. } if var == expected
        );
    }

    // --- Counts of at most one match ---
    //
    // `traced_test` comes before `rstest`, so it instruments the body the
    // cases share. It scopes the log by test function, so the cases of one
    // table share a log: a case that warns looks for its own aggregate, and
    // one that must not warn can be failed by a sibling that does.

    /// A three-column relation, for the distinct-value idiom `T(x, y, _)`.
    const TRIPLE_DECL: &str = "\
        .decl T(x: int32, y: int32, z: int32)\n\
        .input T(IO=\"file\", filename=\"T.csv\", delimiter=\",\")\n";

    /// A count in whose braces only `_` varies is 0 or 1, so it warns,
    /// naming the aggregate.
    // Cases: rule, aggregate.
    #[traced_test]
    #[rstest]
    #[case(
        "Deg(x, c) :- Node(x), c = count : { Edge(x, _) }.",
        "@agg_0 = count : { Edge(x, _) }"
    )]
    #[case(
        "Total(c) :- c = count : { Edge(_, _) }.",
        "@agg_0 = count : { Edge(_, _) }"
    )]
    #[case(
        "Deg(t, c) :- Node(x), t = x + 1, c = count : Edge(t, _).",
        "@agg_0 = count : { Edge(t, _), t = x + 1 }"
    )]
    #[case(
        "Deg(x, c) :- Node(x), c = count : { Edge(t, _), Edge(u, _), u = t + 1, t = x + 1 }.",
        "@agg_0 = count : { Edge(t, _), Edge(u, _), u = t + 1, t = x + 1 }"
    )]
    #[case(
        "Deg(x, c) :- Node(x), c = count : { m = max z : Edge(x, z), Edge(m, _) }.",
        "@agg_0 = count : { @agg_1 = max z : { Edge(x, z) }, m = @agg_1, Edge(m, _) }"
    )]
    fn a_count_in_whose_braces_only_a_placeholder_varies_warns(
        #[case] rule: &str,
        #[case] expected: &str,
    ) {
        validated(&format!("{AGGREGATE_DECLS}{rule}\n")).unwrap();
        assert!(logs_contain(&format!(
            "Count is always 0 or 1 (`{expected}`)"
        )));
    }

    /// Each count is judged by its own braces: the inner one, keyed by the
    /// `x` the outer braces bind, is 0 or 1, while the outer one counts
    /// those `x`s, a `_` beside them included. Only the inner one warns.
    #[test]
    #[traced_test]
    fn only_the_inner_count_warns_when_the_outer_braces_bind_its_key() {
        let rule = "Total(c) :- c = count : { Edge(x, _), count : Edge(_, x) > 1 }.";
        validated(&format!("{AGGREGATE_DECLS}{rule}\n")).unwrap();
        assert!(logs_contain(
            "Count is always 0 or 1 (`@agg_1 = count : { Edge(_, x) }`)"
        ));
        assert!(!logs_contain("Count is always 0 or 1 (`@agg_0 ="));
    }

    /// A count whose braces name a variable that varies counts its
    /// distinct values, a `_` beside it included, so it does not warn.
    // Cases: rule.
    #[traced_test]
    #[rstest]
    #[case("Deg(x, c) :- Node(x), c = count : { Edge(x, y) }.")]
    #[case("Deg(x, c) :- Node(x), c = count : T(x, y, _).")]
    #[case("Deg(x, c) :- Node(x), c = count : { Edge(x, z), Edge(z, _) }.")]
    #[case("Deg(x, c) :- Node(x), c = count : { Edge(t, _), t > x }.")]
    #[case("Total(c) :- c = count : { Edge(m, _), max z : Edge(m, z) = m }.")]
    fn a_count_whose_braces_name_a_varying_variable_does_not_warn(#[case] rule: &str) {
        validated(&format!("{AGGREGATE_DECLS}{TRIPLE_DECL}{rule}\n")).unwrap();
        assert!(!logs_contain("Count is always 0 or 1"));
    }

    /// Braces with no `_` test for one row, as a count in Souffle does too,
    /// so they do not warn.
    #[test]
    #[traced_test]
    fn a_count_whose_braces_hold_no_placeholder_does_not_warn() {
        let rule = "Deg(x, c) :- Node(x), c = count : { Edge(x, 1) }.";
        validated(&format!("{AGGREGATE_DECLS}{rule}\n")).unwrap();
        assert!(!logs_contain("Count is always 0 or 1"));
    }

    /// Another operator folds a target: a `_` beside the target's variables
    /// is the distinct-value idiom, and min and max answer alike however
    /// many matches repeat a value. None warns.
    // Cases: rule.
    #[traced_test]
    #[rstest]
    #[case("Deg(x, s) :- Node(x), s = sum y : T(x, y, _).")]
    #[case("Deg(x, m) :- Node(x), m = min y : T(x, y, _).")]
    #[case("Deg(x, m) :- Node(x), m = max y : T(x, y, _).")]
    #[case("Deg(x, m) :- Node(x), m = min 1 : Edge(x, _).")]
    fn an_aggregate_other_than_count_does_not_warn(#[case] rule: &str) {
        validated(&format!("{AGGREGATE_DECLS}{TRIPLE_DECL}{rule}\n")).unwrap();
        assert!(!logs_contain("Count is always 0 or 1"));
    }

    // --- Head variables ---

    #[test]
    fn head_variable_not_bound_in_body_is_rejected() {
        let src = "\
            .decl Person(id: int32, name: string)\n\
            .decl Greeting(name: string, salutation: string)\n\
            .input Person(IO=\"file\", filename=\"Person.csv\", delimiter=\",\")\n\
            .output Greeting\n\
            Greeting(name, salutation) :- Person(id, name).\n";
        assert_err!(
            validated(src),
            ParseError::UnknownHeadVariable { var, .. } if var == "salutation"
        );
    }

    #[test]
    fn head_variable_bound_only_under_negation_is_rejected() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl Out(x: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- Edge(y, z), !Edge(x, y).\n";
        assert_err!(
            validated(src),
            ParseError::UnknownHeadVariable { var, .. } if var == "x"
        );
    }

    #[test]
    fn bound_head_variables_are_accepted() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl Out(x: int32, y: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(y, x) :- Edge(x, y).\n";
        validated(src).expect("bound head variables should validate");
    }

    // --- Body variables ---

    /// Shared declarations for the body variable tests.
    const BODY_DECLS: &str = "\
        .decl Person(id: int32, name: string)\n\
        .decl Blocked(id: int32)\n\
        .decl Edge(x: int32, y: int32)\n\
        .decl Safe(name: string)\n\
        .decl Reach(x: int32)\n\
        .extern fn is_positive(n: int32) -> bool\n\
        .input Person(IO=\"file\", filename=\"Person.csv\", delimiter=\",\")\n\
        .input Blocked(IO=\"file\", filename=\"Blocked.csv\", delimiter=\",\")\n\
        .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
        .output Safe\n\
        .output Reach\n";

    /// A variable of a negated atom or a comparison, a UDF filter
    /// included, must be bound by a positive atom; the first unbound one in
    /// source order is reported, with the predicate it sits in.
    // Cases: rule, kind, predicate, var.
    #[rstest]
    #[case(
        "Safe(name) :- Person(id, name), !Blocked(other).",
        UnsafePredicateKind::Negation,
        "!Blocked(other)",
        "other"
    )]
    #[case(
        "Reach(x) :- Edge(x, y), z > 5.",
        UnsafePredicateKind::Comparison,
        "z > 5",
        "z"
    )]
    #[case(
        "Reach(x) :- Edge(x, y), is_positive(z) = True.",
        UnsafePredicateKind::Comparison,
        "is_positive(z) = True",
        "z"
    )]
    #[case(
        "Reach(x) :- Edge(x, y), z > w + 5.",
        UnsafePredicateKind::Comparison,
        "z > w + 5",
        "z"
    )]
    #[case(
        "Reach(x) :- Edge(x, _), t = z + 1, !Blocked(t).",
        UnsafePredicateKind::Comparison,
        "t = z + 1",
        "t"
    )]
    fn an_unbound_variable_in_a_body_predicate_is_rejected(
        #[case] rule: &str,
        #[case] expected_kind: UnsafePredicateKind,
        #[case] expected_predicate: &str,
        #[case] expected_var: &str,
    ) {
        assert_err!(
            validated(&format!("{BODY_DECLS}{rule}\n")),
            ParseError::UnsafeVariable { kind, predicate, var, .. }
                if *kind == expected_kind && predicate == expected_predicate && var == expected_var
        );
    }

    /// Positive atoms and aggregates bind, and an assignment of a value over
    /// what they bind defines a variable for a negated atom: a negated atom
    /// or a comparison may read any of them.
    // Cases: rule.
    #[rstest]
    #[case("Reach(x) :- Edge(x, y), !Blocked(y), y > 5.")]
    #[case("Reach(x) :- Edge(x, _), c = count : Edge(x, _), c > 2.")]
    #[case("Reach(x) :- Edge(x, y), t = x + y, !Blocked(t).")]
    fn variables_bound_by_atoms_aggregates_or_assignments_are_safe(#[case] rule: &str) {
        validated(&format!("{BODY_DECLS}{rule}\n")).unwrap();
    }

    // --- Bodies of only tests ---

    /// A body of negated atoms and comparisons alone derives its head once
    /// when its tests hold, as Souffle does.
    // Cases: body.
    #[rstest]
    #[case("!Blocked(1)")]
    #[case("\"a\" < \"b\"")]
    fn a_body_of_only_tests_is_accepted(#[case] body: &str) {
        validated(&format!("{BODY_DECLS}Reach(1) :- {body}.\n")).unwrap();
    }

    /// Nothing in a body of only tests binds a variable, so a test reading
    /// one is still unsafe.
    #[test]
    fn a_variable_in_a_body_of_only_tests_is_unbound() {
        assert_err!(
            validated(&format!("{BODY_DECLS}Reach(1) :- !Blocked(x).\n")),
            ParseError::UnsafeVariable { var, .. } if var == "x"
        );
    }

    // --- Mutability ---

    /// Only an EDB may declare how it changes; a relation that only rules
    /// derive has its mutability inferred.
    #[test]
    fn mutability_on_a_derived_relation_is_rejected() {
        assert_err!(
            validated(
                ".decl E(x: number) .input E .decl R(x: number) mutable .output R R(x) :- E(x).",
            ),
            ParseError::MutabilityOnDerivedRelation { name, .. } if name == "R"
        );
    }

    // --- SQLite output names ---

    const SHADOWED_OUTPUTS: &str = "\
        .decl X(a: string) .input X \
        .decl _X(a: string) _X(a) :- X(a). \
        .output X(IO=\"sqlite\", filename=\"one.sqlite\")";

    #[test]
    fn sqlite_outputs_x_and_underscore_x_to_one_database_are_rejected() {
        let src = format!("{SHADOWED_OUTPUTS} .output _X(IO=\"sqlite\", filename=\"one.sqlite\")");
        assert_err!(
            validated(&src),
            ParseError::SqliteOutputCollision { name, shadow, filename, .. }
                if name == "X" && shadow == "_X" && filename == "one.sqlite"
        );
    }

    #[test]
    fn sqlite_outputs_x_and_underscore_x_to_different_databases_are_accepted() {
        let src = format!("{SHADOWED_OUTPUTS} .output _X(IO=\"sqlite\", filename=\"two.sqlite\")");
        validated(&src).expect("distinct databases do not collide");
    }

    #[test]
    fn sqlite_output_named_symbol_table_is_rejected() {
        let src = "\
            .decl X(a: string) .input X \
            .decl _SymbolTable(a: string) _SymbolTable(a) :- X(a). \
            .output _SymbolTable(IO=\"sqlite\", filename=\"one.sqlite\")";
        assert_err!(
            validated(src),
            ParseError::SqliteOutputReserved { name, filename, .. }
                if name == "_SymbolTable" && filename == "one.sqlite"
        );
    }

    #[test]
    fn text_output_named_symbol_table_is_accepted() {
        let src = "\
            .decl X(a: string) .input X \
            .decl _SymbolTable(a: string) _SymbolTable(a) :- X(a). \
            .output _SymbolTable";
        validated(src).expect("only SQLite stores a symbol table");
    }

    /// A relation with both an `.input` and rules is an EDB, so it may
    /// declare a mutability.
    #[test]
    fn mutability_on_an_input_with_rules_is_accepted() {
        validated(
            ".decl E(x: number) mutable .input E .decl S(x: number) .input S \
             .output E E(x) :- S(x).",
        )
        .unwrap();
    }

    // --- Anonymous variables ---

    /// Shared declarations for the anonymous variable tests.
    const PAIR_DECLS: &str = "\
        .type Pair = (a: number, b: number)\n\
        .decl In(x: number, y: number)\n\
        .decl P(p: Pair)\n\
        .decl Out(x: number)\n\
        .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
        .output Out\n\
        .output P\n\
        P(p) :- In(x, y), p = (x, y).\n";

    /// A `_` is a variable nothing else names: in a head it has no value.
    #[test]
    fn an_anonymous_head_variable_is_unknown() {
        assert_err!(
            validated(&format!("{PAIR_DECLS}P((x, _)) :- In(x, _).\n")),
            ParseError::UnknownHeadVariable {
                var: Variable::Anonymous(_),
                ..
            }
        );
    }

    /// In a comparison that defines nothing, a `_` is unsafe like any
    /// unbound variable.
    #[test]
    fn an_anonymous_variable_in_a_test_is_unsafe() {
        assert_err!(
            validated(&format!(
                "{PAIR_DECLS}Out(x) :- P(p), In(x, _), p != (_, _).\n"
            )),
            ParseError::UnsafeVariable {
                var: Variable::Anonymous(_),
                ..
            }
        );
    }
}
