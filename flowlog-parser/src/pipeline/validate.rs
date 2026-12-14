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
//! - no two outputs write one file, unless both are SQLite outputs, each a
//!   table of the database;
//! - no two SQLite outputs of one database are named `X` and `_X`, and
//!   none is named `_SymbolTable`.
//!
//! Covers every rule, loop-block rules included. The variable checks rely
//! on `assemble`'s substitution pass having already eliminated `x = expr`
//! assignments but those a negated atom reads: after it, positive body
//! atoms, aggregates, and those assignments are the only binders left.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::Path;

use flowlog_common::Span;

use crate::OutputSink;
use crate::Relation;
use crate::ast::FlowLogRule;
use crate::ast::Predicate;
use crate::ast::Variable;
use crate::error::ParseError;
use crate::error::UnsafePredicateKind;
use crate::program::Program;

/// Rejects semantically broken rules and declarations; see the module docs
/// for the checks.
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
    check_output_files_distinct(program)?;
    check_sqlite_outputs_distinct(program)?;
    Ok(())
}

/// Checks each aggregate in `body`, nested ones included: its braces read
/// a relation or a variable, and its variables are bound. One the
/// aggregate shares with the rest of the rule is fixed outside it, so a
/// body around it must bind it: the rule's or an enclosing aggregate's.
/// One local to the aggregate must be bound by its own body. The target
/// must read a local variable, else it has one value per group.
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

/// Adds every variable `predicate` mentions to `out`; for an aggregate, its
/// target's and body's, not the variable it binds.
fn predicate_vars<'a>(predicate: &'a Predicate, out: &mut HashSet<&'a Variable>) {
    match predicate {
        Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => out.extend(atom.vars()),
        Predicate::Compare(cmp) => out.extend(cmp.vars_set()),
        Predicate::Aggregate(aggregate) => out.extend(aggregate.vars()),
    }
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

/// Rejects two outputs that write one file, unless both are SQLite outputs.
/// Files compare by [`OutputSink::path`], so `./out//R.csv` is `out/R.csv`.
/// Runs after prune, so an output pruned for having nothing to derive
/// writes no file and shares none.
fn check_output_files_distinct(program: &Program) -> Result<(), ParseError> {
    let is_sqlite = |rel: &Relation| matches!(rel.output_sink(), Some(OutputSink::Sqlite { .. }));
    let mut writers: BTreeMap<&Path, (&Relation, Span)> = BTreeMap::new();
    for rel in program.relations() {
        let (Some(sink), Some(span)) = (rel.output_sink(), rel.output_span()) else {
            continue;
        };
        if let Some((prior, prior_span)) = writers.insert(sink.path(), (rel, span))
            && !(is_sqlite(prior) && is_sqlite(rel))
        {
            return Err(ParseError::SharedOutputFile {
                span,
                prior: prior_span,
                first: prior.raw_name().to_owned(),
                second: rel.raw_name().to_owned(),
                filename: sink.filename().to_owned(),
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
    // same whatever the declaration order. A database is keyed by its
    // `OutputSink::path`, so `./one.db` and `one.db` are one database.
    let mut outputs: BTreeMap<(&Path, &str), &Relation> = BTreeMap::new();
    for rel in program.relations() {
        if let Some(sink @ OutputSink::Sqlite { .. }) = rel.output_sink() {
            outputs.insert((sink.path(), rel.name()), rel);
        }
    }
    for (&(database, shadow), rel) in &outputs {
        // The runtime's `intern::dictionary::TABLE`, in canonical case; the
        // grammar admits one leading underscore, so this is the only
        // relation name whose table is the symbol table's.
        if shadow == "_symboltable" {
            return Err(ParseError::SqliteOutputReserved {
                span: rel.span(),
                name: rel.raw_name().to_owned(),
                filename: database.display().to_string(),
            });
        }
        if let Some(name) = shadow.strip_prefix('_')
            && let Some(prior) = outputs.get(&(database, name))
        {
            return Err(ParseError::SqliteOutputCollision {
                span: rel.span(),
                prior: prior.span(),
                name: prior.raw_name().to_owned(),
                shadow: rel.raw_name().to_owned(),
                filename: database.display().to_string(),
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

    // --- Output files ---

    /// Returns a program deriving `A` and `B`, written as `outputs` gives.
    fn with_outputs(outputs: &str) -> String {
        format!(
            ".decl In(x: int32) .input In .decl A(x: int32) .decl B(x: int32) \
             A(x) :- In(x). B(x) :- In(x). {outputs}"
        )
    }

    /// The relation declared later is reported against the earlier.
    // Cases: outputs, (first, second).
    #[rstest]
    #[case::the_same_filename(
        r#".output A(filename="r.csv") .output B(filename="r.csv")"#,
        ("A", "B")
    )]
    #[case::a_default_filename(r#".output A .output B(filename="A.csv")"#, ("A", "B"))]
    #[case::a_redundant_spelling(
        r#".output A(filename="./out/r.csv") .output B(filename="out//r.csv")"#,
        ("A", "B")
    )]
    #[case::a_database_then_text(
        r#".output A(IO="sqlite", filename="r.db") .output B(filename="r.db")"#,
        ("A", "B")
    )]
    #[case::text_then_a_database(
        r#".output A(filename="r.db") .output B(IO="sqlite", filename="r.db")"#,
        ("A", "B")
    )]
    #[case::by_two_instances(
        r#".comp W { .decl R(x: int32) R(1). .output R(filename="r.csv") } .init a = W .init b = W"#,
        ("a.R", "b.R")
    )]
    fn two_outputs_writing_one_file_are_rejected(
        #[case] outputs: &str,
        #[case] expected: (&str, &str),
    ) {
        assert_err!(
            validated(&with_outputs(outputs)),
            ParseError::SharedOutputFile { first, second, .. }
                if (first.as_str(), second.as_str()) == expected
        );
    }

    #[test]
    fn sqlite_outputs_may_share_a_database() {
        validated(&with_outputs(
            r#".output A(IO="sqlite", filename="r.db") .output B(IO="sqlite", filename="r.db")"#,
        ))
        .expect("each output is a table of the database");
    }

    /// Prune drops `A`, which derives nothing, so it writes no file.
    #[test]
    fn a_pruned_output_shares_no_file() {
        validated(
            r#".decl A(x: int32) .decl B(x: int32) B(1).
               .output A(filename="r.csv") .output B(filename="r.csv")"#,
        )
        .expect("only `B` writes `r.csv`");
    }

    #[test]
    fn a_shared_output_file_is_reported_at_its_directives() {
        let src = with_outputs(r#".output A(filename="r.csv") .output B(filename="r.csv")"#);
        let Err(ParseError::SharedOutputFile { span, prior, .. }) = validated(&src) else {
            panic!("`A` and `B` both write `r.csv`");
        };
        // A directive's span is the relation name it targets.
        let name_at = |rel: &str| {
            src.find(&format!(".output {rel}("))
                .map(|at| at + ".output ".len())
        };
        assert_eq!(
            (Some(prior.range().start), Some(span.range().start)),
            (name_at("A"), name_at("B"))
        );
    }

    // --- SQLite output names ---

    const SHADOWED_OUTPUTS: &str = "\
        .decl X(a: string) .input X \
        .decl _X(a: string) _X(a) :- X(a). \
        .output X(IO=\"sqlite\", filename=\"one.sqlite\")";

    /// `./one.sqlite` spells `one.sqlite` another way, and the runtime
    /// writes both to one database.
    #[rstest]
    #[case::the_same_filename("one.sqlite")]
    #[case::a_redundant_spelling("./one.sqlite")]
    fn sqlite_outputs_x_and_underscore_x_to_one_database_are_rejected(#[case] database: &str) {
        let src = format!("{SHADOWED_OUTPUTS} .output _X(IO=\"sqlite\", filename=\"{database}\")");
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
