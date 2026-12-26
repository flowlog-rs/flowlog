//! Semantic validation: the final pipeline stage, rejecting rules and
//! declarations that parse and type-check but are semantically broken. Each
//! check's rule is documented on the [`ParseError`] variant it raises:
//!
//! - no aggregate needs its own value;
//! - an aggregate's braces read a relation or a variable of the rule;
//! - every variable an aggregate reads is bound: one it shares with the
//!   rest of the rule by a body around it, a local one by its own body,
//!   and the target reads at least one local;
//! - every head variable is bound;
//! - every variable of a negated atom or a comparison is bound (range
//!   restriction);
//! - only an EDB declares a mutability;
//! - no input holds an algebraic data type with a variant that has
//!   fields, which the runtime cannot read yet;
//! - no two SQLite outputs of one database are named `X` and `_X`, and
//!   none is named `_SymbolTable`.
//!
//! Covers every rule, loop-block rules included. The variable checks rely
//! on `assemble`'s substitution pass having already eliminated `x = expr`
//! assignments but those a negated atom reads: after it, positive body
//! atoms, aggregates, and those assignments are the only binders left.

use std::collections::BTreeMap;
use std::collections::HashSet;

use crate::DataType;
use crate::OutputSink;
use crate::Relation;
use crate::ast::AggregateExpr;
use crate::ast::FlowLogRule;
use crate::ast::Predicate;
use crate::ast::Variable;
use crate::ast::VariantExpr;
use crate::error::ParseError;
use crate::error::UnsafePredicateKind;
use crate::program::Program;

/// Rejects semantically broken rules and declarations; see the module docs
/// for the checks.
pub(crate) fn validate(program: &Program) -> Result<(), ParseError> {
    for rule in program.rules() {
        // A cycle first: an aggregate that reads its own variable is better
        // explained as needing its own value than as reading a variable
        // that nothing binds.
        check_aggregates_acyclic(rule.rhs())?;
        // Aggregates before the head: a head variable bound only inside one
        // is better explained as a shared variable than as an unbound one.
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
    check_no_fielded_adt_inputs(program)?;
    check_sqlite_outputs_distinct(program)?;
    Ok(())
}

/// Checks each aggregate in `body`, nested ones included: its braces read
/// a relation or a variable, and its variables are bound. One the
/// aggregate shares with the rest of the rule is fixed outside it, so a
/// body around it must bind it, the rule's or an enclosing aggregate's, or
/// the braces must assign it a value that such a body fixes. One local to
/// the aggregate must be bound by its own body. The target must read a
/// local variable, else it has one value per group.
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
            outside.extend(other.vars());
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
                inside.extend(inner.vars());
            }
        }
        let own = aggregate.bound_vars();
        let assigned = aggregate.assigned_vars(enclosing);

        // Sorted so the variable reported does not depend on hash order.
        let mut inside: Vec<&Variable> = inside.into_iter().collect();
        inside.sort_unstable();
        for var in inside {
            if outside.contains(var) {
                if !enclosing.contains(var) && !assigned.contains(var) {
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

/// Checks that the aggregates of `body`, and those nested in each, can be
/// computed one after another: none reads itself, directly or through others.
fn check_aggregates_acyclic(body: &[Predicate]) -> Result<(), ParseError> {
    let mut waiting: Vec<&AggregateExpr> = Vec::new();
    for predicate in body {
        if let Predicate::Aggregate(aggregate) = predicate {
            check_aggregates_acyclic(aggregate.body())?;
            waiting.push(aggregate);
        }
    }
    // Drop each that reads none still waiting, until every one left reads
    // another of them or itself.
    loop {
        let before = waiting.len();
        let vars: HashSet<&Variable> = waiting.iter().filter_map(|agg| agg.var()).collect();
        waiting.retain(|agg| !agg.vars().is_disjoint(&vars));
        if waiting.len() == before {
            break;
        }
    }
    // Going from one to one it reads therefore never ends, and the first met
    // twice closes a cycle.
    let mut passed: Vec<&AggregateExpr> = Vec::new();
    let mut next = waiting.first().copied();
    while let Some(aggregate) = next {
        if let Some(start) = passed.iter().position(|agg| agg.var() == aggregate.var()) {
            let through = &passed[start + 1..];
            return Err(ParseError::AggregateCycle {
                span: aggregate.span(),
                through: through.iter().map(|agg| agg.span()).collect(),
            });
        }
        passed.push(aggregate);
        let read = aggregate.vars();
        next = waiting
            .iter()
            .copied()
            .find(|agg| agg.var().is_some_and(|var| read.contains(var)));
    }
    Ok(())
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
                    if let Some((variant, var)) = unbound_in_variant(rule.rhs(), var, bound) {
                        return Err(ParseError::UnboundNegatedVariant {
                            variant: variant.to_string(),
                            variant_span: variant.span(),
                            rule_span: rule.span(),
                            var: var.clone(),
                        });
                    }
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
                    // Rule construction made the comparison of a value in a
                    // pattern, so the value is what the rule wrote.
                    let (kind, predicate) = match cmp.as_hoisted_value() {
                        Some((_, value)) => {
                            (UnsafePredicateKind::PatternArgument, value.to_string())
                        }
                        None => (UnsafePredicateKind::Comparison, cmp.to_string()),
                    };
                    return Err(ParseError::UnsafeVariable {
                        kind,
                        predicate,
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

/// The variant that `var`, an unbound argument of a negated atom, was
/// written as, and the first variable in it that `bound` lacks. Rule
/// construction moved the variant out of the atom, into `var = variant`
/// in `body` ([`as_hoisted_value`]). `None` for a variable the rule
/// itself names.
///
/// [`as_hoisted_value`]: crate::ComparisonExpr::as_hoisted_value
fn unbound_in_variant<'rule>(
    body: &'rule [Predicate],
    var: &Variable,
    bound: &HashSet<&Variable>,
) -> Option<(&'rule VariantExpr, &'rule Variable)> {
    let variant = body.iter().find_map(|predicate| match predicate {
        Predicate::Compare(cmp) => cmp
            .as_hoisted_value()
            .filter(|(hoisted, _)| *hoisted == var)
            .and_then(|(_, value)| value.as_variant()),
        Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) | Predicate::Aggregate(_) => None,
    })?;
    let unbound = variant.vars().into_iter().find(|v| !bound.contains(*v))?;
    Some((variant, unbound))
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

/// Rejects an `.input` relation with a column of an algebraic data type
/// one of whose variants has fields, wherever in the column's type it
/// sits. A relation the program's own rules fill may hold one.
// TODO: remove with `ParseError::AdtFieldsInput` once flowlog-runtime
// decodes a variant's fields from a file's cell, a shell's tuple, and a
// SQLite column.
fn check_no_fielded_adt_inputs(program: &Program) -> Result<(), ParseError> {
    let adt_decls = program.adts();
    let has_fields = |scalar: &DataType| {
        let DataType::Adt(name) = scalar else {
            return false;
        };
        adt_decls.get(name).is_some_and(|adt| !adt.is_fieldless())
    };
    let inputs = program.relations().iter().filter(|rel| rel.has_input());
    for rel in inputs {
        for attribute in rel.attributes() {
            if attribute.data_type().any_scalar(adt_decls, &has_fields) {
                return Err(ParseError::AdtFieldsInput {
                    span: attribute.type_span(),
                    relation: rel.raw_name().to_string(),
                    column: attribute.name().to_string(),
                });
            }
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
    use flowlog_common::Span;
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

    /// A `_` of a pattern leaves a test of its field in the braces, so they
    /// read the tuple they take apart.
    #[test]
    fn braces_reading_a_tuple_of_the_rule_by_placeholders_alone_are_accepted() {
        validated(
            ".type Pair = (a: int32, b: int32)\n\
             .decl Node(x: int32)\n\
             .decl Pairs(p: Pair)\n\
             .decl Total(c: int32)\n\
             .input Node(IO=\"file\", filename=\"Node.csv\", delimiter=\",\")\n\
             .output Total\n\
             Pairs((x, x)) :- Node(x).\n\
             Total(c) :- Pairs(p), c = count : { p = (_, _) }.\n",
        )
        .unwrap();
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

    /// The error marks the first aggregate of the cycle and, as `through`,
    /// the others, and no aggregate that only reads one of them. Nothing
    /// else has to read the aggregate.
    // Cases: rule, marked, through.
    #[rstest]
    #[case::reading_itself_in_its_target(
        "Total(a) :- a = min a + x : Node(x).",
        "min a + x : Node(x)",
        &[]
    )]
    #[case::reading_itself_in_its_target_alone(
        "Total(1) :- a = min a + x : Node(x).",
        "min a + x : Node(x)",
        &[]
    )]
    #[case::reading_itself_in_its_braces_alone(
        "Total(1) :- a = count : { Node(x), x > a }.",
        "count : { Node(x), x > a }",
        &[]
    )]
    #[case::reading_itself_in_a_tuple(
        "Total(a) :- a = min (a, x) : Node(x).",
        "min (a, x) : Node(x)",
        &[]
    )]
    #[case::reading_itself_in_its_braces(
        "Total(a) :- a = count : { Node(x), x > a }.",
        "count : { Node(x), x > a }",
        &[]
    )]
    #[case::reading_itself_in_nested_braces(
        "Total(a) :- a = count : { Node(x), count : { Edge(x, y), y > a } > 0 }.",
        "count : { Node(x), count : { Edge(x, y), y > a } > 0 }",
        &[]
    )]
    #[case::reading_each_other(
        "Total(1) :- a = min b + x : Node(x), b = max a + y : Node(y).",
        "min b + x : Node(x)",
        &["max a + y : Node(y)"]
    )]
    #[case::nested_and_reading_each_other(
        "Total(c) :- c = count : { Node(z), a = min b + x : Node(x), b = max a + y : Node(y) }.",
        "min b + x : Node(x)",
        &["max a + y : Node(y)"]
    )]
    #[case::read_by_one_outside_the_cycle(
        "Total(c) :- c = sum a + z : Node(z), a = min b + x : Node(x), b = max a + y : Node(y).",
        "min b + x : Node(x)",
        &["max a + y : Node(y)"]
    )]
    fn an_aggregate_that_needs_its_own_value_is_rejected(
        #[case] rule: &str,
        #[case] marked: &str,
        #[case] expected: &[&str],
    ) {
        let src = format!("{AGGREGATE_DECLS}{rule}\n");
        let text = |span: &Span| src[span.range()].trim_end();
        let err = validated(&src).expect_err("the rule has a cycle");
        let ParseError::AggregateCycle { span, through } = &err else {
            panic!("got {err:?}");
        };
        assert_eq!(text(span), marked);
        assert_eq!(through.iter().map(text).collect::<Vec<_>>(), expected);
    }

    /// One aggregate may read another, wherever the two are written.
    // Cases: rule.
    #[rstest]
    #[case::written_before("Total(a) :- b = max y : Node(y), a = min b + x : Node(x).")]
    #[case::written_after("Total(a) :- a = min b + x : Node(x), b = max y : Node(y).")]
    #[case::read_twice(
        "Total(c) :- a = max y : Node(y), b = min a + x : Node(x), c = sum a + b + z : Node(z)."
    )]
    fn an_aggregate_that_reads_another_is_accepted(#[case] rule: &str) {
        validated(&format!("{AGGREGATE_DECLS}{rule}\n")).unwrap();
    }

    /// A name that only sibling aggregates use is a variable of each, which
    /// each has to bind.
    // Cases: rule.
    #[rstest]
    #[case::in_the_rule(
        "Deg(x, a) :- Node(x), a = count : Edge(x, y), b = count : Edge(y, x), a = b."
    )]
    #[case::in_an_aggregate(
        "Total(c) :- c = count : { Node(x), count : Edge(x, y) > 1, count : Edge(y, x) > 1 }."
    )]
    #[case::as_targets("Total(a) :- a = sum y : Node(y), b = sum y : Edge(_, y), a = b.")]
    #[case::computed_in_one(
        "Total(a) :- a = sum y : { Node(x), y = x + 1 }, b = sum y : Edge(_, y), a = b."
    )]
    fn a_name_of_sibling_aggregates_is_accepted(#[case] rule: &str) {
        validated(&format!("{AGGREGATE_DECLS}{rule}\n")).unwrap();
    }

    /// A variable the aggregate shares with the rest of the rule selects
    /// its group, so a body around the aggregate must bind it.
    // Cases: rule, var.
    #[rstest]
    #[case("Deg(x, c) :- c = count : { Edge(x, _) }.", "x")]
    #[case("Total(c) :- c = count : { Edge(x, _) }, x > 1.", "x")]
    #[case(
        "Total(c) :- c = count : { Node(x), count : Edge(x, y) > 1 }, y > 0.",
        "y"
    )]
    #[case::assigned_in_one_of_two(
        "Deg(a, b) :- Node(x), a = count : { Edge(k, _), k = x + 1 }, b = count : Edge(_, k), \
         k > 0.",
        "k"
    )]
    #[case::assigned_a_value_of_the_braces(
        "Total(a) :- a = count : { Edge(k, y), k = y + 1 }, k > 0.",
        "k"
    )]
    #[case::read_by_a_cast(
        "Total(a) :- Node(x), a = count : { Node(y), x = as(k, int32) }, k > 0.",
        "k"
    )]
    fn a_shared_variable_bound_only_inside_is_rejected(#[case] rule: &str, #[case] expected: &str) {
        assert_err!(
            validated(&format!("{AGGREGATE_DECLS}{rule}\n")),
            ParseError::UngroundedAggregateVariable { var, .. } if var == expected
        );
    }

    /// A variable the rule assigns a computed value is fixed outside every
    /// aggregate that reads it, however many do.
    // Cases: rule.
    #[rstest]
    #[case::in_one("Deg(x, c) :- Node(x), k = x + 1, c = count : Edge(k, _).")]
    #[case::in_siblings(
        "Deg(a, b) :- Node(x), k = x + 1, a = count : Edge(k, _), b = count : Edge(_, k)."
    )]
    #[case::in_siblings_an_aggregate_holds(
        "Total(c) :- c = count : \
         { Node(x), k = x + 1, count : Edge(k, _) > 0, count : Edge(_, k) > 0 }."
    )]
    #[case::in_an_aggregate_and_one_it_holds(
        "Total(c) :- Node(x), k = x + 1, c = count : { Edge(k, _), count : Edge(_, k) > 0 }."
    )]
    #[case::in_an_aggregate_and_a_negated_atom(
        "Deg(x, c) :- Node(x), k = x + 1, !Node(k), c = count : Edge(k, _)."
    )]
    fn aggregates_that_read_an_assigned_variable_are_accepted(#[case] rule: &str) {
        validated(&format!("{AGGREGATE_DECLS}{rule}\n")).unwrap();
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
    #[case::bound_by_a_sibling(
        "Total(a) :- a = count : { Node(x), z > 1 }, b = count : Node(z), a = b.",
        "z"
    )]
    #[case::read_by_a_cast_in_siblings(
        "Deg(a, b) :- Node(x), a = count : { Node(y), x = as(k, int32) }, \
         b = count : { Node(z), x = as(k, int32) }.",
        "k"
    )]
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
        "Reach(x) :- Edge(x, _), x = as(z, int32).",
        UnsafePredicateKind::Comparison,
        "x = as(z, int32)",
        "z"
    )]
    #[case(
        "Reach(x) :- Edge(x, y), p = (x, y), p = (as(z, int32), y).",
        UnsafePredicateKind::Comparison,
        "x = as(z, int32)",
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

    /// The program of `BODY_DECLS` with `Held`, a relation of `Val`s,
    /// that ends in `rule`.
    fn held_program(rule: &str) -> String {
        format!(
            ".type Val = Top {{}} | Cst {{ v: int32 }}\n\
             .decl Held(v: Val)\n\
             Held($Cst(x)) :- Edge(x, _).\n\
             {BODY_DECLS}{rule}\n"
        )
    }

    /// A variant in a negated atom is a value to look up, so a `_` or a
    /// variable in it that nothing binds is reported as the rule wrote it,
    /// not as the variable that took the variant's place.
    // Cases: negated atom, variant, var.
    #[rstest]
    #[case::a_placeholder("!Held($Cst(_))", "$Cst(_)", Variable::Anonymous(0))]
    #[case::an_unbound_variable("!Held($Cst(other))", "$Cst(other)", Variable::from("other"))]
    fn an_unbound_variable_of_a_negated_variant_is_rejected(
        #[case] negated: &str,
        #[case] expected_variant: &str,
        #[case] expected_var: Variable,
    ) {
        let src = held_program(&format!("Reach(x) :- Edge(x, _), {negated}."));
        assert_err!(
            validated(&src),
            ParseError::UnboundNegatedVariant { variant, var, .. }
                if variant == expected_variant && *var == expected_var
        );
    }

    /// A variable inside a computed argument of a pattern is read, not
    /// bound, so something else must bind it.
    // Cases: argument.
    #[rstest]
    #[case::an_expression("z + 1")]
    #[case::a_cast("as(z, int32)")]
    fn an_unbound_variable_a_pattern_only_reads_is_rejected(#[case] argument: &str) {
        let src = held_program(&format!("Reach(x) :- Edge(x, _), Held($Cst({argument}))."));
        assert_err!(
            validated(&src),
            ParseError::UnsafeVariable { kind, predicate, var, .. }
                if *kind == UnsafePredicateKind::PatternArgument
                    && predicate == argument
                    && var == "z"
        );
    }

    /// A pattern in an atom binds the variables it names as the atom's own
    /// arguments do, so a name two sibling aggregates each bind through one
    /// is a variable of each.
    #[test]
    fn a_name_sibling_aggregates_bind_through_patterns_is_accepted() {
        let rule = "Reach(x) :- Edge(x, _), a = count : { Held($Cst(n)) }, \
                    b = count : { Held($Cst(n)) }, a = b.";
        validated(&held_program(rule)).unwrap();
    }

    /// Positive atoms and aggregates bind, and an assignment of a value over
    /// what they bind defines a variable for a negated atom: a negated atom
    /// or a comparison may read any of them.
    // Cases: rule.
    #[rstest]
    #[case("Reach(x) :- Edge(x, y), !Blocked(y), y > 5.")]
    #[case("Reach(x) :- Edge(x, _), c = count : Edge(x, _), c > 2.")]
    #[case("Reach(x) :- Edge(x, y), t = x + y, !Blocked(t).")]
    #[case("Reach(x) :- Edge(x, y), t = as(x, int32), !Blocked(t).")]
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

    // --- Algebraic data types ---

    /// The directive that reads [`adt_program`]'s relation `R` from a file.
    const INPUT_R: &str = ".input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")";

    /// The program whose relation `R` holds a `column_type`, with
    /// `directive` beside its declaration.
    fn adt_program(column_type: &str, directive: &str) -> String {
        format!(
            ".type Sign = Neg {{}} | Pos {{}}\n\
             .type Val = Top {{}} | Cst {{ v: int32 }}\n\
             .type Wrap = W {{ inner: Val }}\n\
             .decl R(x: int32, c: {column_type})\n\
             {directive}\n\
             .output R\n\
             R(x, c) :- R(x, c).\n"
        )
    }

    #[rstest]
    #[case::alone("Val")]
    #[case::in_another_adt("Wrap")]
    fn an_input_holding_an_adt_with_fields_is_rejected(#[case] column_type: &str) {
        assert_err!(
            validated(&adt_program(column_type, INPUT_R)),
            ParseError::AdtFieldsInput { relation, column, .. } if relation == "R" && column == "c"
        );
    }

    #[test]
    fn an_input_may_hold_an_adt_without_fields() {
        validated(&adt_program("Sign", INPUT_R)).unwrap();
    }

    #[test]
    fn a_relation_the_program_fills_may_hold_an_adt_with_fields() {
        validated(&adt_program("Val", "")).unwrap();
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
