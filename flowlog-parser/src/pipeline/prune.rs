//! Three simplifying passes over the [`Program`]: prune dead components
//! (drop the rules and relations nothing needs), materialize orphans (give
//! a referenced-but-underived relation an empty entry), and drop repeated
//! inline facts. [`prune`] runs all three.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::Span;

use crate::declaration::Relation;
use crate::program::Program;
use crate::warning::ParseWarning;
use crate::warning::PrunedRelation;

/// Prune dead components, materialize orphans, then drop repeated facts.
/// What the first drops is recorded on the program's warnings.
/// Idempotent. Runs after type-check, which pins the literals the fact
/// comparison reads. Demand starts from the `.output` and `.printsize`
/// relations, which assembly guarantees exist.
// Order matters: materialize must run after pruning so it cannot re-add a
// dropped relation.
pub fn prune(program: &mut Program) {
    prune_dead_components(program);
    materialize_orphan_relations(program);
    dedup_inline_facts(program);
}

/// Dependency-map index for a predicate no rule derives (e.g. a pure
/// `.input`); the DFS stops at such an edge.
const NO_TOP_LEVEL_RULE_ID: usize = usize::MAX;

/// The rule indices and predicate names transitively needed by outputs and
/// facts, plus the underived IDBs. Rule indices are into the program's rule
/// list, in source order.
#[must_use]
fn identify_needed_components(
    program: &Program,
) -> ((HashSet<usize>, HashSet<String>), HashSet<String>) {
    let all_rules = &program.rules;

    let mut needed_preds: HashSet<String> = program
        .idbs()
        .into_iter()
        .map(|d| d.name().to_string())
        .collect();

    // Map: head name -> rule indices that derive it.
    let mut head_to_rules: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, r) in all_rules.iter().enumerate() {
        head_to_rules
            .entry(r.head().name().to_string())
            .or_default()
            .push(i);
    }

    // Drop declared-but-underived IDBs (no rule, no facts): always empty, and
    // keeping them only trips downstream codegen.
    let input_relations: HashSet<String> = program
        .relations
        .iter()
        .filter(|r| r.has_input())
        .map(|r| r.name().to_string())
        .collect();
    let underived: Vec<String> = needed_preds
        .iter()
        .filter(|p| {
            !head_to_rules.contains_key(p.as_str())
                && !program.facts.contains_key(p.as_str())
                && !input_relations.contains(p.as_str())
        })
        .cloned()
        .collect();
    for name in &underived {
        needed_preds.remove(name);
    }

    // Seed: rules that define already-needed predicates.
    let mut needed_rules: HashSet<usize> = needed_preds
        .iter()
        .flat_map(|p| head_to_rules.get(p).into_iter().flatten().copied())
        .collect();

    // Dependency map: rule index -> [(dep rule index, predicate name)]; a
    // predicate with no deriving rule uses NO_TOP_LEVEL_RULE_ID.
    let dep_map: HashMap<usize, Vec<(usize, String)>> = all_rules
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let deps = r
                .body_atoms()
                .into_iter()
                .map(|a| a.name())
                .flat_map(|atom_name| {
                    if let Some(ids) = head_to_rules.get(atom_name) {
                        ids.iter()
                            .map(|&id| (id, atom_name.to_string()))
                            .collect::<Vec<_>>()
                    } else {
                        // No top-level rule derives this predicate.
                        vec![(NO_TOP_LEVEL_RULE_ID, atom_name.to_string())]
                    }
                })
                .collect();
            (i, deps)
        })
        .collect();

    // DFS traversal.
    let mut processed: HashSet<usize> = HashSet::new();
    let mut stack: Vec<usize> = needed_rules.iter().copied().collect();

    while let Some(rule_id) = stack.pop() {
        if !processed.insert(rule_id) {
            continue;
        }
        for (dep_rule_id, pred_name) in dep_map.get(&rule_id).into_iter().flatten() {
            needed_preds.insert(pred_name.clone());
            if *dep_rule_id != NO_TOP_LEVEL_RULE_ID && !processed.contains(dep_rule_id) {
                needed_rules.insert(*dep_rule_id);
                stack.push(*dep_rule_id);
            }
        }
    }

    let underived: HashSet<String> = underived.into_iter().collect();
    ((needed_rules, needed_preds), underived)
}

/// Removes dead rules and relations in place, recording what was dropped:
/// a [`ParseWarning::EmptyOutputs`] for the outputs nothing fills, and a
/// [`ParseWarning::DeadComponents`] for what no output needs.
fn prune_dead_components(program: &mut Program) {
    let ((needed_rules, needed_preds), underived) = identify_needed_components(program);

    let pruned = |relation: &Relation| PrunedRelation {
        name: relation.raw_name().to_string(),
        span: relation.span(),
    };
    // A rule kept for another output may still read an output nothing
    // fills: that one stays, so it is not listed as pruned.
    let empty_outputs: Vec<PrunedRelation> = program
        .relations
        .iter()
        .filter(|d| underived.contains(d.name()) && !needed_preds.contains(d.name()))
        .map(pruned)
        .collect();
    let dead_relations: Vec<PrunedRelation> = program
        .relations
        .iter()
        .filter(|d| !needed_preds.contains(d.name()) && !underived.contains(d.name()))
        .map(pruned)
        .collect();
    // A clause with several heads or a disjunction is several rules of one
    // span. It is dead only when all of them are, and is listed once.
    let live_clauses: HashSet<Span> = program
        .rules
        .iter()
        .enumerate()
        .filter(|(i, _)| needed_rules.contains(i))
        .map(|(_, r)| r.span())
        .collect();
    let mut listed: HashSet<Span> = HashSet::new();
    let dead_rules: Vec<Span> = program
        .rules
        .iter()
        .map(|r| r.span())
        .filter(|span| !live_clauses.contains(span) && listed.insert(*span))
        .collect();

    if !empty_outputs.is_empty() {
        program.warnings.push(ParseWarning::EmptyOutputs {
            relations: empty_outputs,
        });
    }
    if !dead_relations.is_empty() || !dead_rules.is_empty() {
        program.warnings.push(ParseWarning::DeadComponents {
            relations: dead_relations,
            rules: dead_rules,
        });
    }

    program
        .relations
        .retain(|d| needed_preds.contains(d.name()));

    // A fact is a derivation, not a demand: facts of pruned relations go
    // with them.
    program.facts.retain(|name, _| needed_preds.contains(name));

    let mut idx = 0usize;
    program.rules.retain(|_| {
        let keep = needed_rules.contains(&idx);
        idx += 1;
        keep
    });

    program
        .facts
        .retain(|rel, _| needed_preds.contains(rel.as_str()));
}

/// Give every orphan an empty fact entry. An orphan is declared and referenced
/// in a rule body but never produced (no rule, no `.input`, no facts); under
/// Souffle semantics it is the empty relation, so codegen gets an empty
/// collection instead of an undefined binding.
fn materialize_orphan_relations(program: &mut Program) {
    let mut produced: HashSet<String> = HashSet::new();
    let mut referenced: HashSet<String> = HashSet::new();
    for rule in &program.rules {
        produced.insert(rule.head().name().to_string());
        for atom in rule.body_atoms() {
            referenced.insert(atom.name().to_string());
        }
    }

    let orphans: Vec<String> = program
        .relations
        .iter()
        .filter(|rel| {
            let name = rel.name();
            referenced.contains(name)
                && !produced.contains(name)
                && !program.facts.contains_key(name)
                && !rel.has_input()
        })
        .map(|rel| rel.name().to_string())
        .collect();
    for name in orphans {
        program.facts.entry(name).or_default();
    }
}

/// Keep each relation's inline facts a set, as in Souffle: a fact written
/// twice, or spelled two ways (`R(1)` and `R(01)`), is one fact, kept at
/// its first position. Type-check has pinned every literal to its
/// canonical spelling, so equal values are equal constants.
fn dedup_inline_facts(program: &mut Program) {
    for rows in program.facts.values_mut() {
        let mut seen = HashSet::new();
        rows.retain(|fact| seen.insert(fact.columns.clone()));
    }
}

#[cfg(test)]
mod tests {
    use crate::Constant;
    use crate::DataType;
    use crate::ParseWarning;
    use crate::PrunedRelation;
    use crate::test_harness::pruned;

    /// Returns the names `relations` lists, in order.
    fn names(relations: &[PrunedRelation]) -> Vec<&str> {
        relations.iter().map(|r| r.name.as_str()).collect()
    }

    /// A relation no output needs is warned about with the rule that
    /// derives it.
    #[test]
    fn dead_relations_and_rules_are_warned_about_together() {
        let program = pruned(
            "
            .decl Src(x: int32)
            .decl Out(x: int32)
            .decl Unused(x: int32)
            Src(1).
            Out(x) :- Src(x).
            Unused(x) :- Src(x).
            .output Out
            ",
        )
        .expect("valid program");
        let [ParseWarning::DeadComponents { relations, rules }] = program.warnings() else {
            panic!("expected one warning, got {:?}", program.warnings());
        };
        assert_eq!(names(relations), ["Unused"]);
        assert_eq!(rules.len(), 1);
    }

    /// A clause with two heads is two rules of one span. With one head
    /// needed the clause is not dead, though the other head's relation is.
    #[test]
    fn a_clause_with_a_needed_head_is_not_a_dead_rule() {
        let program = pruned(
            "
            .decl Src(x: int32)
            .decl Out(x: int32)
            .decl Unused(x: int32)
            Src(1).
            Out(x), Unused(x) :- Src(x).
            .output Out
            ",
        )
        .expect("valid program");
        let [ParseWarning::DeadComponents { relations, rules }] = program.warnings() else {
            panic!("expected one warning, got {:?}", program.warnings());
        };
        assert_eq!(names(relations), ["Unused"]);
        assert!(rules.is_empty(), "{rules:?}");
    }

    /// A dead clause with two heads is two rules, listed as the one clause
    /// the user wrote.
    #[test]
    fn a_dead_clause_with_two_heads_is_listed_once() {
        let program = pruned(
            "
            .decl Src(x: int32)
            .decl Out(x: int32)
            .decl A(x: int32)
            .decl B(x: int32)
            Src(1).
            Out(x) :- Src(x).
            A(x), B(x) :- Src(x).
            .output Out
            ",
        )
        .expect("valid program");
        let [ParseWarning::DeadComponents { relations, rules }] = program.warnings() else {
            panic!("expected one warning, got {:?}", program.warnings());
        };
        assert_eq!(names(relations), ["A", "B"]);
        assert_eq!(rules.len(), 1);
    }

    /// An output nothing fills stays when a rule kept for another output
    /// reads it, so it is not reported as pruned.
    #[test]
    fn an_empty_output_a_kept_rule_reads_is_not_warned_about() {
        let program = pruned(
            "
            .decl Empty(x: int32)
            .decl Out(x: int32)
            Out(x) :- Empty(x).
            .output Empty
            .output Out
            ",
        )
        .expect("valid program");
        assert_eq!(program.warnings(), []);
        assert_eq!(
            program
                .relations()
                .iter()
                .map(|r| r.raw_name())
                .collect::<Vec<_>>(),
            ["Empty", "Out"]
        );
    }

    /// An output nothing fills is its own warning, not a dead component.
    #[test]
    fn an_output_nothing_fills_is_warned_about() {
        let program = pruned(
            "
            .decl Src(x: int32)
            .decl Out(x: int32)
            .decl Empty(x: int32)
            Src(1).
            Out(x) :- Src(x).
            .output Out
            .output Empty
            ",
        )
        .expect("valid program");
        let [ParseWarning::EmptyOutputs { relations }] = program.warnings() else {
            panic!("expected one warning, got {:?}", program.warnings());
        };
        assert_eq!(names(relations), ["Empty"]);
    }

    #[test]
    fn a_program_with_nothing_dead_is_not_warned_about() {
        let program = pruned(
            ".decl Src(x: int32)\n.decl Out(x: int32)\nSrc(1).\nOut(x) :- Src(x).\n.output Out\n",
        )
        .expect("valid program");
        assert_eq!(program.warnings(), []);
    }

    /// A relation is a set: a repeated fact, by value, is listed once, in
    /// first-written order.
    #[test]
    fn repeated_facts_are_listed_once() {
        let program =
            pruned(".decl R(x: int32)\nR(1).\nR(2).\nR(01).\n.output R\n").expect("valid program");
        let values: Vec<_> = program.facts()["r"]
            .iter()
            .map(|fact| fact.columns[0].as_const())
            .collect();
        assert_eq!(
            values,
            [
                Some(&Constant::new(DataType::Int32, "1")),
                Some(&Constant::new(DataType::Int32, "2")),
            ]
        );
    }

    /// A variant written twice is one value, however a literal in it is
    /// spelled.
    #[test]
    fn a_repeated_fact_of_a_variant_is_listed_once() {
        let program = pruned(
            ".type List = Nil {} | Cons { head: int32, tail: List }\n\
             .decl R(l: List)\n\
             R($Cons(1, $Nil())).\nR($Cons(01, $Nil())).\n\
             .output R\n",
        )
        .expect("valid program");
        assert_eq!(program.facts()["r"].len(), 1);
    }

    #[test]
    fn repeated_nullary_facts_are_one_presence() {
        let program =
            pruned(".decl Flag()\nFlag().\nFlag().\n.output Flag\n").expect("valid program");
        assert_eq!(program.facts()["flag"].len(), 1);
        assert!(program.facts()["flag"][0].columns.is_empty());
    }

    /// A rule that folds to a fact already written stays one fact.
    #[test]
    fn a_folded_fact_repeating_a_written_one_is_listed_once() {
        let program = pruned(".decl P(v: int32)\n.output P\nP(3).\nP(x) :- x = 1 + 2.\n")
            .expect("valid program");
        assert_eq!(program.facts()["p"].len(), 1);
    }

    /// A fact is a derivation, not a demand: an inline fact on a relation
    /// nothing reads or outputs does not keep the relation, its facts, or
    /// its recursion alive.
    #[test]
    fn unread_fact_seeded_recursion_is_pruned() {
        let program = pruned(
            "
            .decl Src(x: number)
            .decl P(x: number)
            .decl Out(x: number)
            Src(1).
            P(1).
            P(x) :- P(x).
            Out(x) :- Src(x).
            .output Out
            ",
        )
        .expect("valid program");
        assert!(!program.relations().iter().any(|rel| rel.name() == "p"));
        assert!(!program.facts().contains_key("p"));
        // The consumed fact relation stays, facts intact.
        assert!(program.facts().contains_key("src"));
    }

    /// `.output R` with no rules, no facts, and no body references is pruned from
    /// the dataflow (so codegen doesn't emit a buffer for a non-existent node).
    #[test]
    fn empty_output_pruned_from_dataflow() {
        let program = pruned(
            "
            .decl Nothing(x: symbol)
            .decl Src(x: symbol)
            .decl Out(x: symbol)
            Src(\"v\").
            Out(x) :- Src(x).
            .output Nothing
            .output Out
            ",
        )
        .expect("valid program");
        // `Nothing` is pruned from output_idbs (no rules, no facts, unreferenced).
        assert!(
            program.output_idbs().iter().all(|r| r.name() != "nothing"),
            "empty `.output` should be pruned from output_idbs, got: {:?}",
            program
                .output_idbs()
                .iter()
                .map(|r| r.name())
                .collect::<Vec<_>>()
        );
        // `Out` flows through the normal drain path.
        assert!(program.output_idbs().iter().any(|r| r.name() == "out"));
    }

    /// A relation that is declared and referenced by a live rule but never
    /// produced (no rule, no `.input`, no facts) is materialized as an empty
    /// inline-fact relation so codegen emits an empty collection for it.
    /// An `.input`-backed relation is NOT an orphan: its collection comes
    /// from the fact file.
    #[test]
    fn orphan_relation_referenced_by_live_rule_is_materialized_empty() {
        let program = pruned(
            "
            .decl O(x:symbol)
            .decl I(x:symbol)
            .input I(IO=\"file\",filename=\"I.csv\")
            .decl R(x:symbol)
            R(x) :- O(x), I(x).
            .output R
            ",
        )
        .expect("valid program");
        assert!(
            program.facts().contains_key("o"),
            "orphan relation should be materialized"
        );
        assert!(
            program.facts()["o"].is_empty(),
            "materialized orphan must be empty"
        );
        assert!(
            !program.facts().contains_key("i"),
            ".input relation must not be materialized as an orphan"
        );
    }

    /// A relation read only inside an aggregate is referenced too, so an
    /// orphan one is materialized empty.
    #[test]
    fn orphan_relation_read_inside_an_aggregate_is_materialized_empty() {
        let program = pruned(
            "
            .decl O(x:symbol)
            .decl I(x:symbol)
            .input I(IO=\"file\",filename=\"I.csv\")
            .decl R(x:symbol, c:int32)
            R(x, c) :- I(x), c = count : O(x).
            .output R
            ",
        )
        .expect("valid program");
        assert!(program.facts()["o"].is_empty(), "{:?}", program.facts());
    }

    /// A component whose relation is read only inside a live aggregate is
    /// needed, so its rules survive pruning.
    #[test]
    fn a_component_read_inside_an_aggregate_is_kept() {
        let program = pruned(
            "
            .comp C {
              .decl E(x: int32)
              .input E(IO=\"file\", filename=\"E.csv\")
              .decl D(x: int32)
              D(x) :- E(x).
            }
            .init c = C
            .decl R(c: int32)
            R(n) :- n = count : c.D(_).
            .output R
            ",
        )
        .expect("valid program");
        assert!(
            program
                .rules()
                .iter()
                .any(|r| r.head().name() == "c\u{b7}d"),
            "{program}"
        );
    }
}
