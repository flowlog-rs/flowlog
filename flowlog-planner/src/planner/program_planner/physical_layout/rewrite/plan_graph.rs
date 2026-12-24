//! Brings the plan graph, which records the steps of each rule, up to a
//! rewritten plan.
//!
//! A layout rewrite renames the steps of a rule and adds adapters between
//! them, so the steps the graph recorded are no longer the ones that run.
//! A rule's head keeps its position among the contributors of its
//! relation's binding, so [`RuleHeads`] reads the positions before the
//! rewrite and [`rewrite_plan_graph`] follows each head back afterwards.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use flowlog_profiler::PlanGraph;

use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;

/// The position of each rule's head, by stratum and then in rule order.
#[derive(Debug)]
pub(super) struct RuleHeads(Vec<Vec<RuleHead>>);

/// A rule's head: the contributor at position `contributor` of the binding
/// of `relation`.
#[derive(Debug)]
struct RuleHead {
    relation: u64,
    contributor: usize,
}

impl RuleHeads {
    /// Returns the position of the head of each rule of `plan`. Read it
    /// before `plan` is rewritten: a rewrite keeps each head's position
    /// but changes the canonical form it is matched by.
    ///
    /// # Errors
    ///
    /// Returns an internal error for a rule without a head step, a
    /// binding, or a contributor computing what its head does.
    pub(super) fn read(plan: &[StratumPlanner]) -> Result<Self, PlanError> {
        plan.iter()
            .map(stratum_heads)
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

/// Returns the [`RuleHead`] of each rule of `planned`, in rule order.
///
/// # Errors
///
/// As [`RuleHeads::read`].
fn stratum_heads(planned: &StratumPlanner) -> Result<Vec<RuleHead>, PlanError> {
    planned
        .rule_planners()
        .iter()
        .map(|planner| {
            let relation = planner.rule().head().head_fingerprint();
            let head = planner.transformations().last().ok_or_else(|| {
                PlanError::internal(format!(
                    "rule {} has no head transformation",
                    planner.rule()
                ))
            })?;
            let binding = planned.relation_bindings().get(&relation).ok_or_else(|| {
                PlanError::internal(format!("rule {} has no binding", planner.rule()))
            })?;
            let contributor = binding
                .input_contributors()
                .iter()
                .position(|input| input.canonical() == head.output().canonical())
                .ok_or_else(|| {
                    PlanError::internal(format!(
                        "rule {} has no shared binding contributor",
                        planner.rule()
                    ))
                })?;
            Ok(RuleHead {
                relation,
                contributor,
            })
        })
        .collect()
}

/// Replaces each rule's plan in `graph` with the steps that lead to its
/// head in `plan`, once rewritten, inserted adapters included. `heads` is
/// what [`RuleHeads::read`] returned for `plan` before the rewrite. A
/// rule's steps come from its own stratum and the preludes of the strata
/// before it: the inside of an earlier loop cannot be read from outside.
///
/// # Errors
///
/// Returns an internal error when a head is no longer where `heads` has it,
/// or `graph` does not hold the rule.
pub(super) fn rewrite_plan_graph(
    plan: &[StratumPlanner],
    heads: &RuleHeads,
    graph: &mut PlanGraph,
) -> Result<(), PlanError> {
    let mut preludes: Vec<&Transformation> = Vec::new();
    let mut rule_index = 0;
    let strata_with_heads = plan.iter().zip(&heads.0);
    for (planned, heads) in strata_with_heads {
        // A fingerprint repeated across preludes resolves to its last
        // producer, the one nearest this stratum: `collect` keeps the later
        // entry.
        let pipeline: Vec<&Transformation> = preludes
            .iter()
            .copied()
            .chain(planned.non_recursive_transformations())
            .chain(planned.recursive_transformations())
            .collect();
        let producers: BTreeMap<u64, usize> = pipeline
            .iter()
            .enumerate()
            .map(|(index, step)| (step.output().fingerprint(), index))
            .collect();

        for head in heads {
            let contributor = planned
                .relation_bindings()
                .get(&head.relation)
                .and_then(|binding| binding.input_contributors().get(head.contributor))
                .ok_or_else(|| {
                    PlanError::internal(format!(
                        "relation {:#018x} lost contributor {} in the layout rewrite",
                        head.relation, head.contributor,
                    ))
                })?;

            let mut pending = vec![contributor.fingerprint()];
            let mut reached = BTreeSet::new();
            while let Some(fingerprint) = pending.pop() {
                if let Some(&index) = producers.get(&fingerprint)
                    && reached.insert(index)
                {
                    pending.extend(pipeline[index].input_fingerprints());
                }
            }

            let tree: Vec<((u64, Option<u64>), u64)> = reached
                .into_iter()
                .map(|index| {
                    let step = pipeline[index];
                    let (left, right) = step.inputs();
                    (
                        (left.fingerprint(), right.map(|input| input.fingerprint())),
                        step.output().fingerprint(),
                    )
                })
                .collect();
            graph
                .replace_rule_plan(rule_index, tree)
                .map_err(|error| PlanError::internal(error.to_string()))?;
            rule_index += 1;
        }

        preludes.extend(planned.non_recursive_transformations());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;

    use super::*;
    use crate::planner::Operation;
    use crate::test_harness::program_planner;

    const TC: &str = "\
        .decl Edge(x: int32, y: int32)\n.input Edge\n\
        .decl Reach(x: int32, y: int32)\n.output Reach\n\
        Reach(x, y) :- Edge(x, y).\n\
        Reach(x, y) :- Reach(x, z), Edge(z, y).\n";

    #[test]
    fn a_rule_whose_relation_has_no_binding_is_rejected() {
        let mut plan = program_planner(TC).into_strata();
        plan[0].relation_bindings_mut().clear();

        let error = RuleHeads::read(&plan).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("has no binding"));
    }

    #[test]
    fn a_graph_that_does_not_hold_a_rule_is_rejected() {
        let plan = program_planner(TC).into_strata();
        let heads = RuleHeads::read(&plan).unwrap();
        let mut graph = PlanGraph::new(/* incremental */ false);

        let error = rewrite_plan_graph(&plan, &heads, &mut graph).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains("cannot replace unrecorded rule 0")
        );
    }

    #[test]
    fn a_head_that_is_no_longer_a_contributor_is_rejected() {
        let mut plan = program_planner(TC).into_strata();
        let heads = RuleHeads::read(&plan).unwrap();
        let relation = compute_fp("reach");
        let binding = plan[0].relation_bindings_mut().get_mut(&relation).unwrap();
        binding.set_inputs(None, Vec::new());
        let mut graph = PlanGraph::new(/* incremental */ false);

        let error = rewrite_plan_graph(&plan, &heads, &mut graph).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains(&format!("relation {relation:#018x} lost contributor 0"))
        );
    }

    /// Both strata hold a keying of `E` under one fingerprint. The plan of
    /// the later rule takes the one of its own stratum.
    #[test]
    fn a_rule_plan_takes_a_repeated_producer_from_its_own_stratum() {
        let program = flowlog_parser::test_harness::program(
            ".decl Seed(k:int32,l:int32)\n.input Seed\n\
             .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
             .decl A(k:int32,l:int32,a:int32,b:int32)\n.output A\n\
             .decl B(k:int32,l:int32,a:int32,b:int32)\n.output B\n\
             A(k,l,a,b) :- Seed(k,l), E(k,l,a,b).\n\
             B(k,l,a,b) :- A(k,l,_,_), E(k,l,a,b).",
        );
        let mut graph = Some(PlanGraph::new(/* incremental */ false));
        let mut plan = crate::planner::ProgramPlanner::before_layout_search(&program, &mut graph)
            .unwrap()
            .into_strata();
        let [first, second] = plan.as_mut_slice() else {
            panic!("B reads A in a later stratum");
        };
        let keyed_e = first
            .non_recursive_static_transformations()
            .iter()
            .find(|step| {
                step.operation() == Operation::RowToKv
                    && step.unary_input().fingerprint() == compute_fp("e")
            })
            .unwrap()
            .clone();
        let shared = keyed_e.output().fingerprint();
        let (index, join) = second
            .non_recursive_static_transformations()
            .iter()
            .enumerate()
            .find(|(_, step)| {
                step.operation().is_join() && step.input_fingerprints().contains(&shared)
            })
            .expect("B joins the shared arrangement for E");
        let join_output = join.output().fingerprint();
        let parents = join.input_fingerprints();
        let local = parents.iter().copied().find(|&fp| fp != shared).unwrap();

        // Insert the second occurrence after normal sharing to exercise graph
        // rebuilding with equal fingerprints in different preludes.
        second
            .non_recursive_static_transformations_mut()
            .insert(index, keyed_e);
        let heads = RuleHeads::read(&plan).unwrap();
        let mut graph = graph.unwrap();
        rewrite_plan_graph(&plan, &heads, &mut graph).unwrap();

        let graph_id = |fp| format!("{fp:#018x}");
        let tree = &graph.rules()[1].plan_tree;
        let fingerprints: Vec<_> = tree.iter().map(|node| node.fingerprint.clone()).collect();
        assert_eq!(fingerprints, [local, shared, join_output].map(graph_id));
        assert_eq!(
            tree[2].parents,
            parents.into_iter().map(graph_id).collect::<Vec<_>>()
        );
    }
}
