//! Applies a layout assignment to a planned program. `strata` rewrites the
//! stratum plans, and `plan_graph` brings the recorded plan of each rule up
//! to them.

use std::collections::BTreeMap;

use flowlog_parser::Program;
use flowlog_profiler::PlanGraph;
use plan_graph::RuleHeads;
use plan_graph::rewrite_plan_graph;
use strata::rewrite_strata;

use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::TransformationArgument;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;

mod plan_graph;
mod strata;

/// Rewrites `plan` as [`rewrite_strata`] does, and replaces each rule's
/// plan in `plan_graph`, when there is one, with its rewritten steps.
///
/// # Errors
///
/// Returns an internal error when a selected layout does not fit the plan,
/// or when `plan_graph` and `plan` disagree on a rule (see
/// [`RuleHeads::read`] and [`rewrite_plan_graph`]). The plan and the graph
/// are then rewritten in part and must not be used.
///
/// # Panics
///
/// As [`rewrite_strata`].
pub(in crate::planner::program_planner::physical_layout) fn rewrite_program(
    plan: &mut [StratumPlanner],
    program: &Program,
    input_layouts: &mut BTreeMap<u64, Vec<TransformationArgument>>,
    assignment: &LayoutAssignment,
    plan_graph: &mut Option<PlanGraph>,
) -> Result<(), PlanError> {
    let Some(graph) = plan_graph else {
        return rewrite_strata(plan, program, input_layouts, assignment);
    };

    // Before the rewrite: see `RuleHeads::read`.
    let heads = RuleHeads::read(plan)?;
    rewrite_strata(plan, program, input_layouts, assignment)?;
    rewrite_plan_graph(plan, &heads, graph)
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;

    use super::*;
    use crate::planner::program_planner::physical_layout::assignment::LayoutLocation;
    use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
    use crate::test_harness::program_planner;

    const TC: &str = "\
        .decl Edge(x: int32, y: int32)\n.input Edge\n\
        .decl Reach(x: int32, y: int32)\n.output Reach\n\
        Reach(x, y) :- Edge(x, y).\n\
        Reach(x, y) :- Reach(x, z), Edge(z, y).\n";

    /// Plans `source` and records the plan of each rule in the returned
    /// graph.
    fn planned(source: &str) -> (Program, Vec<StratumPlanner>, Option<PlanGraph>) {
        let program = flowlog_parser::test_harness::program(source);
        let mut graph = Some(PlanGraph::new(/* incremental */ false));
        let plan = crate::planner::ProgramPlanner::before_layout_search(&program, &mut graph)
            .unwrap()
            .into_strata();
        (program, plan, graph)
    }

    /// Rewrites `plan` and `graph` to the two columns of `relation`
    /// swapped in the collapse of its binding in `stratum`.
    fn swap_collapse(
        program: &Program,
        plan: &mut [StratumPlanner],
        graph: &mut Option<PlanGraph>,
        stratum: usize,
        relation: u64,
    ) {
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::BindingCollapse { stratum, relation },
            ColumnOrder::try_new(vec![], vec![1, 0]).unwrap(),
        );
        rewrite_program(plan, program, &mut BTreeMap::new(), &assignment, graph).unwrap();
    }

    /// The fingerprint and the parents of each step of the plan `graph`
    /// holds for the rule at position `rule`.
    fn rule_plan(graph: &PlanGraph, rule: usize) -> Vec<(String, Vec<String>)> {
        graph.rules()[rule]
            .plan_tree
            .iter()
            .map(|node| (node.fingerprint.clone(), node.parents.clone()))
            .collect()
    }

    #[test]
    fn the_strata_are_rewritten_when_no_plan_graph_is_recorded() {
        let source = "\
            .decl E(a:int32,b:symbol)\n.input E\n\
            .decl Out(a:int32,b:symbol)\n.output Out\n\
            Out(a,b) :- E(a,b).";
        let program = flowlog_parser::test_harness::program(source);
        let mut plan = program_planner(source).into_strata();
        let input = compute_fp("e");
        let mut input_layouts = BTreeMap::new();
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Input(input),
            ColumnOrder::try_new(vec![], vec![1, 0]).unwrap(),
        );

        rewrite_program(
            &mut plan,
            &program,
            &mut input_layouts,
            &assignment,
            &mut None,
        )
        .unwrap();

        assert_eq!(
            input_layouts[&input],
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0)),
            ]
        );
    }

    /// `A` and `B` share the step that computes them. Only `B` reorders
    /// its collapse, so only the plan of its rule gains the adapter.
    #[test]
    fn a_rule_plan_holds_the_adapter_of_its_own_binding_only() {
        let (program, mut plan, mut graph) = planned(
            ".decl E(a: int32, b: int32)\n.input E\n\
             .decl A(a: int32, b: int32)\n.output A\n\
             .decl B(a: int32, b: int32)\n.output B\n\
             A(x, y) :- E(x, y).\nB(x, y) :- E(x, y).\n",
        );
        let relation = compute_fp("b");

        swap_collapse(&program, &mut plan, &mut graph, 0, relation);

        let graph = graph.unwrap();
        let shared = &plan[0].relation_bindings()[&compute_fp("a")].input_contributors()[0];
        let adapter = &plan[0].relation_bindings()[&relation].input_contributors()[0];
        let shared = format!("{:#018x}", shared.fingerprint());
        let adapter = format!("{:#018x}", adapter.fingerprint());
        assert_eq!(rule_plan(&graph, 0), [(shared.clone(), vec![])]);
        assert_eq!(
            rule_plan(&graph, 1),
            [(shared.clone(), vec![]), (adapter, vec![shared])]
        );
    }

    #[test]
    fn a_rewrite_of_a_later_stratum_leaves_an_earlier_rule_plan_as_recorded() {
        let (program, mut plan, mut graph) = planned(TC);
        let recorded = rule_plan(graph.as_ref().unwrap(), 0);

        swap_collapse(&program, &mut plan, &mut graph, 1, compute_fp("reach"));

        assert_eq!(rule_plan(&graph.unwrap(), 0), recorded);
    }

    #[test]
    fn a_rule_plan_ends_at_its_rewritten_head() {
        let (program, mut plan, mut graph) = planned(TC);
        let relation = compute_fp("reach");
        let head = |plan: &[StratumPlanner]| {
            plan[1].relation_bindings()[&relation].input_contributors()[0].fingerprint()
        };
        let recorded_head = head(&plan);

        swap_collapse(&program, &mut plan, &mut graph, 1, relation);

        let rewritten_head = head(&plan);
        assert_ne!(rewritten_head, recorded_head);
        let (last, _) = rule_plan(&graph.unwrap(), 1).pop().unwrap();
        assert_eq!(last, format!("{rewritten_head:#018x}"));
    }
}
