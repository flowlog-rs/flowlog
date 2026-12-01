//! Phase costs and scoring budgets. Sorting contributions remain separate for
//! distinct union inputs, while each join row buffer is charged once.

use std::collections::HashMap;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepScope;
use super::feed_cost::FeedCost;
use super::feed_cost::feed_cost;
use super::feed_cost::feed_work;
use super::feed_cost::sorted_operation;
use super::plan_index::PlanIndex;
use super::plan_index::Source;

#[must_use]
pub(super) fn prepare_costs(index: &PlanIndex<'_>) -> Vec<FeedCost> {
    let mut costs = Vec::new();
    for (location, step) in index.transformations() {
        if sorted_operation(step.operation()) {
            costs.push(FeedCost {
                output: LayoutLocation::Transformation(location),
                source: Source::Transformation(location),
                stratum: location.stratum,
                recursive: location.scope == StepScope::Recursive,
                raw_output: Some(location),
            });
        }
    }
    for ((stratum, relation), _) in index.bindings() {
        for &source in index.binding_inputs(stratum, relation) {
            let recursive = match source {
                Source::Transformation(location) => {
                    location.stratum == stratum && location.scope == StepScope::Recursive
                }
                Source::BindingCollapse {
                    stratum: source, ..
                } => source == stratum,
                Source::Input(_) | Source::BindingOutput { .. } | Source::Unit => false,
            };
            costs.push(FeedCost {
                output: LayoutLocation::BindingCollapse { stratum, relation },
                source,
                stratum,
                recursive,
                raw_output: None,
            });
        }
    }
    costs
}

/// Caps the estimate at `limit + 1` so exhaustion cannot overflow a budget.
#[must_use]
pub(super) fn cost_work(index: &PlanIndex<'_>, costs: &[FeedCost], limit: usize) -> usize {
    let mut work = 0_usize;
    for cost in costs {
        work = work.saturating_add(feed_work(index, cost, limit));
        if work > limit {
            return limit.saturating_add(1);
        }
    }
    work.max(1)
}

/// Every score consumes work, including an observation or normalization.
#[derive(Debug)]
pub(super) struct CostEvaluator {
    remaining_work: usize,
    cache: HashMap<Vec<usize>, u128>,
    pub(super) evaluations: usize,
}

impl CostEvaluator {
    #[must_use]
    pub(super) fn new(work_budget: usize) -> Self {
        Self {
            remaining_work: work_budget,
            cache: HashMap::new(),
            evaluations: 0,
        }
    }

    #[must_use]
    pub(super) fn has_budget(&self) -> bool {
        self.remaining_work > 0
    }

    /// Returns `None` on exhausted budget, arithmetic overflow, or a scan
    /// exceeding the binary model's 64-coordinate domain.
    #[must_use]
    pub(super) fn score(
        &mut self,
        index: &PlanIndex<'_>,
        costs: &[FeedCost],
        choice: &LayoutAssignment,
    ) -> Option<u128> {
        let work = cost_work(index, costs, self.remaining_work);
        if work > self.remaining_work {
            self.remaining_work = 0;
            return None;
        }
        self.remaining_work -= work;
        self.evaluations += 1;
        let mut total = 0_u128;
        for cost in costs {
            total = total.checked_add(feed_cost(index, cost, choice, &mut self.cache)?)?;
        }
        Some(total)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::super::variables::Variable;
    use super::super::variables::Variables;
    use super::*;
    use crate::planner::Operation;
    use crate::planner::TransformationArgument;
    use crate::test_harness::program_planner;

    // Cases: available scoring work, conversion score.
    #[rstest]
    #[case::zero_work(0, None)]
    #[case::insufficient_work(1, None)]
    #[case::sufficient_work(usize::MAX, Some(0))]
    fn scoring_requires_enough_work_for_the_entire_conversion(
        #[case] budget: usize,
        #[case] expected: Option<u128>,
    ) {
        let inputs = BTreeMap::from([(0, vec![TransformationArgument::KV((false, 0))])]);
        let index = PlanIndex::try_new(&[], &inputs).unwrap();
        let cost = FeedCost {
            output: LayoutLocation::Input(0),
            source: Source::Input(0),
            stratum: 0,
            recursive: false,
            raw_output: None,
        };
        let mut evaluator = CostEvaluator::new(budget);
        assert_eq!(
            evaluator.score(&index, &[cost], &LayoutAssignment::default()),
            expected,
        );
    }

    #[test]
    fn shared_join_buffer_is_charged_once_before_projected_binding_inputs() {
        let plan = program_planner(
            ".decl A(x:int32,z:int32)\n.decl B(z:int32,y:int32)\n\
             .decl P(x:int32,y:int32)\n.decl Q(y:int32)\n\
             .input A\n.input B\n.printsize P\n.printsize Q\n\
             P(x,y) :- A(x,z), B(z,y).\n\
             Q(y) :- A(x,z), B(z,y).",
        );
        let inputs: BTreeMap<_, _> = ["a", "b"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let costs = prepare_costs(&index);
        let join_buffers: Vec<_> = costs
            .iter()
            .filter(|cost| {
                cost.raw_output.is_some_and(|location| {
                    index.transformation(location).operation() == Operation::JoinToRow
                })
            })
            .collect();
        assert_eq!(join_buffers.len(), 1);
        let mut choice = LayoutAssignment::default();
        let mut cache = HashMap::new();
        let bindings: Vec<_> = costs
            .iter()
            .filter(|cost| matches!(cost.output, LayoutLocation::BindingCollapse { .. }))
            .collect();
        assert_eq!(bindings.len(), 2);
        let p = bindings.iter().find(|cost| {
            matches!(cost.output, LayoutLocation::BindingCollapse { relation, .. } if relation == compute_fp("p"))
        }).unwrap();
        let LayoutLocation::BindingCollapse { stratum, relation } = p.output else {
            unreachable!()
        };
        let declaration_slots = index
            .binding(stratum, relation)
            .collapse()
            .relation_layout(2)
            .unwrap();
        let order: Vec<_> = declaration_slots
            .iter()
            .map(|argument| match argument {
                TransformationArgument::KV((false, slot)) => *slot,
                TransformationArgument::KV((true, _)) | TransformationArgument::Jn(_) => {
                    unreachable!()
                }
            })
            .collect();
        let variables = Variables::try_new(&index).unwrap();
        let Variable::Layout(region) = variables.output(p.output)[1] else {
            unreachable!()
        };
        variables
            .set_order(&index, &mut choice, region, &order)
            .unwrap();
        assert_eq!(feed_cost(&index, p, &choice, &mut cache), Some(0));
        let q = bindings.iter().find(|cost| {
            matches!(cost.output, LayoutLocation::BindingCollapse { relation, .. } if relation == compute_fp("q"))
        }).unwrap();
        assert_eq!(feed_cost(&index, q, &choice, &mut cache), Some(1));
    }
}
