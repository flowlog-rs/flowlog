//! Binary inversion scores and bounded evaluation of native sorting sites.

use std::collections::HashMap;

use super::super::layout_plan::LayoutAssignment;
use super::conversion_cost::SortSite;
use super::conversion_cost::sorted_operation;
use super::plan_index::PlanIndex;
use super::plan_index::Source;

/// Static dependencies and scoring work, prepared once for a sorting site.
#[derive(Debug, Clone)]
pub(super) struct CostTerm {
    pub(super) site: SortSite,
    pub(super) dependencies: Vec<Source>,
    pub(super) work: usize,
}

#[must_use]
pub(super) fn prepare_costs(index: &PlanIndex<'_>) -> Vec<CostTerm> {
    let transformations = index.transformations().filter_map(|(location, step)| {
        sorted_operation(step.operation()).then_some(SortSite::Transformation(location))
    });
    let bindings = index.bindings().flat_map(|((stratum, relation), _)| {
        (0..index.binding_inputs(stratum, relation).len()).map(move |input| {
            SortSite::BindingInput {
                stratum,
                relation,
                input,
            }
        })
    });
    transformations
        .chain(bindings)
        .map(|site| {
            let (dependencies, work) = site.prepare(index);
            CostTerm {
                site,
                dependencies,
                work,
            }
        })
        .collect()
}

/// Caps the estimate at `limit + 1` so exhaustion cannot overflow a budget.
#[must_use]
pub(super) fn cost_work(costs: &[CostTerm], limit: usize) -> usize {
    let mut work = 0_usize;
    for cost in costs {
        work = work.saturating_add(cost.work);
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
        costs: &[CostTerm],
        choice: &LayoutAssignment,
    ) -> Option<u128> {
        let work = cost_work(costs, self.remaining_work);
        if work > self.remaining_work {
            self.remaining_work = 0;
            return None;
        }
        self.remaining_work -= work;
        self.evaluations += 1;
        let mut total = 0_u128;
        for cost in costs {
            let permutation = cost.site.analyze(index, choice)?.permutation()?;
            let value = if let Some(&value) = self.cache.get(&permutation) {
                value
            } else {
                let value = binary_inversions(&permutation)?;
                self.cache.insert(permutation, value);
                value
            };
            total = total.checked_add(value)?;
        }
        Some(total)
    }
}

/// Counts strict inversions among complete binary records under `permutation`.
/// Returns `None` for an invalid permutation or more than 64 coordinates.
#[must_use]
fn binary_inversions(permutation: &[usize]) -> Option<u128> {
    let width = permutation.len();
    if width > 64 {
        return None;
    }
    let mut remaining = (1_u128 << width) - 1;
    let mut cost = 0_u128;
    let targets = permutation.iter().enumerate();
    for (depth, &position) in targets {
        let bit = 1_u128.checked_shl(position.try_into().ok()?)?;
        if remaining & bit == 0 {
            return None;
        }
        let remaining_before = (remaining & (bit - 1)).count_ones() as usize;
        if remaining_before > 0 {
            // The first differing target bit points forward while the first
            // differing source bit points backward. Earlier matching target
            // bits constrain the other pair coordinates.
            let shift = 2 * width - 3 - depth - remaining_before;
            let prefixes = (1_u128 << remaining_before) - 1;
            cost = cost.checked_add(prefixes.checked_shl(shift.try_into().ok()?)?)?;
        }
        remaining &= !bit;
    }
    Some(cost)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::super::super::layout_plan::LayoutLocation;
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
        let plan = program_planner(
            ".decl R(x:int32)\n.input R\n.decl Out(x:int32)\n.printsize Out\n\
             Out(x) :- R(x).",
        );
        let relation = compute_fp("r");
        let inputs = BTreeMap::from([(relation, plan.input_layout(relation).unwrap().to_vec())]);
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let costs = prepare_costs(&index);
        let mut evaluator = CostEvaluator::new(budget);
        assert_eq!(
            evaluator.score(&index, &costs, &LayoutAssignment::default()),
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
        let join_buffers = costs.iter().filter(|cost| {
            matches!(cost.site, SortSite::Transformation(location)
                if index.transformation(location).operation() == Operation::JoinToRow)
        });
        assert_eq!(join_buffers.count(), 1);
        let bindings: Vec<_> = costs
            .iter()
            .filter(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .collect();
        assert_eq!(bindings.len(), 2);
        let p = bindings
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::BindingInput { relation, .. }
                if relation == compute_fp("p"))
            })
            .copied()
            .unwrap();
        let output = p.site.output();
        let LayoutLocation::BindingCollapse { stratum, relation } = output else {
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
        let mut choice = LayoutAssignment::default();
        let variables = Variables::try_new(&index).unwrap();
        let Variable::Layout(region) = variables.output(output)[1] else {
            unreachable!()
        };
        variables
            .set_order(&index, &mut choice, region, &order)
            .unwrap();
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(
            evaluator.score(&index, std::slice::from_ref(p), &choice),
            Some(0)
        );
        let q = bindings
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::BindingInput { relation, .. }
                if relation == compute_fp("q"))
            })
            .copied()
            .unwrap();
        assert_eq!(
            evaluator.score(&index, std::slice::from_ref(q), &choice),
            Some(1)
        );
    }

    /// The formula depends only on coordinate order, not planner construction.
    // Cases: completed target permutation, binary-record inversions.
    #[rstest]
    #[case::identity(&[0, 1, 2], 0)]
    #[case::late_swap(&[0, 2, 1], 2)]
    #[case::early_swap(&[1, 0, 2], 4)]
    #[case::projection_completion(&[2, 0, 1], 6)]
    #[case::projection_chain_completion(&[2, 3, 4, 0, 1], 168)]
    fn binary_cost_counts_inversions(#[case] permutation: &[usize], #[case] expected: u128) {
        assert_eq!(binary_inversions(permutation), Some(expected));
    }

    // Cases: invalid coordinate order.
    #[rstest]
    #[case::duplicate(&[0, 0])]
    #[case::out_of_range(&[0, 2])]
    fn binary_cost_rejects_invalid_permutations(#[case] permutation: &[usize]) {
        assert_eq!(binary_inversions(permutation), None);
    }

    #[test]
    fn binary_cost_rejects_more_than_64_scan_dimensions() {
        let permutation: Vec<_> = (0..65).collect();
        assert_eq!(binary_inversions(&permutation), None);
    }
}
