//! Layout variables, native producer lookups, and conversion costs. Candidate
//! evaluation reads the existing plan without constructing another plan graph.

pub(super) mod calc_cost;
pub(super) mod conversion_cost;
mod direct_mapping;
mod optimize;
pub(super) mod plan_index;
pub(super) mod variables;

use std::collections::BTreeMap;

use super::layout_plan::LayoutAssignment;
use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::TransformationArgument;

/// Selects native layout permutations without changing the plan being read.
/// Returns an internal error if producer resolution or key coupling fails.
pub(super) fn optimize(
    plan: &[StratumPlanner],
    input_layouts: &BTreeMap<u64, Vec<TransformationArgument>>,
) -> Result<LayoutAssignment, PlanError> {
    let index = plan_index::PlanIndex::try_new(plan, input_layouts)?;
    let variables = variables::Variables::try_new(&index)?;
    let costs = calc_cost::prepare_costs(&index);
    optimize::optimize(&index, &variables, &costs)
}
