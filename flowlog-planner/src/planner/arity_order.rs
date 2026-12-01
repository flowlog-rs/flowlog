//! Physical field-layout choices and their application to native plan steps.
//!
//! `layout_optimizer` reads the existing plan and selects permutations.
//! `rewrite` applies them in execution order, keeping expressions, physical
//! interfaces and content fingerprints consistent.

mod layout_optimizer;
mod layout_plan;
mod rewrite;

use std::collections::BTreeMap;

use flowlog_parser::Program;
use flowlog_profiler::PlanGraph;

use super::PlanError;
use super::StratumPlanner;
use super::TransformationArgument;

/// Optimizes layouts after sharing and before final output layouts are read.
/// Returns an internal error for an unresolved source or an incompatible
/// physical interface; no runtime operators are introduced except seed maps
/// where an earlier binding and the new collapse need different layouts.
pub(super) fn optimize(
    plan: &mut [StratumPlanner],
    program: &Program,
    input_layouts: &mut BTreeMap<u64, Vec<TransformationArgument>>,
    plan_graph: &mut Option<PlanGraph>,
) -> Result<(), PlanError> {
    let assignment = layout_optimizer::optimize(plan, input_layouts)?;
    rewrite::apply(plan, program, input_layouts, &assignment, plan_graph)
}
