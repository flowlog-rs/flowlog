//! Physical field-layout choices and their application to native plan steps.
//!
//! `column_order` is one new column order. `assignment` holds which order
//! is selected where. `selection` scores an assignment by the conversions
//! it costs and searches for one that scores lower than the plan's own.
//! `rewrite` applies an assignment, keeping expressions and collection
//! metadata consistent when an operator's inputs, output columns, or join
//! direction change.

use std::collections::BTreeMap;

use flowlog_parser::Program;
use flowlog_profiler::PlanGraph;

use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::TransformationArgument;

mod assignment;
mod column_order;
mod rewrite;
mod selection;

/// Selects column orders and join directions for `plan` that cost less
/// sorting than its own, and rewrites `plan` to them. Stratification,
/// sharing, and mutability stay as planned, and so does what every relation
/// holds. `program` is the one `plan` was planned from.
///
/// `input_layouts` is brought up to where each loaded input then holds its
/// declared columns, and `plan_graph`, when there is one, to the rewritten
/// steps of each rule. A plan the search finds nothing better for is left
/// as it is.
///
/// # Errors
///
/// Returns an internal error when the plan cannot be scored, searched, or
/// rewritten (see [`selection::select`] and [`rewrite::rewrite_program`]).
/// After a failed rewrite the plan and the graph are rewritten in part and
/// must not be used.
pub(super) fn optimize_layouts(
    plan: &mut [StratumPlanner],
    program: &Program,
    input_layouts: &mut BTreeMap<u64, Vec<TransformationArgument>>,
    plan_graph: &mut Option<PlanGraph>,
) -> Result<(), PlanError> {
    let assignment = selection::select(plan, program)?;
    if assignment.is_empty() {
        return Ok(());
    }
    rewrite::rewrite_program(plan, program, input_layouts, &assignment, plan_graph)
}
