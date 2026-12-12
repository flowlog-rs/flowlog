//! The order a step's rows arrive in, from its inputs and its operation.
//!
//! [`step_output_rows`] takes the rows of a step's inputs through its
//! operation; [`projected_rows`] then takes them through the expressions of
//! its output.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::super::Source;
use super::SortedRows;
use super::slots::sorted_rows;
use crate::planner::FactorArgument;
use crate::planner::Operation;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::StepLocation;

/// Returns the rows `step`, at `location`, emits, in the order they arrive
/// before its output is sorted. `sources` are its inputs, left first. Each
/// input arrives in the order `choice` selects for it; the operation then
/// decides the order of what it emits:
///
/// - a map keeps the order of its input;
/// - a join emits by the key, then by the other columns of the side it
///   walks first, then by those of the other side;
/// - an antijoin keeps the order of its right input, whose rows it emits;
/// - an aggregate emits by the group key, then by its result.
///
/// Each value the step computes takes a new coordinate from `next`.
///
/// Returns `None` when the inputs of a join or an antijoin differ in key
/// width, or the output reads a slot its inputs do not hold.
#[must_use]
pub(super) fn step_output_rows(
    choice: &LayoutAssignment,
    location: StepLocation,
    step: &Transformation,
    sources: &[Source<'_>],
    next: &mut usize,
) -> Option<SortedRows> {
    let (left, right) = step.inputs();
    let inputs = std::iter::once(left).chain(right);
    let arities: Vec<(usize, usize)> = inputs.map(|input| input.arity()).collect();
    let mut rows = Vec::with_capacity(sources.len());
    for &source in sources {
        rows.push(sorted_rows(choice, source, next));
    }

    let (sorted_by, keeps_right) = match step.operation() {
        Operation::RowToRow | Operation::RowToKv | Operation::KvToRow | Operation::KvToKv => {
            (std::mem::take(&mut rows.first_mut()?.sorted_by), false)
        }
        Operation::JoinToRow | Operation::JoinToKv => {
            let keys = share_key_coordinates(&mut rows, &arities)?;
            let sides = if choice.is_swapped(location) {
                [1, 0]
            } else {
                [0, 1]
            };
            let key_order = rows[0].sorted_by.iter().filter(|key| keys.contains(key));
            let mut sorted_by: Vec<usize> = key_order.copied().collect();
            for side in sides {
                let others = rows[side]
                    .sorted_by
                    .iter()
                    .filter(|other| !keys.contains(other));
                sorted_by.extend(others.copied());
            }
            (sorted_by, false)
        }
        Operation::AntiJoinToRow | Operation::AntiJoinToKv => {
            share_key_coordinates(&mut rows, &arities)?;
            (std::mem::take(&mut rows[1].sorted_by), true)
        }
        Operation::AggregateToRow | Operation::AggregateToKv => {
            // The group key stays; one result replaces every other column.
            let key_width = arities[0].0;
            let result = *next;
            *next += 1;
            let row = &mut rows[0];
            row.coordinates.truncate(key_width);
            let keys: BTreeSet<usize> = row.coordinates.iter().flatten().copied().collect();
            let mut sorted_by = std::mem::take(&mut row.sorted_by);
            sorted_by.retain(|coordinate| keys.contains(coordinate));
            sorted_by.push(result);
            row.coordinates.push(Some(result));
            // The output reads the aggregated row alone.
            rows.truncate(1);
            (sorted_by, false)
        }
    };
    projected_rows(step.flow(), &rows, &arities, keeps_right, sorted_by, next)
}

/// Gives each key column of the right row, `rows[1]`, the coordinate of the
/// key column of the left row it is matched with: a matched pair holds one
/// value. Returns the coordinates of the key.
///
/// Returns `None` when the two sides, of `arities`, differ in key width or
/// a key column holds a constant.
#[must_use]
fn share_key_coordinates(
    rows: &mut [SortedRows],
    arities: &[(usize, usize)],
) -> Option<BTreeSet<usize>> {
    let key_width = arities[0].0;
    if key_width != arities[1].0 {
        return None;
    }
    let replacements: BTreeMap<usize, usize> = rows[1].coordinates[..key_width]
        .iter()
        .zip(&rows[0].coordinates[..key_width])
        .map(|(&right, &left)| Some((right?, left?)))
        .collect::<Option<_>>()?;
    let right = &mut rows[1];
    let coordinates = right
        .coordinates
        .iter_mut()
        .flatten()
        .chain(&mut right.sorted_by);
    for coordinate in coordinates {
        if let Some(&replacement) = replacements.get(coordinate) {
            *coordinate = replacement;
        }
    }
    Some(replacements.into_values().collect())
}

/// Returns the rows `flow` emits from `rows`, which arrive sorted by
/// `sorted_by`. `rows` and `arities` hold one entry for each input side, left
/// first; `keeps_right` says the one-sided arguments of `flow` read the
/// right side, as an antijoin's do. A column `flow` copies keeps its
/// coordinate, a constant holds none, and any other expression takes a new
/// coordinate from `next`, sorted after all of `sorted_by`.
///
/// Returns `None` when `flow` reads a side or a slot `rows` does not hold.
#[must_use]
pub(super) fn projected_rows(
    flow: &TransformationFlow,
    rows: &[SortedRows],
    arities: &[(usize, usize)],
    keeps_right: bool,
    mut sorted_by: Vec<usize>,
    next: &mut usize,
) -> Option<SortedRows> {
    let mut coordinates = Vec::new();
    let expressions = flow.key().iter().chain(flow.value().iter());
    for expression in expressions {
        let lone = expression.rest.is_empty();
        match &expression.init {
            FactorArgument::Var(argument) if lone => {
                let (side, key, slot) = match *argument {
                    TransformationArgument::KV((key, slot)) => {
                        (usize::from(keeps_right), key, slot)
                    }
                    TransformationArgument::Jn((left, key, slot)) => {
                        (usize::from(!left), key, slot)
                    }
                };
                let row = rows.get(side)?;
                let slot = if key {
                    slot
                } else {
                    arities.get(side)?.0 + slot
                };
                coordinates.push(*row.coordinates.get(slot)?);
            }
            FactorArgument::Const(_) if lone => {
                coordinates.push(None);
            }
            FactorArgument::Var(_)
            | FactorArgument::Const(_)
            | FactorArgument::FnCall { .. }
            | FactorArgument::Builtin { .. }
            | FactorArgument::Group(_)
            | FactorArgument::Tuple { .. }
            | FactorArgument::TupleProj { .. } => {
                // The model cannot tell how a computed value orders against
                // the values it is computed from, so it counts as a column
                // of its own, sorted last.
                coordinates.push(Some(*next));
                sorted_by.push(*next);
                *next += 1;
            }
        }
    }
    Some(SortedRows {
        coordinates,
        sorted_by,
    })
}
