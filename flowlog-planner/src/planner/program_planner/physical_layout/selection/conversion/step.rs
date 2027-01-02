//! The order a step's rows arrive in, from its inputs and its operation.
//!
//! [`step_output_rows`] takes the rows of a step's inputs through its
//! operation; [`projected_rows`] then takes them through the expressions of
//! its output.

use std::collections::BTreeSet;

use super::super::Source;
use super::SortedRows;
use super::binding::reader_form;
use super::slots::sorted_rows;
use crate::planner::Operation;
use crate::planner::Transformation;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::StepLocation;
use crate::planner::program_planner::row_order::join_order;
use crate::planner::program_planner::row_order::merged_copies;
use crate::planner::program_planner::row_order::projected_rows;
use crate::planner::program_planner::row_order::share_key_coordinates;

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
/// Columns of an input that repeat a value share one coordinate, and those
/// that hold a constant hold none; the matches of an aggregate over groups
/// are the exception, each of their columns counting as a value of its own.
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
    // An aggregate over groups answers for a group with no match too, so
    // its keys are the groups', whatever its matches equate or fix.
    let answers_unmatched_groups = match step.operation() {
        Operation::AggregateToRow | Operation::AggregateToKv => right.is_some(),
        Operation::RowToRow
        | Operation::RowToKv
        | Operation::KvToRow
        | Operation::KvToKv
        | Operation::JoinToRow
        | Operation::JoinToKv
        | Operation::AntiJoinToRow
        | Operation::AntiJoinToKv => false,
    };
    for (input, &source) in sources.iter().enumerate() {
        let arriving = sorted_rows(choice, source, next);
        if input == 0 && answers_unmatched_groups {
            rows.push(arriving);
            continue;
        }
        // A column that repeats another, or holds a constant, adds nothing
        // to the order: sorting by it again moves no row.
        let distinct = reader_form(source).and_then(|form| merged_copies(&arriving, form));
        rows.push(distinct.unwrap_or(arriving));
    }

    let (sorted_by, keeps_right) = match step.operation() {
        Operation::RowToRow | Operation::RowToKv | Operation::KvToRow | Operation::KvToKv => {
            (std::mem::take(&mut rows.first_mut()?.sorted_by), false)
        }
        Operation::JoinToRow | Operation::JoinToKv => {
            let sides = if choice.is_swapped(location) {
                [1, 0]
            } else {
                [0, 1]
            };
            (join_order(&mut rows, &arities, sides)?, false)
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
            row.origins.truncate(key_width);
            let keys: BTreeSet<usize> = row.coordinates.iter().flatten().copied().collect();
            let mut sorted_by = std::mem::take(&mut row.sorted_by);
            sorted_by.retain(|coordinate| keys.contains(coordinate));
            sorted_by.push(result);
            row.coordinates.push(Some(result));
            row.origins.push(None);
            // The output reads the aggregated row alone.
            rows.truncate(1);
            (sorted_by, false)
        }
    };
    let flow = step.flow();
    let expressions = flow.key().iter().chain(flow.value().iter());
    projected_rows(expressions, &rows, &arities, keeps_right, sorted_by, next)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::planner::program_planner::physical_layout::selection::Producer;
    use crate::planner::program_planner::physical_layout::selection::cost::prepare_costs;
    use crate::test_harness::planned;

    /// `p` and `q` are value columns of `R` that copy its keys `b` and `a`.
    /// The output arrives in the order of the keys, so those are the slots
    /// to ask for; reordering the copies would move no row.
    #[test]
    fn a_copy_of_a_key_column_requests_the_key_slot() {
        let (program, plan) = planned(
            ".decl R(p:int32,q:int32,a:int32,b:int32)\n.input R\n\
             .decl S(a:int32,b:int32,z:int32)\n.input S\n\
             .decl Out(p:int32,q:int32,z:int32)\n.output Out\n\
             Out(p,q,z) :- R(p,q,a,b), S(a,b,z), p = b, q = a.",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let join = costs
            .iter()
            .find(|cost| {
                matches!(
                    cost.output,
                    Source::Produced(Producer::Transformation { step, .. })
                        if step.operation() == Operation::JoinToRow
                )
            })
            .unwrap();
        let left = join.inputs[0].layout().unwrap();

        let order = join.analyze(&LayoutAssignment::default()).unwrap();

        let requested: Vec<_> = order
            .source_slots()
            .into_iter()
            .filter(|slot| slot.location == left)
            .map(|slot| slot.slot)
            .collect();
        assert_eq!(order.permutation().unwrap(), [1, 0, 2]);
        assert_eq!(requested, [1, 0]);
    }

    /// `x = y` makes the two columns of `R` copies of one value, so the
    /// join, which arrives sorted by `y`, is already sorted by `x`.
    #[test]
    fn a_step_reads_two_equated_columns_as_one_value() {
        let (program, plan) = planned(
            ".decl R(x:int32,y:int32)\n.input R\n\
             .decl S(y:int32,z:int32)\n.input S\n\
             .decl Out(x:int32,z:int32)\n.output Out\n\
             Out(x,z) :- R(x,y), S(y,z), x = y.",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let join = costs
            .iter()
            .find(|cost| {
                matches!(
                    cost.output,
                    Source::Produced(Producer::Transformation { step, .. })
                        if step.operation() == Operation::JoinToRow
                )
            })
            .unwrap();

        let order = join.analyze(&LayoutAssignment::default()).unwrap();

        assert_eq!(order.permutation().unwrap(), [0, 1]);
    }

    /// A group with no match still answers, so what the matches equate
    /// says nothing about the keys the aggregate emits.
    #[test]
    fn an_aggregate_over_groups_reads_no_copies_from_its_matches() {
        let (program, plan) = planned(
            ".decl A(x:int32,y:int32)\n.input A\n\
             .decl G(y:int32,x:int32,n:int32)\n.output G\n\
             G(y,x,n) :- A(x,y), n = count : { x = y }.",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let aggregate = costs
            .iter()
            .find(|cost| {
                matches!(
                    cost.output,
                    Source::Produced(Producer::Transformation { step, .. })
                        if step.operation() == Operation::AggregateToRow
                )
            })
            .unwrap();

        let order = aggregate.analyze(&LayoutAssignment::default()).unwrap();

        assert_eq!(order.permutation().unwrap(), [1, 0, 2]);
    }

    /// The right row holds its key columns, then one other column, 5.
    // Cases: left key, right key, right row after, its order after, key.
    #[rstest]
    #[case::pair(&[Some(0)], &[Some(3)], &[Some(0), Some(5)], &[0, 5], &[0])]
    #[case::left_constant(&[None], &[Some(3)], &[None, Some(5)], &[5], &[])]
    #[case::right_constant(&[Some(0)], &[None], &[None, Some(5)], &[5], &[0])]
    #[case::right_copies(
        &[Some(0), Some(1)], &[Some(3), Some(3)],
        &[Some(0), Some(0), Some(5)], &[0, 5], &[0, 1],
    )]
    #[case::left_copies(
        &[Some(0), Some(0)], &[Some(3), Some(4)],
        &[Some(0), Some(0), Some(5)], &[0, 5], &[0],
    )]
    fn a_matched_right_key_column_takes_what_the_left_one_holds(
        #[case] left: &[Option<usize>],
        #[case] right: &[Option<usize>],
        #[case] coordinates: &[Option<usize>],
        #[case] sorted_by: &[usize],
        #[case] key: &[usize],
    ) {
        let row = |key: &[Option<usize>], other: usize| {
            let coordinates: Vec<_> = key.iter().copied().chain([Some(other)]).collect();
            let mut sorted_by: Vec<usize> = coordinates.iter().flatten().copied().collect();
            sorted_by.dedup();
            SortedRows {
                origins: vec![None; coordinates.len()],
                coordinates,
                sorted_by,
            }
        };
        let mut rows = [row(left, 2), row(right, 5)];
        let arities = [(left.len(), 1), (right.len(), 1)];

        let shared = share_key_coordinates(&mut rows, &arities).unwrap();

        assert_eq!(rows[1].coordinates, coordinates);
        assert_eq!(rows[1].sorted_by, sorted_by);
        assert_eq!(shared, key.iter().copied().collect());
    }

    #[test]
    fn keys_of_different_widths_share_nothing() {
        let row = |width: usize| SortedRows {
            coordinates: (0..width).map(Some).collect(),
            sorted_by: (0..width).collect(),
            origins: vec![None; width],
        };
        let mut rows = [row(2), row(1)];

        assert_eq!(share_key_coordinates(&mut rows, &[(2, 0), (1, 0)]), None);
    }
}
