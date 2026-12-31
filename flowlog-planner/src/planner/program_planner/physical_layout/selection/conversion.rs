//! One cost term under an assignment: the reordering it performs.
//!
//! Take a join `J(x, y, z) :- A(x, y), B(x, z)` on `x`. Its rows arrive
//! sorted by `x`, then `y`, then `z`. If the assignment sorts the output of
//! `J` by `(z, x, y)`, the term has to turn the first order into the second,
//! and the distance between the two is its score.
//!
//! [`CostTerm::analyze`] computes both halves and returns them as a
//! [`ScanOrder`]:
//!
//! - how the rows arrive, a [`SortedRows`]. `step` builds it for a step,
//!   `binding` for the inputs and the output of a binding, and `slots` for
//!   a collection that is read as it is.
//! - which slots the output is sorted by, which `slots` reads from the
//!   assignment.
//!
//! To compare the two, every independent column value gets a number, its
//! *coordinate*: above, `x` is 0, `y` is 1, `z` is 2. The rows arrive by
//! `(0, 1, 2)`, the output wants `(2, 0, 1)`, and that permutation is what
//! [`ScanOrder::permutation`] returns.

use std::collections::BTreeSet;

use binding::binding_input_rows;
use binding::contributor_form;
use binding::export_rows;
use binding::merged_copies;
use binding::seed_adapter;
use slots::input_adapter_required;
use slots::physical_rows;
use slots::selected_slots;
use slots::sorted_rows;
use slots::sorting_slots;
use step::step_output_rows;

use super::Producer;
use super::Source;
use super::cost::CostTerm;
use super::cost::SortSite;
use crate::planner::RelationBinding;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::LayoutLocation;

mod binding;
mod slots;
mod step;

// =============================================================================
// SortedRows
// =============================================================================

/// The rows at one place of the plan and the order they arrive sorted by.
/// A coordinate numbers one independent column value; two slots that hold
/// copies of a value share one.
#[derive(Debug)]
struct SortedRows {
    /// The coordinate each slot holds; `None` for a constant.
    coordinates: Vec<Option<usize>>,
    /// The coordinates in the order the rows arrive sorted by, those a
    /// projection dropped included.
    sorted_by: Vec<usize>,
    /// The slot of an input each slot's value is copied from; `None` for a
    /// computed or constant value and for an input that selects no layout.
    origins: Vec<Option<LayoutSlot>>,
}

/// One slot of the collection whose layout is selected at `location`: a
/// column's position in that collection as planned, keys before values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct LayoutSlot {
    pub(super) location: LayoutLocation,
    pub(super) slot: usize,
}

// =============================================================================
// ScanOrder
// =============================================================================

/// A cost term under an assignment: how its rows arrive, and what its
/// output is sorted by.
#[derive(Debug)]
pub(super) struct ScanOrder {
    /// The rows as they arrive, by the slots of the output.
    rows: SortedRows,
    /// `rows` with the columns that repeat a value sharing one coordinate
    /// and those that hold a constant holding none, for a contributor that
    /// has such columns. The reordering is scored on it.
    distinct: Option<SortedRows>,
    /// The slots the output is sorted by, first to last; empty when the
    /// term sorts nothing.
    slots: Vec<usize>,
    /// Where the layout of the output is selected; `None` for an output
    /// that selects none.
    output: Option<LayoutLocation>,
}

impl ScanOrder {
    /// Returns the reordering the term performs: for each column the
    /// output is sorted by, first to last, its position in the order the
    /// rows arrive sorted by. Columns the output does not sort by follow in
    /// arrival order, so the result is a permutation. A constant and a
    /// second copy of a value are no columns of their own.
    ///
    /// Returns `None` when the output is sorted by a slot or a value the
    /// arriving rows do not hold.
    #[must_use]
    pub(super) fn permutation(&self) -> Option<Vec<usize>> {
        let row = self.scored_rows();
        let mut placed = vec![false; row.sorted_by.len()];
        let mut permutation = Vec::with_capacity(placed.len());
        for &slot in &self.slots {
            let Some(coordinate) = *row.coordinates.get(slot)? else {
                continue;
            };
            let position = row
                .sorted_by
                .iter()
                .position(|&other| other == coordinate)?;
            if !placed[position] {
                placed[position] = true;
                permutation.push(position);
            }
        }
        let unsorted = (0..placed.len()).filter(|&position| !placed[position]);
        permutation.extend(unsorted);
        Some(permutation)
    }

    /// Returns the rows the reordering is scored on: those with repeated
    /// and constant columns merged, when the term has them.
    #[must_use]
    fn scored_rows(&self) -> &SortedRows {
        self.distinct.as_ref().unwrap_or(&self.rows)
    }

    /// Returns the slots the output is sorted by, in the order their
    /// values arrive sorted by: the order that would leave the term nothing
    /// to sort. A slot that holds a constant comes last. Empty when the
    /// output selects no layout.
    #[must_use]
    pub(super) fn target_slots(&self) -> Vec<LayoutSlot> {
        let Some(location) = self.output else {
            return Vec::new();
        };
        let row = self.scored_rows();
        let arrival = |slot: &usize| {
            row.coordinates[*slot]
                .and_then(|coordinate| row.sorted_by.iter().position(|&other| other == coordinate))
                .unwrap_or(usize::MAX)
        };
        let mut slots = self.slots.clone();
        slots.sort_by_key(arrival);
        slots
            .into_iter()
            .map(|slot| LayoutSlot { location, slot })
            .collect()
    }

    /// Returns the slots of the inputs that the output's sort columns are
    /// copied from, in the order the output is sorted by: the order the
    /// inputs would arrive in to leave the term nothing to sort. Left out
    /// are a column that is computed or copied from an input that selects
    /// no layout, a constant, and a second copy of a value: none of them
    /// asks an input for an order the score depends on.
    #[must_use]
    pub(super) fn source_slots(&self) -> Vec<LayoutSlot> {
        let row = self.scored_rows();
        let mut seen = BTreeSet::new();
        self.slots
            .iter()
            .filter(|&&slot| {
                row.coordinates[slot].is_some_and(|coordinate| seen.insert(coordinate))
            })
            .filter_map(|&slot| row.origins[slot])
            .collect()
    }
}

// =============================================================================
// CostTerm::analyze
// =============================================================================

impl CostTerm<'_> {
    /// Returns how the rows of this term arrive and what its output is
    /// sorted by, with the layouts `choice` selects.
    ///
    /// Returns `None` when a layout selected at one of its ends has
    /// another arity than the end, or the term's ends do not fit its site.
    #[must_use]
    pub(super) fn analyze(&self, choice: &LayoutAssignment) -> Option<ScanOrder> {
        let mut ends = self.inputs.iter().copied().chain([self.output]);
        if !ends.all(|end| layout_arity_matches(choice, end)) {
            return None;
        }

        let input = self.inputs[0];
        let output = self.output;
        // What a step or a binding emits is sorted as the term says; an
        // adapter sorts the whole row, and nothing when it is not needed.
        let sorted = || sorting_slots(choice, output, self.sort_columns);
        let adapted = |required: bool| {
            if required {
                selected_slots(choice, output)
            } else {
                Vec::new()
            }
        };

        let mut distinct = None;
        let (row, slots) = match self.site {
            SortSite::Transformation(_) => {
                let Source::Produced(Producer::Transformation { location, step }) = output else {
                    return None;
                };
                let row = step_output_rows(choice, location, step, &self.inputs, &mut 0)?;
                (row, sorted())
            }
            SortSite::InputAdapter(_) | SortSite::ContributorAdapter { .. } => {
                let row = sorted_rows(choice, input, &mut 0);
                (row, adapted(input_adapter_required(choice, output)))
            }
            SortSite::SeedAdapter { .. } => {
                let adapter = seed_adapter(collapse_binding(output)?, input, output, choice)?;
                (adapter.row, adapted(adapter.required))
            }
            SortSite::BindingInput { input: index, .. } => {
                let binding = collapse_binding(output)?;
                let row = binding_input_rows(binding, input, output, index, choice)?;
                distinct = contributor_form(input).and_then(|form| merged_copies(&row, form));
                (row, sorted())
            }
            SortSite::BindingReduction { .. } => (physical_rows(choice, input), sorted()),
            SortSite::BindingExport { .. } => {
                let Source::Produced(Producer::BindingOutput { binding }) = output else {
                    return None;
                };
                (export_rows(binding, input, choice)?, sorted())
            }
        };
        Some(ScanOrder {
            rows: row,
            distinct,
            slots,
            output: output.layout(),
        })
    }
}

/// Returns the binding `source` is the collapse of; `None` when it is
/// anything else.
#[must_use]
fn collapse_binding<'plan>(source: Source<'plan>) -> Option<&'plan RelationBinding> {
    match source {
        Source::Produced(Producer::BindingCollapse { binding, .. }) => Some(binding),
        Source::Produced(_) | Source::Read(_) => None,
    }
}

/// Returns `true` if each layout `choice` selects for `source`, and for
/// the producer behind it, has the arity of `source`.
#[must_use]
fn layout_arity_matches(choice: &LayoutAssignment, source: Source<'_>) -> bool {
    let arity = source.arity();
    let valid = |location| {
        choice
            .layouts
            .get(&location)
            .is_none_or(|permutation| permutation.arity() == arity)
    };
    source.layout().is_none_or(valid)
        && match source {
            Source::Read(view) => view.producer.layout().is_none_or(valid),
            Source::Produced(_) => true,
        }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flowlog_common::compute_fp;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::super::cost::CostEvaluator;
    use super::super::cost::prepare_costs;
    use super::*;
    use crate::planner::Operation;
    use crate::planner::ProgramPlanner;
    use crate::planner::RelationBinding;
    use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
    use crate::planner::program_planner::physical_layout::selection::cost::SortColumns;
    use crate::test_harness::planned;

    const JOIN_SCAN: &str = "\
        .decl L(k:int32,x:int32)\n.input L\n\
        .decl R(k:int32,y:int32)\n.input R\n\
        .decl Out(k:int32,x:int32,y:int32)\n.output Out\n\
        Out(k,x,y) :- L(k,x), R(k,y).";

    // Cases: program, operation, join swapped, completed scan order, score.
    #[rstest]
    #[case::join(JOIN_SCAN, Operation::JoinToRow, false, &[0, 1, 2], 0)]
    #[case::swapped_join(JOIN_SCAN, Operation::JoinToRow, true, &[0, 2, 1], 2)]
    #[case::antijoin(
        ".decl Data(k:int32,b:int32,c:int32)\n.input Data\n\
         .decl Ban(k:int32)\n.input Ban\n\
         .decl Out(c:int32,b:int32,k:int32)\n.output Out\n\
         Out(c,b,k) :- Data(k,b,c), !Ban(k).",
        Operation::AntiJoinToRow, false, &[2, 1, 0], 8,
    )]
    #[case::grouped_aggregate(
        ".decl Edge(k:int32,v:int32)\n.input Edge\n\
         .decl Node(k:int32)\n.input Node\n\
         .decl Out(n:int32,k:int32)\n.output Out\n\
         Out(n,k) :- Node(k), n = sum v : Edge(k,v).",
        Operation::AggregateToRow, false, &[1, 0], 1,
    )]
    #[case::ungrouped_aggregate(
        ".decl Edge(k:int32,v:int32)\n.input Edge\n\
         .decl Out(n:int32)\n.output Out\n\
         Out(n) :- n = sum v : Edge(_,v).",
        Operation::AggregateToRow, false, &[0], 0,
    )]
    #[case::computed_and_constant_output(
        ".decl R(a:int32,b:int32)\n.input R\n\
         .decl Out(fixed:int32,total:int32,a:int32)\n.output Out\n\
         Out(7,a+b,a) :- R(a,b).",
        Operation::RowToRow, false, &[2, 0, 1], 6,
    )]
    fn transformation_cost_uses_the_operation_scan_order(
        #[case] source: &str,
        #[case] operation: Operation,
        #[case] swapped: bool,
        #[case] permutation: &[usize],
        #[case] expected_score: u128,
    ) {
        let program = program(source);
        let plan = ProgramPlanner::before_layout_search(&program, &mut None).unwrap();
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let mut matching = costs.iter().filter_map(|cost| match cost.output {
            Source::Produced(Producer::Transformation { step, location, .. })
                if step.operation() == operation =>
            {
                Some((location, cost))
            }
            _ => None,
        });
        let (location, cost) = matching.next().unwrap();
        assert!(matching.next().is_none());
        let mut choice = LayoutAssignment::default();
        if swapped {
            choice.swapped_joins.insert(location);
        }
        assert_eq!(
            cost.analyze(&choice).unwrap().permutation().unwrap(),
            permutation
        );
        let mut evaluator = CostEvaluator::default();
        assert_eq!(
            evaluator.score(std::slice::from_ref(cost), &choice),
            Some(expected_score)
        );
    }

    /// Projection completion is private scan metadata; the numeric inversion
    /// model only sees the completed permutation.
    // Cases: scan width, visible coordinates, completed permutation.
    #[rstest]
    #[case::projection(3, &[Some(2)], &[2, 0, 1])]
    #[case::retained_prefix(3, &[Some(0), Some(1)], &[0, 1, 2])]
    #[case::constant_copy(3, &[None, Some(0), Some(0), Some(1)], &[0, 1, 2])]
    #[case::wide_projection(5, &[Some(2), Some(3), Some(4)], &[2, 3, 4, 0, 1])]
    fn projections_keep_dropped_scan_dimensions(
        #[case] width: usize,
        #[case] fields: &[Option<usize>],
        #[case] expected: &[usize],
    ) {
        let scan = ScanOrder {
            rows: SortedRows {
                coordinates: fields.to_vec(),
                sorted_by: (0..width).collect(),
                origins: vec![None; fields.len()],
            },
            slots: (0..fields.len()).collect(),
            distinct: None,
            output: Some(LayoutLocation::Input(0)),
        };
        assert_eq!(scan.permutation().unwrap(), expected);
    }

    /// Slot 0 holds a constant, slots 1 and 3 hold values that arrive
    /// second and first, and slot 2 holds a computed value sorted last.
    fn four_slots(slots: &[usize], output: Option<LayoutLocation>) -> ScanOrder {
        let input = |slot| {
            Some(LayoutSlot {
                location: LayoutLocation::Input(5),
                slot,
            })
        };
        ScanOrder {
            rows: SortedRows {
                coordinates: vec![None, Some(1), Some(2), Some(0)],
                sorted_by: vec![0, 1, 2],
                origins: vec![None, input(1), None, input(0)],
            },
            distinct: None,
            slots: slots.to_vec(),
            output,
        }
    }

    // Cases: slots the output is sorted by, those slots in arrival order.
    #[rstest]
    #[case::already_in_arrival_order(&[3, 1, 2], &[3, 1, 2])]
    #[case::reordered(&[2, 1, 3], &[3, 1, 2])]
    #[case::constant_last(&[0, 1, 3], &[3, 1, 0])]
    #[case::sorts_nothing(&[], &[])]
    fn target_slots_follow_the_order_the_values_arrive_in(
        #[case] slots: &[usize],
        #[case] expected: &[usize],
    ) {
        let location = LayoutLocation::Input(9);
        let order = four_slots(slots, Some(location));

        let expected: Vec<_> = expected
            .iter()
            .map(|&slot| LayoutSlot { location, slot })
            .collect();
        assert_eq!(order.target_slots(), expected);
    }

    #[test]
    fn an_output_that_selects_no_layout_has_no_target_slots() {
        let order = four_slots(&[3, 1, 2], None);

        assert_eq!(order.target_slots(), []);
    }

    // Cases: slots the output is sorted by, input slots they copy.
    #[rstest]
    #[case::copies(&[3, 1], &[0, 1])]
    #[case::output_order(&[1, 3], &[1, 0])]
    #[case::computed_and_constant_left_out(&[2, 1, 0, 3], &[1, 0])]
    #[case::sorts_nothing(&[], &[])]
    fn source_slots_name_the_copied_input_slots_in_output_order(
        #[case] slots: &[usize],
        #[case] expected: &[usize],
    ) {
        let order = four_slots(slots, Some(LayoutLocation::Input(9)));

        let expected: Vec<_> = expected
            .iter()
            .map(|&slot| LayoutSlot {
                location: LayoutLocation::Input(5),
                slot,
            })
            .collect();
        assert_eq!(order.source_slots(), expected);
    }

    // Cases: head, input columns, candidate order, completed permutation,
    // score.
    #[rstest]
    #[case::copies("x,x,x", "x,_,_", &[0, 1, 2], &[0], 0)]
    #[case::constants("0,x,0", "x,_,_", &[0, 1, 2], &[0], 0)]
    #[case::independent("x,v,y", "x,v,y", &[0, 1, 2], &[0, 2, 1], 2)]
    #[case::reordered_copy("x,x,y", "x,_,y", &[1, 2, 0], &[1, 0], 1)]
    fn binding_contributors_score_only_independent_scan_coordinates(
        #[case] head: &str,
        #[case] body: &str,
        #[case] order: &[usize],
        #[case] permutation: &[usize],
        #[case] expected: u128,
    ) {
        let (program, plan) = planned(&format!(
            ".decl Cand(x:int32,v:int32,y:int32)\n.input Cand\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist({head}) :- Cand({body})."
        ));
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let layout = ColumnOrder::try_new(Vec::new(), order.to_vec()).unwrap();
        let mut choice = LayoutAssignment::default();
        for source in [cost.inputs[0], cost.output] {
            choice
                .layouts
                .insert(source.layout().unwrap(), layout.clone());
        }
        assert_eq!(
            cost.analyze(&choice).unwrap().permutation().unwrap(),
            permutation
        );
        let mut evaluator = CostEvaluator::default();
        assert_eq!(
            evaluator.score(std::slice::from_ref(cost), &choice),
            Some(expected)
        );
    }

    /// The requests follow the rows the score is computed on, so a second
    /// copy of a value and a constant ask for nothing.
    // Cases: head, input columns, candidate order, target slots, source
    // slots.
    #[rstest]
    #[case::copies("x,x,x", "x,_,_", &[0, 1, 2], &[0, 2], &[0])]
    #[case::constants("0,x,0", "x,_,_", &[0, 1, 2], &[0, 2], &[])]
    #[case::independent("x,v,y", "x,v,y", &[0, 1, 2], &[0, 2], &[0, 2])]
    #[case::reordered_copy("x,x,y", "x,_,y", &[1, 2, 0], &[0, 2], &[2, 0])]
    fn binding_contributors_request_only_independent_slots(
        #[case] head: &str,
        #[case] body: &str,
        #[case] order: &[usize],
        #[case] targets: &[usize],
        #[case] sources: &[usize],
    ) {
        let (program, plan) = planned(&format!(
            ".decl Cand(x:int32,v:int32,y:int32)\n.input Cand\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist({head}) :- Cand({body})."
        ));
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        // A contributor is read at the location of its collapse.
        let location = cost.output.layout().unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            location,
            ColumnOrder::try_new(Vec::new(), order.to_vec()).unwrap(),
        );
        let named = |slots: &[usize]| -> Vec<LayoutSlot> {
            slots
                .iter()
                .map(|&slot| LayoutSlot { location, slot })
                .collect()
        };

        let scan = cost.analyze(&choice).unwrap();

        assert_eq!(scan.target_slots(), named(targets));
        assert_eq!(scan.source_slots(), named(sources));
    }

    /// Target columns distinguish values stored in weights from values in
    /// an arrangement even when permutation completion gives the same order.
    // Cases: seed mutability, arranged target slots.
    #[rstest]
    #[case::static_input("static", &[0, 2])]
    #[case::append_input("append", &[0, 2])]
    #[case::mutable_input("mutable", &[0, 2, 1])]
    fn semilattice_input_sort_includes_the_value_only_for_mutable_updates(
        #[case] mutability: &str,
        #[case] expected: &[usize],
    ) {
        let (program, plan) = planned(&format!(
            ".decl Cand(a:int32,v:int32,b:int32)\n\
             .decl Dist(a:int32,v:min<int32>,b:int32) {mutability}\n\
             .input Cand\n.input Dist\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        ));
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let scan = cost.analyze(&LayoutAssignment::default()).unwrap();
        assert_eq!(scan.slots, expected);
    }

    #[test]
    fn union_inputs_share_the_prepared_sort_columns() {
        let (program, plan) = planned(
            ".decl A(a:int32,v:int32,b:int32)\n.input A\n\
             .decl B(a:int32,v:int32,b:int32) mutable\n.input B\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist(a,v,b) :- A(a,v,b).\nDist(a,v,b) :- B(a,v,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let relation = compute_fp("dist");
        let stratum = costs
            .iter()
            .filter_map(|cost| match cost.site {
                SortSite::BindingInput {
                    stratum,
                    relation: output,
                    ..
                } if output == relation => Some(stratum),
                SortSite::Transformation(_)
                | SortSite::InputAdapter(_)
                | SortSite::ContributorAdapter { .. }
                | SortSite::SeedAdapter { .. }
                | SortSite::BindingInput { .. }
                | SortSite::BindingReduction { .. }
                | SortSite::BindingExport { .. } => None,
            })
            .max()
            .unwrap();
        let choice = LayoutAssignment::default();
        let targets: Vec<_> = costs
            .iter()
            .filter(|cost| {
                matches!(cost.site,
                SortSite::BindingInput { stratum: owner, relation: output, .. }
                if owner == stratum && output == relation)
            })
            .map(|cost| (cost.sort_columns, cost.analyze(&choice).unwrap().slots))
            .collect();
        assert_eq!(
            targets,
            [
                (SortColumns::All, vec![0, 2, 1]),
                (SortColumns::All, vec![0, 2, 1]),
            ]
        );
    }

    // Cases: seed mutability, arranged target slots.
    #[rstest]
    #[case::static_input("static", &[0])]
    #[case::append_input("append", &[0])]
    #[case::mutable_input("mutable", &[0, 1, 2])]
    fn choice_input_sort_uses_union_mutability_instead_of_output_mutability(
        #[case] mutability: &str,
        #[case] expected: &[usize],
    ) {
        let (program, plan) = planned(&format!(
            ".decl Cand(k:int32,a:int32,b:int32)\n\
             .decl Pick(k:int32,a:int32,b:int32) {mutability} choice-domain k\n\
             .input Cand\n.input Pick\n.printsize Pick\n\
             Pick(k,a,b) :- Cand(k,a,b).",
        ));
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(compute_fp("pick")),
            ColumnOrder::try_new(Vec::new(), vec![0, 2, 1]).unwrap(),
        );
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let scan = cost.analyze(&choice).unwrap();
        assert_eq!(scan.slots, expected);
    }

    // Cases: seed order, collapse order, adapter sort, binding input sort.
    #[rstest]
    #[case::unchanged(&[0, 1, 2], &[0, 1, 2], &[0, 1, 2], &[0, 2, 1])]
    #[case::adapter(&[0, 2, 1], &[0, 1, 2], &[0, 2, 1], &[0, 2, 1])]
    #[case::aligned(&[0, 2, 1], &[0, 2, 1], &[0, 1, 2], &[0, 1, 2])]
    fn semilattice_seed_adapter_sorts_the_full_row_before_grouping(
        #[case] seed_order: &[usize],
        #[case] collapse_order: &[usize],
        #[case] adapter_sort: &[usize],
        #[case] reduction_sort: &[usize],
    ) {
        let (program, plan) = planned(
            ".decl Cand(a:int32,v:int32,b:int32)\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n\
             .input Cand\n.input Dist\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let adapter_cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::SeedAdapter { .. }))
            .unwrap();
        let SortSite::SeedAdapter { stratum, relation } = adapter_cost.site else {
            unreachable!()
        };
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(compute_fp("dist")),
            ColumnOrder::try_new(Vec::new(), seed_order.to_vec()).unwrap(),
        );
        choice.layouts.insert(
            LayoutLocation::BindingCollapse { stratum, relation },
            ColumnOrder::try_new(Vec::new(), collapse_order.to_vec()).unwrap(),
        );
        let adapter = adapter_cost.analyze(&choice).unwrap();
        let reduction_cost = costs
            .iter()
            .find(|cost| {
                cost.site
                    == SortSite::BindingInput {
                        stratum,
                        relation,
                        input: 0,
                    }
            })
            .unwrap();
        let reduction = reduction_cost.analyze(&choice).unwrap();
        assert_eq!(adapter.permutation().unwrap(), adapter_sort);
        assert_eq!(reduction.permutation().unwrap(), reduction_sort);
    }

    #[test]
    fn an_aligned_seed_uses_the_original_collapse_slots_for_its_scan() {
        let (program, plan) = planned(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl Out(a:int32,b:int32)\n.input Out\n.printsize Out\n\
             Out(a,b) :- E(a,b).",
        );
        let relation = compute_fp("out");
        let mut strata = plan.into_strata();
        let RelationBinding::Dedup {
            collapse, output, ..
        } = strata[0]
            .relation_bindings_mut()
            .get_mut(&relation)
            .unwrap()
        else {
            panic!("Out is a dedup binding");
        };
        // Give the native collapse a different slot numbering from its seed.
        let swapped = ColumnOrder::try_new(vec![], vec![1, 0]).unwrap();
        *collapse = Arc::new(swapped.apply(collapse).unwrap());
        *output = Arc::clone(collapse);

        let costs = prepare_costs(&strata, &program).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::BindingCollapse {
                stratum: 0,
                relation,
            },
            ColumnOrder::try_new(vec![], vec![1, 0]).unwrap(),
        );
        let adapter = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::SeedAdapter { .. }))
            .unwrap()
            .analyze(&choice)
            .unwrap();
        assert!(adapter.slots.is_empty());
        let reduction = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap()
            .analyze(&choice)
            .unwrap();
        assert_eq!(reduction.permutation().unwrap(), [0, 1]);
    }

    #[test]
    fn conversion_analysis_rejects_a_wrong_arity_for_any_input_view_layout() {
        let (program, plan) = planned(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- E(a,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let input = cost.inputs[0];
        let locations = [
            cost.output.layout(),
            input.layout(),
            input.producer().layout(),
        ];
        for location in locations.map(Option::unwrap) {
            let mut choice = LayoutAssignment::default();
            choice.layouts.insert(
                location,
                ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap(),
            );
            assert!(
                cost.analyze(&choice).is_none(),
                "invalid arity at {location:?}"
            );
        }
    }

    // Cases: producer order, required order, adapter sort, binding input sort.
    #[rstest]
    #[case::unchanged(&[0, 1, 2], &[0, 1, 2], &[0, 1, 2], &[0, 2, 1])]
    #[case::adapter(&[0, 2, 1], &[0, 1, 2], &[0, 2, 1], &[0, 2, 1])]
    #[case::aligned(&[0, 2, 1], &[0, 2, 1], &[0, 1, 2], &[0, 1, 2])]
    fn contributor_adapter_sorts_the_full_row_before_grouping(
        #[case] producer_order: &[usize],
        #[case] required_order: &[usize],
        #[case] adapter_sort: &[usize],
        #[case] reduction_sort: &[usize],
    ) {
        let (program, plan) = planned(
            ".decl Cand(a:int32,v:int32,b:int32)\n.input Cand\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let adapter = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::ContributorAdapter { .. }))
            .unwrap();
        let reduction = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            adapter.inputs[0].layout().unwrap(),
            ColumnOrder::try_new(Vec::new(), producer_order.to_vec()).unwrap(),
        );
        for location in [adapter.output.layout(), reduction.output.layout()] {
            choice.layouts.insert(
                location.unwrap(),
                ColumnOrder::try_new(Vec::new(), required_order.to_vec()).unwrap(),
            );
        }

        assert_eq!(
            adapter.analyze(&choice).unwrap().permutation().unwrap(),
            adapter_sort
        );
        assert_eq!(
            reduction.analyze(&choice).unwrap().permutation().unwrap(),
            reduction_sort
        );
    }

    #[test]
    fn reordering_equivalent_columns_has_no_input_conversion_cost() {
        let (program, plan) = planned(
            ".decl R(x:int32)\n.input R\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(x,x) :- R(x).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let adapter = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::ContributorAdapter { .. }))
            .unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            adapter.output.layout().unwrap(),
            ColumnOrder::try_new(vec![], vec![1, 0]).unwrap(),
        );

        assert_eq!(
            adapter.analyze(&choice).unwrap().permutation().unwrap(),
            [0, 1],
        );
    }
}
