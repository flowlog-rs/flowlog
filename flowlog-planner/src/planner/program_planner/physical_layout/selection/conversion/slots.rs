//! Which slots an end of a cost term holds, and in which order.
//!
//! A slot is a column's position in the collection as planned, keys before
//! values. [`selected_slots`] reads the order an assignment selects for
//! them; [`grouping_slots`] and [`sorting_slots`] say which of them a term
//! sorts by; [`sorted_rows`] and [`physical_rows`] build the
//! [`SortedRows`] an end is read as.

use super::super::InputView;
use super::super::Producer;
use super::super::Source;
use super::LayoutSlot;
use super::SortedRows;
use crate::planner::RelationBinding;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
use crate::planner::program_planner::physical_layout::selection::cost::SortColumns;

/// Returns the slots of `source` in the order `choice` selects for it,
/// keys before values: the order as planned when it selects none.
#[must_use]
pub(super) fn selected_slots(choice: &LayoutAssignment, source: Source<'_>) -> Vec<usize> {
    let arity = source.arity();
    let selected = source
        .layout()
        .and_then(|output| choice.layouts.get(&output));
    let Some(selected) = selected else {
        return (0..arity.0 + arity.1).collect();
    };
    selected
        .key()
        .iter()
        .copied()
        .chain(selected.value().iter().map(|&slot| arity.0 + slot))
        .collect()
}

/// Returns `true` if the reader `source` needs an adapter after its
/// producer: at some position, the layout `choice` selects for the reader
/// holds another column than the layout its producer emits. Two columns
/// that hold the same value are one column here. Always `false` for an end
/// that is not a reader.
#[must_use]
pub(super) fn input_adapter_required(choice: &LayoutAssignment, source: Source<'_>) -> bool {
    let Source::Read(InputView {
        location,
        producer,
        reader,
    }) = source
    else {
        return false;
    };
    let arity = reader.arity();
    let required = choice.layout(location, arity);
    let actual = producer
        .layout()
        .map(|producer| choice.layout(producer, arity))
        .unwrap_or_else(|| ColumnOrder::identity(arity));
    let blocks = [
        (
            reader.kv_layout().key(),
            reader.canonical().key(),
            required.key(),
            actual.key(),
        ),
        (
            reader.kv_layout().value(),
            reader.canonical().value(),
            required.value(),
            actual.value(),
        ),
    ];
    blocks
        .into_iter()
        .any(|(physical, canonical, required, actual)| {
            required.iter().zip(actual).any(|(&required, &actual)| {
                physical[required] != physical[actual] || canonical[required] != canonical[actual]
            })
        })
}

/// Returns the slots `source` is grouped by, in the order `choice` selects:
/// every slot, except for a collapse. A semilattice collapse groups by all but
/// its merged column, a choice collapse by its domain. A reader that takes
/// a collapse without an adapter is grouped as the collapse is.
#[must_use]
pub(super) fn grouping_slots(choice: &LayoutAssignment, source: Source<'_>) -> Vec<usize> {
    let mut slots = selected_slots(choice, source);
    let collapse = match source {
        Source::Produced(Producer::BindingCollapse { binding, .. }) => Some(binding),
        // A reader that takes a collapse as it is reads its grouping too.
        Source::Read(InputView {
            producer: Producer::BindingCollapse { binding, .. },
            ..
        }) if !input_adapter_required(choice, source) => Some(binding),
        Source::Produced(_) | Source::Read(_) => None,
    };
    if let Some(binding) = collapse {
        match binding {
            RelationBinding::Dedup { .. } => {}
            RelationBinding::Semilattice { merge_index, .. } => {
                slots.retain(|slot| slot != merge_index);
            }
            RelationBinding::Choice { domain, .. } => slots.retain(|slot| domain.contains(slot)),
        }
    }
    slots
}

/// Returns every slot of `source`: those it is grouped by first, then the
/// others, each part in the order `choice` selects.
#[must_use]
fn grouping_first_slots(choice: &LayoutAssignment, source: Source<'_>) -> Vec<usize> {
    let mut slots = grouping_slots(choice, source);
    let selected = selected_slots(choice, source);
    for slot in selected {
        if !slots.contains(&slot) {
            slots.push(slot);
        }
    }
    slots
}

/// Returns the slots a term whose output is `source` sorts by, first to
/// last, as `columns` says.
#[must_use]
pub(super) fn sorting_slots(
    choice: &LayoutAssignment,
    source: Source<'_>,
    columns: SortColumns,
) -> Vec<usize> {
    match columns {
        SortColumns::Physical => selected_slots(choice, source),
        SortColumns::GroupKey => grouping_slots(choice, source),
        SortColumns::All => grouping_first_slots(choice, source),
    }
}

/// Returns the rows of `source` as they arrive from it: every slot holds a
/// coordinate of its own, taken from `next`, and has itself as its origin,
/// and the rows are sorted by the grouping slots, then by the others. An
/// end that selects no layout is sorted in slot order and names no origin.
#[must_use]
pub(super) fn sorted_rows(
    choice: &LayoutAssignment,
    source: Source<'_>,
    next: &mut usize,
) -> SortedRows {
    let arity = source.arity();
    let width = arity.0 + arity.1;
    let mut row = SortedRows {
        coordinates: vec![None; width],
        sorted_by: Vec::with_capacity(width),
        origins: vec![None; width],
    };
    let output = source.layout();
    let slots = if output.is_some() {
        grouping_first_slots(choice, source)
    } else {
        (0..width).collect()
    };
    for slot in slots {
        row.coordinates[slot] = Some(*next);
        row.sorted_by.push(*next);
        row.origins[slot] = output.map(|location| LayoutSlot { location, slot });
        *next += 1;
    }
    row
}

/// Returns the rows of `source` sorted by its slots in the order `choice`
/// selects, whatever it is grouped by: the rows before a reduction groups
/// them.
#[must_use]
pub(super) fn physical_rows(choice: &LayoutAssignment, source: Source<'_>) -> SortedRows {
    let mut row = sorted_rows(choice, source, &mut 0);
    row.sorted_by = selected_slots(choice, source)
        .into_iter()
        .filter_map(|slot| row.coordinates[slot])
        .collect();
    row
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::planner::TransformationArgument;
    use crate::planner::program_planner::physical_layout::selection::cost::CostEvaluator;
    use crate::planner::program_planner::physical_layout::selection::cost::SortSite;
    use crate::planner::program_planner::physical_layout::selection::cost::prepare_costs;
    use crate::test_harness::planned;

    /// The grouping order is private metadata beyond the numeric cost.
    #[test]
    fn a_matching_input_view_preserves_its_producers_grouping_scan() {
        let (program, plan) = planned(
            ".decl Cand(a:int32,v:int32,b:int32)\n.input Cand\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let location = cost.inputs[0].layout().unwrap();
        let Source::Produced(Producer::BindingCollapse { binding, .. }) = cost.output else {
            unreachable!()
        };
        let view = Source::Read(InputView {
            location,
            producer: cost.output.producer(),
            reader: binding.collapse(),
        });
        let row = sorted_rows(&LayoutAssignment::default(), view, &mut 0);

        assert_eq!(row.coordinates, [Some(0), Some(2), Some(1)]);
        assert_eq!(
            row.origins,
            [
                Some(LayoutSlot { location, slot: 0 }),
                Some(LayoutSlot { location, slot: 1 }),
                Some(LayoutSlot { location, slot: 2 }),
            ],
        );
    }

    /// This private scan metadata distinguishes grouping order from the
    /// physical row format, which a numeric conversion score alone hides.
    #[test]
    fn semilattice_sort_groups_by_other_columns_even_when_the_merge_value_is_first() {
        let (program, plan) = planned(
            ".decl Cand(a:int32,v:int32,b:int32)\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n\
             .input Cand\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let source = cost.output;
        let Source::Produced(Producer::BindingCollapse { binding, .. }) = source else {
            unreachable!()
        };
        let output = source.layout().unwrap();
        let logical = binding.collapse().relation_layout(3).unwrap();
        let slots: Vec<_> = logical
            .iter()
            .map(|argument| match argument {
                TransformationArgument::KV((false, slot)) => *slot,
                TransformationArgument::KV((true, _)) | TransformationArgument::Jn(_) => {
                    unreachable!()
                }
            })
            .collect();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            output,
            ColumnOrder::try_new(Vec::new(), vec![slots[1], slots[2], slots[0]]).unwrap(),
        );
        assert_eq!(grouping_slots(&choice, source), [slots[2], slots[0]]);
        let row = sorted_rows(&choice, source, &mut 0);
        assert_eq!(
            [
                row.coordinates[slots[2]],
                row.coordinates[slots[0]],
                row.coordinates[slots[1]]
            ],
            [Some(0), Some(1), Some(2)]
        );
    }

    // Cases: selected order, grouping slots, scan coordinates, score.
    #[rstest]
    #[case::native(&[0, 1, 2], [0, 2], [Some(0), Some(2), Some(1)], 2)]
    #[case::reordered(&[2, 0, 1], [2, 0], [Some(1), Some(2), Some(0)], 0)]
    fn choice_sort_keeps_selected_order_within_the_domain(
        #[case] order: &[usize],
        #[case] grouping: [usize; 2],
        #[case] coordinates: [Option<usize>; 3],
        #[case] score: u128,
    ) {
        let (program, plan) = planned(
            ".decl Cand(a:int32,b:int32,c:int32)\n\
             .decl Pick(a:int32,b:int32,c:int32) choice-domain (c,a)\n\
             .input Cand\n.printsize Pick\n\
             Pick(a,b,c) :- Cand(a,b,c).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let source = cost.output;
        let mut choice = LayoutAssignment::default();
        let layout = ColumnOrder::try_new(Vec::new(), order.to_vec()).unwrap();
        let locations = [
            cost.inputs[0].producer().layout(),
            cost.inputs[0].layout(),
            source.layout(),
        ]
        .map(Option::unwrap);
        for location in locations {
            choice.layouts.insert(location, layout.clone());
        }
        assert_eq!(grouping_slots(&choice, source), grouping);
        let row = sorted_rows(&choice, source, &mut 0);
        assert_eq!(row.coordinates, coordinates);
        let mut evaluator = CostEvaluator::default();
        assert_eq!(
            evaluator.score(std::slice::from_ref(cost), &choice),
            Some(score)
        );
    }
}
