//! Conversion costs follow native flows back to the last sorting boundary.
//! Projection removes visible slots without removing their scan dimensions.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::plan_index::PlanIndex;
use super::plan_index::Source;
use super::variables::Column;
use crate::planner::FactorArgument;
use crate::planner::Operation;
use crate::planner::RelationBinding;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;

/// One sorting boundary's contribution from one union input or join result.
#[derive(Debug, Clone)]
pub(super) struct FeedCost {
    pub(super) output: LayoutLocation,
    pub(super) source: Source,
    pub(super) stratum: usize,
    pub(super) recursive: bool,
    pub(super) raw_output: Option<StepLocation>,
}

impl FeedCost {
    /// Orders target columns by their coordinates in the upstream scan.
    #[must_use]
    pub(super) fn scan_columns(
        &self,
        index: &PlanIndex<'_>,
        choice: &LayoutAssignment,
    ) -> Option<Vec<Column>> {
        let row = source_row(index, choice, self.source, self.raw_output, &mut 0)?;
        let mut columns: Vec<_> = sorting_slots(index, choice, self.output)
            .into_iter()
            .map(|field| {
                let coordinate = row.fields.get(field).copied().flatten();
                let rank = coordinate
                    .and_then(|coordinate| row.order.iter().position(|&field| field == coordinate))
                    .unwrap_or(usize::MAX);
                (
                    Column {
                        output: self.output,
                        field,
                    },
                    rank,
                )
            })
            .collect();
        columns.sort_by_key(|&(_, rank)| rank);
        Some(columns.into_iter().map(|(column, _)| column).collect())
    }

    /// Maps the selected target order back to the columns supplying it.
    #[must_use]
    pub(super) fn upstream_columns(
        &self,
        index: &PlanIndex<'_>,
        choice: &LayoutAssignment,
    ) -> Option<Vec<Column>> {
        let row = source_row(index, choice, self.source, self.raw_output, &mut 0)?;
        Some(
            sorting_slots(index, choice, self.output)
                .into_iter()
                .filter_map(|slot| row.origins.get(slot).copied().flatten())
                .collect(),
        )
    }

    /// Returns dependencies up to sorting boundaries, retaining join variables
    /// along the path so an input permutation can reconsider its join side.
    #[must_use]
    pub(super) fn sources(&self, index: &PlanIndex<'_>) -> Vec<Source> {
        let mut pending = vec![self.source];
        let mut visited = BTreeSet::new();
        let mut sources = Vec::new();
        while let Some(source) = pending.pop() {
            if !visited.insert(source) {
                continue;
            }
            sources.push(source);
            match source {
                Source::Transformation(location) => {
                    let step = index.transformation(location);
                    if self.raw_output == Some(location) || !sorted_operation(step.operation()) {
                        pending.extend_from_slice(index.inputs(location));
                    }
                }
                Source::BindingOutput { stratum, relation } => {
                    pending.push(Source::BindingCollapse { stratum, relation });
                }
                Source::Input(_) | Source::BindingCollapse { .. } | Source::Unit => {}
            }
        }
        sources
    }
}

/// Counts binary-record inversions for the full upstream scan. Dropped columns
/// follow the retained target columns in their original relative order.
#[must_use]
pub(super) fn feed_cost(
    index: &PlanIndex<'_>,
    term: &FeedCost,
    choice: &LayoutAssignment,
    cache: &mut HashMap<Vec<usize>, u128>,
) -> Option<u128> {
    let row = source_row(index, choice, term.source, term.raw_output, &mut 0)?;
    let target: Option<Vec<_>> = sorting_slots(index, choice, term.output)
        .into_iter()
        .map(|slot| row.fields.get(slot).copied())
        .collect();
    inversions(&row, &target?, cache)
}

/// Estimates scoring work from the number of traversed field slots, squared.
/// The bound includes discarded projection coordinates even on cache hits.
#[must_use]
pub(super) fn feed_work(index: &PlanIndex<'_>, term: &FeedCost, limit: usize) -> usize {
    let mut fields = index
        .arity(term.output)
        .0
        .saturating_add(index.arity(term.output).1)
        .saturating_add(1);
    let mut pending = vec![term.source];
    while let Some(source) = pending.pop() {
        let width = match source {
            Source::Input(relation) => index.arity(LayoutLocation::Input(relation)),
            Source::Unit => (0, 0),
            Source::Transformation(location) => {
                let step = index.transformation(location);
                if term.raw_output == Some(location) || !sorted_operation(step.operation()) {
                    pending.extend_from_slice(index.inputs(location));
                }
                step.output().arity()
            }
            Source::BindingCollapse { stratum, relation } => {
                index.binding(stratum, relation).collapse().arity()
            }
            Source::BindingOutput { stratum, relation } => {
                pending.push(Source::BindingCollapse { stratum, relation });
                index.binding(stratum, relation).output().arity()
            }
        };
        fields = fields
            .saturating_add(width.0)
            .saturating_add(width.1)
            .saturating_add(1);
        if fields.saturating_mul(fields) > limit {
            return limit.saturating_add(1);
        }
    }
    fields.saturating_mul(fields)
}

#[must_use]
pub(super) fn sorted_operation(operation: Operation) -> bool {
    match operation {
        Operation::RowToKv
        | Operation::KvToKv
        | Operation::JoinToKv
        | Operation::AntiJoinToKv
        | Operation::AggregateToKv
        | Operation::JoinToRow => true,
        Operation::RowToRow
        | Operation::KvToRow
        | Operation::AntiJoinToRow
        | Operation::AggregateToRow => false,
    }
}

/// Visible slots retain coordinates from the last sorted scan; `order` also
/// retains coordinates that intervening projections dropped.
#[derive(Debug)]
struct Row {
    fields: Vec<Option<usize>>,
    order: Vec<usize>,
    origins: Vec<Option<Column>>,
}

impl Row {
    #[must_use]
    fn slot(&self, key_width: usize, key: bool, slot: usize) -> Option<Option<usize>> {
        self.fields
            .get(if key { slot } else { key_width + slot })
            .copied()
    }
}

#[must_use]
fn selected_slots(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    output: LayoutLocation,
) -> Vec<usize> {
    let arity = index.arity(output);
    let Some(selected) = choice.layouts.get(&output) else {
        return (0..arity.0 + arity.1).collect();
    };
    selected
        .key()
        .iter()
        .copied()
        .chain(selected.value().iter().map(|&slot| arity.0 + slot))
        .collect()
}

/// Lattice values live in weights, and choice values select a winner; only
/// their grouping columns participate in arranging incoming rows.
#[must_use]
fn sorting_slots(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    output: LayoutLocation,
) -> Vec<usize> {
    let mut slots = selected_slots(index, choice, output);
    if let LayoutLocation::BindingCollapse { stratum, relation } = output {
        match index.binding(stratum, relation) {
            RelationBinding::Dedup { .. } => {}
            RelationBinding::Lattice { merge_index, .. } => {
                slots.retain(|slot| slot != merge_index);
            }
            RelationBinding::Choice { domain, .. } => slots.clone_from(domain),
        }
    }
    slots
}

#[must_use]
fn sorted_row(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    output: LayoutLocation,
    next: &mut usize,
) -> Row {
    let arity = index.arity(output);
    let width = arity.0 + arity.1;
    let mut row = Row {
        fields: vec![None; width],
        order: Vec::with_capacity(width),
        origins: vec![None; width],
    };
    let mut slots = sorting_slots(index, choice, output);
    let remaining = selected_slots(index, choice, output);
    for slot in remaining {
        if !slots.contains(&slot) {
            slots.push(slot);
        }
    }
    for slot in slots {
        row.fields[slot] = Some(*next);
        row.order.push(*next);
        row.origins[slot] = Some(Column {
            output,
            field: slot,
        });
        *next += 1;
    }
    row
}

#[must_use]
fn source_row(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    source: Source,
    raw_output: Option<StepLocation>,
    next: &mut usize,
) -> Option<Row> {
    match source {
        Source::Unit => Some(Row {
            fields: Vec::new(),
            order: Vec::new(),
            origins: Vec::new(),
        }),
        Source::Input(relation) => Some(sorted_row(
            index,
            choice,
            LayoutLocation::Input(relation),
            next,
        )),
        Source::BindingCollapse { stratum, relation } => Some(sorted_row(
            index,
            choice,
            LayoutLocation::BindingCollapse { stratum, relation },
            next,
        )),
        Source::BindingOutput { stratum, relation } => {
            let row = source_row(
                index,
                choice,
                Source::BindingCollapse { stratum, relation },
                None,
                next,
            )?;
            let binding = index.binding(stratum, relation);
            project(
                binding.flow(),
                vec![row],
                &[binding.collapse().arity()],
                /* negative */ false,
                next,
            )
        }
        Source::Transformation(location) => {
            let step = index.transformation(location);
            if raw_output != Some(location) && sorted_operation(step.operation()) {
                return Some(sorted_row(
                    index,
                    choice,
                    LayoutLocation::Transformation(location),
                    next,
                ));
            }
            let (left, right) = step.inputs();
            let inputs: Vec<_> = std::iter::once(left.as_ref())
                .chain(right.map(|input| input.as_ref()))
                .collect();
            let mut rows = Vec::with_capacity(inputs.len());
            for &source in index.inputs(location) {
                rows.push(source_row(index, choice, source, None, next)?);
            }
            let arities: Vec<_> = inputs.iter().map(|input| input.arity()).collect();
            let negative = match step.operation() {
                Operation::RowToRow
                | Operation::RowToKv
                | Operation::KvToRow
                | Operation::KvToKv => false,
                Operation::JoinToRow
                | Operation::JoinToKv
                | Operation::AntiJoinToRow
                | Operation::AntiJoinToKv => {
                    let key_width = arities[0].0;
                    if key_width != arities[1].0 {
                        return None;
                    }
                    let replacements: BTreeMap<_, _> = rows[1].fields[..key_width]
                        .iter()
                        .zip(&rows[0].fields[..key_width])
                        .map(|(&right, &left)| Some((right?, left?)))
                        .collect::<Option<_>>()?;
                    let coordinates = rows[1].fields.iter_mut().flatten();
                    for coordinate in coordinates {
                        if let Some(&replacement) = replacements.get(coordinate) {
                            *coordinate = replacement;
                        }
                    }
                    for coordinate in &mut rows[1].order {
                        if let Some(&replacement) = replacements.get(coordinate) {
                            *coordinate = replacement;
                        }
                    }
                    let negative = matches!(
                        step.operation(),
                        Operation::AntiJoinToRow | Operation::AntiJoinToKv
                    );
                    if negative {
                        rows[0].order = std::mem::take(&mut rows[1].order);
                    } else {
                        let keys: BTreeSet<_> = rows[0].fields[..key_width]
                            .iter()
                            .flatten()
                            .copied()
                            .collect();
                        let mut order: Vec<_> = rows[0]
                            .order
                            .iter()
                            .filter(|key| keys.contains(key))
                            .copied()
                            .collect();
                        let sides = if choice.is_swapped(location) {
                            [1, 0]
                        } else {
                            [0, 1]
                        };
                        for side in sides {
                            order.extend(
                                rows[side]
                                    .order
                                    .iter()
                                    .filter(|coordinate| !keys.contains(coordinate))
                                    .copied(),
                            );
                        }
                        rows[0].order = order;
                    }
                    negative
                }
                Operation::AggregateToRow | Operation::AggregateToKv => {
                    let key_width = arities[0].0;
                    let fields = &mut rows[0].fields;
                    fields.truncate(key_width);
                    let keys: BTreeSet<_> = fields.iter().flatten().copied().collect();
                    rows[0].order.retain(|coordinate| keys.contains(coordinate));
                    rows[0].order.push(*next);
                    rows[0].fields.push(Some(*next));
                    rows[0].origins.truncate(key_width);
                    rows[0].origins.push(None);
                    *next += 1;
                    rows.truncate(1);
                    false
                }
            };
            project(step.flow(), rows, &arities, negative, next)
        }
    }
}

#[must_use]
fn project(
    flow: &TransformationFlow,
    mut rows: Vec<Row>,
    arities: &[(usize, usize)],
    negative: bool,
    next: &mut usize,
) -> Option<Row> {
    let mut order = std::mem::take(&mut rows.first_mut()?.order);
    let resolve = |argument| {
        let (side, key, slot) = match argument {
            TransformationArgument::KV((key, slot)) => (usize::from(negative), key, slot),
            TransformationArgument::Jn((left, key, slot)) => (usize::from(!left), key, slot),
        };
        (side, key, slot)
    };
    let mut fields = Vec::new();
    let mut origins = Vec::new();
    let expressions = flow.key().iter().chain(flow.value().iter());
    for expression in expressions {
        if expression.rest.is_empty()
            && let FactorArgument::Var(argument) = expression.init
        {
            let (side, key, slot) = resolve(argument);
            fields.push(rows.get(side)?.slot(arities[side].0, key, slot)?);
            let original = if key { slot } else { arities[side].0 + slot };
            origins.push(rows[side].origins.get(original).copied().flatten());
        } else if expression.rest.is_empty() && matches!(expression.init, FactorArgument::Const(_))
        {
            fields.push(None);
            origins.push(None);
        } else {
            // Arithmetic correlations are outside the binary permutation
            // model; a computed output adds an independent trailing bit.
            fields.push(Some(*next));
            origins.push(None);
            order.push(*next);
            *next += 1;
        }
    }
    Some(Row {
        fields,
        order,
        origins,
    })
}

/// Counts inversions among all binary records in the scan's dimension space.
/// Appending dropped coordinates completes a projection into a permutation.
#[must_use]
fn inversions(
    row: &Row,
    target: &[Option<usize>],
    cache: &mut HashMap<Vec<usize>, u128>,
) -> Option<u128> {
    let width = row.order.len();
    if width > 64 {
        return None;
    }
    let mut seen = vec![false; width];
    let mut permutation = Vec::with_capacity(width);
    let coordinates = target.iter().flatten();
    for &coordinate in coordinates {
        let position = row.order.iter().position(|&field| field == coordinate)?;
        if !seen[position] {
            seen[position] = true;
            permutation.push(position);
        }
    }
    let positions = seen.iter().enumerate();
    for (position, &present) in positions {
        if !present {
            permutation.push(position);
        }
    }
    if let Some(&cost) = cache.get(&permutation) {
        return Some(cost);
    }
    let mut remaining = (1_u128 << width) - 1;
    let mut cost = 0_u128;
    let targets = permutation.iter().enumerate();
    for (depth, &position) in targets {
        let preceding = (1_u128 << position) - 1;
        let remaining_before = (remaining & preceding).count_ones() as usize;
        if remaining_before > 0 {
            // The first differing target bit points forward while the first
            // differing source bit points backward. Earlier matching target
            // bits constrain the other pair coordinates.
            let shift = 2 * width - 3 - depth - remaining_before;
            let prefixes = (1_u128 << remaining_before) - 1;
            cost = cost.checked_add(prefixes.checked_shl(shift.try_into().ok()?)?)?;
        }
        remaining &= !(1_u128 << position);
    }
    cache.insert(permutation, cost);
    Some(cost)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::super::super::rewrite::LayoutPermutation;
    use super::*;
    use crate::test_harness::program_planner;

    /// The binary permutation model is independent of planner construction;
    /// testing it here isolates projection completion from plan selection.
    // Cases: scan width, target coordinates, binary-record inversions.
    #[rstest]
    #[case::identity(3, &[Some(0), Some(1), Some(2)], 0)]
    #[case::late_swap(3, &[Some(0), Some(2), Some(1)], 2)]
    #[case::early_swap(3, &[Some(1), Some(0), Some(2)], 4)]
    #[case::projection(3, &[Some(2)], 6)]
    #[case::retained_prefix(3, &[Some(0), Some(1)], 0)]
    #[case::constant_copy(3, &[None, Some(0), Some(0), Some(1)], 0)]
    #[case::projection_chain(5, &[Some(2), Some(3), Some(4)], 168)]
    fn binary_cost_keeps_dropped_scan_dimensions(
        #[case] width: usize,
        #[case] target: &[Option<usize>],
        #[case] expected: u128,
    ) {
        let row = Row {
            fields: (0..width).map(Some).collect(),
            order: (0..width).collect(),
            origins: vec![None; width],
        };
        let mut cache = HashMap::new();
        assert_eq!(inversions(&row, target, &mut cache), Some(expected));
    }

    /// The numeric limit belongs to the binary model, independent of a
    /// planner's choices of visible columns and sorting boundaries.
    #[test]
    fn binary_cost_rejects_more_than_64_scan_dimensions() {
        let row = Row {
            fields: (0..65).map(Some).collect(),
            order: (0..65).collect(),
            origins: vec![None; 65],
        };
        assert_eq!(inversions(&row, &[Some(0)], &mut HashMap::new()), None);
    }

    /// This private scan metadata distinguishes grouping order from the
    /// physical row format, which a numeric conversion score alone hides.
    #[test]
    fn lattice_sort_groups_by_other_columns_even_when_the_merge_value_is_first() {
        let plan = program_planner(
            ".decl Cand(a:int32,v:int32,b:int32)\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n\
             .input Cand\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let ((stratum, relation), binding) = index.bindings().next().unwrap();
        let output = LayoutLocation::BindingCollapse { stratum, relation };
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
            LayoutPermutation::try_new(Vec::new(), vec![slots[1], slots[2], slots[0]]).unwrap(),
        );
        assert_eq!(sorting_slots(&index, &choice, output), [slots[2], slots[0]]);
        let row = source_row(
            &index,
            &choice,
            Source::BindingCollapse { stratum, relation },
            None,
            &mut 0,
        )
        .unwrap();
        assert_eq!(
            [
                row.fields[slots[2]],
                row.fields[slots[0]],
                row.fields[slots[1]]
            ],
            [Some(0), Some(1), Some(2)]
        );
    }

    /// Choice's scan metadata records its grouping key independently of its
    /// unchanged physical row format.
    #[test]
    fn choice_sort_uses_domain_order_before_the_winning_value() {
        let plan = program_planner(
            ".decl Cand(a:int32,b:int32,c:int32)\n\
             .decl Pick(a:int32,b:int32,c:int32) choice-domain (c,a)\n\
             .input Cand\n.printsize Pick\n\
             Pick(a,b,c) :- Cand(a,b,c).",
        );
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let ((stratum, relation), _) = index.bindings().next().unwrap();
        let output = LayoutLocation::BindingCollapse { stratum, relation };
        let choice = LayoutAssignment::default();
        assert_eq!(sorting_slots(&index, &choice, output), [0, 2]);
        let row = source_row(
            &index,
            &choice,
            Source::BindingCollapse { stratum, relation },
            None,
            &mut 0,
        )
        .unwrap();
        assert_eq!(row.fields, [Some(0), Some(2), Some(1)]);
    }
}
