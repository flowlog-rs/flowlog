//! Local layout conversions. Every map is modeled as a sort into its output
//! layout; a conversion reads only its immediate inputs. Projection appends
//! dropped input coordinates when completing that conversion's permutation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use flowlog_parser::Mutability;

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

/// A modeled output sort, including every map and each binding union input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SortSite {
    Transformation(StepLocation),
    SeedAdapter {
        stratum: usize,
        relation: u64,
    },
    BindingInput {
        stratum: usize,
        relation: u64,
        input: usize,
    },
    BindingExport {
        stratum: usize,
        relation: u64,
    },
}

impl SortSite {
    #[must_use]
    pub(super) fn output(self) -> Source {
        match self {
            Self::Transformation(location) => Source::Transformation(location),
            Self::SeedAdapter { stratum, relation }
            | Self::BindingInput {
                stratum, relation, ..
            } => Source::BindingCollapse { stratum, relation },
            Self::BindingExport { stratum, relation } => {
                Source::BindingOutput { stratum, relation }
            }
        }
    }

    /// Returns direct layout dependencies and a squared field-work bound.
    #[must_use]
    pub(super) fn prepare(self, index: &PlanIndex<'_>) -> (Vec<Source>, usize) {
        let mut sources = match self {
            Self::Transformation(location) => index.inputs(location).to_vec(),
            Self::SeedAdapter { stratum, relation } => {
                vec![index.binding_inputs(stratum, relation)[0]]
            }
            Self::BindingInput {
                stratum,
                relation,
                input,
            } => {
                vec![index.binding_inputs(stratum, relation)[input]]
            }
            Self::BindingExport { stratum, relation } => {
                vec![Source::BindingCollapse { stratum, relation }]
            }
        };
        sources.push(self.output());
        let mut fields = 0_usize;
        for &source in &sources {
            let arity = source_arity(index, source);
            fields = fields
                .saturating_add(arity.0)
                .saturating_add(arity.1)
                .saturating_add(1);
        }
        sources.sort_unstable();
        sources.dedup();
        (sources, fields.saturating_mul(fields))
    }

    /// Resolves the immediate input scan and the selected output layout.
    #[must_use]
    pub(super) fn analyze(
        self,
        index: &PlanIndex<'_>,
        choice: &LayoutAssignment,
    ) -> Option<ScanOrder> {
        let row = match self {
            Self::Transformation(location) => scan_step(index, choice, location, &mut 0)?,
            Self::SeedAdapter { stratum, relation } => {
                let adapter = seed_adapter(index, choice, stratum, relation)?;
                let output = LayoutLocation::BindingCollapse { stratum, relation };
                let slots = if adapter.required {
                    selected_slots(index, choice, output)
                } else {
                    Vec::new()
                };
                return Some(ScanOrder {
                    row: adapter.row,
                    slots,
                    output: Some(output),
                });
            }
            Self::BindingInput {
                stratum,
                relation,
                input,
            } => {
                let source = index.binding_inputs(stratum, relation)[input];
                if input == 0
                    && index.binding(stratum, relation).input_seed().is_some()
                    && seed_adapter(index, choice, stratum, relation)?.required
                {
                    let output = LayoutLocation::BindingCollapse { stratum, relation };
                    let mut row = sorted_row(index, choice, self.output(), &mut 0);
                    // The adapter sorts the complete row before reduction
                    // extracts its grouping key.
                    row.order = selected_slots(index, choice, output)
                        .into_iter()
                        .filter_map(|slot| row.fields[slot])
                        .collect();
                    row
                } else {
                    sorted_row(index, choice, source, &mut 0)
                }
            }
            Self::BindingExport { stratum, relation } => {
                let binding = index.binding(stratum, relation);
                let row = sorted_row(
                    index,
                    choice,
                    Source::BindingCollapse { stratum, relation },
                    &mut 0,
                );
                let mut next = row.order.len();
                project(
                    binding.flow(),
                    vec![row],
                    &[binding.collapse().arity()],
                    /* negative */ false,
                    &mut next,
                )?
            }
        };
        let output = self.output().layout();
        let slots = if let Some(output) = output {
            sorting_slots(index, choice, output)
        } else {
            let arity = source_arity(index, self.output());
            (0..arity.0 + arity.1).collect()
        };
        Some(ScanOrder { row, slots, output })
    }
}

// =============================================================================
// ScanOrder
// =============================================================================

/// One resolved scan supports both scoring and alignment queries.
#[derive(Debug)]
pub(super) struct ScanOrder {
    row: Row,
    slots: Vec<usize>,
    output: Option<LayoutLocation>,
}

impl ScanOrder {
    /// Completes a projection by appending dropped scan coordinates in their
    /// original order. Constants and repeated coordinates add no dimensions.
    #[must_use]
    pub(super) fn permutation(&self) -> Option<Vec<usize>> {
        let mut seen = vec![false; self.row.order.len()];
        let mut permutation = Vec::with_capacity(seen.len());
        for &slot in &self.slots {
            let Some(coordinate) = self.row.fields.get(slot).copied()? else {
                continue;
            };
            let position = self
                .row
                .order
                .iter()
                .position(|&field| field == coordinate)?;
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
        Some(permutation)
    }

    /// Orders target columns by their coordinates in the upstream scan.
    #[must_use]
    pub(super) fn target_columns(&self) -> Vec<Column> {
        let Some(output) = self.output else {
            return Vec::new();
        };
        let mut columns: Vec<_> = self
            .slots
            .iter()
            .map(|&field| Column { output, field })
            .collect();
        columns.sort_by_key(|column| {
            self.row.fields[column.field]
                .and_then(|coordinate| self.row.order.iter().position(|&field| field == coordinate))
                .unwrap_or(usize::MAX)
        });
        columns
    }

    /// Maps the selected target order back to the columns supplying it.
    #[must_use]
    pub(super) fn source_columns(&self) -> Vec<Column> {
        self.slots
            .iter()
            .filter_map(|&slot| self.row.origins[slot])
            .collect()
    }
}

/// Coordinates in one conversion, including dimensions its projection drops.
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

/// An optional seed sort, with fields indexed by original collapse slots.
#[derive(Debug)]
struct SeedAdapter {
    row: Row,
    required: bool,
}

#[must_use]
fn seed_adapter(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    stratum: usize,
    relation: u64,
) -> Option<SeedAdapter> {
    let binding = index.binding(stratum, relation);
    let seed = binding.input_seed()?;
    let collapse = binding.collapse();
    let (keys, width) = collapse.arity();
    if keys != 0 {
        return None;
    }
    let flatten = |argument, key_width| match argument {
        TransformationArgument::KV((true, slot)) => Some(slot),
        TransformationArgument::KV((false, slot)) => Some(key_width + slot),
        TransformationArgument::Jn(_) => None,
    };
    let seed_slots: Vec<_> = seed
        .relation_layout(width)?
        .into_iter()
        .map(|argument| flatten(argument, seed.arity().0))
        .collect::<Option<_>>()?;
    let collapse_slots: Vec<_> = collapse
        .relation_layout(width)?
        .into_iter()
        .map(|argument| flatten(argument, keys))
        .collect::<Option<_>>()?;
    let source = index.binding_inputs(stratum, relation)[0];
    let seed_order = source.layout().map_or_else(
        || (0..width).collect(),
        |output| selected_slots(index, choice, output),
    );
    let collapse_order = selected_slots(
        index,
        choice,
        LayoutLocation::BindingCollapse { stratum, relation },
    );
    let columns = seed_slots.iter().zip(&collapse_slots);
    let required = seed.arity().0 != keys
        || columns.clone().any(|(source, target)| {
            seed_order.iter().position(|slot| slot == source)
                != collapse_order.iter().position(|slot| slot == target)
        });
    let input = sorted_row(index, choice, source, &mut 0);
    let mut row = Row {
        fields: vec![None; width],
        order: input.order,
        origins: vec![None; width],
    };
    for (&source, &target) in columns {
        row.fields[target] = input.fields[source];
        row.origins[target] = input.origins[source];
    }
    Some(SeedAdapter { row, required })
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

/// Grouping fields precede the reduced value in a collapse's output scan.
#[must_use]
fn grouping_slots(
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
fn sorting_slots(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    output: LayoutLocation,
) -> Vec<usize> {
    let mut slots = grouping_slots(index, choice, output);
    if let LayoutLocation::BindingCollapse { stratum, relation } = output {
        let binding = index.binding(stratum, relation);
        let inputs = binding.input_seed().into_iter().chain(
            binding
                .input_contributors()
                .iter()
                .map(|input| input.as_ref()),
        );
        if inputs
            .into_iter()
            .any(|input| input.mutability() == Mutability::Mutable)
        {
            // Mutable reduction arranges (key, value); Static and Append
            // carry values in weights and arrange only grouping columns.
            let remaining = selected_slots(index, choice, output);
            for slot in remaining {
                if !slots.contains(&slot) {
                    slots.push(slot);
                }
            }
        }
    }
    slots
}

#[must_use]
fn source_arity(index: &PlanIndex<'_>, source: Source) -> (usize, usize) {
    match source {
        Source::Input(relation) => index.arity(LayoutLocation::Input(relation)),
        Source::Transformation(location) => index.transformation(location).output().arity(),
        Source::BindingCollapse { stratum, relation } => {
            index.binding(stratum, relation).collapse().arity()
        }
        Source::BindingOutput { stratum, relation } => {
            index.binding(stratum, relation).output().arity()
        }
        Source::Unit => (0, 0),
    }
}

#[must_use]
fn sorted_row(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    source: Source,
    next: &mut usize,
) -> Row {
    let arity = source_arity(index, source);
    let width = arity.0 + arity.1;
    let output = source.layout();
    let mut row = Row {
        fields: vec![None; width],
        order: Vec::with_capacity(width),
        origins: vec![None; width],
    };
    let slots = if let Some(output) = output {
        let mut slots = grouping_slots(index, choice, output);
        let remaining = selected_slots(index, choice, output);
        for slot in remaining {
            if !slots.contains(&slot) {
                slots.push(slot);
            }
        }
        slots
    } else {
        (0..width).collect()
    };
    for slot in slots {
        row.fields[slot] = Some(*next);
        row.order.push(*next);
        row.origins[slot] = output.map(|output| Column {
            output,
            field: slot,
        });
        *next += 1;
    }
    row
}

#[must_use]
fn scan_step(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    location: StepLocation,
    next: &mut usize,
) -> Option<Row> {
    let step = index.transformation(location);
    let (left, right) = step.inputs();
    let inputs: Vec<_> = std::iter::once(left.as_ref())
        .chain(right.map(|input| input.as_ref()))
        .collect();
    let mut rows = Vec::with_capacity(inputs.len());
    for &source in index.inputs(location) {
        rows.push(sorted_row(index, choice, source, next));
    }
    let arities: Vec<_> = inputs.iter().map(|input| input.arity()).collect();
    let negative = match step.operation() {
        Operation::RowToRow | Operation::RowToKv | Operation::KvToRow | Operation::KvToKv => false,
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::super::super::rewrite::LayoutPermutation;
    use super::*;
    use crate::test_harness::program_planner;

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
            row: Row {
                fields: fields.to_vec(),
                order: (0..width).collect(),
                origins: vec![None; fields.len()],
            },
            slots: (0..fields.len()).collect(),
            output: Some(LayoutLocation::Input(0)),
        };
        assert_eq!(scan.permutation().unwrap(), expected);
    }

    /// Target columns distinguish values stored in weights from values in
    /// an arrangement even when permutation completion gives the same order.
    // Cases: seed mutability, arranged target slots.
    #[rstest]
    #[case::static_input("static", &[0, 2])]
    #[case::append_input("append", &[0, 2])]
    #[case::mutable_input("mutable", &[0, 2, 1])]
    fn lattice_input_sort_includes_the_value_only_for_mutable_updates(
        #[case] mutability: &str,
        #[case] expected: &[usize],
    ) {
        let plan = program_planner(&format!(
            ".decl Cand(a:int32,v:int32,b:int32)\n\
             .decl Dist(a:int32,v:min<int32>,b:int32) {mutability}\n\
             .input Cand\n.input Dist\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        ));
        let inputs: BTreeMap<_, _> = ["cand", "dist"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let ((stratum, relation), _) = index.bindings().next().unwrap();
        let scan = SortSite::BindingInput {
            stratum,
            relation,
            input: 0,
        }
        .analyze(&index, &LayoutAssignment::default())
        .unwrap();
        assert_eq!(scan.slots, expected);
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
        let plan = program_planner(&format!(
            ".decl Cand(k:int32,a:int32,b:int32)\n\
             .decl Pick(k:int32,a:int32,b:int32) {mutability} choice-domain k\n\
             .input Cand\n.input Pick\n.printsize Pick\n\
             Pick(k,a,b) :- Cand(k,a,b).",
        ));
        let inputs: BTreeMap<_, _> = ["cand", "pick"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(compute_fp("pick")),
            LayoutPermutation::try_new(Vec::new(), vec![0, 2, 1]).unwrap(),
        );
        let ((stratum, relation), _) = index.bindings().next().unwrap();
        let scan = SortSite::BindingInput {
            stratum,
            relation,
            input: 0,
        }
        .analyze(&index, &choice)
        .unwrap();
        assert_eq!(scan.slots, expected);
    }

    // Cases: seed order, collapse order, adapter sort, reduction sort.
    #[rstest]
    #[case::unchanged(&[0, 1, 2], &[0, 1, 2], &[0, 1, 2], &[0, 2, 1])]
    #[case::adapter(&[0, 2, 1], &[0, 1, 2], &[0, 2, 1], &[0, 2, 1])]
    #[case::aligned(&[0, 2, 1], &[0, 2, 1], &[0, 1, 2], &[0, 1, 2])]
    fn lattice_seed_adapter_sorts_the_full_row_before_grouping(
        #[case] seed_order: &[usize],
        #[case] collapse_order: &[usize],
        #[case] adapter_sort: &[usize],
        #[case] reduction_sort: &[usize],
    ) {
        let plan = program_planner(
            ".decl Cand(a:int32,v:int32,b:int32)\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n\
             .input Cand\n.input Dist\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let inputs: BTreeMap<_, _> = ["cand", "dist"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let ((stratum, relation), _) = index.bindings().next().unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(compute_fp("dist")),
            LayoutPermutation::try_new(Vec::new(), seed_order.to_vec()).unwrap(),
        );
        choice.layouts.insert(
            LayoutLocation::BindingCollapse { stratum, relation },
            LayoutPermutation::try_new(Vec::new(), collapse_order.to_vec()).unwrap(),
        );
        let adapter = SortSite::SeedAdapter { stratum, relation }
            .analyze(&index, &choice)
            .unwrap();
        let reduction = SortSite::BindingInput {
            stratum,
            relation,
            input: 0,
        }
        .analyze(&index, &choice)
        .unwrap();
        assert_eq!(adapter.permutation().unwrap(), adapter_sort);
        assert_eq!(reduction.permutation().unwrap(), reduction_sort);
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
        assert_eq!(
            grouping_slots(&index, &choice, output),
            [slots[2], slots[0]]
        );
        let row = sorted_row(
            &index,
            &choice,
            Source::BindingCollapse { stratum, relation },
            &mut 0,
        );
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
        assert_eq!(grouping_slots(&index, &choice, output), [0, 2]);
        let row = sorted_row(
            &index,
            &choice,
            Source::BindingCollapse { stratum, relation },
            &mut 0,
        );
        assert_eq!(row.fields, [Some(0), Some(2), Some(1)]);
    }
}
