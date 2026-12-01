//! Native sorting sites and the scan orders feeding them. Projections keep
//! dropped scan coordinates until the conversion target is complete.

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

/// A native sort, with separate contributions from each binding union input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SortSite {
    Transformation(StepLocation),
    BindingInput {
        stratum: usize,
        relation: u64,
        input: usize,
    },
}

impl SortSite {
    #[must_use]
    pub(super) fn output(self) -> LayoutLocation {
        match self {
            Self::Transformation(location) => LayoutLocation::Transformation(location),
            Self::BindingInput {
                stratum, relation, ..
            } => LayoutLocation::BindingCollapse { stratum, relation },
        }
    }

    /// Returns choice-independent dependencies and a squared field-work bound.
    /// Traversal stops at upstream sorts, even across export maps.
    #[must_use]
    pub(super) fn prepare(self, index: &PlanIndex<'_>) -> (Vec<Source>, usize) {
        let arity = index.arity(self.output());
        let mut fields = arity.0.saturating_add(arity.1).saturating_add(1);
        let mut dependencies = BTreeSet::new();
        let mut pending = match self {
            Self::Transformation(location) => {
                dependencies.insert(Source::Transformation(location));
                fields = fields.saturating_mul(2);
                index.inputs(location).to_vec()
            }
            Self::BindingInput {
                stratum,
                relation,
                input,
            } => {
                vec![index.binding_inputs(stratum, relation)[input]]
            }
        };
        while let Some(source) = pending.pop() {
            dependencies.insert(source);
            let arity = match source {
                Source::Input(relation) => index.arity(LayoutLocation::Input(relation)),
                Source::Unit => (0, 0),
                Source::Transformation(location) => {
                    let step = index.transformation(location);
                    if !sorted_operation(step.operation()) {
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
                .saturating_add(arity.0)
                .saturating_add(arity.1)
                .saturating_add(1);
        }
        (
            dependencies.into_iter().collect(),
            fields.saturating_mul(fields),
        )
    }

    /// Resolves this sort's input scan and target columns for one selection.
    #[must_use]
    pub(super) fn analyze(
        self,
        index: &PlanIndex<'_>,
        choice: &LayoutAssignment,
    ) -> Option<ScanOrder> {
        let row = match self {
            Self::Transformation(location) => scan_step(index, choice, location, &mut 0)?,
            Self::BindingInput {
                stratum,
                relation,
                input,
            } => {
                let source = index.binding_inputs(stratum, relation)[input];
                scan_source(index, choice, source, &mut 0)?
            }
        };
        let output = self.output();
        let columns = sorting_slots(index, choice, output)
            .into_iter()
            .map(|field| Column { output, field })
            .collect();
        Some(ScanOrder { row, columns })
    }
}

// =============================================================================
// ScanOrder
// =============================================================================

/// One resolved scan supports both scoring and alignment queries.
#[derive(Debug)]
pub(super) struct ScanOrder {
    row: Row,
    columns: Vec<Column>,
}

impl ScanOrder {
    /// Completes a projection by appending dropped scan coordinates in their
    /// original order. Constants and repeated coordinates add no dimensions.
    #[must_use]
    pub(super) fn permutation(&self) -> Option<Vec<usize>> {
        let mut seen = vec![false; self.row.order.len()];
        let mut permutation = Vec::with_capacity(seen.len());
        for column in &self.columns {
            let Some(coordinate) = self.row.fields.get(column.field).copied()? else {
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
        let mut columns = self.columns.clone();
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
        self.columns
            .iter()
            .filter_map(|column| self.row.origins[column.field])
            .collect()
    }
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
    let mut slots = grouping_slots(index, choice, output);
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
fn scan_source(
    index: &PlanIndex<'_>,
    choice: &LayoutAssignment,
    source: Source,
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
            let row = sorted_row(
                index,
                choice,
                LayoutLocation::BindingCollapse { stratum, relation },
                next,
            );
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
            if sorted_operation(index.transformation(location).operation()) {
                Some(sorted_row(
                    index,
                    choice,
                    LayoutLocation::Transformation(location),
                    next,
                ))
            } else {
                scan_step(index, choice, location, next)
            }
        }
    }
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
        rows.push(scan_source(index, choice, source, next)?);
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
    #[case::projection_chain(5, &[Some(2), Some(3), Some(4)], &[2, 3, 4, 0, 1])]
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
            columns: (0..fields.len())
                .map(|field| Column {
                    output: LayoutLocation::Input(0),
                    field,
                })
                .collect(),
        };
        assert_eq!(scan.permutation().unwrap(), expected);
    }

    // Cases: input mutability, completed arrangement permutation.
    #[rstest]
    #[case::static_input("static", &[0, 1, 2])]
    #[case::append_input("append", &[0, 1, 2])]
    #[case::mutable_input("mutable", &[0, 2, 1])]
    fn lattice_input_sort_includes_the_value_only_for_mutable_updates(
        #[case] mutability: &str,
        #[case] expected: &[usize],
    ) {
        let plan = program_planner(&format!(
            ".decl Cand(a:int32,w:int32,v:int32) {mutability}\n\
             .decl Dist(a:int32,v:min<int32>)\n\
             .input Cand\n.printsize Dist\n\
             Dist(a,v) :- Cand(a,_,v).",
        ));
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let ((stratum, relation), _) = index.bindings().next().unwrap();
        let scan = SortSite::BindingInput {
            stratum,
            relation,
            input: 0,
        }
        .analyze(&index, &LayoutAssignment::default())
        .unwrap();
        assert_eq!(scan.permutation().unwrap(), expected);
    }

    // Cases: input mutability, completed arrangement permutation.
    #[rstest]
    #[case::static_input("static", &[0, 1, 2])]
    #[case::append_input("append", &[0, 1, 2])]
    #[case::mutable_input("mutable", &[0, 2, 1])]
    fn choice_input_sort_uses_union_mutability_instead_of_output_mutability(
        #[case] mutability: &str,
        #[case] expected: &[usize],
    ) {
        let plan = program_planner(&format!(
            ".decl Cand(k:int32,a:int32,b:int32) {mutability}\n\
             .decl Pick(k:int32,a:int32,b:int32) choice-domain k\n\
             .input Cand\n.printsize Pick\n\
             Pick(k,a,b) :- Cand(k,a,b).",
        ));
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(cand),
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
        assert_eq!(scan.permutation().unwrap(), expected);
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
        let row = scan_source(
            &index,
            &choice,
            Source::BindingCollapse { stratum, relation },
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
        assert_eq!(grouping_slots(&index, &choice, output), [0, 2]);
        let row = scan_source(
            &index,
            &choice,
            Source::BindingCollapse { stratum, relation },
            &mut 0,
        )
        .unwrap();
        assert_eq!(row.fields, [Some(0), Some(2), Some(1)]);
    }
}
