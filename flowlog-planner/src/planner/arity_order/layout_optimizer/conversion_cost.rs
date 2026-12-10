//! Local layout conversions. Every map is modeled as a sort into its output
//! layout; a conversion reads only its immediate inputs. Projection appends
//! dropped input coordinates when completing that conversion's permutation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::rewrite::LayoutPermutation;
use super::Source;
use super::calc_cost::CostTerm;
use crate::catalog::FactorPos;
use crate::planner::FactorArgument;
use crate::planner::Operation;
use crate::planner::RelationBinding;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;
use crate::planner::canonical::CanonicalForm;

/// One original field position in a native layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Column {
    pub(super) output: LayoutLocation,
    pub(super) field: usize,
}

/// A modeled output sort, including every map and each binding union input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SortSite {
    Transformation(StepLocation),
    InputAdapter(LayoutLocation),
    SeedAdapter {
        stratum: usize,
        relation: u64,
    },
    BindingInput {
        stratum: usize,
        relation: u64,
        input: usize,
    },
    /// Groups a binding's union after whole-row deduplication.
    BindingReduction {
        stratum: usize,
        relation: u64,
    },
    BindingExport {
        stratum: usize,
        relation: u64,
    },
}

/// Mutable reductions arrange payload columns after their grouping key.
/// Static and Append reductions carry payloads in weights.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SortColumns {
    /// Uses the selected whole-row order before grouping.
    Physical,
    All,
    GroupKey,
}

impl<'plan> CostTerm<'plan> {
    /// Resolves the immediate input scan and the selected output layout.
    #[must_use]
    pub(super) fn analyze(&self, choice: &LayoutAssignment) -> Option<ScanOrder<'plan>> {
        if !self
            .inputs
            .iter()
            .copied()
            .chain(std::iter::once(self.output))
            .all(|source| layout_arity_matches(choice, source))
        {
            return None;
        }
        let mut contributor = None;
        let row = match self.site {
            SortSite::Transformation(_) => {
                let Source::Transformation { location, step, .. } = self.output else {
                    return None;
                };
                scan_step(choice, location, step, &self.inputs, &mut 0)?
            }
            SortSite::InputAdapter(_) => {
                let slots = if input_adapter_required(choice, self.output) {
                    selected_slots(choice, self.output)
                } else {
                    Vec::new()
                };
                return Some(ScanOrder {
                    row: sorted_row(choice, self.inputs[0], &mut 0),
                    slots,
                    output: self.output.layout(),
                    contributor: None,
                });
            }
            SortSite::SeedAdapter { .. } => {
                let Source::BindingCollapse { binding, .. } = self.output else {
                    return None;
                };
                let adapter = seed_adapter(binding, self.inputs[0], self.output, choice)?;
                let slots = if adapter.required {
                    selected_slots(choice, self.output)
                } else {
                    Vec::new()
                };
                return Some(ScanOrder {
                    row: adapter.row,
                    slots,
                    output: self.output.layout(),
                    contributor: None,
                });
            }
            SortSite::BindingInput { input, .. } => {
                let Source::BindingCollapse { binding, .. } = self.output else {
                    return None;
                };
                let source = self.inputs[0];
                if let Source::InputView {
                    location: LayoutLocation::BindingContributor { .. },
                    reader,
                    ..
                } = source
                {
                    let form = reader.canonical();
                    if (form.key().len(), form.value().len()) == reader.arity() {
                        contributor = Some(form);
                    }
                }
                binding_input_row(binding, source, self.output, input, choice)?
            }
            SortSite::BindingReduction { .. } => physical_row(choice, self.inputs[0]),
            SortSite::BindingExport { .. } => {
                let Source::BindingOutput { binding, .. } = self.output else {
                    return None;
                };
                let row = sorted_row(choice, self.inputs[0], &mut 0);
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
        Some(ScanOrder {
            row,
            slots: sorting_slots(choice, self.output, self.sort_columns),
            output: self.output.layout(),
            contributor,
        })
    }
}

fn layout_arity_matches(choice: &LayoutAssignment, source: Source<'_>) -> bool {
    let arity = source.arity();
    let valid = |location| {
        choice
            .layouts
            .get(&location)
            .is_none_or(|permutation| permutation.arity() == arity)
    };
    source.layout().is_none_or(valid)
        && (!matches!(source, Source::InputView { .. })
            || source.producer_layout().is_none_or(valid))
}

// =============================================================================
// ScanOrder
// =============================================================================

/// One resolved scan supports both scoring and alignment queries.
#[derive(Debug)]
pub(super) struct ScanOrder<'plan> {
    row: Row,
    slots: Vec<usize>,
    output: Option<LayoutLocation>,
    contributor: Option<&'plan CanonicalForm>,
}

impl ScanOrder<'_> {
    /// Completes a projection by appending dropped scan coordinates in their
    /// original order. Constants and repeated coordinates add no dimensions.
    #[must_use]
    pub(super) fn permutation(&self) -> Option<Vec<usize>> {
        let coordinates = self
            .contributor
            .and_then(|form| self.row.contributor_coordinates(form));
        let (fields, order) = coordinates
            .as_ref()
            .map_or((&self.row.fields, &self.row.order), |(fields, order)| {
                (fields, order)
            });
        let mut seen = vec![false; order.len()];
        let mut permutation = Vec::with_capacity(seen.len());
        for &slot in &self.slots {
            let Some(coordinate) = fields.get(slot).copied()? else {
                continue;
            };
            let position = order.iter().position(|&field| field == coordinate)?;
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
    /// Collapses known copies and literals within one contributor's scan.
    fn contributor_coordinates(
        &self,
        form: &CanonicalForm,
    ) -> Option<(Vec<Option<usize>>, Vec<usize>)> {
        let mut variables = BTreeMap::new();
        let mut aliases = BTreeMap::new();
        let expressions = form.key().iter().chain(form.value());
        let fields_and_expressions = self.fields.iter().zip(expressions);
        for (&field, expression) in fields_and_expressions {
            let Some(field) = field else {
                continue;
            };
            if let Some(variable) = expression.plain_var() {
                let representative = *variables.entry(variable).or_insert(field);
                if representative != field {
                    aliases.insert(field, Some(representative));
                }
            } else if expression.rest().is_empty()
                && matches!(expression.init(), FactorPos::Const(_))
            {
                aliases.insert(field, None);
            }
        }
        if aliases.is_empty() {
            return None;
        }
        let resolve = |field| aliases.get(&field).copied().unwrap_or(Some(field));
        let fields = self
            .fields
            .iter()
            .map(|field| field.and_then(resolve))
            .collect();
        // A repeated value occupies the position of its first physical read.
        let mut seen = BTreeSet::new();
        let order = self
            .order
            .iter()
            .filter_map(|&field| resolve(field))
            .filter(|&field| seen.insert(field))
            .collect();
        Some((fields, order))
    }

    #[must_use]
    fn slot(&self, key_width: usize, key: bool, slot: usize) -> Option<Option<usize>> {
        self.fields
            .get(if key { slot } else { key_width + slot })
            .copied()
    }
}

fn binding_input_row(
    binding: &RelationBinding,
    source: Source<'_>,
    target: Source<'_>,
    input: usize,
    choice: &LayoutAssignment,
) -> Option<Row> {
    if input != 0 || binding.input_seed().is_none() {
        return Some(sorted_row(choice, source, &mut 0));
    }
    let adapter = seed_adapter(binding, source, target, choice)?;
    if !adapter.required {
        return Some(adapter.row);
    }

    Some(physical_row(choice, target))
}

fn physical_row(choice: &LayoutAssignment, source: Source<'_>) -> Row {
    let mut row = sorted_row(choice, source, &mut 0);
    row.order = selected_slots(choice, source)
        .into_iter()
        .filter_map(|slot| row.fields[slot])
        .collect();
    row
}

/// An optional seed sort, with fields indexed by original collapse slots.
#[derive(Debug)]
struct SeedAdapter {
    row: Row,
    required: bool,
}

#[must_use]
fn seed_adapter(
    binding: &RelationBinding,
    source: Source<'_>,
    target: Source<'_>,
    choice: &LayoutAssignment,
) -> Option<SeedAdapter> {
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
    let seed_order = selected_slots(choice, source);
    let collapse_order = selected_slots(choice, target);
    let columns = seed_slots.iter().zip(&collapse_slots);
    let required = seed.arity().0 != keys
        || columns.clone().any(|(source, target)| {
            seed_order.iter().position(|slot| slot == source)
                != collapse_order.iter().position(|slot| slot == target)
        });
    let input = sorted_row(choice, source, &mut 0);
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
fn selected_slots(choice: &LayoutAssignment, source: Source<'_>) -> Vec<usize> {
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

#[must_use]
fn input_adapter_required(choice: &LayoutAssignment, source: Source<'_>) -> bool {
    let Source::InputView {
        location,
        producer,
        reader,
        ..
    } = source
    else {
        return false;
    };
    let arity = reader.arity();
    let required = choice.layout(location, arity);
    let actual = producer
        .map(|producer| choice.layout(producer, arity))
        .unwrap_or_else(|| LayoutPermutation::identity(arity));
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

/// Grouping fields precede the reduced value in a collapse's output scan.
#[must_use]
fn grouping_slots(choice: &LayoutAssignment, source: Source<'_>) -> Vec<usize> {
    let mut slots = selected_slots(choice, source);
    let collapse = match source {
        Source::BindingCollapse { binding, .. } => Some(binding),
        Source::InputView { collapse, .. } if !input_adapter_required(choice, source) => collapse,
        Source::InputView { .. }
        | Source::Input { .. }
        | Source::Transformation { .. }
        | Source::BindingOutput { .. }
        | Source::Unit => None,
    };
    if let Some(binding) = collapse {
        match binding {
            RelationBinding::Dedup { .. } => {}
            RelationBinding::Lattice { merge_index, .. } => {
                slots.retain(|slot| slot != merge_index);
            }
            RelationBinding::Choice { domain, .. } => slots.retain(|slot| domain.contains(slot)),
        }
    }
    slots
}

#[must_use]
fn sorting_slots(
    choice: &LayoutAssignment,
    source: Source<'_>,
    columns: SortColumns,
) -> Vec<usize> {
    match columns {
        SortColumns::Physical => selected_slots(choice, source),
        SortColumns::GroupKey => grouping_slots(choice, source),
        SortColumns::All => {
            let mut slots = grouping_slots(choice, source);
            if slots.len() < source.arity().0 + source.arity().1 {
                let remaining = selected_slots(choice, source);
                for slot in remaining {
                    if !slots.contains(&slot) {
                        slots.push(slot);
                    }
                }
            }
            slots
        }
    }
}

#[must_use]
fn sorted_row(choice: &LayoutAssignment, source: Source<'_>, next: &mut usize) -> Row {
    let arity = source.arity();
    let width = arity.0 + arity.1;
    let output = source.layout();
    let mut row = Row {
        fields: vec![None; width],
        order: Vec::with_capacity(width),
        origins: vec![None; width],
    };
    let slots = if output.is_some() {
        let mut slots = grouping_slots(choice, source);
        let remaining = selected_slots(choice, source);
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
    choice: &LayoutAssignment,
    location: StepLocation,
    step: &Transformation,
    sources: &[Source<'_>],
    next: &mut usize,
) -> Option<Row> {
    let (left, right) = step.inputs();
    let inputs: Vec<_> = std::iter::once(left.as_ref())
        .chain(right.map(|input| input.as_ref()))
        .collect();
    let mut rows = Vec::with_capacity(inputs.len());
    for &source in sources {
        rows.push(sorted_row(choice, source, next));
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
    use std::sync::Arc;

    use flowlog_common::compute_fp;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::super::super::rewrite::LayoutPermutation;
    use super::super::calc_cost::CostEvaluator;
    use super::super::calc_cost::prepare_costs;
    use super::*;
    use crate::planner::ProgramPlanner;
    use crate::test_harness::program_planner;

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
        let plan = ProgramPlanner::from_program_with_original_layouts(&program, &mut None).unwrap();
        let inputs = program
            .edbs()
            .into_iter()
            .map(|relation| {
                let fingerprint = relation.fingerprint();
                (
                    fingerprint,
                    plan.input_layout(fingerprint).unwrap().to_vec(),
                )
            })
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let mut matching = costs.iter().filter_map(|cost| match cost.output {
            Source::Transformation { step, location, .. } if step.operation() == operation => {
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
            row: Row {
                fields: fields.to_vec(),
                order: (0..width).collect(),
                origins: vec![None; fields.len()],
            },
            slots: (0..fields.len()).collect(),
            output: Some(LayoutLocation::Input(0)),
            contributor: None,
        };
        assert_eq!(scan.permutation().unwrap(), expected);
    }

    // Cases: head, input columns, candidate order, grouping order, score.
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
        let plan = program_planner(&format!(
            ".decl Cand(x:int32,v:int32,y:int32)\n.input Cand\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist({head}) :- Cand({body})."
        ));
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let layout = LayoutPermutation::try_new(Vec::new(), order.to_vec()).unwrap();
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
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let scan = cost.analyze(&LayoutAssignment::default()).unwrap();
        assert_eq!(scan.slots, expected);
    }

    #[test]
    fn union_inputs_share_the_prepared_sort_columns() {
        let plan = program_planner(
            ".decl A(a:int32,v:int32,b:int32)\n.input A\n\
             .decl B(a:int32,v:int32,b:int32) mutable\n.input B\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist(a,v,b) :- A(a,v,b).\nDist(a,v,b) :- B(a,v,b).",
        );
        let inputs: BTreeMap<_, _> = ["a", "b"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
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
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(compute_fp("pick")),
            LayoutPermutation::try_new(Vec::new(), vec![0, 2, 1]).unwrap(),
        );
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let scan = cost.analyze(&choice).unwrap();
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
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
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
            LayoutPermutation::try_new(Vec::new(), seed_order.to_vec()).unwrap(),
        );
        choice.layouts.insert(
            LayoutLocation::BindingCollapse { stratum, relation },
            LayoutPermutation::try_new(Vec::new(), collapse_order.to_vec()).unwrap(),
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
        let plan = program_planner(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl Out(a:int32,b:int32)\n.input Out\n.printsize Out\n\
             Out(a,b) :- E(a,b).",
        );
        let relation = compute_fp("out");
        let inputs = [compute_fp("e"), relation]
            .map(|fp| (fp, plan.input_layout(fp).unwrap().to_vec()))
            .into_iter()
            .collect();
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
        *collapse = Arc::new(collapse.permuted(&[], &[1, 0]).unwrap());
        *output = Arc::clone(collapse);

        let costs = prepare_costs(&strata, &inputs).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::BindingCollapse {
                stratum: 0,
                relation,
            },
            LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap(),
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
        let plan = program_planner(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- E(a,b).",
        );
        let e = compute_fp("e");
        let inputs = BTreeMap::from([(e, plan.input_layout(e).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let input = cost.inputs[0];
        let locations = [
            cost.output.layout(),
            input.layout(),
            input.producer_layout(),
        ];
        for location in locations.map(Option::unwrap) {
            let mut choice = LayoutAssignment::default();
            choice.layouts.insert(
                location,
                LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap(),
            );
            assert!(
                cost.analyze(&choice).is_none(),
                "invalid arity at {location:?}"
            );
        }
    }

    // Cases: producer order, required order, adapter sort, reduction sort.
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
        let plan = program_planner(
            ".decl Cand(a:int32,v:int32,b:int32)\n.input Cand\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let adapter = costs
            .iter()
            .find(|cost| {
                matches!(
                    cost.site,
                    SortSite::InputAdapter(LayoutLocation::BindingContributor { .. })
                )
            })
            .unwrap();
        let reduction = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            adapter.inputs[0].layout().unwrap(),
            LayoutPermutation::try_new(Vec::new(), producer_order.to_vec()).unwrap(),
        );
        for location in [adapter.output.layout(), reduction.output.layout()] {
            choice.layouts.insert(
                location.unwrap(),
                LayoutPermutation::try_new(Vec::new(), required_order.to_vec()).unwrap(),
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
        let plan = program_planner(
            ".decl R(x:int32)\n.input R\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(x,x) :- R(x).",
        );
        let relation = compute_fp("r");
        let inputs = BTreeMap::from([(relation, plan.input_layout(relation).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let adapter = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::InputAdapter(_)))
            .unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            adapter.output.layout().unwrap(),
            LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap(),
        );

        assert_eq!(
            adapter.analyze(&choice).unwrap().permutation().unwrap(),
            [0, 1],
        );
    }

    /// The row's grouping scan is private metadata beyond the numeric cost.
    #[test]
    fn a_matching_input_view_preserves_its_producers_grouping_scan() {
        let plan = program_planner(
            ".decl Cand(a:int32,v:int32,b:int32)\n.input Cand\n\
             .decl Dist(a:int32,v:min<int32>,b:int32)\n.printsize Dist\n\
             Dist(a,v,b) :- Cand(a,v,b).",
        );
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let location = cost.inputs[0].layout().unwrap();
        let Source::BindingCollapse { binding, .. } = cost.output else {
            unreachable!()
        };
        let view = cost.output.input_view(location, binding.collapse());
        let row = sorted_row(&LayoutAssignment::default(), view, &mut 0);

        assert_eq!(row.fields, [Some(0), Some(2), Some(1)]);
        assert_eq!(
            row.origins,
            [
                Some(Column {
                    output: location,
                    field: 0
                }),
                Some(Column {
                    output: location,
                    field: 1
                }),
                Some(Column {
                    output: location,
                    field: 2
                }),
            ],
        );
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
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let source = cost.output;
        let Source::BindingCollapse { binding, .. } = source else {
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
            LayoutPermutation::try_new(Vec::new(), vec![slots[1], slots[2], slots[0]]).unwrap(),
        );
        assert_eq!(grouping_slots(&choice, source), [slots[2], slots[0]]);
        let row = sorted_row(&choice, source, &mut 0);
        assert_eq!(
            [
                row.fields[slots[2]],
                row.fields[slots[0]],
                row.fields[slots[1]]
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
        let plan = program_planner(
            ".decl Cand(a:int32,b:int32,c:int32)\n\
             .decl Pick(a:int32,b:int32,c:int32) choice-domain (c,a)\n\
             .input Cand\n.printsize Pick\n\
             Pick(a,b,c) :- Cand(a,b,c).",
        );
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { input: 0, .. }))
            .unwrap();
        let source = cost.output;
        let mut choice = LayoutAssignment::default();
        let layout = LayoutPermutation::try_new(Vec::new(), order.to_vec()).unwrap();
        let locations = [
            cost.inputs[0].producer_layout(),
            cost.inputs[0].layout(),
            source.layout(),
        ]
        .map(Option::unwrap);
        for location in locations {
            choice.layouts.insert(location, layout.clone());
        }
        assert_eq!(grouping_slots(&choice, source), grouping);
        let row = sorted_row(&choice, source, &mut 0);
        assert_eq!(row.fields, coordinates);
        let mut evaluator = CostEvaluator::default();
        assert_eq!(
            evaluator.score(std::slice::from_ref(cost), &choice),
            Some(score)
        );
    }
}
