//! The order the rows of a binding arrive in: its inputs, its seed through
//! an adapter, and its output.
//!
//! A binding unions a seed, when it has one, with its contributors and
//! collapses the union. Contributors already hold the collapse's columns;
//! a seed holds the relation's and may need an adapter first.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::super::InputView;
use super::super::Source;
use super::SortedRows;
use super::slots::physical_rows;
use super::slots::selected_slots;
use super::slots::sorted_rows;
use super::step::projected_rows;
use crate::catalog::FactorPos;
use crate::planner::RelationBinding;
use crate::planner::TransformationArgument;
use crate::planner::canonical::CanonicalForm;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::LayoutLocation;

/// Returns the rows of input `input` of `binding`'s union as they arrive at
/// its collapse `target`, read from `source`. Input 0 is the seed when the
/// binding has one: it arrives as the collapse selects when it needs an
/// adapter, which has sorted it, and as it is otherwise. Every other input
/// arrives as `source` is sorted.
///
/// Returns `None` for a seed [`seed_adapter`] cannot place.
#[must_use]
pub(super) fn binding_input_rows(
    binding: &RelationBinding,
    source: Source<'_>,
    target: Source<'_>,
    input: usize,
    choice: &LayoutAssignment,
) -> Option<SortedRows> {
    if input != 0 || binding.input_seed().is_none() {
        return Some(sorted_rows(choice, source, &mut 0));
    }
    let adapter = seed_adapter(binding, source, target, choice)?;
    if !adapter.required {
        return Some(adapter.row);
    }

    Some(physical_rows(choice, target))
}

/// A binding's seed, read as its collapse.
#[derive(Debug)]
pub(super) struct SeedAdapter {
    /// The seed's rows as they arrive, by the slots of the collapse.
    pub(super) row: SortedRows,
    /// `true` if the seed has to be sorted again for the collapse.
    pub(super) required: bool,
}

/// Returns the seed `source` of `binding` placed in the slots of its
/// collapse `target`, with the layouts `choice` selects. The seed needs an
/// adapter when it has key columns, or some column of the relation sits at
/// another position in its selected order than in the collapse's.
///
/// Returns `None` when the binding has no seed, the collapse has key
/// columns, or either does not hold each column of the relation in a slot
/// of its own.
#[must_use]
pub(super) fn seed_adapter(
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
    let input = sorted_rows(choice, source, &mut 0);
    let mut row = SortedRows {
        coordinates: vec![None; width],
        sorted_by: input.sorted_by,
        origins: vec![None; width],
    };
    for (&source, &target) in columns {
        row.coordinates[target] = input.coordinates[source];
        row.origins[target] = input.origins[source];
    }
    Some(SeedAdapter { row, required })
}

/// Returns what each column of the contributor `source` computes; `None`
/// when `source` is no contributor, or its columns are not each computed
/// by one expression.
#[must_use]
pub(super) fn contributor_form<'plan>(source: Source<'plan>) -> Option<&'plan CanonicalForm> {
    // Only a contributor is read at the location of its collapse.
    let Source::Read(InputView {
        location: LayoutLocation::BindingCollapse { .. },
        ..
    }) = source
    else {
        return None;
    };
    reader_form(source)
}

/// Returns what each column of the reader `source` computes; `None` when
/// `source` is no reader, or its columns are not each computed by one
/// expression.
#[must_use]
pub(super) fn reader_form<'plan>(source: Source<'plan>) -> Option<&'plan CanonicalForm> {
    let Source::Read(InputView { reader, .. }) = source else {
        return None;
    };
    let form = reader.canonical();
    ((form.key().len(), form.value().len()) == reader.arity()).then_some(form)
}

/// Returns `rows`, whose columns compute what `form` says, with the columns
/// that repeat a variable sharing the coordinate of the first, and those
/// that hold a constant holding none: `P(x, x, 1)` has one independent
/// column, not three. A copy takes the origin of the column that stands
/// for it. Returns `None` when no column does either.
#[must_use]
pub(super) fn merged_copies(rows: &SortedRows, form: &CanonicalForm) -> Option<SortedRows> {
    // Each coordinate to drop maps to the one that stands for it, or to
    // `None` for a constant.
    let mut first_of_variable = BTreeMap::new();
    let mut replacements = BTreeMap::new();
    let expressions = form.key().iter().chain(form.value());
    let columns = rows.coordinates.iter().zip(expressions);
    for (&coordinate, expression) in columns {
        let Some(coordinate) = coordinate else {
            continue;
        };
        if let Some(variable) = expression.plain_var() {
            let first = *first_of_variable.entry(variable).or_insert(coordinate);
            if first != coordinate {
                replacements.insert(coordinate, Some(first));
            }
        } else if expression.rest().is_empty() && matches!(expression.init(), FactorPos::Const(_)) {
            replacements.insert(coordinate, None);
        }
    }
    if replacements.is_empty() {
        return None;
    }

    let replace = |coordinate| {
        replacements
            .get(&coordinate)
            .copied()
            .unwrap_or(Some(coordinate))
    };
    let coordinates: Vec<Option<usize>> = rows
        .coordinates
        .iter()
        .map(|coordinate| coordinate.and_then(replace))
        .collect();
    // A repeated value keeps the place of its first copy in the order.
    let mut seen = BTreeSet::new();
    let sorted_by = rows
        .sorted_by
        .iter()
        .filter_map(|&coordinate| replace(coordinate))
        .filter(|&coordinate| seen.insert(coordinate))
        .collect();
    // A copy is requested where the column that stands for it is: moving
    // the copy alone would leave the rows where that column puts them.
    let origin_of = |(slot, coordinate): (usize, &Option<usize>)| {
        let first = coordinate.and_then(|coordinate| {
            rows.coordinates
                .iter()
                .position(|&other| other == Some(coordinate))
        });
        rows.origins[first.unwrap_or(slot)]
    };
    let origins = coordinates.iter().enumerate().map(origin_of).collect();
    Some(SortedRows {
        coordinates,
        sorted_by,
        origins,
    })
}

/// Returns the rows the output of `binding` holds when it is a collection
/// of its own, mapped from its collapse `source`, in the order they arrive.
///
/// Returns `None` when the output reads a slot the collapse does not hold.
#[must_use]
pub(super) fn export_rows(
    binding: &RelationBinding,
    source: Source<'_>,
    choice: &LayoutAssignment,
) -> Option<SortedRows> {
    let mut row = sorted_rows(choice, source, &mut 0);
    let sorted_by = std::mem::take(&mut row.sorted_by);
    let mut next = sorted_by.len();
    projected_rows(
        binding.flow(),
        &[row],
        &[binding.collapse().arity()],
        /* keeps_right */ false,
        sorted_by,
        &mut next,
    )
}
