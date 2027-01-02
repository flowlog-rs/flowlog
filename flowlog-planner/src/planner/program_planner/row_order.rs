//! Column coordinates shared by layout search and output consolidation.
//! Copies have the same coordinate, constants have none, and a computation
//! gets a fresh one. Each caller supplies the order of its input rows.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::catalog::FactorPos;
use crate::planner::ArithmeticArgument;
use crate::planner::CanonicalForm;
use crate::planner::Collection;
use crate::planner::FactorArgument;
use crate::planner::Side;
use crate::planner::TransformationArgument;

/// The columns of a row and their estimated scan order. Copies of one
/// value share a coordinate, even if they occupy different slots.
#[derive(Debug, Clone)]
pub(super) struct SortedRows<O> {
    /// Each slot holds one coordinate or `None` for a constant.
    pub(super) coordinates: Vec<Option<usize>>,
    /// A scan can still be ordered by a column that a projection drops.
    pub(super) sorted_by: Vec<usize>,
    /// A copied slot keeps its source when column moves are tracked.
    pub(super) origins: Vec<Option<O>>,
}

impl SortedRows<()> {
    /// Assigns independent coordinates from `start` in physical order.
    #[must_use]
    pub(super) fn physical(width: usize, start: usize) -> Self {
        let coordinates = start..start + width;
        Self {
            coordinates: coordinates.clone().map(Some).collect(),
            sorted_by: coordinates.collect(),
            origins: vec![None; width],
        }
    }

    /// Returns the key and value order of an arrangement. Only a form
    /// with one expression per slot can identify copies and constants.
    #[must_use]
    pub(super) fn arranged(input: &Collection, start: usize) -> Self {
        let (keys, values) = input.arity();
        let row = Self::physical(keys + values, start);
        let form = input.canonical();
        if (form.key().len(), form.value().len()) == (keys, values) {
            merged_copies(&row, form).unwrap_or(row)
        } else {
            row
        }
    }
}

/// Returns the row with repeated variables sharing their first coordinate
/// and constants holding none. Returns `None` when nothing changes.
#[must_use]
pub(super) fn merged_copies<O: Copy>(
    rows: &SortedRows<O>,
    form: &CanonicalForm,
) -> Option<SortedRows<O>> {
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
    // Moving a copy alone cannot change the order set by its first slot.
    let origin_of = |(slot, coordinate): (usize, &Option<usize>)| {
        let first = coordinate.and_then(|coordinate| {
            rows.coordinates
                .iter()
                .position(|&other| other == Some(coordinate))
        });
        rows.origins.get(first.unwrap_or(slot)).copied().flatten()
    };
    let origins: Vec<_> = coordinates.iter().enumerate().map(origin_of).collect();
    Some(SortedRows {
        coordinates,
        sorted_by,
        origins,
    })
}

/// Returns the key order followed by the values of `outer` and then the
/// other side. The matched keys share coordinates in `rows`. Returns
/// `None` if the inputs cannot share a key.
#[must_use]
pub(super) fn join_order<O>(
    rows: &mut [SortedRows<O>],
    arities: &[(usize, usize)],
    outer: Side,
) -> Option<Vec<usize>> {
    let keys = share_key_coordinates(rows, arities)?;
    let key_order = rows[0].sorted_by.iter().filter(|key| keys.contains(key));
    let mut sorted_by: Vec<usize> = key_order.copied().collect();
    let sides = match outer {
        Side::Left => [&rows[0], &rows[1]],
        Side::Right => [&rows[1], &rows[0]],
    };
    for side in sides {
        let others = side.sorted_by.iter().filter(|other| !keys.contains(other));
        sorted_by.extend(others.copied());
    }
    Some(sorted_by)
}

/// Assigns each right key column its matched left coordinate and returns
/// the left key coordinates. Returns `None` unless both inputs hold keys
/// of the same width.
///
/// The left side keeps its independent columns even when the right key
/// equates or fixes them. This can overestimate the cost of a reorder.
#[must_use]
pub(super) fn share_key_coordinates<O>(
    rows: &mut [SortedRows<O>],
    arities: &[(usize, usize)],
) -> Option<BTreeSet<usize>> {
    let ([left, right], [(width, _), (other, _)]) = (rows, arities) else {
        return None;
    };
    if width != other {
        return None;
    }
    let left_keys = left.coordinates.get(..*width)?;
    let right_keys = right.coordinates.get(..*width)?;
    let mut replacements: BTreeMap<usize, Option<usize>> = BTreeMap::new();
    let pairs = right_keys.iter().zip(left_keys);
    for (&right, &left) in pairs {
        if let Some(right) = right {
            replacements.entry(right).or_insert(left);
        }
    }
    let keys: BTreeSet<_> = left_keys.iter().flatten().copied().collect();

    let replace = |coordinate: usize| {
        replacements
            .get(&coordinate)
            .copied()
            .unwrap_or(Some(coordinate))
    };
    for coordinate in &mut right.coordinates {
        *coordinate = coordinate.and_then(replace);
    }
    // A value the left key holds twice keeps its first place in the order.
    let mut seen = BTreeSet::new();
    right.sorted_by = right
        .sorted_by
        .iter()
        .filter_map(|&coordinate| replace(coordinate))
        .filter(|&coordinate| seen.insert(coordinate))
        .collect();
    Some(keys)
}

/// Projects the expressions over inputs in scan order `sorted_by`.
/// Both `rows` and `arities` hold the left input first. An antijoin
/// sets `keeps_right` to read one-sided arguments from the right.
/// Copies keep their coordinate and origin. A constant holds neither.
/// Other expressions take fresh coordinates from `next`, after the
/// scan coordinates, and have no origin.
///
/// Returns `None` when an expression reads a missing input or slot.
#[must_use]
pub(super) fn projected_rows<'expr, O: Copy>(
    expressions: impl Iterator<Item = &'expr ArithmeticArgument>,
    rows: &[SortedRows<O>],
    arities: &[(usize, usize)],
    keeps_right: bool,
    mut sorted_by: Vec<usize>,
    next: &mut usize,
) -> Option<SortedRows<O>> {
    let mut coordinates = Vec::new();
    let mut origins = Vec::new();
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
                    arities.get(side)?.0.checked_add(slot)?
                };
                coordinates.push(*row.coordinates.get(slot)?);
                origins.push(row.origins.get(slot).copied().flatten());
            }
            FactorArgument::Const(_) if lone => {
                coordinates.push(None);
                origins.push(None);
            }
            FactorArgument::Var(_)
            | FactorArgument::Const(_)
            | FactorArgument::FnCall { .. }
            | FactorArgument::Builtin { .. }
            | FactorArgument::Variant { .. }
            | FactorArgument::VariantRead { .. }
            | FactorArgument::Group(_)
            | FactorArgument::Tuple { .. }
            | FactorArgument::TupleProj { .. } => {
                // A computation may change the order of its operands.
                // A fresh coordinate avoids assuming it preserves them.
                coordinates.push(Some(*next));
                origins.push(None);
                sorted_by.push(*next);
                *next += 1;
            }
        }
    }
    Some(SortedRows {
        coordinates,
        sorted_by,
        origins,
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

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
            SortedRows::<()> {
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
        let actual: Vec<_> = shared.into_iter().collect();
        assert_eq!(actual, key);
    }

    #[test]
    fn keys_of_different_widths_share_nothing() {
        let mut rows = [SortedRows::physical(2, 0), SortedRows::physical(1, 2)];

        assert_eq!(share_key_coordinates(&mut rows, &[(2, 0), (1, 0)]), None);
    }
}
