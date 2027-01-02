//! Column coordinates shared by layout search and output consolidation.
//! Copies have the same coordinate, constants have none, and a computation
//! gets a fresh one. Each caller supplies the order of its input rows.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::catalog::FactorPos;
use crate::planner::ArithmeticArgument;
use crate::planner::CanonicalForm;
use crate::planner::FactorArgument;
use crate::planner::TransformationArgument;

/// The rows at one place of the plan and the order they arrive sorted by.
/// A coordinate numbers one independent column value; two slots that hold
/// copies of a value share one.
#[derive(Debug, Clone)]
pub(super) struct SortedRows<O> {
    /// The coordinate each slot holds; `None` for a constant.
    pub(super) coordinates: Vec<Option<usize>>,
    /// The coordinates in the order the rows arrive sorted by, those a
    /// projection dropped included.
    pub(super) sorted_by: Vec<usize>,
    /// The source of a copied slot when the caller tracks provenance.
    /// Layout search records a movable slot here. Other callers use `()`.
    pub(super) origins: Vec<Option<O>>,
}

/// Returns `rows`, whose columns compute what `form` says, with the columns
/// that repeat a variable sharing the coordinate of the first, and those
/// that hold a constant holding none: `P(x, x, 1)` has one independent
/// column, not three. A copy takes the origin of the column that stands
/// for it. Returns `None` when no column does either.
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

/// Gives a matching pair shared key coordinates and returns the order
/// of a scan with `sides[0]` on the outside. Returns `None` when the
/// inputs disagree on the number of key columns.
#[must_use]
pub(super) fn join_order<O>(
    rows: &mut [SortedRows<O>],
    arities: &[(usize, usize)],
    sides: [usize; 2],
) -> Option<Vec<usize>> {
    let keys = share_key_coordinates(rows, arities)?;
    let key_order = rows[0].sorted_by.iter().filter(|key| keys.contains(key));
    let mut sorted_by: Vec<usize> = key_order.copied().collect();
    for side in sides {
        let others = rows[side]
            .sorted_by
            .iter()
            .filter(|other| !keys.contains(other));
        sorted_by.extend(others.copied());
    }
    Some(sorted_by)
}

/// Gives each key column of the right row, `rows[1]`, the coordinate of the
/// key column of the left row it is matched with: a matched pair holds one
/// value. A right key column matched with a constant holds a constant too.
/// Returns the coordinates of the left key.
///
/// A left key column matched with a constant keeps its coordinate, and two
/// left key columns matched with copies of one value keep theirs: the
/// model counts them as independent, which scores no reordering too low.
///
/// Returns `None` when the two sides, of `arities`, differ in key width.
#[must_use]
pub(super) fn share_key_coordinates<O>(
    rows: &mut [SortedRows<O>],
    arities: &[(usize, usize)],
) -> Option<BTreeSet<usize>> {
    let key_width = arities[0].0;
    if key_width != arities[1].0 {
        return None;
    }
    let left_keys = &rows[0].coordinates[..key_width];
    let mut replacements: BTreeMap<usize, Option<usize>> = BTreeMap::new();
    for (&right, &left) in rows[1].coordinates[..key_width].iter().zip(left_keys) {
        if let Some(right) = right {
            replacements.entry(right).or_insert(left);
        }
    }
    let keys = left_keys.iter().flatten().copied().collect();

    let replace = |coordinate: usize| {
        replacements
            .get(&coordinate)
            .copied()
            .unwrap_or(Some(coordinate))
    };
    let right = &mut rows[1];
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
pub(super) fn projected_rows<'a, O: Copy>(
    expressions: impl Iterator<Item = &'a ArithmeticArgument>,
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
                    arities.get(side)?.0 + slot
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
                // The model cannot tell how a computed value orders against
                // the values it is computed from, so it counts as a column
                // of its own, sorted last.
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
