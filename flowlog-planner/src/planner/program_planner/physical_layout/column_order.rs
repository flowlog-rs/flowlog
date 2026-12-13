//! [`ColumnOrder`]: a new order for the key columns of a collection
//! and one for its value columns.

use crate::catalog::ArithmeticPos;
use crate::planner::Collection;
use crate::planner::KeyValueLayout;
use crate::planner::PlanError;

/// A new order for a collection's columns. `key[i]` is the original
/// position of the key column that slot `i` holds, and `value` likewise:
/// value `[2, 0, 1]` lays `(a, b, c)` out as `(c, a, b)`.
///
/// Each block holds every position below its length once, so no column is
/// repeated or lost, and none moves between the key and the value.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(in crate::planner::program_planner::physical_layout) struct ColumnOrder {
    key: Vec<usize>,
    value: Vec<usize>,
}

impl ColumnOrder {
    /// Creates the column order that leaves a collection of this
    /// `(key, value)` arity as it is: every column at its original slot.
    #[must_use]
    pub(in crate::planner::program_planner::physical_layout) fn identity(
        (key, value): (usize, usize),
    ) -> Self {
        Self {
            key: (0..key).collect(),
            value: (0..value).collect(),
        }
    }

    /// Creates the column order that holds original position `key[i]` at key
    /// slot `i`, and `value` likewise.
    ///
    /// # Errors
    ///
    /// Returns an internal error unless each block lists every position
    /// below its length exactly once.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "The layout optimizer of a later stack layer builds column orders."
        )
    )]
    pub(in crate::planner::program_planner::physical_layout) fn try_new(
        key: Vec<usize>,
        value: Vec<usize>,
    ) -> Result<Self, PlanError> {
        for (name, columns) in [("key", &key), ("value", &value)] {
            let mut present = vec![false; columns.len()];
            for &column in columns {
                let Some(slot) = present.get_mut(column).filter(|slot| !**slot) else {
                    return Err(PlanError::internal(format!(
                        "{name} order {} must contain each position below {} once",
                        shown_columns(columns),
                        columns.len(),
                    )));
                };
                *slot = true;
            }
        }
        Ok(Self { key, value })
    }

    /// Returns the original position of the key column at each slot.
    #[must_use]
    pub(in crate::planner::program_planner::physical_layout) fn key(&self) -> &[usize] {
        &self.key
    }

    /// Returns the original position of the value column at each slot.
    #[must_use]
    pub(in crate::planner::program_planner::physical_layout) fn value(&self) -> &[usize] {
        &self.value
    }

    /// Returns how many key columns and how many value columns it orders.
    #[must_use]
    pub(in crate::planner::program_planner::physical_layout) fn arity(&self) -> (usize, usize) {
        (self.key.len(), self.value.len())
    }

    /// Returns the slot that holds the column originally at
    /// `original_index` of the key, or of the value when `is_key` is
    /// `false`. Under value `[2, 0, 1]`, original position 0 is at slot 1,
    /// which is where an expression that read `V0` now reads.
    ///
    /// # Errors
    ///
    /// Returns an internal error for a position the key, or the value, does
    /// not have.
    pub(in crate::planner::program_planner::physical_layout) fn remap_slot(
        &self,
        is_key: bool,
        original_index: usize,
    ) -> Result<usize, PlanError> {
        let columns = if is_key { &self.key } else { &self.value };
        columns
            .iter()
            .position(|&column| column == original_index)
            .ok_or_else(|| {
                PlanError::internal(format!(
                    "{} slot {original_index} is outside column order {}",
                    if is_key { "key" } else { "value" },
                    shown_columns(columns),
                ))
            })
    }

    /// Returns `collection` with its columns in this order, in its physical
    /// layout and in the output of its canonical form alike. The query it
    /// computes and its fingerprint stay as they are, so the fingerprint is
    /// stale until the step producing the collection is hashed again.
    ///
    /// # Errors
    ///
    /// Returns an internal error for a collection whose layout or canonical
    /// output has another arity.
    pub(in crate::planner::program_planner::physical_layout) fn apply(
        &self,
        collection: &Collection,
    ) -> Result<Collection, PlanError> {
        let layout = collection.kv_layout();
        let canonical = collection.canonical();
        let blocks = [
            (layout.key(), &self.key),
            (layout.value(), &self.value),
            (canonical.key(), &self.key),
            (canonical.value(), &self.value),
        ];
        if blocks
            .iter()
            .any(|(columns, order)| columns.len() != order.len())
        {
            return Err(PlanError::internal(format!(
                "column order of arity {} cannot reorder {collection}, whose canonical output \
                 has arity {}",
                shown_arity(self.arity()),
                shown_arity((canonical.key().len(), canonical.value().len())),
            )));
        }
        // Each order is a bijection over a block of this length, so every
        // index below is in bounds.
        let reorder = |columns: &[ArithmeticPos], order: &[usize]| -> Vec<ArithmeticPos> {
            order.iter().map(|&index| columns[index].clone()).collect()
        };
        Ok(collection.with_columns(
            KeyValueLayout::new(
                reorder(layout.key(), &self.key),
                reorder(layout.value(), &self.value),
            ),
            canonical.with_output_columns(
                reorder(canonical.key(), &self.key),
                reorder(canonical.value(), &self.value),
            ),
        ))
    }
}

/// Returns a `(key, value)` arity as an error message shows it: `(1, 2)`.
#[must_use]
pub(in crate::planner::program_planner::physical_layout) fn shown_arity(
    (key, value): (usize, usize),
) -> String {
    format!("({key}, {value})")
}

/// Returns `columns` as an error message shows them: `[2, 0, 1]`.
#[must_use]
pub(in crate::planner::program_planner::physical_layout) fn shown_columns(
    columns: &[usize],
) -> String {
    let columns: Vec<String> = columns.iter().map(ToString::to_string).collect();
    format!("[{}]", columns.join(", "))
}

#[cfg(test)]
mod tests {
    use flowlog_parser::Mutability;
    use rstest::rstest;

    use super::*;
    use crate::catalog::AtomArgumentSignature;
    use crate::catalog::AtomSignature;
    use crate::planner::CanonicalForm;

    fn column(column: usize) -> ArithmeticPos {
        ArithmeticPos::from_var_signature(AtomArgumentSignature::new(
            AtomSignature::new(/* is_positive */ true, 0),
            column,
        ))
    }

    /// Relation `r` held as rows in declared column order.
    fn rows(arity: usize) -> Collection {
        let canonical = CanonicalForm::relation("r", arity);
        Collection::new(
            7,
            "r".to_string(),
            KeyValueLayout::new(Vec::new(), canonical.value().to_vec()),
            canonical,
            Mutability::Static,
        )
    }

    // Cases: key order, value order; one block of each row is not a
    // bijection.
    #[rstest]
    #[case::duplicate_key(vec![0, 0], vec![])]
    #[case::missing_key(vec![1], vec![])]
    #[case::duplicate_value(vec![], vec![1, 1])]
    #[case::out_of_range_value(vec![], vec![0, 2])]
    fn invalid_block_orders_are_rejected(#[case] key: Vec<usize>, #[case] value: Vec<usize>) {
        let error = ColumnOrder::try_new(key, value).unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("must contain each position"));
    }

    #[test]
    fn identity_lists_each_block_in_its_original_order() {
        assert_eq!(
            ColumnOrder::identity((2, 3)),
            ColumnOrder::try_new(vec![0, 1], vec![0, 1, 2]).unwrap(),
        );
    }

    // Cases: is_key, original position, slot that now holds it.
    #[rstest]
    #[case(true, 0, 1)]
    #[case(true, 1, 0)]
    #[case(false, 0, 1)]
    #[case(false, 1, 2)]
    #[case(false, 2, 0)]
    fn remap_slot_inverts_the_listed_order(
        #[case] is_key: bool,
        #[case] original: usize,
        #[case] slot: usize,
    ) {
        let order = ColumnOrder::try_new(vec![1, 0], vec![2, 0, 1]).unwrap();
        assert_eq!(order.remap_slot(is_key, original).unwrap(), slot);
    }

    #[test]
    fn remap_slot_rejects_a_position_outside_its_block() {
        let order = ColumnOrder::try_new(vec![0], vec![1, 0]).unwrap();
        let error = order.remap_slot(/* is_key */ true, 1).unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("key slot 1 is outside"));
    }

    #[test]
    fn apply_reorders_the_layout_and_the_canonical_columns_alike() {
        let order = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();
        let reordered = order.apply(&rows(3)).unwrap();
        let expected = [column(2), column(0), column(1)];
        assert_eq!(reordered.kv_layout().value(), expected);
        assert_eq!(reordered.canonical().value(), expected);
    }

    #[test]
    fn apply_keeps_the_query_body_and_the_fingerprint() {
        let original = rows(3);
        let order = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();
        let reordered = order.apply(&original).unwrap();
        assert!(reordered.canonical().same_body(original.canonical()));
        assert_eq!(reordered.fingerprint(), 7);
    }

    #[test]
    fn apply_rejects_a_collection_of_another_arity() {
        let error = ColumnOrder::identity((0, 2)).apply(&rows(3)).unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("cannot reorder"));
    }
}
