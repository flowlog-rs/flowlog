//! Permutations within existing key and value blocks.

use crate::planner::PlanError;

/// Original positions listed in their new physical order, separately for the
/// key and value. Both lists are bijections; columns cannot cross the boundary.
#[derive(Clone, Debug, Default, Eq, PartialEq, Hash)]
pub(in crate::planner::arity_order) struct LayoutPermutation {
    key: Vec<usize>,
    value: Vec<usize>,
}

impl LayoutPermutation {
    /// Preserves every column of an existing key-value shape.
    #[must_use]
    pub(in crate::planner::arity_order) fn identity((key, value): (usize, usize)) -> Self {
        Self {
            key: (0..key).collect(),
            value: (0..value).collect(),
        }
    }

    /// Requires each block to contain its original positions exactly once.
    /// Returns an internal error for a duplicate or an out-of-range position.
    pub(in crate::planner::arity_order) fn try_new(
        key: Vec<usize>,
        value: Vec<usize>,
    ) -> Result<Self, PlanError> {
        for (name, columns) in [("key", &key), ("value", &value)] {
            let mut present = vec![false; columns.len()];
            for &column in columns {
                let Some(slot) = present.get_mut(column).filter(|slot| !**slot) else {
                    return Err(PlanError::internal(format!(
                        "{name} order {columns:?} must contain each position below {} once",
                        columns.len(),
                    )));
                };
                *slot = true;
            }
        }
        Ok(Self { key, value })
    }

    #[must_use]
    pub(in crate::planner::arity_order) fn key(&self) -> &[usize] {
        &self.key
    }

    #[must_use]
    pub(in crate::planner::arity_order) fn value(&self) -> &[usize] {
        &self.value
    }

    #[must_use]
    pub(in crate::planner::arity_order) fn arity(&self) -> (usize, usize) {
        (self.key.len(), self.value.len())
    }

    /// Finds the new position of one original slot in its existing block.
    /// Returns an internal error for a slot outside that block.
    pub(in crate::planner::arity_order) fn remap_slot(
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
                    "{} slot {original_index} is outside permutation {columns:?}",
                    if is_key { "key" } else { "value" },
                ))
            })
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    // Cases: invalid key order, invalid value order.
    #[rstest]
    #[case::duplicate_key(vec![0, 0], vec![])]
    #[case::missing_key(vec![1], vec![])]
    #[case::duplicate_value(vec![], vec![1, 1])]
    #[case::out_of_range_value(vec![], vec![0, 2])]
    fn invalid_block_orders_are_rejected(#[case] key: Vec<usize>, #[case] value: Vec<usize>) {
        let error = LayoutPermutation::try_new(key, value).unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("must contain each position"));
    }
}
