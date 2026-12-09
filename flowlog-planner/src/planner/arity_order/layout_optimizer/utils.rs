//! Direct producer lookup while preparing native conversion costs.

use std::collections::BTreeMap;

use super::Source;
use crate::planner::PlanError;

/// Looks up an input, letting a local producer shadow an outer producer
/// with the same fingerprint.
/// Returns an internal error when the producer is unavailable in this scope.
pub(super) fn lookup_source<'plan>(
    available: &BTreeMap<u64, Source<'plan>>,
    outer_producers: Option<&BTreeMap<u64, Source<'plan>>>,
    fingerprint: u64,
) -> Result<Source<'plan>, PlanError> {
    available
        .get(&fingerprint)
        .or_else(|| outer_producers.and_then(|outer| outer.get(&fingerprint)))
        .copied()
        .ok_or_else(|| {
            PlanError::internal(format!(
                "layout input 0x{fingerprint:016x} has no producer in this scope"
            ))
        })
}
