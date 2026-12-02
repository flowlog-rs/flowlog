//! Direct producer lookup while preparing native conversion costs.

use std::collections::BTreeMap;

use super::Source;
use crate::planner::PlanError;

/// Looks up an existing input reference without changing its producer.
/// Returns an internal error when the producer is unavailable in this scope.
pub(super) fn lookup_source<'plan>(
    available: &BTreeMap<u64, Source<'plan>>,
    fingerprint: u64,
) -> Result<Source<'plan>, PlanError> {
    available.get(&fingerprint).copied().ok_or_else(|| {
        PlanError::internal(format!(
            "layout input 0x{fingerprint:016x} has no producer in this scope"
        ))
    })
}
