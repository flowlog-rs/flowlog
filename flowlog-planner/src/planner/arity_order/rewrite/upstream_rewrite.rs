//! Reader-local slot mappings after a producer changes its physical layout.

use std::collections::HashMap;
use std::sync::Arc;

use flowlog_parser::Atom;

use super::InputRewrite;
use super::LayoutPermutation;
use crate::planner::Collection;
use crate::planner::PlanError;

/// A producer's replacement and its original slots in their new order.
#[derive(Clone, Debug)]
pub(super) struct RewrittenOutput {
    pub(super) collection: Arc<Collection>,
    pub(super) permutation: LayoutPermutation,
}

/// Resolves the producer while preserving the reader's local column names.
/// Returns an internal error when the producer is missing or changes shape.
pub(super) fn resolve_upstream_output(
    reader: &Collection,
    outputs: &HashMap<u64, RewrittenOutput>,
) -> Result<InputRewrite, PlanError> {
    if reader.fingerprint() == Atom::unit_fingerprint() {
        return InputRewrite::try_new(
            Arc::new(reader.clone()),
            LayoutPermutation::identity(reader.arity()),
        );
    }
    let source = outputs.get(&reader.fingerprint()).ok_or_else(|| {
        PlanError::internal(format!(
            "layout rewrite cannot resolve upstream collection {reader}"
        ))
    })?;
    if reader.arity() != source.permutation.arity() {
        return Err(PlanError::internal(format!(
            "reader {reader} has shape {:?}, but its producer's permutation has shape {:?}",
            reader.arity(),
            source.permutation.arity(),
        )));
    }
    let local = reader
        .permuted(source.permutation.key(), source.permutation.value())?
        .renamed(source.collection.fingerprint());
    InputRewrite::try_new(Arc::new(local), source.permutation.clone())
}
