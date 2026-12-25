//! What failed a process's run, shared by every driver: for whoever reads
//! the run's results to refuse them, and for `main` to report once.
//!
//! A failure happens on one worker: a startup load that read bad input, a
//! transaction's update that was refused or read bad input, or a loop that
//! reached its recursion limit ([`crate::Loops`]). A batch worker
//! stops on none: each drains and publishes as in any run, and `main`
//! reads the failure once it has joined them, before any result. Of a
//! shell worker's failed startup load or update the others learn from the
//! session ([`crate::txn::Broadcast`]), and `main` records it once it has
//! joined them, as it does a worker that panicked. A loop at its limit
//! records here before the run or the epoch it ran in has drained, so
//! whoever reads that epoch's results sees it.
//!
//! Workers share it through memory, so it reaches one process's workers,
//! which is every worker FlowLog runs today. Should a run ever span timely
//! processes, the news would have to travel through a dataflow instead;
//! the interface here would stay, with the transport behind it replaced.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use crate::RuntimeError;

// =============================================================================
// Failure
// =============================================================================

/// The errors that failed this process's run, each once and in order of
/// message: workers that fail alike count once, and a run reports the same
/// errors in the same order however its workers interleave.
///
/// Clone one into every worker; `main` reads it after the workers return.
#[derive(Clone, Debug, Default)]
pub struct Failure(Arc<Mutex<BTreeMap<String, RuntimeError>>>);

impl Failure {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records an error that fails the run.
    pub fn record(&self, error: RuntimeError) {
        self.lock().entry(error.to_string()).or_insert(error);
    }

    /// Returns `true` if the run has failed.
    pub fn any(&self) -> bool {
        !self.lock().is_empty()
    }

    /// Returns `Ok` if nothing has failed.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::RunFailed`] with every error recorded, to
    /// every check alike.
    pub fn check(&self) -> Result<(), RuntimeError> {
        let recorded = self.lock();
        if recorded.is_empty() {
            return Ok(());
        }
        let errors: Vec<RuntimeError> = recorded.values().cloned().collect();
        Err(RuntimeError::RunFailed { errors })
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, RuntimeError>> {
        self.0.lock().expect("failure poisoned")
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// The errors of a run that failed.
    fn errors(failure: &Failure) -> Vec<RuntimeError> {
        match failure.check() {
            Err(RuntimeError::RunFailed { errors }) => errors,
            other => panic!("the run failed, yet its check returned {other:?}"),
        }
    }

    #[test]
    fn a_fresh_record_has_no_failure() {
        let failure = Failure::new();
        assert!(!failure.any());
        assert!(failure.check().is_ok());
    }

    /// Every worker fails alike on a missing file: the error is reported
    /// once, and distinct errors in order of message.
    #[test]
    fn a_check_returns_each_error_once_in_order_of_message() {
        let failure = Failure::new();
        failure.record(RuntimeError::StaticRelation { relation: "B" });
        failure.record(RuntimeError::AppendRelation { relation: "A" });
        failure.record(RuntimeError::StaticRelation { relation: "B" });
        assert!(failure.any());
        assert!(matches!(
            errors(&failure)[..],
            [
                RuntimeError::AppendRelation { relation: "A" },
                RuntimeError::StaticRelation { relation: "B" },
            ]
        ));
    }

    #[test]
    fn every_check_returns_the_same_errors() {
        let failure = Failure::new();
        failure.record(RuntimeError::WorkerPanicked);
        for _ in 0..2 {
            assert!(matches!(
                errors(&failure)[..],
                [RuntimeError::WorkerPanicked]
            ));
        }
    }

    #[test]
    fn a_clone_sees_what_another_recorded() {
        let failure = Failure::new();
        let worker = failure.clone();
        worker.record(RuntimeError::StaticRelation { relation: "Edge" });
        assert!(matches!(
            errors(&failure)[..],
            [RuntimeError::StaticRelation { relation: "Edge" }]
        ));
    }
}
