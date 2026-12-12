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

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use crate::RuntimeError;

// =============================================================================
// Failure
// =============================================================================

/// What failed this process's run, each message once: a
/// batch worker's startup load that failed or any worker's loop that
/// reached its recursion limit, recorded by the worker it happened on,
/// or a shell worker's load or update that failed or a worker that
/// panicked, recorded by `main`.
///
/// Clone one into every worker; `main` reads it after the workers return.
#[derive(Clone, Debug, Default)]
pub struct Failure(Arc<Mutex<BTreeSet<String>>>);

impl Failure {
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a failure.
    pub fn record(&self, message: String) {
        self.lock().insert(message);
    }

    /// Returns `true` if any failure has been recorded.
    pub fn any(&self) -> bool {
        !self.lock().is_empty()
    }

    /// The messages so far, each once, in order.
    pub fn messages(&self) -> Vec<String> {
        self.lock().iter().cloned().collect()
    }

    /// Returns `Ok` if nothing has failed, for a library engine to hand
    /// over its results.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::Run`] with the messages so far if any
    /// failure has been recorded.
    pub fn check(&self) -> Result<(), RuntimeError> {
        let messages = self.messages();
        if messages.is_empty() {
            return Ok(());
        }
        Err(RuntimeError::Run { messages })
    }

    fn lock(&self) -> MutexGuard<'_, BTreeSet<String>> {
        self.0.lock().expect("failure poisoned")
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fresh_record_has_no_failure() {
        let failure = Failure::new();
        assert!(!failure.any());
        assert!(failure.messages().is_empty());
        assert!(failure.check().is_ok());
    }

    /// A library engine's error reads as the executable's stderr: each
    /// message once, in order, one per line.
    #[test]
    fn a_check_fails_with_every_message() {
        let failure = Failure::new();
        failure.record("b".to_owned());
        failure.record("a".to_owned());
        let error = failure.check().expect_err("a failure was recorded");
        assert!(matches!(&error, RuntimeError::Run { messages } if messages == &["a", "b"]));
        assert_eq!(error.to_string(), "a\nb");
    }

    #[test]
    fn a_clone_sees_what_another_recorded() {
        let failure = Failure::new();
        let worker = failure.clone();
        worker.record("relation `Edge` from put: tuple column 0: \"x\" is not i32".to_owned());
        assert!(failure.any());
        assert_eq!(
            failure.messages(),
            vec!["relation `Edge` from put: tuple column 0: \"x\" is not i32"]
        );
    }

    /// Every worker fails alike on a missing file; the message is reported
    /// once, and distinct messages in order.
    #[test]
    fn messages_are_distinct_and_ordered() {
        let failure = Failure::new();
        failure.record("b".to_owned());
        failure.record("a".to_owned());
        failure.record("b".to_owned());
        assert_eq!(failure.messages(), vec!["a", "b"]);
    }
}
