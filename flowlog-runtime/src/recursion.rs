//! Recursion limits: the iterations a loop may run, and the report of a
//! loop that needs more, after Materialize's `ERROR AT RECURSION LIMIT`
//! and `RETURN AT RECURSION LIMIT`, set for a whole run.
//!
//! A loop runs one iteration after another until its rows stop changing.
//! Under a [`RecursionLimit`] of `N`, it runs iterations `0` to `N - 1`,
//! the first of which applies the base rules, so it returns what `N`
//! iterations derive. A loop still changing in its last iteration cannot
//! go on: its [`Variable`](crate::operators::Variable) drops the changes it
//! cannot feed back, and reports the relation to the dataflow's [`Loops`],
//! which fail the run by default, or warn.
//!
//! The report is conservative. A loop that changed in its last iteration
//! may have reached its fixpoint all the same, as only the next iteration
//! would tell, so its results may be complete. A loop that had not lacks
//! rows, and what reads it can be wrong outright: a semilattice value short of
//! its bound, or a row of a negation that a missing row would have removed.

use std::collections::BTreeMap;
use std::num::NonZero;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use crate::Failure;
use crate::RuntimeError;
use crate::time;
use crate::time::Iteration;

// =============================================================================
// Recursion limit
// =============================================================================

/// The iterations a loop may run, and the fate of a loop still changing
/// in the last of them: an error, or a warning beside the results of the
/// iterations it ran. [`Self::MAX`] by default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecursionLimit {
    iterations: NonZero<Iteration>,
    at_limit: AtLimit,
}

/// The fate of a loop still changing at its limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AtLimit {
    Error,
    Return,
}

impl RecursionLimit {
    /// Every iteration a loop can count, and an error for a loop that needs
    /// more.
    pub const MAX: Self = Self::error_at(NonZero::<Iteration>::MAX);

    /// At most `iterations`, and an error for a loop that needs more.
    #[must_use]
    pub const fn error_at(iterations: NonZero<Iteration>) -> Self {
        Self {
            iterations,
            at_limit: AtLimit::Error,
        }
    }

    /// At most `iterations`, and a warning for a loop that needs more, whose
    /// results are what those iterations derived.
    #[must_use]
    pub const fn return_at(iterations: NonZero<Iteration>) -> Self {
        Self {
            iterations,
            at_limit: AtLimit::Return,
        }
    }

    /// Returns the last iteration the limit lets a loop run, counting
    /// from 0.
    #[must_use]
    const fn last_iteration(self) -> Iteration {
        self.iterations.get() - 1
    }
}

impl Default for RecursionLimit {
    fn default() -> Self {
        Self::MAX
    }
}

// =============================================================================
// Loops
// =============================================================================

/// The loops of a run at its [`RecursionLimit`]: where a loop still changing
/// in its last iteration reports its relation, as a [`Failure`] or as a
/// warning.
///
/// Clone one into every worker: like a [`Failure`], it reaches one
/// process's workers, through memory. A loop reports before its last
/// iteration drains, so a driver reads [`Self::warnings`] once a run or a
/// commit has.
#[derive(Clone, Debug)]
pub struct Loops {
    limit: RecursionLimit,
    failure: Failure,
    /// The names of the relations whose loops returned at the limit, each
    /// with the last iteration its loop ran.
    cut: Arc<Mutex<BTreeMap<&'static str, Iteration>>>,
}

impl Loops {
    /// Creates the loops of a run at `limit`, whose errors go to `failure`.
    #[must_use]
    pub fn new(limit: RecursionLimit, failure: &Failure) -> Self {
        Self {
            limit,
            failure: failure.clone(),
            cut: Arc::default(),
        }
    }

    /// Returns a warning for each relation whose loop has returned at the
    /// limit, in order of relation.
    ///
    /// A relation stays listed for the rest of the run: a static or an append
    /// loop never derives the rows it missed, so every later result lacks
    /// them too. A mutable loop recomputes each epoch, and stays listed even
    /// once an epoch needs fewer iterations.
    #[must_use]
    pub fn warnings(&self) -> Vec<String> {
        self.cut()
            .iter()
            .map(|(relation_name, &last_iteration)| {
                format!(
                    "recursion through `{relation_name}` stopped at {}, before \
                     reaching a fixpoint: results may be incomplete or wrong",
                    ran(iterations_through(last_iteration), self.limit.iterations)
                )
            })
            .collect()
    }

    /// Returns the last iteration a loop of `variables` recursive
    /// collections runs: the limit's, or the last such a loop can count,
    /// [`time::last_iteration`], if that comes first.
    #[must_use]
    pub fn last_iteration(&self, variables: usize) -> Iteration {
        self.limit
            .last_iteration()
            .min(time::last_iteration(variables))
    }

    /// Reports that the loop through the relation named `relation_name`
    /// still changed in `last_iteration`, its last.
    pub(crate) fn reached_limit(&self, relation_name: &'static str, last_iteration: Iteration) {
        match self.limit.at_limit {
            AtLimit::Error => self.failure.record(RuntimeError::RecursionLimit {
                relation: relation_name,
                iterations: iterations_through(last_iteration),
                limit: self.limit.iterations,
            }),
            AtLimit::Return => {
                self.cut().insert(relation_name, last_iteration);
            }
        }
    }

    fn cut(&self) -> MutexGuard<'_, BTreeMap<&'static str, Iteration>> {
        self.cut.lock().expect("loops poisoned")
    }
}

/// Returns the iterations a loop ran if `last_iteration` was its last.
#[must_use]
fn iterations_through(last_iteration: Iteration) -> NonZero<Iteration> {
    NonZero::<Iteration>::MIN.saturating_add(last_iteration)
}

/// Returns the `iterations` a loop ran, in words: the recursion `limit`,
/// or fewer for a loop that cannot count that far.
#[must_use]
pub(crate) fn ran(iterations: NonZero<Iteration>, limit: NonZero<Iteration>) -> String {
    if iterations == limit {
        format!("the recursion limit of {}", count(iterations))
    } else {
        format!("{}, the most its loop can count", count(iterations))
    }
}

/// Returns `iterations` in words.
#[must_use]
fn count(iterations: NonZero<Iteration>) -> String {
    match iterations.get() {
        1 => "1 iteration".to_owned(),
        n => format!("{n} iterations"),
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn iterations(n: Iteration) -> NonZero<Iteration> {
        NonZero::new(n).expect("a positive limit")
    }

    /// An error fails the run, each relation once, and leaves no warning.
    #[test]
    fn an_error_fails_the_run() {
        let failure = Failure::new();
        let loops = Loops::new(RecursionLimit::default(), &failure);
        loops.reached_limit("Nat", 65_534);
        loops.reached_limit("Nat", 65_534);
        let error = failure.check().expect_err("a loop reached its limit");
        assert_eq!(
            error.to_string(),
            "recursion through `Nat` did not reach a fixpoint within the recursion limit of \
             65535 iterations"
        );
        assert!(loops.warnings().is_empty());
    }

    /// A return leaves the run going, and warns of each relation once, in
    /// order, whichever clone reported it, every time the warnings are read.
    #[test]
    fn a_return_warns() {
        let failure = Failure::new();
        let loops = Loops::new(RecursionLimit::return_at(iterations(3)), &failure);
        let worker = loops.clone();
        worker.reached_limit("Path", 2);
        worker.reached_limit("Nat", 2);
        loops.reached_limit("Path", 2);
        let warnings = [
            "recursion through `Nat` stopped at the recursion limit of 3 iterations, before \
             reaching a fixpoint: results may be incomplete or wrong",
            "recursion through `Path` stopped at the recursion limit of 3 iterations, before \
             reaching a fixpoint: results may be incomplete or wrong",
        ];
        assert_eq!(loops.warnings(), warnings);
        assert_eq!(loops.warnings(), warnings);
        assert!(!failure.any());
    }

    /// A loop of several relations stops before the default limit, at the
    /// last iteration it can count, and its report names the iterations
    /// it ran.
    #[test]
    fn a_loop_that_cannot_count_to_the_limit_reports_what_it_ran() {
        let failure = Failure::new();
        let loops = Loops::new(RecursionLimit::default(), &failure);
        loops.reached_limit("Nat", loops.last_iteration(2));
        let error = failure.check().expect_err("a loop reached its limit");
        assert_eq!(
            error.to_string(),
            "recursion through `Nat` did not reach a fixpoint within 65534 iterations, the \
             most its loop can count"
        );
    }

    /// The iterations and the limit differ here: a loop of two relations
    /// cannot count to the default limit.
    #[test]
    fn an_error_holds_the_relation_its_iterations_and_the_limit() {
        let failure = Failure::new();
        let loops = Loops::new(RecursionLimit::default(), &failure);
        loops.reached_limit("Nat", 65_533);
        let Err(RuntimeError::RunFailed { errors }) = failure.check() else {
            panic!("a loop reached its limit");
        };
        let [
            RuntimeError::RecursionLimit {
                relation,
                iterations: ran_through,
                limit,
            },
        ] = &errors[..]
        else {
            panic!("{errors:?}");
        };
        assert_eq!(
            (*relation, *ran_through, *limit),
            ("Nat", iterations(65_534), iterations(65_535))
        );
    }

    #[test]
    fn a_limit_of_one_iteration_says_so() {
        let loops = Loops::new(RecursionLimit::return_at(iterations(1)), &Failure::new());
        loops.reached_limit("Nat", 0);
        assert_eq!(
            loops.warnings(),
            [
                "recursion through `Nat` stopped at the recursion limit of 1 iteration, before \
              reaching a fixpoint: results may be incomplete or wrong"
            ]
        );
    }
}
