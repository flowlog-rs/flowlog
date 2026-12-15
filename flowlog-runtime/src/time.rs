//! Timestamps, at two levels.
//!
//! The engine's time is program-wide: [`Once`] for an engine that runs
//! once, when every input is static, and [`Epoch`] for one whose epochs
//! advance. A collection's outer time follows its mutability: a static
//! collection never changes, so every engine computes it once, at
//! [`Once`]; an engine whose epochs advance computes the rest at [`Epoch`],
//! in a nested scope the static collections it reads enter. A loop's time
//! refines its outer time with an [`Iteration`], ordered by the loop's
//! mutability:
//!
//! | outer time | static loop | append loop | mutable loop |
//! |---|---|---|---|
//! | [`Once`] | [`OnceLoop`] | none | none |
//! | [`Epoch`] | none | [`LexLoop`] | [`EpochLoop`] |
//!
//! [`EpochLoop`] orders `(epoch, iteration)` pairs only when both
//! coordinates agree, and every total-order operator (the presence dedup,
//! the presence reduce, `lattice_leave`) needs every pair of times
//! comparable. [`LexLoop`] orders the same pairs lexicographically, so
//! those operators apply inside a presence loop. [`OnceLoop`] is total
//! already: its outer time has one value.
//!
//! Every loop time is a [`LoopClock`], which counts iterations up to its
//! loop's [`last_iteration`]. The loop times and their clocks are timely
//! timestamps, so they need the `dataflow` feature; the engine times and
//! the iteration count do not.

#[cfg(feature = "dataflow")]
mod clock;

#[cfg(feature = "dataflow")]
pub(crate) use clock::Counter;
#[cfg(feature = "dataflow")]
pub use clock::EpochLoop;
#[cfg(feature = "dataflow")]
pub use clock::LexLoop;
#[cfg(feature = "dataflow")]
pub use clock::LoopClock;
#[cfg(feature = "dataflow")]
pub use clock::OnceLoop;
#[cfg(feature = "dataflow")]
pub(crate) use clock::TotalClock;

// =============================================================================
// Engine times and iteration counts
// =============================================================================

/// The outer time of an engine that runs once, and of the static part every
/// engine computes once.
pub type Once = ();

/// The outer time of an engine whose epochs advance, one per transaction.
pub type Epoch = u32;

/// A loop's iteration counter.
pub type Iteration = u16;

/// Returns the last iteration a loop of `variables` recursive collections
/// can count. A row still changing in it has no next iteration to reach,
/// so its loop stops there at the latest; a
/// [`RecursionLimit`](crate::RecursionLimit) can stop it earlier.
///
/// One iteration per variable stays in reserve below `Iteration::MAX`. A
/// time a loop holds reaches the loop's other operators across up to that
/// many feedback edges, one iteration on at each, and every one of those
/// times must exist. Timely's progress tracking needs a path summary that
/// keeps the order of the times it maps, and a [`LexLoop`]'s does not past
/// the top: it maps `(e, MAX)` nowhere, but the later `(e + 1, 0)` to
/// `(e + 1, 1)`, so an operator would see no time left and shut down with
/// the next epoch still to come.
#[must_use]
pub fn last_iteration(variables: usize) -> Iteration {
    // More variables than the counter holds leave no iteration to run, and
    // the loop fails in its first.
    let reserved = Iteration::try_from(variables).unwrap_or(Iteration::MAX);
    Iteration::MAX - reserved
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    /// A loop reserves one iteration below the counter's top for each of
    /// its variables, and has none left once they outnumber the counter.
    // Cases: variables, last iteration.
    #[rstest]
    #[case(1, 65_534)]
    #[case(3, 65_532)]
    #[case(65_535, 0)]
    #[case(70_000, 0)]
    fn a_loop_reserves_an_iteration_for_each_variable(
        #[case] variables: usize,
        #[case] expected: Iteration,
    ) {
        assert_eq!(last_iteration(variables), expected);
    }
}
