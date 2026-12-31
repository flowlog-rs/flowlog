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
//! [`EpochLoop`] compares `(epoch, iteration)` pairs coordinate by
//! coordinate, so two times can be incomparable. The set arrangement
//! for presence dedup, the presence reduce, and `semilattice_leave` require
//! a total order. [`LexLoop`] provides one by ordering pairs
//! lexicographically. [`OnceLoop`] has only one outer time, so the
//! iteration alone determines the order.
//!
//! Every loop time is a [`LoopClock`], which counts iterations up to its
//! loop's [`last_iteration`].

use differential_dataflow::lattice::Lattice;
use timely::order::Product;
use timely::order::TotalOrder;
use timely::progress::Timestamp;

// =============================================================================
// Engine and loop times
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

/// The time of a static loop, which every engine runs once.
pub type OnceLoop = Product<Once, Iteration>;

/// The time of a mutable loop, ordered only when both coordinates agree.
pub type EpochLoop = Product<Epoch, Iteration>;

/// The time of an append loop: an `(epoch, iteration)` pair ordered epoch
/// first, then iteration, as timely orders every tuple. Its path summary is
/// a pair too, so a loop's feedback edge is `(0, 1)`: one iteration, same
/// epoch.
///
/// Iteration `i` of epoch `e` accumulates every update of every earlier
/// epoch, whatever its iteration, so each epoch's fixpoint resumes from the
/// last one. That is correct only for a loop whose collections never lose a
/// row. A loop over collections with deletions must use [`EpochLoop`]
/// instead, where a later epoch recomputes each iteration.
pub type LexLoop = (Epoch, Iteration);

// =============================================================================
// Clock classes
// =============================================================================

/// An advancing engine or iteration counter: an [`Epoch`] or an
/// [`Iteration`].
pub(crate) trait Counter: Timestamp + TotalOrder + Lattice {
    /// The count just before `self`, or `None` at zero.
    #[must_use]
    fn previous(&self) -> Option<Self>;
}

impl Counter for Epoch {
    fn previous(&self) -> Option<Self> {
        self.checked_sub(1)
    }
}

impl Counter for Iteration {
    fn previous(&self) -> Option<Self> {
        self.checked_sub(1)
    }
}

/// A clock that advances in a total order: a [`Counter`], a [`OnceLoop`]
/// or a [`LexLoop`]. With presence weights, a row's first occurrence
/// covers every later one because all times are comparable and rows
/// cannot be retracted.
///
/// The list is closed rather than every timely `TotalOrder`. That bound
/// would admit [`Once`], which never advances and keeps cheaper paths.
/// Coherence would also reject it beside impls for a `Product` of
/// counters, such as an [`EpochLoop`]: timely orders a `Product` totally
/// when its outer time is `Empty`, and may yet make a counter `Empty`.
pub(crate) trait TotalClock: Timestamp + TotalOrder + Lattice {
    /// The time just before `self`, or `None` at the minimum: the latest
    /// time strictly before `self`, so that a time is before `self` if and
    /// only if it is at or before the previous one.
    #[must_use]
    fn previous(&self) -> Option<Self>;
}

impl<C: Counter> TotalClock for C {
    fn previous(&self) -> Option<Self> {
        Counter::previous(self)
    }
}

impl<I: Counter> TotalClock for Product<Once, I> {
    fn previous(&self) -> Option<Self> {
        Some(Product::new((), Counter::previous(&self.inner)?))
    }
}

impl TotalClock for LexLoop {
    /// The previous iteration, or the last iteration of the previous
    /// epoch.
    fn previous(&self) -> Option<Self> {
        match *self {
            (epoch, 0) => Some((epoch.checked_sub(1)?, Iteration::MAX)),
            (epoch, iteration) => Some((epoch, iteration - 1)),
        }
    }
}

/// The time of a loop, which counts iterations up to its loop's
/// [`last_iteration`]: a
/// [`OnceLoop`], an [`EpochLoop`] or a [`LexLoop`].
pub trait LoopClock: Timestamp {
    /// The path summary of a loop's feedback edge: one iteration on, at the
    /// same outer time.
    #[must_use]
    fn next_iteration() -> Self::Summary;

    /// The time one iteration after `self`, at the same outer time, or
    /// `None` from iteration `last` on.
    #[must_use]
    fn successor(&self, last: Iteration) -> Option<Self>;
}

impl LoopClock for OnceLoop {
    fn next_iteration() -> Self::Summary {
        Product::new((), 1)
    }

    fn successor(&self, last: Iteration) -> Option<Self> {
        Some(Product::new((), next(self.inner, last)?))
    }
}

impl LoopClock for EpochLoop {
    fn next_iteration() -> Self::Summary {
        Product::new(0, 1)
    }

    fn successor(&self, last: Iteration) -> Option<Self> {
        Some(Product::new(self.outer, next(self.inner, last)?))
    }
}

impl LoopClock for LexLoop {
    fn next_iteration() -> Self::Summary {
        (0, 1)
    }

    fn successor(&self, last: Iteration) -> Option<Self> {
        let (epoch, iteration) = *self;
        Some((epoch, next(iteration, last)?))
    }
}

/// The iteration after `iteration`, or `None` from `last` on.
#[must_use]
fn next(iteration: Iteration, last: Iteration) -> Option<Iteration> {
    (iteration < last).then(|| iteration + 1)
}

#[cfg(test)]
mod tests {
    use differential_dataflow::lattice::Lattice;
    use rstest::rstest;
    use timely::order::PartialOrder;
    use timely::progress::PathSummary;
    use timely::progress::Timestamp;
    use timely::progress::timestamp::Refines;

    use super::*;

    /// Times compare epoch first, so a later epoch follows every iteration
    /// of an earlier one, the pair `Product` leaves incomparable.
    #[rstest]
    #[case((0, 5), (1, 1), true)]
    #[case((1, 1), (0, 5), false)]
    #[case((1, 1), (1, 2), true)]
    #[case((1, 2), (1, 1), false)]
    #[case((1, 1), (1, 1), true)]
    fn times_compare_epoch_first(
        #[case] earlier: LexLoop,
        #[case] later: LexLoop,
        #[case] expected: bool,
    ) {
        assert_eq!(earlier.less_equal(&later), expected);
    }

    /// Two times join to the later one and meet at the earlier one. `Product`
    /// would join `(0, 5)` and `(1, 1)` to `(1, 5)` instead.
    // Cases: time, other, join, meet.
    #[rstest]
    #[case((0, 5), (1, 1), (1, 1), (0, 5))]
    #[case((1, 2), (1, 1), (1, 2), (1, 1))]
    fn join_and_meet_follow_the_order(
        #[case] time: LexLoop,
        #[case] other: LexLoop,
        #[case] join: LexLoop,
        #[case] meet: LexLoop,
    ) {
        assert_eq!(time.join(&other), join);
        assert_eq!(other.join(&time), join);
        assert_eq!(time.meet(&other), meet);
        assert_eq!(other.meet(&time), meet);
    }

    /// A summary advances each coordinate by its own, and a path whose
    /// iteration would overflow leads nowhere.
    #[rstest]
    #[case((0, 1), (3, 4), Some((3, 5)))]
    #[case((1, 0), (3, 4), Some((4, 4)))]
    #[case((0, 1), (3, Iteration::MAX), None)]
    fn a_summary_advances_each_coordinate(
        #[case] summary: <LexLoop as Timestamp>::Summary,
        #[case] time: LexLoop,
        #[case] expected: Option<LexLoop>,
    ) {
        assert_eq!(summary.results_in(&time), expected);
    }

    /// Two summaries followed one after the other advance a time as their
    /// sum does.
    #[test]
    fn followed_summaries_add() {
        let next_iteration: <LexLoop as Timestamp>::Summary = (0, 1);
        let twice = PathSummary::<LexLoop>::followed_by(&next_iteration, &next_iteration)
            .expect("no overflow");
        let start: LexLoop = (2, 0);
        assert_eq!(twice.results_in(&start), Some((2, 2)));
    }

    /// Entering the loop starts at iteration 0 of the epoch, and leaving it
    /// drops the iteration.
    #[test]
    fn entering_and_leaving_round_trips_the_epoch() {
        assert_eq!(<LexLoop as Refines<Epoch>>::to_inner(7), (7, 0));
        assert_eq!(<LexLoop as Refines<Epoch>>::to_outer((7, 3)), 7);
    }

    /// Outside the loop, a path summary keeps only its epoch: the feedback
    /// edge advances no epoch.
    #[test]
    fn the_feedback_edge_summarizes_to_no_epoch() {
        assert_eq!(<LexLoop as Refines<Epoch>>::summarize((0, 1)), 0);
        assert_eq!(<LexLoop as Refines<Epoch>>::summarize((2, 9)), 2);
    }

    // Cases: time, predecessor.
    #[rstest]
    #[case(0_u32, None)]
    #[case(5_u32, Some(4))]
    #[case(0_u16, None)]
    #[case(5_u16, Some(4))]
    #[case(OnceLoop::new((), 0), None)]
    #[case(OnceLoop::new((), 3), Some(OnceLoop::new((), 2)))]
    #[case((0_u32, 0_u16), None)]
    #[case((2_u32, 0_u16), Some((1, Iteration::MAX)))]
    #[case((2_u32, 3_u16), Some((2, 2)))]
    fn a_total_clock_steps_back_to_the_latest_earlier_time<T: TotalClock>(
        #[case] time: T,
        #[case] expected: Option<T>,
    ) {
        assert_eq!(time.previous(), expected);
    }

    /// A loop's time moves on one iteration, as its feedback edge does,
    /// until its loop's last iteration, which has no next one.
    // Cases: time, last iteration, successor.
    #[rstest]
    #[case(OnceLoop::new((), 0), 7, Some(OnceLoop::new((), 1)))]
    #[case(OnceLoop::new((), 7), 7, None)]
    #[case(OnceLoop::new((), 0), 0, None)]
    #[case(EpochLoop::new(3, 6), 7, Some(EpochLoop::new(3, 7)))]
    #[case(EpochLoop::new(3, 7), 7, None)]
    #[case((3_u32, 6_u16), 7, Some((3, 7)))]
    #[case((3_u32, 7_u16), 7, None)]
    #[case((3_u32, 8_u16), 7, None)]
    fn a_loop_counts_up_to_its_last_iteration<T: LoopClock>(
        #[case] time: T,
        #[case] last: Iteration,
        #[case] successor: Option<T>,
    ) {
        assert_eq!(time.successor(last), successor);
        if successor.is_some() {
            assert_eq!(T::next_iteration().results_in(&time), successor);
        }
    }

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
