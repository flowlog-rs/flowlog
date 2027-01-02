//! Group-by reduction building blocks shared by
//! [`semilattice`](mod@super::semilattice) and
//! [`aggregate`](mod@super::aggregate): the [`Reduction`]s, the accumulators
//! they run in (`accumulator`), and the pieces of the strategies a weight
//! selects. `fold` turns an aggregate's matches into weights, one contribution
//! per distinct match while it is present; `presence` accumulates contributions
//! as weights, which only add up; `signed` keeps the current answer through
//! Differential Dataflow's reduce, over an arrangement of rows or of those
//! weights, replacing it through insertions and retractions.

pub(super) mod accumulator;
pub(super) mod fold;
pub(super) mod presence;
pub(super) mod signed;

use accumulator::Accumulator;
use accumulator::ChoiceAccumulator;
use accumulator::Float;
use accumulator::MaxAccumulator;
use accumulator::MeanAccumulator;
use accumulator::MinAccumulator;
use accumulator::Scalar;
pub use accumulator::Semilattice;
use accumulator::SemilatticeAccumulator;
use accumulator::SumAccumulator;
use accumulator::ValueOrd;

// =============================================================================
// Reduction
// =============================================================================

/// What one row contributes to its group, for a given reduced column.
///
/// Every strategy uses this definition: a presence weight contributes per
/// row as it arrives, `diff::Mutable` per arranged entry. They must agree
/// on what one distinct input contributes. Floating-point results can
/// differ between strategies; see [`super::aggregate::aggregate`].
pub trait Reduction<V, C>: 'static {
    /// The accumulator this reduction runs in.
    type Accumulator: Accumulator<Value = C>;

    /// The accumulation of a group without rows, which such a group
    /// answers, finished, where the reduction is defined on one; `None`,
    /// the default, leaves the group unanswered. A group's rows accumulate
    /// onto it, so it must leave every accumulation unchanged, as a sum's
    /// `0` does.
    #[must_use]
    fn empty() -> Option<Self::Accumulator> {
        None
    }

    /// Turns one row's column into that row's contribution.
    fn contribute(value: &V) -> Self::Accumulator;
}

/// Declares one reduction over the column's own type, for every column
/// type that is a `$bound`, whose group without rows answers `$empty`
/// when one is given.
macro_rules! reduction {
    ($name:ident, $accumulator:ident<$bound:ident>, $doc:literal $(, empty = $empty:expr)?) => {
        #[doc = $doc]
        #[derive(Copy, Clone, Debug, PartialEq, Eq)]
        pub struct $name;

        impl<V: $bound> Reduction<V, V> for $name {
            type Accumulator = $accumulator<V>;

            $(
                #[inline]
                fn empty() -> Option<Self::Accumulator> {
                    Some($accumulator::lift($empty))
                }
            )?

            #[inline]
            fn contribute(value: &V) -> Self::Accumulator {
                $accumulator::lift(value.clone())
            }
        }
    };
}

reduction!(
    Min,
    MinAccumulator<ValueOrd>,
    "Smallest value in the column."
);
reduction!(
    Max,
    MaxAccumulator<ValueOrd>,
    "Largest value in the column."
);
reduction!(
    Sum,
    SumAccumulator<Scalar>,
    "Total of the column.",
    empty = V::ZERO
);

/// Mean of the column, summed at the column's wide type and answered in
/// the float the mean's column is declared as.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Mean;

impl<V: Scalar, F: Float> Reduction<V, F> for Mean {
    type Accumulator = MeanAccumulator<V, F>;

    #[inline]
    fn contribute(value: &V) -> Self::Accumulator {
        MeanAccumulator::lift(*value)
    }
}

/// Number of rows in the group.
///
/// Unlike the others this one reads no column: `V` is whatever its caller
/// hands it, and each row contributes one in the answer's type `C`. Rows
/// stay distinct by their whole value, which the strategies keep, not by
/// anything `count` sees.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Count;

impl<V, C: Scalar> Reduction<V, C> for Count {
    type Accumulator = SumAccumulator<C>;

    #[inline]
    fn empty() -> Option<Self::Accumulator> {
        Some(SumAccumulator::lift(C::ZERO))
    }

    #[inline]
    fn contribute(_value: &V) -> Self::Accumulator {
        SumAccumulator::lift(C::ONE)
    }
}

/// A [`Semilattice`] is the reduction that merges a column by it.
impl<L: Semilattice> Reduction<L::Column, L::Column> for L {
    type Accumulator = SemilatticeAccumulator<L>;

    #[inline]
    fn contribute(column: &L::Column) -> Self::Accumulator {
        SemilatticeAccumulator::lift(column.clone())
    }
}

/// A group's choice: its least value under [`ValueOrd`]. Unlike a
/// [`Min`], nothing supersedes it, so a static choice is final once made.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct Choice;

impl<V: ValueOrd> Reduction<V, V> for Choice {
    type Accumulator = ChoiceAccumulator<V>;

    #[inline]
    fn contribute(value: &V) -> Self::Accumulator {
        ChoiceAccumulator::lift(value.clone())
    }
}
