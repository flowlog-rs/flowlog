//! [`Mutable`]: signed counts for relations with insertions and deletions.

/// Signed multiplicity for a relation that accepts insertions and deletions.
///
/// Any signed integer ring would do: after a dedup, operators test only
/// whether a count is positive. `i32` is the width every mutable collection
/// uses today.
pub type Mutable = i32;

#[cfg(feature = "dataflow")]
mod dataflow {
    use differential_dataflow::difference::Multiply;

    use super::Mutable;
    use crate::diff::Append;
    use crate::diff::Static;
    use crate::diff::Weight;

    impl Weight for Mutable {
        #[inline]
        fn one() -> Self {
            1
        }

        #[inline]
        fn count(self) -> Mutable {
            self
        }
    }

    // One impl over every presence weight would break the orphan rule, as
    // `Mutable` is the foreign `i32`, so each has its own. Differential's own
    // `impl Multiply<i32> for i32` multiplies two counts.
    impl Multiply<Static> for Mutable {
        type Output = Self;

        #[inline]
        fn multiply(self, _: &Static) -> Self {
            self
        }
    }

    impl Multiply<Append> for Mutable {
        type Output = Self;

        #[inline]
        fn multiply(self, _: &Append) -> Self {
            self
        }
    }
}
