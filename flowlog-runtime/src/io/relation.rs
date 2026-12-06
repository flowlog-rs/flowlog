//! Relation declarations for runtime I/O.
//!
//! [`Relation`] supplies the name, tuple type, and inline facts independently
//! of the state used to read or write rows.

use std::cmp::Ordering;
use std::iter;

use differential_dataflow::Data;

/// Declares one relation independently of how its rows are read or written.
///
/// Each method must return the same answer on every call.
// Methods on a value rather than associated constants, because a relation
// declared while the program runs has no type of its own to hold constants.
// A relation declared by a type pays nothing for it: a unit struct's methods
// inline to the constants they return.
pub trait Relation {
    /// The row as declared, columns in declaration order: what input
    /// reads, inline facts give, and output writes and orders.
    type Tuple: Data;

    /// The row the dataflow holds an input as: [`Tuple`](Self::Tuple)'s
    /// columns in the order the plan loads them.
    type Loaded: Data;

    /// The row the dataflow holds for output: [`Tuple`](Self::Tuple)'s
    /// columns in the order the plan stores them.
    type Stored: Data;

    /// The name as the `.decl` spells it.
    #[must_use]
    fn name(&self) -> &str;

    /// The declared number of columns; zero denotes a nullary fact.
    #[must_use]
    fn arity(&self) -> usize;

    /// The byte that separates cells in input files and text puts. Must be
    /// ASCII.
    #[must_use]
    fn input_delimiter(&self) -> u8 {
        b'\t'
    }

    /// Returns `true` if each input file starts with a header line, which a
    /// load skips once across all workers.
    #[must_use]
    fn input_has_header(&self) -> bool {
        false
    }

    /// The byte that separates columns in output files; typed and stdout
    /// output ignore it.
    #[must_use]
    fn output_delimiter(&self) -> u8 {
        b'\t'
    }

    /// Returns `true` if output rows are ordered by
    /// [`compare`](Self::compare).
    #[must_use]
    fn is_ordered(&self) -> bool {
        false
    }

    /// The output row limit, applied only to an
    /// [ordered](Self::is_ordered) relation.
    #[must_use]
    fn limit(&self) -> Option<usize> {
        None
    }

    /// Compares output tuples without their timestamps or update weights.
    /// Interned string columns must compare their resolved contents.
    #[must_use]
    fn compare(&self, a: &Self::Tuple, b: &Self::Tuple) -> Ordering {
        a.cmp(b)
    }

    /// Returns the row an input holds the declared row `row` as.
    #[must_use]
    fn load(&self, row: Self::Tuple) -> Self::Loaded;

    /// Returns the declared row `row` holds.
    #[must_use]
    fn restore(&self, row: &Self::Stored) -> Self::Tuple;

    /// The `.fact` rows written in the program itself, or none.
    #[must_use]
    fn facts(&self) -> impl IntoIterator<Item = Self::Tuple> {
        iter::empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn facts_default_to_none() {
        struct WithoutFacts;

        impl Relation for WithoutFacts {
            type Tuple = (i32,);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "WithoutFacts"
            }

            fn arity(&self) -> usize {
                1
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                *row
            }
        }

        assert_eq!(WithoutFacts.facts().into_iter().next(), None);
    }
}
