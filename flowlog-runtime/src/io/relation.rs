//! Relation declarations for runtime I/O.
//!
//! [`Relation`] supplies the name, tuple type, and inline facts independently
//! of the state used to read or write rows, each a [`Data`].

use std::cmp::Ordering;
use std::fmt::Debug;
use std::iter;

/// A row of a relation: ordered, so rows sort and deduplicate, and
/// printable, for diagnostics. These are the bounds of differential
/// dataflow's `Data`, so every row is a dataflow datum as well.
pub trait Data: Ord + Debug + Clone + 'static {}

impl<T: Ord + Debug + Clone + 'static> Data for T {}

/// Declares one relation independently of how its rows are read or written.
pub trait Relation {
    /// The name as the `.decl` spells it, for diagnostics.
    const NAME: &'static str;

    /// The declared number of columns; zero denotes a nullary fact.
    const ARITY: usize;

    /// The row as declared, columns in declaration order: what input
    /// reads, inline facts give, and output writes and orders.
    type Tuple: Data;

    /// The row the dataflow holds an input as: [`Tuple`](Self::Tuple)'s
    /// columns in the order the plan loads them.
    type Loaded: Data;

    /// The row the dataflow holds for output: [`Tuple`](Self::Tuple)'s
    /// columns in the order the plan stores them.
    type Stored: Data;

    /// Separates cells in input files and text puts. Must be ASCII.
    const INPUT_DELIMITER: u8 = b'\t';

    /// Skips the first line of each input file, once across all workers.
    const INPUT_HAS_HEADER: bool = false;

    /// Separates columns in output files; typed and stdout output ignore it.
    const OUTPUT_DELIMITER: u8 = b'\t';

    /// Whether output rows use [`compare`](Self::compare) for ordering.
    const ORDERED: bool = false;

    /// The output row limit, applied only when [`ORDERED`](Self::ORDERED).
    const LIMIT: Option<usize> = None;

    /// Compares output tuples without their timestamps or update weights.
    /// Interned string columns must compare their resolved contents.
    fn compare(a: &Self::Tuple, b: &Self::Tuple) -> Ordering {
        a.cmp(b)
    }

    /// Returns the row an input holds the declared row `row` as.
    fn load(row: Self::Tuple) -> Self::Loaded;

    /// Returns the declared row `row` holds.
    fn restore(row: &Self::Stored) -> Self::Tuple;

    /// The `.fact` rows written in the program itself, or none.
    ///
    /// A method rather than a constant slice because an interned string
    /// has no constant form: its key exists only once the interner does.
    fn facts() -> impl IntoIterator<Item = Self::Tuple> {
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
            const NAME: &'static str = "WithoutFacts";
            const ARITY: usize = 1;
            type Tuple = (i32,);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn load(row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(row: &Self::Stored) -> Self::Tuple {
                *row
            }
        }

        assert_eq!(WithoutFacts::facts().into_iter().next(), None);
    }
}
