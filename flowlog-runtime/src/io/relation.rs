//! Relation declarations for runtime I/O.
//!
//! [`Relation`] supplies the name, tuple type, and inline facts independently
//! of the state used to read or write rows. [`InputRelation`] and
//! [`OutputRelation`] name a compiled program's inputs and outputs, their
//! columns, and their files, for a host that moves rows by name.

use std::cmp::Ordering;
use std::iter;

use differential_dataflow::Data;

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

    /// Separates cells in output files and in a host's output text; typed
    /// and stdout output ignore it. Must be ASCII and neither `\n` nor
    /// `\r`. A file writes any other byte as is;
    /// [`encode_lines`](crate::io::output::encode_lines) refuses it.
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

/// An input of a compiled program, as its `.decl` and `.input` give it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputRelation {
    /// The name as the `.decl` spells it.
    pub name: &'static str,
    /// The column names in declaration order, in lowercase.
    pub columns: &'static [&'static str],
    /// The text file the `.input` reads, as its `filename` gives it: a
    /// relative path is resolved against the fact directory. `None` for an
    /// input read from a command stream or a database.
    pub file: Option<&'static str>,
}

/// An output of a compiled program, as its `.decl` and `.output` give it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OutputRelation {
    /// The name as the `.decl` spells it.
    pub name: &'static str,
    /// The column names in declaration order, in lowercase.
    pub columns: &'static [&'static str],
    /// The text file the `.output` writes, as its `filename` gives it: a
    /// relative path is resolved against the output directory, and an
    /// incremental binary adds `_t` and the epoch before the extension.
    /// `None` for an output written to a database.
    pub file: Option<&'static str>,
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
