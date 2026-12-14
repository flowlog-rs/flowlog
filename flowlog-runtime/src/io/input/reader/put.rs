//! Reading a single text tuple broadcast to all workers.
//!
//! [`PutReader`] uses the operation's ordinal to select the owning worker.

use crate::error::Position;
use crate::error::RuntimeError;
use crate::io::input::decode::text::TextRow;
use crate::io::input::reader::Reader;

// =============================================================================
// PutReader
// =============================================================================

/// Yields the owning worker's tuple once, even when decoding rejects it.
// No `Debug`: `F` is a closure, and a closure has none.
pub(crate) struct PutReader<'src, F> {
    /// The put, until it is read.
    row: Option<TextRow<'src>>,
    decode: F,
}

// A static rather than a closure in `open`: the row borrows its locator
// for `'src`, which a closure made there could not outlive.
static AT_PUT: fn() -> Result<Position, RuntimeError> = || Ok(Position::Put);

impl<'src, T, F: Fn(&TextRow<'_>) -> Result<T, RuntimeError>> PutReader<'src, F> {
    /// Selects the worker at `ordinal % peers`, returning `None` for others.
    /// The put goes to `decode`, whose tuple the reader yields.
    ///
    /// `delimiter` must be ASCII and `index` must be less than `peers`.
    ///
    /// # Panics
    ///
    /// Panics if `peers` is zero.
    #[must_use]
    pub(crate) fn open(
        text: &'src str,
        ordinal: usize,
        delimiter: u8,
        decode: F,
        peers: usize,
        index: usize,
    ) -> Option<Self> {
        let row = TextRow {
            text,
            delim: delimiter,
            locate: &AT_PUT,
        };
        (ordinal % peers == index).then_some(Self {
            row: Some(row),
            decode,
        })
    }
}

impl<T, F: Fn(&TextRow<'_>) -> Result<T, RuntimeError>> Reader<T> for PutReader<'_, F> {
    fn next(&mut self) -> Result<Option<T>, RuntimeError> {
        self.row.take().map(|row| (self.decode)(&row)).transpose()
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::input::decode::Decode;

    /// Decodes a put as the two numbers it holds.
    // Not `<(i32, i32)>::decode` itself: named as a function, that decodes
    // rows of one lifetime, and a reader's decoder takes a row of any.
    fn pair(row: &TextRow<'_>) -> Result<(i32, i32), RuntimeError> {
        Decode::decode(row)
    }

    #[test]
    fn each_ordinal_has_one_owner_and_ordinals_spread() {
        let owners: Vec<usize> = (0..8)
            .map(|ordinal| {
                let opened: Vec<usize> = (0..4)
                    .filter(|&i| PutReader::open("1,2", ordinal, b',', pair, 4, i).is_some())
                    .collect();
                assert_eq!(opened.len(), 1, "ordinal {ordinal}");
                opened[0]
            })
            .collect();
        assert_eq!(owners, vec![0, 1, 2, 3, 0, 1, 2, 3]);
    }

    #[test]
    fn the_owner_yields_the_tuple_once() {
        let mut reader = PutReader::open("1|2", 0, b'|', pair, 1, 0).expect("owner");
        let first = Reader::<(i32, i32)>::next(&mut reader).expect("row");
        assert_eq!(first, Some((1, 2)));
        assert!(
            Reader::<(i32, i32)>::next(&mut reader)
                .expect("row")
                .is_none()
        );
    }

    #[test]
    fn a_rejected_put_is_located_as_a_put() {
        let mut reader = PutReader::open("1,x", 0, b',', pair, 1, 0).expect("owner");
        let error = Reader::<(i32, i32)>::next(&mut reader).expect_err("x is not i32");
        assert!(
            matches!(
                &error,
                RuntimeError::Malformed {
                    at: Position::Put,
                    column: 1,
                    value,
                    expected: "i32",
                } if value == "x"
            ),
            "got: {error}"
        );
    }

    #[test]
    fn a_rejected_put_is_consumed() {
        let mut reader = PutReader::open("1,x", 0, b',', pair, 1, 0).expect("owner");
        Reader::<(i32, i32)>::next(&mut reader).expect_err("x is not i32");
        assert!(
            Reader::<(i32, i32)>::next(&mut reader)
                .expect("row")
                .is_none()
        );
    }
}
