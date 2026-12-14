//! Reading a single text tuple broadcast to all workers.
//!
//! [`PutReader`] uses the operation's ordinal to select the owning worker.
//! [`put_row`] is the row a put's text gives, for it and for a host that
//! decodes a put itself.

use crate::error::Position;
use crate::error::RuntimeError;
use crate::io::input::decode::Decode;
use crate::io::input::decode::text::TextRow;
use crate::io::input::reader::Reader;

// =============================================================================
// PutReader
// =============================================================================

/// Yields the owning worker's tuple once, even when decoding rejects it.
#[derive(Debug)]
pub(crate) struct PutReader<'src>(Option<TextRow<'src>>);

// A static rather than a closure in `put_row`: the row borrows its
// locator for as long as its text, which a closure made there could not
// outlive.
static AT_PUT: fn() -> Result<Position, RuntimeError> = || Ok(Position::Put);

/// The row a put's `text` gives, which an error places as a tuple.
/// `delimiter` must be ASCII.
pub(crate) fn put_row(text: &str, delimiter: u8) -> TextRow<'_> {
    TextRow {
        text,
        delim: delimiter,
        locate: &AT_PUT,
    }
}

impl<'src> PutReader<'src> {
    /// Selects the worker at `ordinal % peers`, returning `None` for others.
    ///
    /// `delimiter` must be ASCII and `index` must be less than `peers`.
    ///
    /// # Panics
    ///
    /// Panics if `peers` is zero.
    pub(crate) fn open(
        text: &'src str,
        ordinal: usize,
        delimiter: u8,
        peers: usize,
        index: usize,
    ) -> Option<Self> {
        let row = put_row(text, delimiter);
        (ordinal % peers == index).then_some(Self(Some(row)))
    }
}

impl<T: for<'l> Decode<TextRow<'l>>> Reader<T> for PutReader<'_> {
    fn next(&mut self) -> Result<Option<T>, RuntimeError> {
        self.0.take().map(|row| T::decode(&row)).transpose()
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_ordinal_has_one_owner_and_ordinals_spread() {
        let owners: Vec<usize> = (0..8)
            .map(|ordinal| {
                let opened: Vec<usize> = (0..4)
                    .filter(|&i| PutReader::open("1,2", ordinal, b',', 4, i).is_some())
                    .collect();
                assert_eq!(opened.len(), 1, "ordinal {ordinal}");
                opened[0]
            })
            .collect();
        assert_eq!(owners, vec![0, 1, 2, 3, 0, 1, 2, 3]);
    }

    #[test]
    fn the_owner_yields_the_tuple_once() {
        let mut reader = PutReader::open("1|2", 0, b'|', 1, 0).expect("owner");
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
        let mut reader = PutReader::open("1,x", 0, b',', 1, 0).expect("owner");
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
        let mut reader = PutReader::open("1,x", 0, b',', 1, 0).expect("owner");
        Reader::<(i32, i32)>::next(&mut reader).expect_err("x is not i32");
        assert!(
            Reader::<(i32, i32)>::next(&mut reader)
                .expect("row")
                .is_none()
        );
    }
}
