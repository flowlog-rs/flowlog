//! Relations whose columns are known only when the program runs.
//!
//! Generated code holds each relation as a tuple of its columns' Rust
//! types. A program that learns its relations while it runs cannot name
//! such a type, so it holds every row as a [`Row`]: the row's [`Value`]s
//! packed into bytes, each behind a tag naming its [`Kind`]. Its
//! [`Relation`] holds the kind of each column, for the two places no tag
//! reaches: input, which reads a cell before any row holds it, and SQLite
//! output, which creates a table before any row is stored.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

use ordered_float::OrderedFloat;
use serde::Deserialize;
use serde::Serialize;
use smallvec::SmallVec;

use crate::intern::Symbol;
use crate::io;

// =============================================================================
// Kind
// =============================================================================

/// The type of a [`Value`], and of a column that holds such values.
// Each place that reads or writes a value by its kind matches the kinds
// itself, here and in the encoders and decoders. One macro over the kinds
// could write those matches, and does not: the string arm is its own in
// most of them, where a string's length varies or its value borrows its
// text. A new kind is then an arm in each. The compiler names every match
// but `Values::next`, which matches on tag bytes and panics on a tag it
// lacks.
#[derive(Clone, Copy, Debug)]
pub enum Kind {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    /// A string held as its text.
    String,
    /// A string held as the [`Symbol`] of its text.
    Symbol,
    Bool,
}

// =============================================================================
// Value
// =============================================================================

/// One column of a [`Row`]. A string borrows its text, from the row or
/// from the source it is read out of, so a value is `Copy`.
///
/// Two values of one kind compare, and hash, as a tuple's column of that
/// kind does: a float as an [`OrderedFloat`], so `0.0` equals `-0.0` and
/// every `NaN` equals every other; a symbol by its number, not its text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Value<'text> {
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(OrderedFloat<f32>),
    Float64(OrderedFloat<f64>),
    String(&'text str),
    Symbol(Symbol),
    Bool(bool),
}

// =============================================================================
// Row
// =============================================================================

/// The bytes a row holds without a heap allocation: three `int32` columns,
/// or an `int64` and an `int32`, or an `int32` and a string of nine bytes.
// 16 makes a `Row` 24 bytes where a pointer is 8. Picked from one
// experiment, a transitive closure of 3.47M rows held this way: its memory
// followed the row's size, 610 MB at 24 bytes against 823 MB at 32, and its
// time did not change.
const INLINE_BYTES: usize = 16;

const _: () = assert!(
    size_of::<Row>() == INLINE_BYTES + size_of::<usize>(),
    "a row is its inline bytes and a length; the `union` feature of \
     `smallvec` keeps it from holding a tag beside them"
);

/// The tag byte of each kind of value.
mod tag {
    pub(super) const INT8: u8 = 0;
    pub(super) const INT16: u8 = 1;
    pub(super) const INT32: u8 = 2;
    pub(super) const INT64: u8 = 3;
    pub(super) const UINT8: u8 = 4;
    pub(super) const UINT16: u8 = 5;
    pub(super) const UINT32: u8 = 6;
    pub(super) const UINT64: u8 = 7;
    pub(super) const FLOAT32: u8 = 8;
    pub(super) const FLOAT64: u8 = 9;
    pub(super) const STRING: u8 = 10;
    pub(super) const SYMBOL: u8 = 11;
    pub(super) const BOOL: u8 = 12;
}

/// A row of values of any kinds, in column order; empty for a nullary
/// fact.
///
/// Rows whose columns agree in kind compare, and hash, as the tuples of
/// those columns' types do: column by column, each as its [`Value`]. A row
/// keeps what it was given all the same: a `-0.0` reads back as `-0.0`,
/// though the row equals the one holding `0.0`.
///
/// # Panics
///
/// A row deserialized from bytes that no row serializes to panics when its
/// values are read, or reads back values no row was given.
// Packed per value as a tag, then the value little-endian at its natural
// width with no padding. A symbol is its ordinal. A string is its length in
// bytes, then its text. The length is written seven bits to a byte, low
// bits first, with the high bit set on every byte but the last (LEB128),
// where a fixed `u32` would be simpler: a string under 128 bytes spends one
// byte on it, which keeps three more bytes of a short string inline, and no
// string is too long to hold. Reading one costs a loop that seldom turns
// twice.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Row(SmallVec<[u8; INLINE_BYTES]>);

impl Row {
    /// Appends `value` as the row's next column.
    pub fn push(&mut self, value: Value<'_>) {
        match value {
            Value::Int8(value) => self.put(tag::INT8, &value.to_le_bytes()),
            Value::Int16(value) => self.put(tag::INT16, &value.to_le_bytes()),
            Value::Int32(value) => self.put(tag::INT32, &value.to_le_bytes()),
            Value::Int64(value) => self.put(tag::INT64, &value.to_le_bytes()),
            Value::UInt8(value) => self.put(tag::UINT8, &value.to_le_bytes()),
            Value::UInt16(value) => self.put(tag::UINT16, &value.to_le_bytes()),
            Value::UInt32(value) => self.put(tag::UINT32, &value.to_le_bytes()),
            Value::UInt64(value) => self.put(tag::UINT64, &value.to_le_bytes()),
            Value::Float32(OrderedFloat(value)) => self.put(tag::FLOAT32, &value.to_le_bytes()),
            Value::Float64(OrderedFloat(value)) => self.put(tag::FLOAT64, &value.to_le_bytes()),
            Value::String(text) => {
                self.0.push(tag::STRING);
                let mut length = text.len();
                while length >= 0x80 {
                    self.0.push(length as u8 | 0x80);
                    length >>= 7;
                }
                self.0.push(length as u8);
                self.0.extend_from_slice(text.as_bytes());
            }
            Value::Symbol(symbol) => self.put(tag::SYMBOL, &symbol.ordinal().to_le_bytes()),
            Value::Bool(value) => self.put(tag::BOOL, &[u8::from(value)]),
        }
    }

    /// Returns the row's values in column order.
    pub fn values(&self) -> impl Iterator<Item = Value<'_>> {
        Values(&self.0)
    }

    /// Appends a value of fixed width: its `tag`, then its `payload`.
    fn put(&mut self, tag: u8, payload: &[u8]) {
        self.0.push(tag);
        self.0.extend_from_slice(payload);
    }
}

impl<'text> FromIterator<Value<'text>> for Row {
    fn from_iter<I: IntoIterator<Item = Value<'text>>>(values: I) -> Self {
        let mut row = Self::default();
        for value in values {
            row.push(value);
        }
        row
    }
}

// By value, not derived over the bytes: two rows that a tuple counts as one
// (`0.0` and `-0.0`, or two `NaN`s) pack to different bytes, and a
// little-endian integer's bytes do not order as the integer does. A join or
// a dedup then pairs the rows a compiled program pairs, and sorts them as
// it does. The price is unpacking both rows on every comparison: sorting
// 2M rows of two `int32` columns takes 0.28 s, where sorting them by their
// bytes takes 0.08 s.
// TODO: step through both rows' bytes without building each `Value`,
// which sorts those rows in 0.14 s, once a dataflow of rows shows the
// comparison in its profile.
impl PartialEq for Row {
    fn eq(&self, other: &Self) -> bool {
        self.values().eq(other.values())
    }
}

impl Eq for Row {}

impl PartialOrd for Row {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Row {
    fn cmp(&self, other: &Self) -> Ordering {
        self.values().cmp(other.values())
    }
}

impl Hash for Row {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for value in self.values() {
            value.hash(state);
        }
    }
}

impl fmt::Debug for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.values()).finish()
    }
}

// =============================================================================
// Values
// =============================================================================

/// The values of a [`Row`] not yet read, unpacked one at a time.
#[derive(Debug)]
struct Values<'row>(&'row [u8]);

impl<'row> Values<'row> {
    /// Takes the next `N` bytes: the payload of a value of fixed width.
    fn payload<const N: usize>(&mut self) -> [u8; N] {
        let (payload, rest) = self
            .0
            .split_first_chunk()
            .expect("a row holds each value whole, as `Row::push` packs it");
        self.0 = rest;
        *payload
    }

    /// Takes the next string: its length, then its text.
    fn text(&mut self) -> &'row str {
        let mut length: usize = 0;
        let mut shift: u32 = 0;
        loop {
            let [byte] = self.payload();
            length |= usize::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                break;
            }
            shift += 7;
        }
        let (text, rest) = self
            .0
            .split_at_checked(length)
            .expect("a row holds each string whole, as `Row::push` packs it");
        self.0 = rest;
        str::from_utf8(text).expect("a row holds the bytes of the `str` it was given")
    }
}

impl<'row> Iterator for Values<'row> {
    type Item = Value<'row>;

    fn next(&mut self) -> Option<Value<'row>> {
        let (&tag, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(match tag {
            tag::INT8 => Value::Int8(i8::from_le_bytes(self.payload())),
            tag::INT16 => Value::Int16(i16::from_le_bytes(self.payload())),
            tag::INT32 => Value::Int32(i32::from_le_bytes(self.payload())),
            tag::INT64 => Value::Int64(i64::from_le_bytes(self.payload())),
            tag::UINT8 => Value::UInt8(u8::from_le_bytes(self.payload())),
            tag::UINT16 => Value::UInt16(u16::from_le_bytes(self.payload())),
            tag::UINT32 => Value::UInt32(u32::from_le_bytes(self.payload())),
            tag::UINT64 => Value::UInt64(u64::from_le_bytes(self.payload())),
            tag::FLOAT32 => Value::Float32(OrderedFloat(f32::from_le_bytes(self.payload()))),
            tag::FLOAT64 => Value::Float64(OrderedFloat(f64::from_le_bytes(self.payload()))),
            tag::STRING => Value::String(self.text()),
            tag::SYMBOL => Value::Symbol(
                Symbol::from_ordinal(u32::from_le_bytes(self.payload()))
                    .expect("a row holds a symbol's ordinal, which is never zero"),
            ),
            tag::BOOL => Value::Bool(self.payload() != [0]),
            other => panic!("a row holds only the tags `Row::push` packs, not {other}"),
        })
    }
}

// =============================================================================
// Relation
// =============================================================================

/// A relation of [`Row`]s, declared while the program runs by its name and
/// the kind of each of its columns.
///
/// A row of the relation holds one value of each kind, in order. Input
/// builds its rows so. Output does not check the rows it is handed: it
/// writes whatever values a row holds, and reports no error.
// TODO: refuse a row that is not of its relation where output takes it.
// That needs the kinds there, and they arrive with the kinds of tuple and
// algebraic data type columns, whose values cannot be written without them.
#[derive(Clone, Debug)]
pub struct Relation {
    name: String,
    kinds: Vec<Kind>,
}

impl Relation {
    /// Declares the relation `name` with one column of each of `kinds`, in
    /// order.
    #[must_use]
    pub fn new(name: String, kinds: Vec<Kind>) -> Self {
        Self { name, kinds }
    }

    /// The kind of each column, in declaration order.
    #[must_use]
    pub fn kinds(&self) -> &[Kind] {
        &self.kinds
    }
}

/// The dataflow holds each row as declared.
impl io::Relation for Relation {
    type Tuple = Row;
    type Loaded = Row;
    type Stored = Row;

    fn name(&self) -> &str {
        &self.name
    }

    fn arity(&self) -> usize {
        self.kinds.len()
    }

    fn load(&self, row: Row) -> Row {
        row
    }

    fn restore(&self, row: &Row) -> Row {
        row.clone()
    }
}

// =============================================================================
// Test support
// =============================================================================

/// The kinds of a relation with one column of each kind.
#[cfg(test)]
pub(crate) const EVERY_KIND: [Kind; 13] = [
    Kind::Int8,
    Kind::Int16,
    Kind::Int32,
    Kind::Int64,
    Kind::UInt8,
    Kind::UInt16,
    Kind::UInt32,
    Kind::UInt64,
    Kind::Float32,
    Kind::Float64,
    Kind::String,
    Kind::Symbol,
    Kind::Bool,
];

/// The tuple type whose columns have the kinds of [`EVERY_KIND`], in order.
#[cfg(test)]
pub(crate) type EveryType = crate::row::Row13<
    i8,
    i16,
    i32,
    i64,
    u8,
    u16,
    u32,
    u64,
    OrderedFloat<f32>,
    OrderedFloat<f64>,
    String,
    Symbol,
    bool,
>;

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use std::hash::BuildHasher;
    use std::hash::RandomState;

    use rstest::rstest;

    use super::*;
    use crate::intern::intern;

    /// One value of every kind, so a kind packed at the wrong width shifts
    /// every value after it.
    #[must_use]
    fn every_kind() -> Vec<Value<'static>> {
        vec![
            Value::Int8(-8),
            Value::Int16(-16),
            Value::Int32(-32),
            Value::Int64(-64),
            Value::UInt8(8),
            Value::UInt16(16),
            Value::UInt32(32),
            Value::UInt64(64),
            Value::Float32(OrderedFloat(0.5)),
            Value::Float64(OrderedFloat(-0.25)),
            Value::String("text"),
            Value::Symbol(intern("dynamic::tests::text")),
            Value::Bool(true),
        ]
    }

    #[test]
    fn a_row_reads_back_the_values_it_packed() {
        let row: Row = every_kind().into_iter().collect();
        assert_eq!(row.values().collect::<Vec<_>>(), every_kind());
    }

    /// A string's length takes one byte up to 127 bytes of text and more
    /// past that, and an empty string is a value, not the end of the row.
    // Cases: text length in bytes.
    #[rstest]
    #[case::empty(0)]
    #[case::one_length_byte(127)]
    #[case::two_length_bytes(128)]
    #[case::three_length_bytes(16_384)]
    fn a_string_of_any_length_reads_back_with_the_value_after_it(#[case] length: usize) {
        let text = "a".repeat(length);
        let row: Row = [Value::String(&text), Value::Int8(1)].into_iter().collect();
        assert_eq!(
            row.values().collect::<Vec<_>>(),
            vec![Value::String(&text), Value::Int8(1)]
        );
    }

    // Cases: lesser, greater. Each pair orders the other way as bytes.
    #[rstest]
    #[case::integers_by_value(Value::Int32(1), Value::Int32(256))]
    #[case::negative_before_positive(Value::Int32(-1), Value::Int32(0))]
    #[case::floats_by_value(Value::Float64(OrderedFloat(-1.0)), Value::Float64(OrderedFloat(0.5)))]
    #[case::strings_by_text(Value::String("ab"), Value::String("b"))]
    fn rows_order_by_their_values_not_their_bytes(
        #[case] lesser: Value<'static>,
        #[case] greater: Value<'static>,
    ) {
        let lesser: Row = [lesser].into_iter().collect();
        let greater: Row = [greater].into_iter().collect();
        assert_eq!(lesser.cmp(&greater), Ordering::Less);
        assert_eq!(greater.cmp(&lesser), Ordering::Greater);
        assert_ne!(lesser, greater);
    }

    /// A tuple holds a float as an `OrderedFloat`, under which each pair
    /// here is one value; the rows must be one row to a join and a dedup,
    /// which also hash them.
    // Cases: one spelling, the other.
    #[rstest]
    #[case::signed_zeros(0.0, -0.0)]
    #[case::nans(f64::NAN, -f64::NAN)]
    fn rows_of_floats_a_tuple_counts_equal_are_equal_and_hash_alike(
        #[case] one: f64,
        #[case] other: f64,
    ) {
        let one: Row = [Value::Float64(OrderedFloat(one))].into_iter().collect();
        let other: Row = [Value::Float64(OrderedFloat(other))].into_iter().collect();
        let hasher = RandomState::new();
        assert_eq!(one, other);
        assert_eq!(one.cmp(&other), Ordering::Equal);
        assert_eq!(hasher.hash_one(&one), hasher.hash_one(&other));
    }

    /// Equal rows need not read back alike: output writes the zero a row
    /// was given.
    #[test]
    fn a_negative_zero_keeps_its_sign() {
        let row: Row = [Value::Float64(OrderedFloat(-0.0))].into_iter().collect();
        let Some(Value::Float64(OrderedFloat(zero))) = row.values().next() else {
            panic!("the row holds one float64, got {row:?}");
        };
        assert!(zero.is_sign_negative());
    }
}
