//! Parsing text rows into tuples and standalone booleans.
//!
//! [`TextRow`] carries input text. [`DecodeCell`] parses individual cells;
//! the [`Decode`] implementations handle complete rows. A
//! [`dynamic::Relation`] decodes its rows itself, by the kinds it holds.

use std::fmt;

use ordered_float::FloatCore;
use ordered_float::OrderedFloat;

use crate::adt::Adt;
use crate::dynamic;
use crate::dynamic::Kind;
use crate::dynamic::Row;
use crate::dynamic::Value;
use crate::error::Position;
use crate::error::RuntimeError;
use crate::intern::Symbol;
use crate::intern::intern;
use crate::io::input::decode::Decode;
use crate::io::input::decode::Decoder;
use crate::row::for_each_row;
use crate::row::row_type;
use crate::row::row_value;

// =============================================================================
// TextRow
// =============================================================================

/// One row of delimited text, with its terminator stripped and its bytes
/// already validated as UTF-8.
#[derive(Clone, Copy)]
pub struct TextRow<'a> {
    pub(crate) text: &'a str,
    pub(crate) delim: u8,
    /// Where the row is, asked only for an error about it, so a reader may
    /// find the answer (a line's number in a file read in parallel) at
    /// that cost alone. A failure to find it stands in for the row's
    /// error.
    pub(crate) locate: &'a dyn Fn() -> Result<Position, RuntimeError>,
}

impl fmt::Debug for TextRow<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TextRow")
            .field("text", &self.text)
            .field("delim", &self.delim)
            .finish_non_exhaustive()
    }
}

impl<'a> TextRow<'a> {
    /// Where this row is, for an error about it.
    pub(crate) fn position(&self) -> Result<Position, RuntimeError> {
        (self.locate)()
    }

    /// Takes the next cell out of `rest` verbatim, or refuses a row that ran
    /// out before `column`.
    ///
    /// `rest` is the unconsumed remainder, and `None` once the last cell
    /// has been taken, which an empty `&str` cannot mean: a trailing empty
    /// cell is a value.
    ///
    /// Requires an ASCII delimiter so cell boundaries cannot split a UTF-8
    /// character.
    // A hand scan rather than `str::split`, always inlined: one call per
    // column makes this the hottest path here, and the `char` pattern
    // costs enough per cell to lose to a plain byte loop.
    #[inline(always)]
    fn take(&self, rest: &mut Option<&'a str>, column: usize) -> Result<&'a str, RuntimeError> {
        let Some(cell) = *rest else {
            return Err(RuntimeError::MissingColumn {
                at: self.position()?,
                column,
            });
        };
        match cell.as_bytes().iter().position(|&b| b == self.delim) {
            Some(i) => {
                *rest = Some(&cell[i + 1..]);
                Ok(&cell[..i])
            }
            None => {
                *rest = None;
                Ok(cell)
            }
        }
    }
}

// =============================================================================
// DecodeCell
// =============================================================================

/// One text cell as one slot value.
pub trait DecodeCell: Sized {
    /// Parses an untrimmed `cell` according to this type's whitespace rules,
    /// or reports why it is not this type, at `row` and `column`.
    fn decode_cell(cell: &str, row: &TextRow<'_>, column: usize) -> Result<Self, RuntimeError>;
}

/// Numeric and boolean cells ignore surrounding whitespace and parse through
/// `FromStr`, which also range-checks an integer against its width.
macro_rules! decode_cell {
    ($($ty:ty),+ $(,)?) => {$(
        impl DecodeCell for $ty {
            #[inline]
            fn decode_cell(cell: &str, row: &TextRow<'_>, column: usize) -> Result<Self, RuntimeError> {
                let cell = cell.trim();
                match cell.parse::<$ty>() {
                    Ok(value) => Ok(value),
                    Err(_) => Err(RuntimeError::Malformed {
                        at: row.position()?,
                        column,
                        value: cell.to_owned(),
                        expected: stringify!($ty),
                    }),
                }
            }
        }
    )+};
}

decode_cell!(i8, i16, i32, i64, u8, u16, u32, u64, bool, f32, f64);

/// A string column with interning off: the cell is already the slot value,
/// so only the owned copy the session needs is left to make.
impl DecodeCell for String {
    #[inline]
    fn decode_cell(cell: &str, _row: &TextRow<'_>, _column: usize) -> Result<Self, RuntimeError> {
        Ok(cell.to_owned())
    }
}

/// A string column with interning on: the cell becomes the same [`Symbol`]
/// an equal string computed during the run would get, which is what lets a
/// loaded fact join against derived ones.
impl DecodeCell for Symbol {
    #[inline]
    fn decode_cell(cell: &str, _row: &TextRow<'_>, _column: usize) -> Result<Self, RuntimeError> {
        Ok(intern(cell))
    }
}

/// A column of an algebraic data type: the cell is what output writes for
/// a value, `$` and its variant's name, with surrounding whitespace
/// ignored.
impl<A: Adt> DecodeCell for A {
    #[inline]
    fn decode_cell(cell: &str, row: &TextRow<'_>, column: usize) -> Result<Self, RuntimeError> {
        let cell = cell.trim();
        match cell.strip_prefix('$').and_then(A::from_variant) {
            Some(value) => Ok(value),
            None => Err(RuntimeError::Malformed {
                at: row.position()?,
                column,
                value: cell.to_owned(),
                expected: A::NAME,
            }),
        }
    }
}

/// A float column: the slot wraps, because a differential tuple must be
/// `Ord` and a bare float is not (`NaN`).
impl<F: FloatCore + DecodeCell> DecodeCell for OrderedFloat<F> {
    #[inline]
    fn decode_cell(cell: &str, row: &TextRow<'_>, column: usize) -> Result<Self, RuntimeError> {
        F::decode_cell(cell, row, column).map(OrderedFloat)
    }
}

// =============================================================================
// Decode<TextRow>
// =============================================================================

/// A standalone boolean accepts `True` or `False` in any ASCII case,
/// with surrounding whitespace ignored. The whole row must match.
impl Decode<TextRow<'_>> for bool {
    fn decode(row: &TextRow<'_>) -> Result<Self, RuntimeError> {
        let text = row.text.trim();
        if text.eq_ignore_ascii_case("true") {
            return Ok(true);
        }
        if text.eq_ignore_ascii_case("false") {
            return Ok(false);
        }
        Err(RuntimeError::Malformed {
            at: row.position()?,
            column: 0,
            value: text.to_owned(),
            expected: "`True` or `False`",
        })
    }
}

/// A nullary tuple asks for no cells, so any row decodes as it: a file
/// row counts as one assertion whatever its bytes, and a `put` of empty
/// text is the fact itself.
impl Decode<TextRow<'_>> for () {
    #[inline]
    fn decode(_row: &TextRow<'_>) -> Result<Self, RuntimeError> {
        Ok(())
    }
}

/// One [`Decode`] impl per arity, each taking one cell per column in order.
///
/// A row must hold exactly the tuple's arity in cells: one holding fewer is
/// refused at the column it ran out at, and one holding more at its arity.
/// Souffle reads a wider row down to the arity; FlowLog refuses it, since a
/// file wider than its `.decl` is a file for another declaration.
macro_rules! decode_tuple {
    ($([$($row:ident)?] ($($field:ident $source:ident $index:tt),+))+) => {$(
        impl<$($field: DecodeCell,)+> Decode<TextRow<'_>> for row_type!([$($row)?] $($field),+) {
            #[inline]
            fn decode(row: &TextRow<'_>) -> Result<Self, RuntimeError> {
                let mut rest = Some(row.text);
                let tuple = row_value!([$($row)?] $(
                    $field::decode_cell(row.take(&mut rest, $index)?, row, $index)?
                ),+);
                if rest.is_some() {
                    return Err(RuntimeError::ExtraColumns {
                        at: row.position()?,
                        expected: [$($index),+].len(),
                    });
                }
                Ok(tuple)
            }
        }
    )+};
}

for_each_row!(decode_tuple);

// =============================================================================
// Decoder<TextRow>
// =============================================================================

/// A row takes one cell per kind the relation holds, in order, and is
/// refused as a tuple of that many columns is. The row of a relation
/// without columns is empty and decodes from any text, as a nullary tuple
/// does.
impl Decoder<TextRow<'_>> for dynamic::Relation {
    fn decode(&self, row: &TextRow<'_>) -> Result<Row, RuntimeError> {
        let kinds = self.kinds();
        let mut values = Row::default();
        if kinds.is_empty() {
            return Ok(values);
        }
        let mut rest = Some(row.text);
        for (column, kind) in kinds.iter().enumerate() {
            let cell = row.take(&mut rest, column)?;
            values.push(decode_value(*kind, cell, row, column)?);
        }
        if rest.is_some() {
            return Err(RuntimeError::ExtraColumns {
                at: row.position()?,
                expected: kinds.len(),
            });
        }
        Ok(values)
    }
}

/// Parses `cell` as a value of `kind`, as a tuple's column of that kind is
/// parsed. A string borrows `cell`, which is already its text.
fn decode_value<'text>(
    kind: Kind,
    cell: &'text str,
    row: &TextRow<'_>,
    column: usize,
) -> Result<Value<'text>, RuntimeError> {
    Ok(match kind {
        Kind::Int8 => Value::Int8(i8::decode_cell(cell, row, column)?),
        Kind::Int16 => Value::Int16(i16::decode_cell(cell, row, column)?),
        Kind::Int32 => Value::Int32(i32::decode_cell(cell, row, column)?),
        Kind::Int64 => Value::Int64(i64::decode_cell(cell, row, column)?),
        Kind::UInt8 => Value::UInt8(u8::decode_cell(cell, row, column)?),
        Kind::UInt16 => Value::UInt16(u16::decode_cell(cell, row, column)?),
        Kind::UInt32 => Value::UInt32(u32::decode_cell(cell, row, column)?),
        Kind::UInt64 => Value::UInt64(u64::decode_cell(cell, row, column)?),
        Kind::Float32 => Value::Float32(OrderedFloat::<f32>::decode_cell(cell, row, column)?),
        Kind::Float64 => Value::Float64(OrderedFloat::<f64>::decode_cell(cell, row, column)?),
        Kind::String => Value::String(cell),
        Kind::Symbol => Value::Symbol(Symbol::decode_cell(cell, row, column)?),
        Kind::Bool => Value::Bool(bool::decode_cell(cell, row, column)?),
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::adt::Sign;
    use crate::dynamic::EVERY_KIND;
    use crate::dynamic::EveryType;
    use crate::row::Row13;

    /// A comma-delimited row, read as line 7 of its file.
    fn row(text: &str) -> TextRow<'_> {
        TextRow {
            text,
            delim: b',',
            locate: &|| Ok(Position::Line(7)),
        }
    }

    /// A 13-column row of `i32`, one past the widest tuple.
    type Wide = Row13<i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32>;

    #[test]
    fn a_row_decodes_as_the_declared_tuple() {
        let t: (i32, String, bool) = Decode::decode(&row("42, hello ,true")).expect("row");
        assert_eq!(t, (42, " hello ".to_string(), true));
    }

    #[rstest]
    #[case::trailing_nel("value\u{85}")]
    #[case::leading_nel("\u{85}value")]
    #[case::interior_nel("left\u{85}right")]
    #[case::only_nel("\u{85}")]
    #[case::ascii_padding(" \tvalue\u{85}\t ")]
    #[case::no_break_space("\u{a0}value\u{a0}")]
    #[case::em_space("\u{2003}value\u{2003}")]
    #[case::line_separator("\u{2028}value\u{2028}")]
    #[case::paragraph_separator("\u{2029}value\u{2029}")]
    #[case::ideographic_space("\u{3000}value\u{3000}")]
    #[case::leading_space(" value")]
    #[case::trailing_space("value ")]
    #[case::tabs("\tvalue\t")]
    #[case::vertical_tabs("\u{b}value\u{b}")]
    #[case::form_feeds("\u{c}value\u{c}")]
    #[case::only_spaces("   ")]
    #[case::only_vertical_tab("\u{b}")]
    #[case::only_form_feed("\u{c}")]
    #[case::empty("")]
    fn string_cells_preserve_whitespace(#[case] cell: &str) {
        let text = format!("{cell},{cell}");
        let row = row(&text);
        let owned: (String, String) = Decode::decode(&row).expect("owned strings");
        assert_eq!(owned, (cell.to_owned(), cell.to_owned()));
        let interned: (Symbol, Symbol) = Decode::decode(&row).expect("interned strings");
        assert_eq!(interned, (intern(cell), intern(cell)));
    }

    #[rstest]
    #[case::space(" ")]
    #[case::tab("\t")]
    #[case::line_feed("\n")]
    #[case::carriage_return("\r")]
    #[case::vertical_tab("\u{b}")]
    #[case::form_feed("\u{c}")]
    #[case::nel("\u{85}")]
    #[case::ideographic_space("\u{3000}")]
    fn numeric_and_boolean_cells_ignore_surrounding_whitespace(#[case] padding: &str) {
        let text = format!("{padding}42{padding},{padding}true{padding},{padding}0.5{padding}");
        let tuple: (i32, bool, OrderedFloat<f64>) =
            Decode::decode(&row(&text)).expect("padded cells");
        assert_eq!(tuple, (42, true, OrderedFloat(0.5)));
    }

    /// An interned column yields the key an equal string computed during
    /// the run would get, which is what makes the two join.
    #[test]
    fn an_interned_cell_matches_a_computed_string() {
        let t: (Symbol, i32) = Decode::decode(&row("alpha,1")).expect("row");
        assert_eq!(t, (intern("alpha"), 1));
    }

    /// A float column decodes into the wrapper a differential tuple needs.
    #[test]
    fn a_float_cell_decodes_wrapped() {
        let t: (OrderedFloat<f32>, OrderedFloat<f64>) =
            Decode::decode(&row("0.5,2.25")).expect("row");
        assert_eq!(t, (OrderedFloat(0.5), OrderedFloat(2.25)));
    }

    #[test]
    fn a_variant_cell_is_read_with_its_surrounding_whitespace_ignored() {
        let t: (i32, Sign, Sign) = Decode::decode(&row("1,$Pos, $Neg\t")).expect("row");
        assert_eq!(t, (1, Sign::Pos, Sign::Neg));
    }

    /// A cell that is no value of its type names the type, as a number's
    /// does. The source spelling, `$Pos()`, is not what output writes.
    // Cases: cell.
    #[rstest]
    #[case::no_dollar("Pos")]
    #[case::other_case("$pos")]
    #[case::parentheses("$Pos()")]
    #[case::unknown("$Nope")]
    #[case::dollar_alone("$")]
    #[case::empty("")]
    fn a_cell_that_is_no_variant_is_refused_with_its_coordinates(#[case] cell: &str) {
        let text = format!("1,{cell}");
        let err = <(i32, Sign)>::decode(&row(&text)).expect_err("no such variant");
        assert!(
            matches!(
                &err,
                RuntimeError::Malformed { at: Position::Line(7), column: 1, value, expected: "Sign" }
                    if value == cell
            ),
            "got: {err}"
        );
    }

    /// A cell that does not parse names the row, column, and value.
    #[test]
    fn a_bad_cell_is_refused_with_its_coordinates() {
        let err = <(i32, i32)>::decode(&row("1,x")).expect_err("x is not i32");
        assert!(
            matches!(
                &err,
                RuntimeError::Malformed { at: Position::Line(7), column: 1, value, expected: "i32" }
                    if value == "x"
            ),
            "got: {err}"
        );
    }

    /// A number too wide for its column is refused like any other cell
    /// that is not what the column declares.
    #[test]
    fn a_number_past_its_width_is_refused() {
        let err = <(i8,)>::decode(&row("300")).expect_err("300 does not fit i8");
        assert!(
            matches!(
                &err,
                RuntimeError::Malformed {
                    column: 0,
                    expected: "i8",
                    ..
                }
            ),
            "got: {err}"
        );
    }

    /// A float column reports the float it failed to be, not the wrapper.
    #[test]
    fn a_bad_float_cell_names_the_float_type() {
        let err = <(OrderedFloat<f64>,)>::decode(&row("x")).expect_err("x is not f64");
        assert!(
            matches!(
                &err,
                RuntimeError::Malformed {
                    expected: "f64",
                    ..
                }
            ),
            "got: {err}"
        );
    }

    /// A row with fewer cells than columns is refused at the column it ran
    /// out at.
    #[test]
    fn a_short_row_is_refused_where_it_ran_out() {
        let err = <(i32, i32, i32)>::decode(&row("1,2")).expect_err("two cells");
        assert!(
            matches!(
                err,
                RuntimeError::MissingColumn {
                    at: Position::Line(7),
                    column: 2,
                }
            ),
            "got: {err}"
        );
    }

    /// Cells past the declared arity refuse the row, a trailing delimiter's
    /// empty cell included; the row is named with the arity it exceeded.
    // Cases: row text.
    #[rstest]
    #[case("1,junk,junk")]
    #[case("1,")]
    fn extra_cells_are_refused(#[case] text: &str) {
        let error = <(i32,) as Decode<TextRow<'_>>>::decode(&row(text)).expect_err("too wide");
        assert!(matches!(
            error,
            RuntimeError::ExtraColumns {
                at: Position::Line(7),
                expected: 1,
            }
        ));
    }

    #[test]
    fn a_row_past_twelve_columns_decodes_its_cells_in_order() {
        let decoded: Wide = Decode::decode(&row("0,1,2,3,4,5,6,7,8,9,10,11,12")).expect("row");
        assert_eq!(decoded, Row13(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12));
    }

    #[test]
    fn a_row_past_twelve_columns_refuses_an_extra_cell() {
        let error = <Wide as Decode<TextRow<'_>>>::decode(&row("0,1,2,3,4,5,6,7,8,9,10,11,12,13"))
            .expect_err("too wide");
        assert!(matches!(
            error,
            RuntimeError::ExtraColumns {
                at: Position::Line(7),
                expected: 13,
            }
        ));
    }

    /// An empty trailing cell is a value, not a missing column: it is the
    /// case an empty remainder could not tell apart on its own.
    #[test]
    fn empty_trailing_cell_is_kept() {
        let t: (i32, String) = Decode::decode(&row("1,")).expect("row");
        assert_eq!(t, (1, String::new()));
    }

    /// A nullary tuple decodes from any row, bytes included, because the
    /// row's meaning is a weight the decoder has no channel for.
    #[test]
    fn a_nullary_tuple_decodes_from_any_row() {
        <()>::decode(&row("")).expect("empty row");
        <()>::decode(&row("anything at all")).expect("non-empty row");
    }

    /// A row's place is found only for an error, since finding it may cost
    /// a pass over the file.
    #[test]
    fn a_row_that_decodes_is_never_located() {
        let row = TextRow {
            text: "1,2",
            delim: b',',
            locate: &|| panic!("located a row that decoded"),
        };
        let t: (i32, i32) = Decode::decode(&row).expect("row");
        assert_eq!(t, (1, 2));
    }

    #[rstest]
    #[case("True", true)]
    #[case("FALSE", false)]
    #[case(" tRuE ", true)]
    #[case(" false ", false)]
    fn standalone_booleans_accept_case_and_whitespace(#[case] text: &str, #[case] expected: bool) {
        assert_eq!(bool::decode(&row(text)).expect("boolean"), expected);
    }

    #[rstest]
    #[case("")]
    #[case("maybe")]
    #[case("1")]
    #[case("True,junk")]
    #[case("False,")]
    fn standalone_booleans_reject_anything_other_than_a_complete_value(#[case] text: &str) {
        let err = bool::decode(&row(text)).expect_err("not a boolean");
        assert!(matches!(
            err,
            RuntimeError::Malformed {
                at: Position::Line(7),
                column: 0,
                value,
                expected: "`True` or `False`",
            } if value == text
        ));
    }

    #[rstest]
    #[case("True")]
    #[case("FALSE")]
    fn boolean_columns_still_reject_non_lowercase_spellings(#[case] text: &str) {
        let err = <(bool,)>::decode(&row(text)).expect_err("not a lowercase boolean");
        assert!(matches!(
            err,
            RuntimeError::Malformed {
                at: Position::Line(7),
                column: 0,
                value,
                expected: "bool",
            } if value == text
        ));
    }

    // --- Dynamic relations ---

    /// One line decoded both ways: a number is trimmed and a string kept
    /// whole in each, and the relation's kinds pick the widths the tuple's
    /// types do.
    #[test]
    fn a_dynamic_row_holds_what_the_tuple_of_its_kinds_holds() {
        let text = " -8 ,-16,-32,-64,8,16,32,64,0.5,-0.25, text ,symbol,true";
        let tuple: EveryType = Decode::decode(&row(text)).expect("tuple");
        assert_eq!(
            tuple,
            Row13(
                -8,
                -16,
                -32,
                -64,
                8,
                16,
                32,
                64,
                OrderedFloat(0.5),
                OrderedFloat(-0.25),
                " text ".to_owned(),
                intern("symbol"),
                true,
            )
        );
        let relation = dynamic::Relation::new("Dynamic".to_owned(), EVERY_KIND.to_vec());
        let decoded = relation.decode(&row(text)).expect("dynamic row");
        assert_eq!(
            decoded.values().collect::<Vec<_>>(),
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
                Value::String(" text "),
                Value::Symbol(intern("symbol")),
                Value::Bool(true),
            ]
        );
    }

    #[test]
    fn a_dynamic_row_with_a_cell_that_is_not_its_kind_is_refused_at_that_cell() {
        let err = dynamic::Relation::new("Dynamic".to_owned(), vec![Kind::Int32, Kind::Int32])
            .decode(&row("1,x"))
            .expect_err("x is not int32");
        assert!(
            matches!(
                &err,
                RuntimeError::Malformed {
                    at: Position::Line(7),
                    column: 1,
                    value,
                    expected: "i32",
                } if value == "x"
            ),
            "got: {err}"
        );
    }

    #[test]
    fn a_dynamic_row_with_fewer_cells_than_kinds_is_refused_where_it_ran_out() {
        let err = dynamic::Relation::new("Dynamic".to_owned(), vec![Kind::Int32; 3])
            .decode(&row("1,2"))
            .expect_err("two cells");
        assert!(
            matches!(
                err,
                RuntimeError::MissingColumn {
                    at: Position::Line(7),
                    column: 2,
                }
            ),
            "got: {err}"
        );
    }

    #[test]
    fn a_dynamic_row_with_more_cells_than_kinds_is_refused() {
        let err = dynamic::Relation::new("Dynamic".to_owned(), vec![Kind::Int32, Kind::Int32])
            .decode(&row("1,2,3"))
            .expect_err("three cells");
        assert!(
            matches!(
                err,
                RuntimeError::ExtraColumns {
                    at: Position::Line(7),
                    expected: 2,
                }
            ),
            "got: {err}"
        );
    }

    /// The row of a relation without columns is a nullary tuple's: a file
    /// row is one assertion whatever its bytes.
    // Cases: row text.
    #[rstest]
    #[case("")]
    #[case("anything, at all")]
    fn a_dynamic_row_of_a_relation_without_columns_decodes_from_any_text(#[case] text: &str) {
        let nullary = dynamic::Relation::new("Dynamic".to_owned(), vec![])
            .decode(&row(text))
            .expect("nullary row");
        assert_eq!(nullary.values().next(), None);
    }
}
