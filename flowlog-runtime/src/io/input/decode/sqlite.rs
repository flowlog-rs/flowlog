//! SQLite cell validation and direct conversion into dataflow rows: a tuple
//! by its columns' types, the row of a [`dynamic::Relation`] by the kinds
//! the relation holds.

use ordered_float::OrderedFloat;
use rusqlite::Row as SqlRow;
use rusqlite::types::ValueRef;

use crate::adt::Adt;
use crate::dynamic;
use crate::dynamic::Kind;
use crate::dynamic::Row;
use crate::dynamic::Value;
use crate::error::RuntimeError;
use crate::intern::Symbol;
use crate::intern::dictionary;
use crate::intern::intern;
use crate::io::SqliteLayout;
use crate::io::input::decode::Decode;
use crate::io::input::decode::Decoder;
use crate::row::for_each_row;
use crate::row::row_type;
use crate::row::row_value;

/// Reads validated dataflow values directly from SQLite columns.
/// NULL, BLOB, invalid UTF-8, non-finite floats, and numeric overflow
/// are rejected. Booleans accept only integer 0 or 1.
pub trait ReadSqlite: Sized {
    /// Converts the cells from `column` on, advancing it past them. Under
    /// the dictionary layout (`DICTIONARY`), a symbol column holds ids of
    /// the loaded symbol table instead of text.
    fn read<const DICTIONARY: bool>(
        row: &SqlRow<'_>,
        column: &mut usize,
    ) -> Result<Self, RuntimeError>;
}

/// Borrows the current SQLite result until it is converted into an owned
/// row.
#[derive(Debug)]
pub struct SqliteRow<'row, 'stmt> {
    pub(crate) cells: &'row SqlRow<'stmt>,
    /// The layout of the table the cells are read from.
    pub(crate) layout: SqliteLayout,
}

impl<T: ReadSqlite> Decode<SqliteRow<'_, '_>> for T {
    #[inline]
    fn decode(row: &SqliteRow<'_, '_>) -> Result<Self, RuntimeError> {
        match row.layout {
            SqliteLayout::Dictionary => Self::read::<true>(row.cells, &mut 0),
            SqliteLayout::Plain => Self::read::<false>(row.cells, &mut 0),
        }
    }
}

/// Borrows the next cell, advancing only after its index is known to exist.
#[inline]
fn cell<'a>(
    row: &'a SqlRow<'_>,
    column: &mut usize,
) -> Result<(usize, ValueRef<'a>), RuntimeError> {
    let index = *column;
    let value = row.get_ref(index)?;
    *column += 1;
    Ok((index, value))
}

fn refused(column: usize, value: ValueRef<'_>, expected: &'static str) -> RuntimeError {
    let value = match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(value) => value.to_string(),
        ValueRef::Real(value) => value.to_string(),
        ValueRef::Text(value) => String::from_utf8_lossy(value).into_owned(),
        ValueRef::Blob(value) => format!("BLOB ({} bytes)", value.len()),
    };
    RuntimeError::SqliteValue {
        column,
        value,
        expected,
    }
}

macro_rules! integers {
    ($($ty:ty),+ $(,)?) => {$(
        impl ReadSqlite for $ty {
            #[inline]
            fn read<const DICTIONARY: bool>(row: &SqlRow<'_>, column: &mut usize) -> Result<Self, RuntimeError> {
                let (index, value) = cell(row, column)?;
                if let ValueRef::Integer(value) = value {
                    return Self::try_from(value).map_err(|_| refused(index, ValueRef::Integer(value), stringify!($ty)));
                }
                Err(refused(index, value, stringify!($ty)))
            }
        }
    )+};
}
integers!(i8, i16, i32, i64, u8, u16, u32, u64);

impl ReadSqlite for bool {
    fn read<const DICTIONARY: bool>(
        row: &SqlRow<'_>,
        column: &mut usize,
    ) -> Result<Self, RuntimeError> {
        let (index, value) = cell(row, column)?;
        match value {
            ValueRef::Integer(0) => Ok(false),
            ValueRef::Integer(1) => Ok(true),
            value => Err(refused(index, value, "boolean integer 0 or 1")),
        }
    }
}

fn text<'a>(row: &'a SqlRow<'_>, column: &mut usize) -> Result<&'a str, RuntimeError> {
    let (index, value) = cell(row, column)?;
    if let ValueRef::Text(bytes) = value {
        return std::str::from_utf8(bytes).map_err(|_| refused(index, value, "UTF-8 text"));
    }
    Err(refused(index, value, "UTF-8 text"))
}

impl ReadSqlite for String {
    fn read<const DICTIONARY: bool>(
        row: &SqlRow<'_>,
        column: &mut usize,
    ) -> Result<Self, RuntimeError> {
        text(row, column).map(str::to_owned)
    }
}

impl ReadSqlite for Symbol {
    fn read<const DICTIONARY: bool>(
        row: &SqlRow<'_>,
        column: &mut usize,
    ) -> Result<Self, RuntimeError> {
        if !DICTIONARY {
            return text(row, column).map(intern);
        }
        let (index, value) = cell(row, column)?;
        let expected = "an id of the loaded symbol table";
        let ValueRef::Integer(id) = value else {
            return Err(refused(index, value, expected));
        };
        // A larger id may number a string interned since the table loaded,
        // which the table that stored this id cannot have meant.
        u32::try_from(id)
            .ok()
            .and_then(Symbol::from_ordinal)
            .filter(|symbol| dictionary::numbers_loaded(*symbol))
            .ok_or_else(|| refused(index, value, expected))
    }
}

/// A value of an algebraic data type is the text SQLite output stores
/// for it, `$` and its variant's name, under either layout.
impl<A: Adt> ReadSqlite for A {
    fn read<const DICTIONARY: bool>(
        row: &SqlRow<'_>,
        column: &mut usize,
    ) -> Result<Self, RuntimeError> {
        let (index, value) = cell(row, column)?;
        let read = match value {
            ValueRef::Text(bytes) => std::str::from_utf8(bytes)
                .ok()
                .and_then(|text| A::from_variant(text.strip_prefix('$')?)),
            ValueRef::Null | ValueRef::Integer(_) | ValueRef::Real(_) | ValueRef::Blob(_) => None,
        };
        read.ok_or_else(|| refused(index, value, A::NAME))
    }
}

macro_rules! floats {
    ($($ty:ty),+ $(,)?) => {$(
        impl ReadSqlite for OrderedFloat<$ty> {
            #[inline]
            fn read<const DICTIONARY: bool>(row: &SqlRow<'_>, column: &mut usize) -> Result<Self, RuntimeError> {
                let (index, value) = cell(row, column)?;
                let number = match value {
                    ValueRef::Real(number) => number as $ty,
                    ValueRef::Integer(number) => number as $ty,
                    ValueRef::Null | ValueRef::Text(_) | ValueRef::Blob(_) => {
                        return Err(refused(index, value, "a finite float"));
                    }
                };
                if !number.is_finite() { return Err(refused(index, value, "a finite float")); }
                Ok(OrderedFloat(number))
            }
        }
    )+};
}
floats!(f32, f64);

impl ReadSqlite for () {
    fn read<const DICTIONARY: bool>(
        _row: &SqlRow<'_>,
        _column: &mut usize,
    ) -> Result<Self, RuntimeError> {
        Ok(())
    }
}

macro_rules! tuples {
    ($([$($row:ident)?] ($($field:ident $source:ident $index:tt),+))+) => {$(
        impl<$($field: ReadSqlite,)+> ReadSqlite for row_type!([$($row)?] $($field),+) {
            #[inline]
            fn read<const DICTIONARY: bool>(row: &SqlRow<'_>, column: &mut usize) -> Result<Self, RuntimeError> {
                Ok(row_value!([$($row)?] $($field::read::<DICTIONARY>(row, column)?),+))
            }
        }
    )+};
}
for_each_row!(tuples);

/// A row reads one cell per kind the relation holds, in order.
impl Decoder<SqliteRow<'_, '_>> for dynamic::Relation {
    fn decode(&self, row: &SqliteRow<'_, '_>) -> Result<Row, RuntimeError> {
        match row.layout {
            SqliteLayout::Dictionary => read_kinds::<true>(row.cells, self.kinds()),
            SqliteLayout::Plain => read_kinds::<false>(row.cells, self.kinds()),
        }
    }
}

/// Reads the cells of `row` as one value per kind of `kinds`, each as a
/// tuple's column of that kind is read.
fn read_kinds<const DICTIONARY: bool>(
    row: &SqlRow<'_>,
    kinds: &[Kind],
) -> Result<Row, RuntimeError> {
    let mut values = Row::default();
    let mut column = 0;
    for kind in kinds {
        values.push(match kind {
            Kind::Int8 => Value::Int8(i8::read::<DICTIONARY>(row, &mut column)?),
            Kind::Int16 => Value::Int16(i16::read::<DICTIONARY>(row, &mut column)?),
            Kind::Int32 => Value::Int32(i32::read::<DICTIONARY>(row, &mut column)?),
            Kind::Int64 => Value::Int64(i64::read::<DICTIONARY>(row, &mut column)?),
            Kind::UInt8 => Value::UInt8(u8::read::<DICTIONARY>(row, &mut column)?),
            Kind::UInt16 => Value::UInt16(u16::read::<DICTIONARY>(row, &mut column)?),
            Kind::UInt32 => Value::UInt32(u32::read::<DICTIONARY>(row, &mut column)?),
            Kind::UInt64 => Value::UInt64(u64::read::<DICTIONARY>(row, &mut column)?),
            Kind::Float32 => {
                Value::Float32(OrderedFloat::<f32>::read::<DICTIONARY>(row, &mut column)?)
            }
            Kind::Float64 => {
                Value::Float64(OrderedFloat::<f64>::read::<DICTIONARY>(row, &mut column)?)
            }
            // Not `String::read`: the cell is already the text, which the
            // row copies once.
            Kind::String => Value::String(text(row, &mut column)?),
            Kind::Symbol => Value::Symbol(Symbol::read::<DICTIONARY>(row, &mut column)?),
            Kind::Bool => Value::Bool(bool::read::<DICTIONARY>(row, &mut column)?),
        });
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use rusqlite::Connection;
    use rusqlite::types::Value;

    use super::*;
    use crate::adt::Sign;
    use crate::dynamic::EVERY_KIND;
    use crate::dynamic::EveryType;
    use crate::error::RuntimeError as Error;
    use crate::intern::resolve;
    use crate::row::Row13;

    /// A row of a table in the plain layout.
    #[must_use]
    fn plain<'row, 'stmt>(cells: &'row SqlRow<'stmt>) -> SqliteRow<'row, 'stmt> {
        SqliteRow {
            cells,
            layout: SqliteLayout::Plain,
        }
    }

    #[test]
    fn a_row_past_twelve_columns_reads_its_columns_in_order() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection
            .prepare("SELECT 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12")
            .unwrap();
        let mut rows = statement.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();

        /// A 13-column row of `i32`, one past the widest tuple.
        type Wide = Row13<i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32>;

        let mut column = 0;
        let read: Wide = ReadSqlite::read::<false>(row, &mut column).unwrap();

        assert_eq!(read, Row13(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12));
        assert_eq!(column, 13);
    }

    /// Owned decoding hides the source pointer, so this tests text validation.
    #[test]
    fn text_validation_borrows_sqlite_storage() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT 'owned', 'interned'").unwrap();
        let mut rows = statement.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();

        let mut column = 0;
        let fields = (
            text(row, &mut column).unwrap(),
            text(row, &mut column).unwrap(),
        );

        assert_eq!(fields, ("owned", "interned"));
        assert_eq!(
            fields.0.as_ptr(),
            row.get_ref(0).unwrap().as_str().unwrap().as_ptr()
        );
        assert_eq!(
            fields.1.as_ptr(),
            row.get_ref(1).unwrap().as_str().unwrap().as_ptr()
        );
    }

    #[test]
    fn decoded_strings_survive_advancing_and_closing_the_query() {
        let decoded = {
            let connection = Connection::open_in_memory().unwrap();
            let mut statement = connection
                .prepare("SELECT 'first', 'interned' UNION ALL SELECT 'next', 'other'")
                .unwrap();
            let mut rows = statement.query([]).unwrap();
            let row = rows.next().unwrap().unwrap();
            let decoded = <(String, Symbol)>::decode(&plain(row)).unwrap();
            assert!(rows.next().unwrap().is_some());
            decoded
        };

        assert_eq!(decoded.0, "first");
        assert_eq!(resolve(decoded.1), "interned");
    }
    #[rstest]
    #[case(Value::Null, "NULL")]
    #[case(Value::Blob(vec![0]), "BLOB (1 bytes)")]
    #[case(Value::Integer(128), "128")]
    #[case(Value::Text("7".to_owned()), "7")]
    #[case(Value::Real(1.5), "1.5")]
    fn invalid_integer_cells_are_rejected(#[case] value: Value, #[case] expected: &str) {
        let connection = Connection::open_in_memory().unwrap();
        let mut query = connection.prepare("SELECT ?").unwrap();
        let mut rows = query.query([value]).unwrap();
        let error = <(i8,)>::decode(&plain(rows.next().unwrap().unwrap())).unwrap_err();
        assert!(
            matches!(error, Error::SqliteValue { column: 0, value, expected: "i8" } if value == expected)
        );
    }

    #[test]
    fn a_variant_cell_is_read_from_the_text_output_stores() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT 7, '$Neg'").unwrap();
        let mut rows = statement.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();

        let mut column = 0;
        let read: (i32, Sign) = ReadSqlite::read::<true>(row, &mut column).unwrap();

        assert_eq!(read, (7, Sign::Neg));
        assert_eq!(column, 2);
    }

    // Cases: stored value, value the error names.
    #[rstest]
    #[case(Value::Text("$Nope".to_owned()), "$Nope")]
    #[case(Value::Text("Pos".to_owned()), "Pos")]
    #[case(Value::Text(" $Pos".to_owned()), " $Pos")]
    #[case(Value::Integer(2), "2")]
    #[case(Value::Null, "NULL")]
    fn a_cell_that_is_no_variant_is_rejected(#[case] value: Value, #[case] expected: &str) {
        let connection = Connection::open_in_memory().unwrap();
        let mut query = connection.prepare("SELECT ?").unwrap();
        let mut rows = query.query([value]).unwrap();
        let error = <(Sign,)>::decode(&plain(rows.next().unwrap().unwrap())).unwrap_err();
        assert!(
            matches!(error, Error::SqliteValue { column: 0, value, expected: "Sign" } if value == expected)
        );
    }

    #[rstest]
    #[case("SELECT 2", "boolean integer 0 or 1")]
    #[case("SELECT NULL", "boolean integer 0 or 1")]
    fn boolean_input_requires_zero_or_one(#[case] sql: &str, #[case] message: &str) {
        let connection = Connection::open_in_memory().unwrap();
        let mut query = connection.prepare(sql).unwrap();
        let mut rows = query.query([]).unwrap();
        let error = <(bool,)>::decode(&plain(rows.next().unwrap().unwrap())).unwrap_err();
        assert!(
            matches!(error, Error::SqliteValue { column: 0, expected, .. } if expected == message)
        );
    }

    #[rstest]
    #[case(1)]
    #[case(usize::MAX)]
    fn invalid_column_cursors_return_errors_without_advancing(#[case] index: usize) {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT 7").unwrap();
        let mut rows = statement.query([]).unwrap();
        let row = rows.next().unwrap().unwrap();
        let mut column = index;

        let error = i64::read::<false>(row, &mut column).unwrap_err();

        assert!(
            matches!(error, RuntimeError::Sqlite(rusqlite::Error::InvalidColumnIndex(actual)) if actual == index)
        );
        assert_eq!(column, index);
    }

    #[test]
    fn invalid_utf8_text_is_rejected_before_interning() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT CAST(X'80' AS TEXT)").unwrap();
        let mut rows = statement.query([]).unwrap();

        let error = <(Symbol,)>::decode(&plain(rows.next().unwrap().unwrap())).unwrap_err();

        assert!(matches!(error, RuntimeError::SqliteValue {
            column: 0, value, expected: "UTF-8 text"
        } if value == "\u{fffd}"));
    }

    #[rstest]
    #[case("SELECT 1e100")]
    #[case("SELECT 1e999")]
    fn float_input_rejects_nonfinite_results_after_narrowing(#[case] sql: &str) {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare(sql).unwrap();
        let mut rows = statement.query([]).unwrap();

        let error =
            <(OrderedFloat<f32>,)>::decode(&plain(rows.next().unwrap().unwrap())).unwrap_err();

        assert!(matches!(
            error,
            RuntimeError::SqliteValue {
                column: 0,
                expected: "a finite float",
                ..
            }
        ));
    }

    // --- Dynamic relations ---

    /// One row of cells read both ways: the relation's kinds pick the widths
    /// the tuple's types do, and a string is kept whole in each.
    #[test]
    fn a_dynamic_row_holds_what_the_tuple_of_its_kinds_holds() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection
            .prepare("SELECT -8, -16, -32, -64, 8, 16, 32, 64, 0.5, -0.25, ' text ', 'symbol', 1")
            .unwrap();
        let mut rows = statement.query([]).unwrap();
        let cells = rows.next().unwrap().unwrap();

        let tuple = EveryType::decode(&plain(cells)).unwrap();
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
        let row = relation.decode(&plain(cells)).unwrap();
        assert_eq!(
            row.values().collect::<Vec<_>>(),
            vec![
                dynamic::Value::Int8(-8),
                dynamic::Value::Int16(-16),
                dynamic::Value::Int32(-32),
                dynamic::Value::Int64(-64),
                dynamic::Value::UInt8(8),
                dynamic::Value::UInt16(16),
                dynamic::Value::UInt32(32),
                dynamic::Value::UInt64(64),
                dynamic::Value::Float32(OrderedFloat(0.5)),
                dynamic::Value::Float64(OrderedFloat(-0.25)),
                dynamic::Value::String(" text "),
                dynamic::Value::Symbol(intern("symbol")),
                dynamic::Value::Bool(true),
            ]
        );
    }

    /// A dynamic row's symbol is read as its table's layout stores it, so
    /// each layout refuses the cell the other holds.
    // Cases: layout, stored value, what the layout reads a symbol from.
    #[rstest]
    #[case(SqliteLayout::Plain, Value::Integer(1), "UTF-8 text")]
    #[case(
        SqliteLayout::Dictionary,
        Value::Text("one".to_owned()),
        "an id of the loaded symbol table"
    )]
    fn a_dynamic_symbol_cell_of_the_other_layout_is_refused(
        #[case] layout: SqliteLayout,
        #[case] value: Value,
        #[case] message: &str,
    ) {
        let connection = Connection::open_in_memory().unwrap();
        let mut query = connection.prepare("SELECT ?").unwrap();
        let mut rows = query.query([value]).unwrap();
        let relation = dynamic::Relation::new("Dynamic".to_owned(), vec![Kind::Symbol]);
        let error = relation
            .decode(&SqliteRow {
                cells: rows.next().unwrap().unwrap(),
                layout,
            })
            .unwrap_err();
        assert!(
            matches!(error, Error::SqliteValue { column: 0, expected, .. } if expected == message)
        );
    }
}
