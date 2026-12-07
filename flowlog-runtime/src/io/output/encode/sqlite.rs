//! SQLite column layouts and parameter binding from borrowed dataflow values.

use ordered_float::OrderedFloat;
use rusqlite::Statement;
use rusqlite::ToSql;

use crate::adt::Adt;
use crate::dynamic;
use crate::dynamic::Kind;
use crate::dynamic::Row;
use crate::dynamic::Value;
use crate::error::RuntimeError;
use crate::intern::Symbol;
use crate::io::Relation;
use crate::row::for_each_row;
use crate::row::row_type;

/// Binds fields in declaration order. Text is borrowed until SQLite copies it
/// into statement storage; no owned text is created for a cell.
#[derive(Debug)]
pub struct SqliteEncoder<'borrow, 'stmt> {
    statement: &'borrow mut Statement<'stmt>,
    /// The buffer [`Self::bind_text`] hands out.
    text: &'borrow mut String,
    columns: usize,
}

impl<'borrow, 'stmt> SqliteEncoder<'borrow, 'stmt> {
    pub fn new(statement: &'borrow mut Statement<'stmt>, text: &'borrow mut String) -> Self {
        Self {
            statement,
            text,
            columns: 0,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.columns == 0
    }

    pub fn bind(&mut self, value: impl ToSql) -> Result<(), RuntimeError> {
        self.statement.raw_bind_parameter(self.columns + 1, value)?;
        self.columns += 1;
        Ok(())
    }

    /// Binds the text `build` appends to the empty buffer it is given. The
    /// buffer is one for every cell, so a value that has to build its text
    /// allocates none.
    pub fn bind_text(&mut self, build: impl FnOnce(&mut String)) -> Result<(), RuntimeError> {
        self.text.clear();
        build(self.text);
        // Not `self.bind`: it borrows the whole encoder, the text with it.
        self.statement
            .raw_bind_parameter(self.columns + 1, self.text.as_str())?;
        self.columns += 1;
        Ok(())
    }
}

/// The storage of one flattened column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Column {
    Integer,
    Real,
    Text,
    /// An INTEGER holding a symbol's ordinal, resolved through the symbol
    /// table of the dictionary layout.
    Symbol,
}

impl Column {
    /// Returns the SQLite type name the column is declared with.
    #[must_use]
    pub fn sql_type(self) -> &'static str {
        match self {
            Column::Integer | Column::Symbol => "INTEGER",
            Column::Real => "REAL",
            Column::Text => "TEXT",
        }
    }
}

/// Encodes scalar leaves in declaration order. Integers must fit signed
/// 64-bit storage and floats must be finite. Strings preserve their bytes.
pub trait EncodeField {
    fn columns(name: &str, columns: &mut Vec<(String, Column)>);
    fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError>;
}

/// Names top-level attributes and flattens nested fields into dot-separated
/// tuple indices, such as `point.0` and `point.1.0`.
pub trait EncodeRow: EncodeField {
    fn schema(names: &[&str]) -> Result<Vec<(String, Column)>, RuntimeError>;
}

macro_rules! integers {
    ($($ty:ty),+ $(,)?) => {$(
        impl EncodeField for $ty {
            fn columns(name: &str, columns: &mut Vec<(String, Column)>) { columns.push((name.to_owned(), Column::Integer)); }
            fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
                let value = i64::try_from(*self).map_err(|_| RuntimeError::SqliteValue {
                    column: encoder.columns, value: self.to_string(), expected: "a signed 64-bit SQLite integer",
                })?;
                encoder.bind(value)
            }
        }
    )+};
}
integers!(i8, i16, i32, i64, u8, u16, u32, u64);

impl EncodeField for bool {
    fn columns(name: &str, columns: &mut Vec<(String, Column)>) {
        columns.push((name.to_owned(), Column::Integer));
    }
    fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        encoder.bind(i64::from(*self))
    }
}

impl EncodeField for String {
    fn columns(name: &str, columns: &mut Vec<(String, Column)>) {
        columns.push((name.to_owned(), Column::Text));
    }
    fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        encoder.bind(self.as_str())
    }
}

/// A value without fields is stored as text file output writes it: `$`
/// and its variant's name.
impl<A: Adt> EncodeField for A {
    fn columns(name: &str, columns: &mut Vec<(String, Column)>) {
        columns.push((name.to_owned(), Column::Text));
    }
    fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        encoder.bind_text(|text| {
            text.push('$');
            text.push_str(self.variant());
        })
    }
}

/// A symbol is stored as its ordinal, which the symbol table of the
/// dictionary layout resolves; a layout without that table cannot hold one.
impl EncodeField for Symbol {
    fn columns(name: &str, columns: &mut Vec<(String, Column)>) {
        columns.push((name.to_owned(), Column::Symbol));
    }
    fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        encoder.bind(self.ordinal())
    }
}

macro_rules! floats {
    ($($ty:ty),+ $(,)?) => {$(
        impl EncodeField for OrderedFloat<$ty> {
            fn columns(name: &str, columns: &mut Vec<(String, Column)>) { columns.push((name.to_owned(), Column::Real)); }
            fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
                if !self.0.is_finite() {
                    return Err(RuntimeError::SqliteValue { column: encoder.columns, value: self.to_string(), expected: "a finite float" });
                }
                encoder.bind(f64::from(self.0))
            }
        }
    )+};
}
floats!(f32, f64);

impl EncodeField for () {
    fn columns(_name: &str, _columns: &mut Vec<(String, Column)>) {}
    fn write(&self, _encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        Ok(())
    }
}

impl EncodeRow for () {
    fn schema(names: &[&str]) -> Result<Vec<(String, Column)>, RuntimeError> {
        if !names.is_empty() {
            return Err(RuntimeError::SqliteSchema(format!(
                "{} attribute names for a nullary row",
                names.len()
            )));
        }
        Ok(Vec::new())
    }
}

macro_rules! tuples {
    ($([$($row:ident)?] ($($field:ident $source:ident $index:tt),+))+) => {$(
        impl<$($field: EncodeField,)+> EncodeRow for row_type!([$($row)?] $($field),+) {
            fn schema(names: &[&str]) -> Result<Vec<(String, Column)>, RuntimeError> {
                let arity = [$(stringify!($field)),+].len();
                if names.len() != arity {
                    return Err(RuntimeError::SqliteSchema(format!("{} attribute names for {arity} columns", names.len())));
                }
                let mut columns = Vec::new();
                $($field::columns(names[$index], &mut columns);)+
                Ok(columns)
            }
        }

        impl<$($field: EncodeField,)+> EncodeField for row_type!([$($row)?] $($field),+) {
            fn columns(name: &str, columns: &mut Vec<(String, Column)>) {
                $($field::columns(&format!("{name}.{}", $index), columns);)+
            }
            fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
                $(self.$index.write(encoder)?;)+
                Ok(())
            }
        }
    )+};
}
for_each_row!(tuples);

/// A relation that SQLite output stores as a table.
// A bound on the relation, for the reason `input::decode::Decoder` is one:
// a `dynamic::Row` is one type whatever relation holds it, and only its
// relation has the kinds of its columns.
pub trait SqliteTable: Relation {
    /// Returns the table's columns, for a relation whose attributes are
    /// `names`, or an error unless there is one name per attribute.
    fn schema(&self, names: &[&str]) -> Result<Vec<(String, Column)>, RuntimeError>;

    /// Binds the values of `row` to the table's insert statement, in column
    /// order, or returns an error at the first value that cannot be stored.
    // Takes no `self`: a writer is handed a relation's columns when it
    // opens, and keeps no relation to ask for each row.
    fn bind(row: &Self::Tuple, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError>;
}

/// A relation of tuples takes both from its tuple's type: the columns from
/// [`EncodeRow`], the binding from [`EncodeField`].
impl<R: Relation> SqliteTable for R
where
    R::Tuple: EncodeRow,
{
    fn schema(&self, names: &[&str]) -> Result<Vec<(String, Column)>, RuntimeError> {
        R::Tuple::schema(names)
    }

    #[inline]
    fn bind(row: &R::Tuple, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        row.write(encoder)
    }
}

/// Each column is stored, and each value bound, as a tuple's column of its
/// kind is.
impl SqliteTable for dynamic::Relation {
    fn schema(&self, names: &[&str]) -> Result<Vec<(String, Column)>, RuntimeError> {
        let kinds = self.kinds();
        if names.len() != kinds.len() {
            return Err(RuntimeError::SqliteSchema(format!(
                "{} attribute names for {} columns",
                names.len(),
                kinds.len()
            )));
        }
        let mut columns = Vec::new();
        for (name, kind) in names.iter().zip(kinds) {
            match kind {
                Kind::Int8 => i8::columns(name, &mut columns),
                Kind::Int16 => i16::columns(name, &mut columns),
                Kind::Int32 => i32::columns(name, &mut columns),
                Kind::Int64 => i64::columns(name, &mut columns),
                Kind::UInt8 => u8::columns(name, &mut columns),
                Kind::UInt16 => u16::columns(name, &mut columns),
                Kind::UInt32 => u32::columns(name, &mut columns),
                Kind::UInt64 => u64::columns(name, &mut columns),
                Kind::Float32 => OrderedFloat::<f32>::columns(name, &mut columns),
                Kind::Float64 => OrderedFloat::<f64>::columns(name, &mut columns),
                Kind::String => String::columns(name, &mut columns),
                Kind::Symbol => Symbol::columns(name, &mut columns),
                Kind::Bool => bool::columns(name, &mut columns),
            }
        }
        Ok(columns)
    }

    fn bind(row: &Row, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        for value in row.values() {
            match value {
                Value::Int8(value) => value.write(encoder)?,
                Value::Int16(value) => value.write(encoder)?,
                Value::Int32(value) => value.write(encoder)?,
                Value::Int64(value) => value.write(encoder)?,
                Value::UInt8(value) => value.write(encoder)?,
                Value::UInt16(value) => value.write(encoder)?,
                Value::UInt32(value) => value.write(encoder)?,
                Value::UInt64(value) => value.write(encoder)?,
                Value::Float32(value) => value.write(encoder)?,
                Value::Float64(value) => value.write(encoder)?,
                // As a `String` binds its text, which this value borrows.
                Value::String(text) => encoder.bind(text)?,
                Value::Symbol(symbol) => symbol.write(encoder)?,
                Value::Bool(value) => value.write(encoder)?,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use rusqlite::Connection;
    use rusqlite::types::Value as Stored;

    use super::*;
    use crate::adt::Sign;
    use crate::dynamic::EVERY_KIND;
    use crate::dynamic::EveryType;
    use crate::intern::intern;
    use crate::row::Row13;

    #[test]
    fn a_row_past_twelve_columns_names_each_column() {
        let names = [
            "c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10", "c11", "c12",
        ];
        let columns = <Wide as EncodeRow>::schema(&names).unwrap();
        let named: Vec<&str> = columns.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(named, names);
    }

    /// A 13-column row of `i32`, one past the widest tuple.
    type Wide = Row13<i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32>;

    #[test]
    fn a_row_past_twelve_columns_binds_its_columns_in_order() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection
            .prepare("SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?")
            .unwrap();

        Row13(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12)
            .write(&mut SqliteEncoder::new(&mut statement, &mut String::new()))
            .unwrap();

        let mut rows = statement.raw_query();
        let row = rows.next().unwrap().unwrap();
        let bound: Vec<i64> = (0..13).map(|i| row.get(i).unwrap()).collect();
        assert_eq!(bound, (0..13).collect::<Vec<i64>>());
    }

    #[test]
    fn a_variant_is_a_text_column_holding_what_a_file_would() {
        let mut columns = Vec::new();
        <Sign as EncodeField>::columns("s", &mut columns);
        assert_eq!(columns, [("s".to_owned(), Column::Text)]);

        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT ?").unwrap();
        Sign::Pos
            .write(&mut SqliteEncoder::new(&mut statement, &mut String::new()))
            .unwrap();
        let mut rows = statement.raw_query();
        let stored: String = rows.next().unwrap().unwrap().get(0).unwrap();
        assert_eq!(stored, "$Pos");
    }

    /// One buffer serves the row, so the first cell's text has to be
    /// SQLite's own before the second is built.
    #[test]
    fn the_variants_of_one_row_each_keep_their_text() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT ?, ?").unwrap();
        (Sign::Pos, Sign::Neg)
            .write(&mut SqliteEncoder::new(&mut statement, &mut String::new()))
            .unwrap();
        let mut rows = statement.raw_query();
        let row = rows.next().unwrap().unwrap();
        let stored: [String; 2] = [row.get(0).unwrap(), row.get(1).unwrap()];
        assert_eq!(stored, ["$Pos", "$Neg"]);
    }

    #[test]
    fn unsigned_overflow_is_rejected_at_its_column() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT ?, ?").unwrap();

        let error = (7i32, u64::MAX)
            .write(&mut SqliteEncoder::new(&mut statement, &mut String::new()))
            .unwrap_err();

        assert!(matches!(error, RuntimeError::SqliteValue {
            column: 1, value, expected: "a signed 64-bit SQLite integer",
        } if value == "18446744073709551615"));
    }

    #[rstest]
    #[case(f64::NAN, "NaN")]
    #[case(f64::INFINITY, "inf")]
    #[case(f64::NEG_INFINITY, "-inf")]
    fn nonfinite_floats_are_rejected(#[case] value: f64, #[case] expected: &str) {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT ?").unwrap();

        let error = (OrderedFloat(value),)
            .write(&mut SqliteEncoder::new(&mut statement, &mut String::new()))
            .unwrap_err();

        assert!(matches!(error, RuntimeError::SqliteValue {
            column: 0, value, expected: "a finite float",
        } if value == expected));
    }

    #[test]
    fn repeated_bindings_replace_text_and_outlive_source_rows() {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("CREATE TABLE Rows(owned TEXT, interned INTEGER)")
            .unwrap();
        let mut statement = connection
            .prepare("INSERT INTO Rows VALUES (?, ?)")
            .unwrap();
        for (owned, interned) in [("a long first string", "first"), ("x\0y", "next"), ("", "")] {
            {
                let row = (owned.to_owned(), intern(interned));
                row.write(&mut SqliteEncoder::new(&mut statement, &mut String::new()))
                    .unwrap();
            }
            statement.raw_execute().unwrap();
        }
        let mut query = connection
            .prepare("SELECT owned, interned FROM Rows ORDER BY rowid")
            .unwrap();
        let rows = query
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u32>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            rows,
            vec![
                ("a long first string".to_owned(), intern("first").ordinal()),
                ("x\0y".to_owned(), intern("next").ordinal()),
                (String::new(), intern("").ordinal()),
            ]
        );
    }

    // --- Dynamic relations ---

    /// One column of every kind, declared by a tuple's types and by a
    /// dynamic relation's kinds: a table stores the two in the same columns.
    #[test]
    fn a_dynamic_relation_has_the_columns_of_the_tuple_of_its_kinds() {
        let names = [
            "c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10", "c11", "c12",
        ];
        let expected = [
            ("c0", Column::Integer),
            ("c1", Column::Integer),
            ("c2", Column::Integer),
            ("c3", Column::Integer),
            ("c4", Column::Integer),
            ("c5", Column::Integer),
            ("c6", Column::Integer),
            ("c7", Column::Integer),
            ("c8", Column::Real),
            ("c9", Column::Real),
            ("c10", Column::Text),
            ("c11", Column::Symbol),
            ("c12", Column::Integer),
        ]
        .map(|(name, column)| (name.to_owned(), column));
        assert_eq!(<EveryType as EncodeRow>::schema(&names).unwrap(), expected);
        let relation = dynamic::Relation::new("Dynamic".to_owned(), EVERY_KIND.to_vec());
        assert_eq!(relation.schema(&names).unwrap(), expected);
    }

    /// One value of every kind, held as a tuple and as a dynamic row: each
    /// binds the values SQLite then stores.
    // Cases: how the row binds itself to the statement's encoder.
    #[rstest]
    #[case::tuple(|encoder: &mut SqliteEncoder<'_, '_>| Row13(
        -8i8,
        -16i16,
        -32i32,
        -64i64,
        8u8,
        16u16,
        32u32,
        64u64,
        OrderedFloat(0.5f32),
        OrderedFloat(-0.25f64),
        String::from("text"),
        intern("symbol"),
        true,
    ).write(encoder))]
    #[case::dynamic_row(|encoder: &mut SqliteEncoder<'_, '_>| <dynamic::Relation as SqliteTable>::bind(
        &Row::from_iter([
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
            Value::Symbol(intern("symbol")),
            Value::Bool(true),
        ]),
        encoder,
    ))]
    fn a_dynamic_row_binds_what_the_tuple_of_its_kinds_binds(
        #[case] bind: impl FnOnce(&mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError>,
    ) {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection
            .prepare("SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?")
            .unwrap();

        bind(&mut SqliteEncoder::new(&mut statement, &mut String::new())).unwrap();

        let mut rows = statement.raw_query();
        let stored = rows.next().unwrap().unwrap();
        let bound: Vec<Stored> = (0..13).map(|i| stored.get(i).unwrap()).collect();
        assert_eq!(
            bound,
            vec![
                Stored::Integer(-8),
                Stored::Integer(-16),
                Stored::Integer(-32),
                Stored::Integer(-64),
                Stored::Integer(8),
                Stored::Integer(16),
                Stored::Integer(32),
                Stored::Integer(64),
                Stored::Real(0.5),
                Stored::Real(-0.25),
                Stored::Text("text".to_owned()),
                Stored::Integer(i64::from(intern("symbol").ordinal())),
                Stored::Integer(1),
            ]
        );
    }

    #[test]
    fn a_dynamic_relation_needs_one_attribute_name_for_each_kind() {
        let relation = dynamic::Relation::new("Dynamic".to_owned(), vec![Kind::Int32, Kind::Int32]);
        let error = relation.schema(&["value"]).unwrap_err();
        assert!(
            matches!(
                &error,
                RuntimeError::SqliteSchema(message)
                    if message == "1 attribute names for 2 columns"
            ),
            "{error}"
        );
    }
}
