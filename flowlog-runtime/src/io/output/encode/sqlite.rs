//! SQLite column layouts and parameter binding from borrowed dataflow values.

use std::fmt::Write as _;

use ordered_float::OrderedFloat;
use rusqlite::Statement;
use rusqlite::ToSql;

use crate::adt::Adt;
use crate::error::RuntimeError;
use crate::intern::Symbol;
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

/// A value is stored in the alternate form of its display, `$Top`,
/// `$Pair(1, "x")`: a reader of the table may group rows by the cell, as
/// no two values share that form and no value has two.
impl<A: Adt> EncodeField for A {
    fn columns(name: &str, columns: &mut Vec<(String, Column)>) {
        columns.push((name.to_owned(), Column::Text));
    }
    fn write(&self, encoder: &mut SqliteEncoder<'_, '_>) -> Result<(), RuntimeError> {
        encoder.bind_text(|text| {
            write!(text, "{self:#}")
                .expect("a `String` takes any text, and a generated `Display` returns no error");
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

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use rusqlite::Connection;

    use super::*;
    use crate::adt::Sign;
    use crate::adt::Tag;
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

    #[test]
    fn a_string_field_is_stored_quoted() {
        let connection = Connection::open_in_memory().unwrap();
        let mut statement = connection.prepare("SELECT ?").unwrap();
        Tag::Named(intern("a, \"b\""))
            .write(&mut SqliteEncoder::new(&mut statement, &mut String::new()))
            .unwrap();
        let mut rows = statement.raw_query();
        let stored: String = rows.next().unwrap().unwrap().get(0).unwrap();
        assert_eq!(stored, r#"$Named("a, \"b\"")"#);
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
}
