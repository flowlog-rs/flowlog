//! SQLite output transactions and table writers.
//!
//! [`SqliteWriter`] groups destinations by database and, in the dictionary
//! layout, keeps each database's symbol table current. [`TableWriter`]
//! encodes one relation within that database's transaction, under the view
//! the dictionary layout presents it through. The SQLite encoder owns
//! column layouts and value binding.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::PathBuf;

use rusqlite::Connection;
use rusqlite::OptionalExtension;
use rusqlite::Statement;
use rusqlite::Transaction;
use rusqlite::TransactionBehavior;

use crate::error::RuntimeError;
use crate::intern::dictionary;
use crate::io::SqliteLayout;
use crate::io::output::encode::sqlite::Column;
use crate::io::output::encode::sqlite::EncodeField;
use crate::io::output::encode::sqlite::SqliteEncoder;
use crate::io::output::encode::sqlite::SqliteTable;
use crate::io::output::writer::Writer;
use crate::io::sqlite_identifier;

/// Tracks databases initialized during one execution. The first successful
/// write replaces targeted tables; later writes append to them. Unrelated
/// tables are preserved. A failed transaction rolls back database changes,
/// but does not restore consumed emitter buffers; callers must stop the run.
#[derive(Debug, Default)]
pub struct SqliteWriter {
    initialized: HashSet<PathBuf>,
    /// For each database written in the dictionary layout, how many symbols
    /// its symbol table numbers after the last commit.
    symbols: HashMap<PathBuf, usize>,
}

impl SqliteWriter {
    /// Commits each database's destinations together, passing their original
    /// indices and whether this is the database's first write to `emit`.
    /// The destination list must stay the same throughout one execution.
    /// Symlink and relative-path aliases share a transaction. Separate
    /// databases commit independently; hard-link aliases are not supported.
    ///
    /// In the dictionary layout each database's symbol table receives the
    /// strings interned since its last commit, in the same transaction as
    /// the relation tables; once the loaded database's commit succeeds, a
    /// load from it accepts the appended ids.
    pub fn write(
        &mut self,
        paths: &[PathBuf],
        layout: SqliteLayout,
        mut emit: impl FnMut(usize, &Transaction<'_>, bool) -> Result<(), RuntimeError>,
    ) -> Result<(), RuntimeError> {
        let mut groups: BTreeMap<PathBuf, Vec<usize>> = BTreeMap::new();
        for (index, path) in paths.iter().enumerate() {
            // Existing destinations need no connection until their shared
            // transaction starts. New files must exist to resolve aliases.
            let resolved = (|| match fs::canonicalize(path) {
                Ok(resolved) => Ok(resolved),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    Connection::open(path)?;
                    Ok::<_, RuntimeError>(fs::canonicalize(path)?)
                }
                Err(error) => Err(error.into()),
            })()
            .map_err(|source| RuntimeError::SqlitePath {
                path: path.clone(),
                source: Box::new(source),
            })?;
            groups.entry(resolved).or_default().push(index);
        }
        for (path, indices) in groups {
            let numbered = (|| {
                let mut connection = Connection::open(&path)?;
                // With SQLite's default `synchronous = FULL`, a commit
                // waits until the journal and every page written reach the
                // disk: seconds for a database of a few gigabytes. We take
                // `OFF`, as Souffle's SQLite output does, so the commit
                // returns once the operating system holds the pages. The
                // rollback journal stays on disk, so the next connection
                // still rolls back the epoch of a killed process, but an
                // operating-system crash or power loss can corrupt the
                // database.
                connection.pragma_update(None, "synchronous", "OFF")?;
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let reset = !self.initialized.contains(&path);
                // The symbol table exists before the views that name it.
                let numbered_before = match (layout, self.symbols.get(&path)) {
                    (SqliteLayout::Plain, _) => None,
                    (SqliteLayout::Dictionary, Some(&numbered)) => Some(numbered),
                    (SqliteLayout::Dictionary, None) => {
                        Some(dictionary::prepare(&transaction, &path)?)
                    }
                };
                for index in indices {
                    emit(index, &transaction, reset)?;
                }
                let numbered = numbered_before
                    .map(|before| dictionary::append(&transaction, before))
                    .transpose()?;
                transaction.commit()?;
                Ok::<_, RuntimeError>(numbered)
            })()
            .map_err(|source| RuntimeError::SqlitePath {
                path: path.clone(),
                source: Box::new(source),
            })?;
            if let Some(numbered) = numbered {
                // After the commit, not before: an id is readable once the
                // table holds its string.
                dictionary::extend(&path, numbered);
                self.symbols.insert(path.clone(), numbered);
            }
            self.initialized.insert(path);
        }
        Ok(())
    }
}

/// Borrows a transaction so multiple relations can commit as one epoch.
#[derive(Debug)]
pub struct TableWriter<'a> {
    statement: Statement<'a>,
    /// The relation's name, which a refused weight reports.
    relation: &'a str,
    /// The buffer each row's [`SqliteEncoder`] builds text in.
    text: String,
}

impl<'a> TableWriter<'a> {
    /// Prepares the table of the relation named `relation` in `layout`,
    /// replacing it on `reset`. `schema` is the relation's flattened
    /// columns.
    ///
    /// # Errors
    ///
    /// If the plain layout is asked to store a symbol column: it has no
    /// symbol table to resolve the ids through.
    pub(in crate::io::output) fn new<const INCREMENTAL: bool>(
        relation: &'a str,
        transaction: &'a Transaction<'_>,
        schema: Vec<(String, Column)>,
        reset: bool,
        layout: SqliteLayout,
    ) -> Result<Self, RuntimeError> {
        let dictionary_layout = layout == SqliteLayout::Dictionary;
        let mut columns = columns(schema)?;
        if !dictionary_layout && columns.iter().any(|(_, column)| *column == Column::Symbol) {
            return Err(RuntimeError::SqliteSchema(format!(
                "relation `{relation}` has interned string columns, which only the dictionary layout stores"
            )));
        }
        if INCREMENTAL {
            columns.extend([
                ("__flowlog_timestamp".to_owned(), Column::Integer),
                ("__flowlog_insert".to_owned(), Column::Integer),
            ]);
        }
        // The stored names: the dictionary layout numbers the columns of `_R`
        // by position, as Souffle does, and keeps the storage format's own
        // columns by name.
        let stored: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(position, (name, _))| {
                if dictionary_layout && !name.starts_with("__flowlog_") {
                    position.to_string()
                } else {
                    name.clone()
                }
            })
            .collect();
        let table_name = if dictionary_layout {
            format!("_{relation}")
        } else {
            relation.to_owned()
        };
        let table = sqlite_identifier(&table_name);
        if reset {
            if dictionary_layout {
                drop_object(transaction, relation)?;
            }
            drop_object(transaction, &table_name)?;
            let definitions = columns
                .iter()
                .zip(&stored)
                .map(|((name, column), stored)| {
                    let check = match name.as_str() {
                        "__flowlog_insert" => " CHECK (__flowlog_insert IN (0, 1))",
                        "__flowlog_present" => " CHECK (__flowlog_present = 1)",
                        _ => "",
                    };
                    format!(
                        "{} {} NOT NULL{check}",
                        sqlite_identifier(stored),
                        column.sql_type()
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            transaction.execute(&format!("CREATE TABLE {table} ({definitions})"), [])?;
            if dictionary_layout {
                transaction.execute(&view_sql(relation, &table, &columns, &stored), [])?;
            }
        }
        let names = stored
            .iter()
            .map(|name| sqlite_identifier(name))
            .collect::<Vec<_>>()
            .join(", ");
        let parameters = vec!["?"; columns.len()].join(", ");
        let statement = transaction.prepare(&format!(
            "INSERT INTO {table} ({names}) VALUES ({parameters})"
        ))?;
        Ok(Self {
            statement,
            relation,
            text: String::new(),
        })
    }
}

/// Drops the table or view named `name`, whichever exists: a relation
/// written in one layout may be rewritten in the other.
fn drop_object(transaction: &Transaction<'_>, name: &str) -> Result<(), RuntimeError> {
    let kind: Option<String> = transaction
        .query_row(
            "SELECT type FROM sqlite_master WHERE name = ? COLLATE NOCASE AND type IN ('table', 'view')",
            [name],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(kind) = kind {
        let statement = if kind == "view" {
            "DROP VIEW"
        } else {
            "DROP TABLE"
        };
        transaction.execute(&format!("{statement} {}", sqlite_identifier(name)), [])?;
    }
    Ok(())
}

/// The most tables SQLite joins in one query. The limit is compiled in and
/// no build option raises it: <https://www.sqlite.org/limits.html>,
/// "Maximum Number Of Tables In A Join".
const SQLITE_MAX_JOINED_TABLES: usize = 64;

/// The most tables a dictionary view joins: the stored table and one symbol
/// table per symbol column. SQLite counts a view's joins against the query
/// that reads it, so a view at the limit could be read alone but joined to
/// nothing. A quarter of the limit lets a query join any four views; the
/// share is picked for that, nothing measured.
const VIEW_MAX_JOINED_TABLES: usize = SQLITE_MAX_JOINED_TABLES / 4;

/// Returns the `CREATE VIEW` of the dictionary layout: `relation` presents the
/// rows of `table`, each stored column under its attribute name, with every
/// symbol column resolved to its text in the symbol table.
// Like Souffle, the view joins the symbol table once per symbol column. A
// query that filters on a symbol's text can then search the symbol table
// for the id and an index on the stored column for the rows, where a lookup
// per column would scan `table`. A view of more symbol columns than
// `VIEW_MAX_JOINED_TABLES` leaves room for looks each one up by a scalar
// query instead: it scans on such a filter, but it joins no table, so it
// can be queried and joined however wide it is. Mixing the two would keep
// the search for some columns of such a row and leave which ones to their
// order; no program is known to need it.
fn view_sql(
    relation: &str,
    table: &str,
    columns: &[(String, Column)],
    stored: &[String],
) -> String {
    let symbol_table = sqlite_identifier(dictionary::TABLE);
    let symbols = columns
        .iter()
        .filter(|(_, column)| matches!(column, Column::Symbol))
        .count();
    // `table` is one of the tables joined.
    let joins_symbols = symbols < VIEW_MAX_JOINED_TABLES;
    let mut selected = Vec::new();
    let mut from = vec![table.to_owned()];
    let mut joined = Vec::new();
    for (position, ((name, column), stored)) in columns.iter().zip(stored).enumerate() {
        let stored = format!("{table}.{}", sqlite_identifier(stored));
        let name = sqlite_identifier(name);
        match column {
            Column::Symbol if joins_symbols => {
                // Souffle aliases the symbol table once per symbol column,
                // by the column's position.
                let alias = sqlite_identifier(&format!("_symtab_{position}"));
                selected.push(format!("{alias}.symbol AS {name}"));
                from.push(format!("{symbol_table} AS {alias}"));
                joined.push(format!("{stored} = {alias}.id"));
            }
            Column::Symbol => selected.push(format!(
                "(SELECT symbol FROM {symbol_table} WHERE id = {stored}) AS {name}"
            )),
            Column::Integer | Column::Real | Column::Text => {
                selected.push(format!("{stored} AS {name}"));
            }
        }
    }
    let mut sql = format!(
        "CREATE VIEW {} AS SELECT {} FROM {}",
        sqlite_identifier(relation),
        selected.join(", "),
        from.join(", ")
    );
    if !joined.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&joined.join(" AND "));
    }
    sql
}

impl<R: SqliteTable, T: EncodeField, const INCREMENTAL: bool> Writer<R, T, INCREMENTAL>
    for TableWriter<'_>
{
    type Output = ();
    type Error = RuntimeError;

    fn write_row(&mut self, (row, time, diff): (R::Tuple, T, i32)) -> Result<(), RuntimeError> {
        if INCREMENTAL && !matches!(diff, -1 | 1) {
            return Err(RuntimeError::SqliteWeight {
                relation: self.relation.to_owned(),
                diff,
            });
        }
        let mut encoder = SqliteEncoder::new(&mut self.statement, &mut self.text);
        R::bind(&row, &mut encoder)?;
        if encoder.is_empty() {
            encoder.bind(1)?;
        }
        if INCREMENTAL {
            time.write(&mut encoder)?;
            encoder.bind(i64::from(diff == 1))?;
        }
        self.statement.raw_execute()?;
        Ok(())
    }

    fn write_batch(&mut self, batches: &mut [Vec<(R::Tuple, T, i32)>]) -> Result<(), RuntimeError> {
        for batch in batches {
            for update in batch.drain(..) {
                <Self as Writer<R, T, INCREMENTAL>>::write_row(self, update)?;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<(), RuntimeError> {
        Ok(())
    }
}

/// Validates the flattened columns of `schema` and supplies a storage column
/// for a relation that has none. Names beginning with `__flowlog_` belong to
/// the storage format.
fn columns(schema: Vec<(String, Column)>) -> Result<Vec<(String, Column)>, RuntimeError> {
    let mut seen = HashSet::new();
    for (name, _) in &schema {
        let folded = name.to_ascii_lowercase();
        if name.is_empty() || name.contains('\0') || folded.starts_with("__flowlog_") {
            return Err(RuntimeError::SqliteSchema(format!(
                "column `{name}` is empty, contains NUL, or uses the reserved __flowlog_ prefix"
            )));
        }
        if !seen.insert(folded) {
            return Err(RuntimeError::SqliteSchema(format!(
                "duplicate column `{name}`"
            )));
        }
    }
    if schema.is_empty() {
        Ok(vec![("__flowlog_present".to_owned(), Column::Integer)])
    } else {
        Ok(schema)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use ordered_float::OrderedFloat;
    use rstest::rstest;
    use rusqlite::Connection;

    use super::SqliteWriter;
    use super::view_sql;
    use crate::differential_dataflow::input::InputSession;
    use crate::dynamic;
    use crate::dynamic::Kind;
    use crate::dynamic::Row;
    use crate::dynamic::Value;
    use crate::error::RuntimeError as Error;
    use crate::intern::Symbol;
    use crate::io::Relation;
    use crate::io::SqliteLayout;
    use crate::io::input::Loader;
    use crate::io::input::decode::Decode;
    use crate::io::input::decode::sqlite::SqliteRow;
    use crate::io::output::Emitter;
    use crate::io::output::encode::sqlite::Column;
    use crate::io::output::encode::sqlite::EncodeField;
    use crate::io::output::encode::sqlite::SqliteEncoder;
    use crate::timely;

    struct Rows;
    impl Relation for Rows {
        type Tuple = (i32,);
        type Loaded = Self::Tuple;
        type Stored = Self::Tuple;

        fn name(&self) -> &str {
            "Rows"
        }

        fn arity(&self) -> usize {
            1
        }

        fn is_ordered(&self) -> bool {
            true
        }

        fn limit(&self) -> Option<usize> {
            Some(1)
        }

        fn load(&self, row: Self::Tuple) -> Self::Loaded {
            row
        }

        fn restore(&self, row: &Self::Stored) -> Self::Tuple {
            *row
        }
    }

    #[test]
    fn incremental_history_preserves_all_changes_and_resets_on_a_new_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rows.sqlite");
        let emitter = Emitter::<Rows, u32>::new(Rows);
        let worker = emitter.worker();
        let mut outputs = SqliteWriter::default();
        for (time, diff) in [(0, 1), (1, -1)] {
            worker.record(&(7,), &time, diff);
            worker.record(&(8,), &time, diff);
            worker.publish();
            outputs
                .write(
                    std::slice::from_ref(&path),
                    SqliteLayout::Plain,
                    |_, tx, reset| {
                        emitter.emit_sqlite::<true>(tx, &["value"], reset, SqliteLayout::Plain)
                    },
                )
                .unwrap();
        }
        let connection = Connection::open(&path).unwrap();
        let mut query = connection
            .prepare("SELECT value, __flowlog_timestamp, __flowlog_insert FROM Rows ORDER BY 2, 1")
            .unwrap();
        let rows = query
            .query_map([], |row| {
                Ok((
                    row.get::<_, i32>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, bool>(2)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(
            rows,
            [(7, 0, true), (8, 0, true), (7, 1, false), (8, 1, false)]
        );
        drop(query);
        SqliteWriter::default()
            .write(&[path], SqliteLayout::Plain, |_, tx, reset| {
                emitter.emit_sqlite::<true>(tx, &["value"], reset, SqliteLayout::Plain)
            })
            .unwrap();
        assert_eq!(
            connection
                .query_row("SELECT count(*) FROM Rows", [], |row| row.get::<_, i32>(0))
                .unwrap(),
            0
        );
    }

    #[test]
    fn batch_output_limits_rows_and_loader_reads_only_once_across_workers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rows.sqlite");
        let emitter = Emitter::<Rows, ()>::new(Rows);
        let worker = emitter.worker();
        worker.record(&(8,), &(), 1);
        worker.record(&(7,), &(), 1);
        worker.publish();
        SqliteWriter::default()
            .write(
                std::slice::from_ref(&path),
                SqliteLayout::Plain,
                |_, tx, reset| {
                    emitter.emit_sqlite::<false>(tx, &["value"], reset, SqliteLayout::Plain)
                },
            )
            .unwrap();
        for index in 0..3 {
            let path = path.clone();
            let updates = timely::execute_directly(move |worker| {
                let seen = Rc::new(RefCell::new(Vec::new()));
                let mut session = InputSession::<u32, (i32,), i32>::new();
                let probe = worker.dataflow::<u32, _, _>(|scope| {
                    let seen = Rc::clone(&seen);
                    let (probe, _) = session
                        .to_collection(scope)
                        .inspect(move |update| seen.borrow_mut().push(*update))
                        .probe();
                    probe
                });
                let mut loader =
                    Loader::<Rows, u32, i32>::new(Rows, session, 3, index, false).unwrap();
                loader.load_sqlite(&path, &["value"], -1).unwrap();
                loader.close();
                worker.step_while(|| !probe.done());
                seen.take()
            });
            assert_eq!(
                updates,
                if index == 0 {
                    vec![((7,), 0, -1)]
                } else {
                    vec![]
                }
            );
        }
    }

    #[test]
    fn failing_a_later_relation_rolls_back_the_whole_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rows.sqlite");
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch("CREATE TABLE Rows(value INTEGER); INSERT INTO Rows VALUES (99); CREATE TABLE Untouched(value INTEGER); INSERT INTO Untouched VALUES (42);").unwrap();
        let emitter = Emitter::<Rows, u32>::new(Rows);
        let worker = emitter.worker();
        worker.record(&(7,), &0, 1);
        worker.publish();
        let mut outputs = SqliteWriter::default();
        let error = outputs
            .write(
                &[path.clone(), dir.path().join("./rows.sqlite")],
                SqliteLayout::Plain,
                |index, tx, reset| {
                    if index == 0 {
                        emitter.emit_sqlite::<true>(tx, &["value"], reset, SqliteLayout::Plain)
                    } else {
                        Err(Error::SqliteWeight {
                            relation: "Other".to_owned(),
                            diff: 2,
                        })
                    }
                },
            )
            .unwrap_err();
        let Error::SqlitePath { source, .. } = error else {
            panic!("database path context");
        };
        assert!(matches!(
            &*source,
            Error::SqliteWeight { relation, diff: 2 } if relation == "Other"
        ));
        assert_eq!(
            connection
                .query_row("SELECT value FROM Rows", [], |row| row.get::<_, i32>(0))
                .unwrap(),
            99
        );
        assert_eq!(
            connection
                .query_row("SELECT value FROM Untouched", [], |row| row
                    .get::<_, i32>(0))
                .unwrap(),
            42
        );
        outputs
            .write(&[path], SqliteLayout::Plain, |_, tx, reset| {
                assert!(reset);
                emitter.emit_sqlite::<true>(tx, &["value"], reset, SqliteLayout::Plain)
            })
            .unwrap();
    }

    #[test]
    fn encoding_failure_restores_the_previous_table() {
        struct Unsigned;
        impl Relation for Unsigned {
            type Tuple = (u64,);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Unsigned"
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
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("output.sqlite");
        let connection = Connection::open(&path).unwrap();
        connection
            .execute_batch("CREATE TABLE Unsigned(value INTEGER); INSERT INTO Unsigned VALUES (99)")
            .unwrap();
        let emitter = Emitter::<Unsigned, ()>::new(Unsigned);
        let worker = emitter.worker();
        worker.record(&(1,), &(), 1);
        worker.record(&(u64::MAX,), &(), 1);
        worker.publish();

        let error = SqliteWriter::default()
            .write(&[path], SqliteLayout::Plain, |_, tx, reset| {
                emitter.emit_sqlite::<false>(tx, &["value"], reset, SqliteLayout::Plain)
            })
            .unwrap_err();

        let Error::SqlitePath { source, .. } = error else {
            panic!("database path context");
        };
        assert!(matches!(
            *source,
            Error::SqliteValue {
                column: 0,
                expected: "a signed 64-bit SQLite integer",
                ..
            }
        ));
        let mut statement = connection.prepare("SELECT value FROM Unsigned").unwrap();
        let rows = statement
            .query_map([], |row| row.get::<_, i64>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows, vec![99]);
    }

    #[rstest]
    #[case(0)]
    #[case(2)]
    #[case(-2)]
    fn non_set_weights_are_rejected(#[case] diff: i32) {
        let mut connection = Connection::open_in_memory().unwrap();
        let tx = connection.transaction().unwrap();
        let emitter = Emitter::<Rows, u32>::new(Rows);
        let worker = emitter.worker();
        worker.record(&(7,), &0, diff);
        worker.publish();
        let error = emitter
            .emit_sqlite::<true>(&tx, &["value"], true, SqliteLayout::Plain)
            .unwrap_err();
        assert!(
            matches!(&error, Error::SqliteWeight { relation, diff: actual } if relation == "Rows" && *actual == diff)
        );
    }

    #[test]
    fn nested_values_and_interned_strings_round_trip_without_text_formatting() {
        let connection = Connection::open_in_memory().unwrap();
        let input = (
            (i64::MIN, u32::MAX),
            (true, OrderedFloat(2.5_f64)),
            " \u{e9}\0\t\n ".to_owned(),
        );
        let mut query = connection.prepare("SELECT ?, ?, ?, ?, ?").unwrap();
        input
            .write(&mut SqliteEncoder::new(&mut query, &mut String::new()))
            .unwrap();
        let mut rows = query.raw_query();
        let row = SqliteRow {
            cells: rows.next().unwrap().unwrap(),
            layout: SqliteLayout::Plain,
        };
        let decoded = <((i64, u32), (bool, OrderedFloat<f64>), String)>::decode(&row).unwrap();
        assert_eq!(
            decoded,
            (
                (i64::MIN, u32::MAX),
                (true, OrderedFloat(2.5_f64)),
                " \u{e9}\0\t\n ".to_owned()
            )
        );
        let interned = <((i64, u32), (bool, OrderedFloat<f64>), Symbol)>::decode(&row).unwrap();
        let mut output = connection.prepare("SELECT ?, ?, ?, ?, ?").unwrap();
        interned
            .write(&mut SqliteEncoder::new(&mut output, &mut String::new()))
            .unwrap();
        let mut rows = output.raw_query();
        let id: u32 = rows.next().unwrap().unwrap().get(4).unwrap();
        assert_eq!(id, interned.2.ordinal());
    }

    /// A dynamic relation's kinds reach both ends: output creates the
    /// table's columns from them, and input reads its cells back by them.
    #[test]
    fn dynamic_rows_written_to_a_table_are_read_back_from_it() {
        let relation =
            dynamic::Relation::new("Dynamic".to_owned(), vec![Kind::Int32, Kind::String]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dynamic.sqlite");
        let emitter = Emitter::<_, ()>::new(relation.clone());
        let worker = emitter.worker();
        worker.record(
            &Row::from_iter([Value::Int32(7), Value::String("a")]),
            &(),
            1,
        );
        worker.publish();
        SqliteWriter::default()
            .write(
                std::slice::from_ref(&path),
                SqliteLayout::Plain,
                |_, tx, reset| {
                    emitter.emit_sqlite::<false>(tx, &["n", "s"], reset, SqliteLayout::Plain)
                },
            )
            .unwrap();

        let updates = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut session = InputSession::<u32, Row, i32>::new();
            let probe = worker.dataflow::<u32, _, _>(|scope| {
                let seen = Rc::clone(&seen);
                let (probe, _) = session
                    .to_collection(scope)
                    .inspect(move |update| seen.borrow_mut().push(update.clone()))
                    .probe();
                probe
            });
            let mut loader = Loader::new(relation, session, 1, 0, /* uses_ord */ false).unwrap();
            loader.load_sqlite(&path, &["n", "s"], 1).unwrap();
            loader.close();
            worker.step_while(|| !probe.done());
            seen.take()
        });
        assert_eq!(
            updates,
            vec![(Row::from_iter([Value::Int32(7), Value::String("a")]), 0, 1)]
        );
    }

    /// The dictionary layout: `_R` holds symbol ids under positional column
    /// names, the view `R` resolves them to text under the attribute names,
    /// and each epoch appends its new symbols to the symbol table.
    #[test]
    fn dictionary_layout_stores_ids_and_presents_text_through_a_view() {
        struct Named;
        impl Relation for Named {
            type Tuple = (Symbol, i32);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Named"
            }

            fn arity(&self) -> usize {
                2
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                *row
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("named.sqlite");
        let emitter = Emitter::<Named, u32>::new(Named);
        let worker = emitter.worker();
        let mut outputs = SqliteWriter::default();
        let texts = ["dict-one", "dict-two"];
        for (time, text) in texts.iter().enumerate() {
            worker.record(&(crate::intern::intern(text), 7), &(time as u32), 1);
            worker.publish();
            outputs
                .write(
                    std::slice::from_ref(&path),
                    SqliteLayout::Dictionary,
                    |_, tx, reset| {
                        emitter.emit_sqlite::<true>(
                            tx,
                            &["name", "number"],
                            reset,
                            SqliteLayout::Dictionary,
                        )
                    },
                )
                .unwrap();
        }
        let connection = Connection::open(&path).unwrap();
        let stored: Vec<(u32, i32, u32)> = connection
            .prepare("SELECT \"0\", \"1\", __flowlog_timestamp FROM _Named ORDER BY 3")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let ids = texts.map(|text| crate::intern::intern(text).ordinal());
        assert_eq!(stored, [(ids[0], 7, 0), (ids[1], 7, 1)]);
        let viewed: Vec<(String, i32)> = connection
            .prepare("SELECT name, number FROM Named ORDER BY __flowlog_timestamp")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            viewed,
            [("dict-one".to_owned(), 7), ("dict-two".to_owned(), 7)]
        );
        for (id, text) in ids.iter().zip(texts) {
            let symbol: String = connection
                .query_row(
                    "SELECT symbol FROM __SymbolTable WHERE id = ?",
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(symbol, text);
        }
    }

    /// Creates the symbol table, holding `one` as id 1, and a stored table
    /// `_Wide` of `width` symbol columns with one row of that id, then the
    /// view `Wide` over it under the names `s0`, `s1`, ...
    fn wide_symbol_view(width: usize) -> Connection {
        let stored: Vec<String> = (0..width).map(|i| i.to_string()).collect();
        let columns: Vec<(String, Column)> = (0..width)
            .map(|i| (format!("s{i}"), Column::Symbol))
            .collect();
        let declared: Vec<String> = stored
            .iter()
            .map(|column| format!("\"{column}\" INTEGER NOT NULL"))
            .collect();
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch(&format!(
                "CREATE TABLE __SymbolTable (id INTEGER PRIMARY KEY, symbol TEXT UNIQUE);\n\
                 INSERT INTO __SymbolTable VALUES (1, 'one');\n\
                 CREATE TABLE _Wide ({});\n\
                 INSERT INTO _Wide VALUES ({});",
                declared.join(", "),
                vec!["1"; width].join(", "),
            ))
            .unwrap();
        connection
            .execute(&view_sql("Wide", "_Wide", &columns, &stored), [])
            .unwrap();
        connection
    }

    /// A view resolves every symbol column to its text whichever way it is
    /// built: 15 symbol columns are the most it joins, 16 are looked up one
    /// by one, and 64 would pass SQLite's limit if joined.
    #[rstest]
    #[case::the_most_a_view_joins(15)]
    #[case::one_past_it(16)]
    #[case::past_what_sqlite_joins(64)]
    fn a_view_resolves_symbol_columns_however_many(#[case] width: usize) {
        let row: Vec<String> = wide_symbol_view(width)
            .query_row("SELECT * FROM Wide", [], |row| {
                (0..width).map(|i| row.get(i)).collect()
            })
            .unwrap();
        assert_eq!(row, vec!["one".to_owned(); width]);
    }

    /// SQLite counts a view's joins against the query reading it, so a view
    /// must leave room: four of the widest joined views, and of any wider
    /// one, join in one query.
    #[rstest]
    #[case::the_most_a_view_joins(15)]
    #[case::past_what_sqlite_joins(64)]
    fn four_views_join_in_one_query(#[case] width: usize) {
        let joined: i64 = wide_symbol_view(width)
            .query_row(
                "SELECT count(*) FROM Wide AS a \
                 JOIN Wide AS b ON a.s0 = b.s0 \
                 JOIN Wide AS c ON a.s0 = c.s0 \
                 JOIN Wide AS d ON a.s0 = d.s0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(joined, 1);
    }

    /// A view that joins its symbol columns lets SQLite find the rows
    /// holding a symbol's text through an index on the stored column, not
    /// by scanning the stored table.
    #[test]
    fn a_joined_view_searches_an_index_on_a_stored_symbol() {
        let connection = wide_symbol_view(1);
        connection
            .execute("CREATE INDEX by_symbol ON _Wide(\"0\")", [])
            .unwrap();
        let plan: Vec<String> = connection
            .prepare("EXPLAIN QUERY PLAN SELECT * FROM Wide WHERE s0 = 'one'")
            .unwrap()
            .query_map([], |row| row.get("detail"))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        // SQLite words the step differently when the index covers the query.
        assert!(
            plan.iter().any(|step| {
                step.starts_with("SEARCH _Wide") && step.contains("INDEX by_symbol")
            }),
            "{plan:?}"
        );
    }

    #[test]
    fn the_plain_layout_refuses_a_symbol_column() {
        struct Named;
        impl Relation for Named {
            type Tuple = (Symbol,);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Named"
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
        let mut connection = Connection::open_in_memory().unwrap();
        let tx = connection.transaction().unwrap();
        let error = Emitter::<Named, ()>::new(Named)
            .emit_sqlite::<false>(&tx, &["name"], true, SqliteLayout::Plain)
            .unwrap_err();
        assert!(
            matches!(&error, Error::SqliteSchema(message) if message.contains("only the dictionary layout stores")),
            "{error}"
        );
    }

    /// A run may write a relation in the layout the previous run did not:
    /// the first write replaces what the relation's own name denotes, table
    /// or view. The plain layout leaves a `_R` behind as an unrelated table,
    /// since a relation named `_R` could own one.
    #[test]
    fn a_relation_rewritten_in_the_other_layout_replaces_its_object() {
        struct Count;
        impl Relation for Count {
            type Tuple = (i32,);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Count"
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
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("count.sqlite");
        let emitter = Emitter::<Count, ()>::new(Count);
        let kinds = |connection: &Connection| -> Vec<(String, String)> {
            connection
                .prepare("SELECT name, type FROM sqlite_master WHERE type IN ('table', 'view') ORDER BY name")
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        };
        for (layout, expected) in [
            (SqliteLayout::Plain, vec![("Count", "table")]),
            (
                SqliteLayout::Dictionary,
                vec![
                    ("Count", "view"),
                    ("_Count", "table"),
                    ("__SymbolTable", "table"),
                ],
            ),
            (
                SqliteLayout::Plain,
                vec![
                    ("Count", "table"),
                    ("_Count", "table"),
                    ("__SymbolTable", "table"),
                ],
            ),
        ] {
            emitter.worker().record(&(1,), &(), 1);
            emitter.worker().publish();
            SqliteWriter::default()
                .write(std::slice::from_ref(&path), layout, |_, tx, reset| {
                    emitter.emit_sqlite::<false>(tx, &["n"], reset, layout)
                })
                .unwrap();
            let expected: Vec<(String, String)> = expected
                .into_iter()
                .map(|(name, kind)| (name.to_owned(), kind.to_owned()))
                .collect();
            assert_eq!(
                kinds(&Connection::open(&path).unwrap()),
                expected,
                "{layout:?}"
            );
        }
    }

    #[test]
    fn nullary_output_records_presence_and_retraction() {
        struct Flag;
        impl Relation for Flag {
            type Tuple = ();
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Flag"
            }

            fn arity(&self) -> usize {
                0
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                *row
            }
        }
        let emitter = Emitter::<Flag, u32>::new(Flag);
        let worker = emitter.worker();
        worker.record(&(), &0, 1);
        worker.record(&(), &1, -1);
        worker.publish();
        let mut connection = Connection::open_in_memory().unwrap();
        let tx = connection.transaction().unwrap();
        emitter
            .emit_sqlite::<true>(&tx, &[], true, SqliteLayout::Plain)
            .unwrap();
        tx.commit().unwrap();
        let mut query = connection
            .prepare("SELECT * FROM Flag ORDER BY __flowlog_timestamp")
            .unwrap();
        let rows = query
            .query_map([], |row| {
                Ok((
                    row.get::<_, i32>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, i32>(2)?,
                ))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows, [(1, 0, 1), (1, 1, 0)]);
    }
}
