//! Loading input sources into a relation's dataflow session.
//!
//! [`Loader`] binds a [`Relation`] to its session and worker partition.
//! Readers supply decoded rows; the loader applies weights, stops at the
//! first error, and names the relation and origin on it. [`decode_put`]
//! decodes a put for a host that stages the row itself.

use std::fs::File;
use std::path::Path;

use differential_dataflow::difference::Semigroup;
use differential_dataflow::input::InputSession;
use timely::progress::Timestamp;

use crate::error::Origin;
use crate::error::Position;
use crate::error::RuntimeError;
use crate::io::Relation;
use crate::io::input::decode::Decode;
#[cfg(feature = "sqlite")]
use crate::io::input::decode::sqlite::ReadSqlite;
use crate::io::input::decode::text::TextRow;
use crate::io::input::reader::Reader;
use crate::io::input::reader::file::FileReader;
use crate::io::input::reader::host::HostReader;
use crate::io::input::reader::ingest;
use crate::io::input::reader::put::PutReader;
use crate::io::input::reader::put::put_row;
#[cfg(feature = "sqlite")]
use crate::io::input::reader::sqlite;

// =============================================================================
// Loader
// =============================================================================

/// The dataflow input a [`Loader`] feeds.
type Session<R, T, D> = InputSession<T, <R as Relation>::Loaded, D>;

/// Loads one worker's share of a relation at the session's current timestamp.
///
/// Every worker receives the same sources and uses fixed worker coordinates.
/// `T` and `D` select the timestamp and update-weight types. Batch execution
/// closes the loader after loading; incremental execution advances and
/// flushes the session between epochs.
///
/// # Panics
///
/// Operations on a closed loader panic, except repeated [`close`](Self::close).
pub struct Loader<R: Relation, T: Timestamp, D: Semigroup + 'static> {
    session: Option<Session<R, T, D>>,
    /// Coordinates used to divide input; `None` disables reading on this
    /// worker.
    partition: Option<(usize, usize)>,
    #[cfg(feature = "sqlite")]
    uses_ord: bool,
}

impl<R: Relation, T: Timestamp, D: Semigroup + 'static> Loader<R, T, D> {
    /// Binds the session to worker `index` among `peers` workers.
    ///
    /// `peers` must be nonzero and `index < peers`. When the program uses
    /// `ord`, worker 0 reads every source as a lone peer and the others
    /// read nothing, so string interning order is independent of worker
    /// count. Pass the same program-wide `uses_ord` to every loader.
    pub fn new(
        session: Session<R, T, D>,
        peers: usize,
        index: usize,
        uses_ord: bool,
    ) -> Result<Self, RuntimeError> {
        if peers == 0 || index >= peers {
            return Err(RuntimeError::InvalidWorker { peers, index });
        }
        let partition = match (uses_ord, index) {
            (false, _) => Some((peers, index)),
            (true, 0) => Some((1, 0)),
            (true, _) => None,
        };
        Ok(Self {
            session: Some(session),
            partition,
            #[cfg(feature = "sqlite")]
            uses_ord,
        })
    }

    /// Loads this worker's share of the file at `path`, applying each row
    /// with weight `diff`.
    ///
    /// Text uses [`Relation::INPUT_DELIMITER`] and
    /// [`Relation::INPUT_HAS_HEADER`]. String cells are preserved verbatim;
    /// numeric and boolean cells ignore surrounding whitespace. Delimiters
    /// and line endings cannot be quoted or escaped.
    ///
    /// A file that cannot be opened, a row that cannot be decoded, or a
    /// read failure stops the load with its error, as a
    /// [`RuntimeError::Load`] naming the relation and `path`. Updates
    /// already applied are not rolled back.
    pub fn load_file(&mut self, path: &Path, diff: D) -> Result<(), RuntimeError>
    where
        R::Tuple: for<'l> Decode<TextRow<'l>>,
    {
        self.read_file(path, diff)
            .map_err(|source| RuntimeError::Load {
                relation: R::NAME,
                origin: Origin::File(path.to_path_buf()),
                source: Box::new(source),
            })
    }

    /// [`load_file`](Self::load_file) before its error is wrapped in
    /// [`RuntimeError::Load`].
    fn read_file(&mut self, path: &Path, diff: D) -> Result<(), RuntimeError>
    where
        R::Tuple: for<'l> Decode<TextRow<'l>>,
    {
        let Some((session, peers, index)) = self.share() else {
            return Ok(());
        };
        validate_delimiter(R::INPUT_DELIMITER)?;
        let file = File::open(path).map_err(RuntimeError::CannotOpen)?;
        let reader = FileReader::open(
            file,
            R::ARITY == 0,
            R::INPUT_DELIMITER,
            R::INPUT_HAS_HEADER,
            peers,
            index,
        )?;
        ingest(reader, |tuple| session.update(R::load(tuple), diff.clone()))
    }

    /// Loads this worker's share of named SQLite columns, applying `diff` to
    /// every row. Input must remain unchanged during loading. Reads stop at
    /// the first database or conversion error, as a [`RuntimeError::Load`]
    /// naming the relation and `path`, without undoing prior updates.
    /// Missing databases are errors and are never created.
    #[cfg(feature = "sqlite")]
    pub fn load_sqlite(
        &mut self,
        path: &Path,
        columns: &[&str],
        diff: D,
    ) -> Result<(), RuntimeError>
    where
        R::Tuple: ReadSqlite,
    {
        let uses_ord = self.uses_ord;
        let Some((session, peers, index)) = self.share() else {
            return Ok(());
        };
        sqlite::read::<R>(path, columns, peers, index, uses_ord, |row| {
            session.update(R::load(row), diff.clone());
        })
        .map_err(|source| RuntimeError::Load {
            relation: R::NAME,
            origin: Origin::Database(path.to_path_buf()),
            source: Box::new(source),
        })
    }

    /// Applies one `put` on its owning worker with weight `diff`. A nullary
    /// relation's fact is a put of empty text.
    ///
    /// `ordinal` is the operation's index in the transaction. Every worker
    /// must receive the same text and ordinal so exactly one applies it.
    ///
    /// A decoding error is returned as a [`RuntimeError::Load`] naming the
    /// relation, with no update applied. Text follows the delimiter rules
    /// of [`load_file`](Self::load_file).
    pub fn load_put(&mut self, text: &str, ordinal: usize, diff: D) -> Result<(), RuntimeError>
    where
        R::Tuple: for<'l> Decode<TextRow<'l>>,
    {
        self.read_put(text, ordinal, diff)
            .map_err(|source| RuntimeError::Load {
                relation: R::NAME,
                origin: Origin::Put,
                source: Box::new(source),
            })
    }

    /// [`load_put`](Self::load_put) before its error is wrapped in
    /// [`RuntimeError::Load`].
    fn read_put(&mut self, text: &str, ordinal: usize, diff: D) -> Result<(), RuntimeError>
    where
        R::Tuple: for<'l> Decode<TextRow<'l>>,
    {
        let Some((session, peers, index)) = self.share() else {
            return Ok(());
        };
        validate_delimiter(R::INPUT_DELIMITER)?;
        let Some(mut reader) = PutReader::open(text, ordinal, R::INPUT_DELIMITER, peers, index)
        else {
            return Ok(());
        };
        if let Some(tuple) = reader.next()? {
            session.update(R::load(tuple), diff);
        }
        Ok(())
    }

    /// Loads this worker's share of typed host rows with weight `diff`.
    ///
    /// Field types select the conversion: integers and booleans keep their
    /// values, strings stay owned or are interned, and floats become
    /// ordered floats. Tuple-valued fields are converted recursively.
    /// Unsupported source and destination pairs fail to compile.
    pub fn load_rows<U>(&mut self, rows: &[U], diff: D) -> Result<(), RuntimeError>
    where
        R::Tuple: Decode<U>,
    {
        let Some((session, peers, index)) = self.share() else {
            return Ok(());
        };
        let Some(reader) = HostReader::open(rows, peers, index) else {
            return Ok(());
        };
        ingest(reader, |tuple| session.update(R::load(tuple), diff.clone())).map_err(|source| {
            RuntimeError::Load {
                relation: R::NAME,
                origin: Origin::Rows,
                source: Box::new(source),
            }
        })
    }

    /// Applies the relation's inline facts on worker zero with weight `one`.
    ///
    /// Each call applies the facts again; this method does not track whether
    /// they have already been loaded.
    pub fn inline_facts(&mut self, one: D) {
        let Some((session, _, 0)) = self.share() else {
            return;
        };
        for tuple in R::facts() {
            session.update(R::load(tuple), one.clone());
        }
    }

    /// Advances the timestamp for subsequent updates.
    ///
    /// Call [`flush`](Self::flush) before waiting for dataflow progress.
    ///
    /// # Panics
    ///
    /// Panics if the current timestamp is not less than or equal to `t`.
    pub fn advance_to(&mut self, t: T) {
        self.session().advance_to(t);
    }

    /// Sends buffered updates and publishes the session's timestamp.
    pub fn flush(&mut self) {
        self.session().flush();
    }

    /// Flushes pending updates and releases the input handle.
    ///
    /// Repeated calls have no effect. This does not wait for dataflow
    /// completion.
    pub fn close(&mut self) {
        if let Some(session) = self.session.take() {
            session.close();
        }
    }

    /// The session and this worker's `(peers, index)`, or `None` when the
    /// worker reads nothing.
    ///
    /// # Panics
    ///
    /// Panics if the session is already closed, on every worker: a load
    /// after close is a bug whether or not this worker would have read.
    fn share(&mut self) -> Option<(&mut Session<R, T, D>, usize, usize)> {
        let partition = self.partition;
        let session = self.session();
        partition.map(|(peers, index)| (session, peers, index))
    }

    /// # Panics
    ///
    /// Panics if the session is already closed.
    fn session(&mut self) -> &mut Session<R, T, D> {
        self.session
            .as_mut()
            .unwrap_or_else(|| panic!("relation `{}`: loaded after close", R::NAME))
    }
}

/// Rejects delimiter bytes that could split a UTF-8 character.
fn validate_delimiter(delimiter: u8) -> Result<(), RuntimeError> {
    if !delimiter.is_ascii() {
        return Err(RuntimeError::InvalidDelimiter { delimiter });
    }
    Ok(())
}

/// Rejects a put's `text` that holds a `\n`, where a file's reader ends a
/// line: no line it gives holds one.
fn validate_line(text: &str) -> Result<(), RuntimeError> {
    // Decoded, the `\n` would stay in a string cell. A `\r` is data, even
    // at the end: the reader strips one before the `\n`, so a line of a
    // file can end in another.
    if text.contains('\n') {
        return Err(RuntimeError::LineTerminator {
            at: Position::Put,
            text: text.to_owned(),
        });
    }
    Ok(())
}

// =============================================================================
// Host-staged puts
// =============================================================================

/// Decodes `text` into `T` as [`Loader::load_put`] decodes a put of `R`:
/// cells split at [`Relation::INPUT_DELIMITER`], each parsed as its
/// column's type.
///
/// For a host that stages rows itself before any loader runs. `T` is the
/// host's row, not necessarily [`Relation::Tuple`]: a `String` column
/// stays a string rather than an interned symbol. `text` is one line
/// without its terminator, as a file's reader gives it: a `\r` in it,
/// even at its end, is a cell's data.
///
/// # Errors
///
/// Returns a [`RuntimeError::Load`] naming the relation, from
/// [`Origin::Put`], if its delimiter is not ASCII, `text` holds a `\n`,
/// or `text` is not a row of `T`.
pub fn decode_put<R: Relation, T>(text: &str) -> Result<T, RuntimeError>
where
    T: for<'l> Decode<TextRow<'l>>,
{
    validate_delimiter(R::INPUT_DELIMITER)
        .and_then(|()| validate_line(text))
        .and_then(|()| T::decode(&put_row(text, R::INPUT_DELIMITER)))
        .map_err(|source| RuntimeError::Load {
            relation: R::NAME,
            origin: Origin::Put,
            source: Box::new(source),
        })
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::fs;
    use std::rc::Rc;

    use ordered_float::OrderedFloat;
    use rstest::rstest;

    use super::*;
    use crate::intern::Symbol;
    use crate::intern::intern;
    use crate::io::input::decode::typed::DecodeField;

    type Ts = u32;
    type Diff = i32;

    struct Numbers<const DELIMITER: u8 = b'\t'>;

    impl<const DELIMITER: u8> Relation for Numbers<DELIMITER> {
        const NAME: &'static str = "Numbers";
        const INPUT_DELIMITER: u8 = DELIMITER;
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

    struct Mixed<const HAS_HEADER: bool = false>;

    impl<const HAS_HEADER: bool> Relation for Mixed<HAS_HEADER> {
        const NAME: &'static str = "Mixed";
        const INPUT_DELIMITER: u8 = b',';
        const INPUT_HAS_HEADER: bool = HAS_HEADER;
        const OUTPUT_DELIMITER: u8 = b'|';
        const ARITY: usize = 4;
        type Tuple = (i32, Symbol, bool, OrderedFloat<f64>);
        type Loaded = Self::Tuple;
        type Stored = Self::Tuple;

        fn load(row: Self::Tuple) -> Self::Loaded {
            row
        }

        fn restore(row: &Self::Stored) -> Self::Tuple {
            *row
        }
    }

    struct Flagged<const DELIMITER: u8 = b'\t'>;

    impl<const DELIMITER: u8> Relation for Flagged<DELIMITER> {
        const NAME: &'static str = "Flagged";
        const INPUT_DELIMITER: u8 = DELIMITER;
        const ARITY: usize = 0;
        type Tuple = ();
        type Loaded = Self::Tuple;
        type Stored = Self::Tuple;

        fn load(row: Self::Tuple) -> Self::Loaded {
            row
        }

        fn restore(row: &Self::Stored) -> Self::Tuple {
            *row
        }
    }

    struct WithFacts<const DELIMITER: u8 = b'\t'>;

    impl<const DELIMITER: u8> Relation for WithFacts<DELIMITER> {
        const NAME: &'static str = "WithFacts";
        const INPUT_DELIMITER: u8 = DELIMITER;
        const ARITY: usize = 2;
        type Tuple = (i32, Symbol);
        type Loaded = Self::Tuple;
        type Stored = Self::Tuple;

        fn load(row: Self::Tuple) -> Self::Loaded {
            row
        }

        fn restore(row: &Self::Stored) -> Self::Tuple {
            *row
        }

        fn facts() -> impl IntoIterator<Item = Self::Tuple> {
            [(1, intern("a")), (2, intern("b"))]
        }
    }

    /// Loads its two columns the other way around, with a fact of its own.
    struct Reordered;

    impl Relation for Reordered {
        const NAME: &'static str = "Reordered";
        const INPUT_DELIMITER: u8 = b',';
        const ARITY: usize = 2;
        type Tuple = (i32, Symbol);
        type Loaded = (Symbol, i32);
        type Stored = Self::Tuple;

        fn load(row: Self::Tuple) -> Self::Loaded {
            (row.1, row.0)
        }

        fn restore(row: &Self::Stored) -> Self::Tuple {
            *row
        }

        fn facts() -> impl IntoIterator<Item = Self::Tuple> {
            [(3, intern("c"))]
        }
    }

    /// A slot that cannot decode text at all, only host rows: no
    /// `Decode<TextRow>` impl exists for it anywhere.
    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Hash)]
    struct HostOnlySlot {
        a: i32,
        b: Symbol,
    }

    impl Decode<(i32, String)> for HostOnlySlot {
        fn decode(record: &(i32, String)) -> Result<Self, RuntimeError> {
            Ok(Self {
                a: i32::decode_field(&record.0),
                b: Symbol::decode_field(&record.1),
            })
        }
    }

    struct HostOnly;

    impl Relation for HostOnly {
        const NAME: &'static str = "HostOnly";
        const ARITY: usize = 2;
        type Tuple = HostOnlySlot;
        type Loaded = Self::Tuple;
        type Stored = Self::Tuple;

        fn load(row: Self::Tuple) -> Self::Loaded {
            row
        }

        fn restore(row: &Self::Stored) -> Self::Tuple {
            row.clone()
        }
    }

    /// Inspect one loader's updates in a local dataflow. Its input
    /// partition can model any worker without starting the other workers.
    fn deliveries<R>(
        peers: usize,
        index: usize,
        uses_ord: bool,
        drive: impl FnOnce(&mut Loader<R, Ts, Diff>) + Send + Sync + 'static,
    ) -> Vec<(R::Loaded, Diff)>
    where
        R: Relation + 'static,
        R::Loaded: Send,
    {
        timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut session: InputSession<Ts, R::Loaded, Diff> = InputSession::new();
            let probe = worker.dataflow::<Ts, _, _>(|scope| {
                let seen = Rc::clone(&seen);
                // Differential's `probe` hands the collection back beside
                // the handle; only the handle may leave the scope.
                let (probe, _) = session
                    .to_collection(scope)
                    .inspect(move |(tuple, _, diff)| {
                        seen.borrow_mut().push((tuple.clone(), *diff));
                    })
                    .probe();
                probe
            });
            let mut loader =
                Loader::<R, Ts, Diff>::new(session, peers, index, uses_ord).expect("valid worker");
            drive(&mut loader);
            loader.advance_to(1);
            loader.flush();
            worker.step_while(|| probe.less_than(&1));
            loader.close();
            let mut out = seen.take();
            out.sort();
            out
        })
    }

    /// The relation, origin, and underlying error of a `Load` error.
    fn load_parts(error: RuntimeError) -> (&'static str, Origin, RuntimeError) {
        match error {
            RuntimeError::Load {
                relation,
                origin,
                source,
            } => (relation, origin, *source),
            other => panic!("expected a Load error, got {other:?}"),
        }
    }

    #[test]
    fn load_rows_decodes_and_applies_with_the_given_weight() {
        let got = deliveries::<Mixed<true>>(1, 0, false, |loader| {
            let rows = vec![
                (1, "a".to_string(), true, 0.5),
                (2, "b".to_string(), false, 1.5),
            ];
            loader.load_rows(&rows, 3).expect("host rows");
        });
        assert_eq!(
            got,
            vec![
                ((1, intern("a"), true, OrderedFloat(0.5)), 3),
                ((2, intern("b"), false, OrderedFloat(1.5)), 3),
            ]
        );
    }

    #[test]
    fn typed_rows_do_not_validate_text_delimiters() {
        let got = deliveries::<Numbers<0xFF>>(1, 0, false, |loader| {
            loader.load_rows(&[(7,)], 2).expect("host rows");
        });
        assert_eq!(got, vec![((7,), 2)]);
    }

    #[rstest]
    #[case(0, false, vec![((1,), 2), ((3,), -3)])]
    #[case(1, false, vec![((2,), 2), ((4,), -3)])]
    #[case(0, true, vec![((1,), 2), ((2,), 2), ((3,), -3), ((4,), -3)])]
    #[case(1, true, vec![])]
    fn load_rows_partitions_each_batch_with_its_own_weight(
        #[case] index: usize,
        #[case] uses_ord: bool,
        #[case] expected: Vec<((i32,), i32)>,
    ) {
        let got = deliveries::<Numbers>(2, index, uses_ord, |loader| {
            loader.load_rows(&[(1,), (2,)], 2).expect("insert batch");
            loader.load_rows(&[(3,), (4,)], -3).expect("retract batch");
        });
        assert_eq!(got, expected);
    }

    #[rstest]
    #[case(0, &[])]
    #[case(1, &[])]
    #[case(0, &[(7,)])]
    fn an_empty_host_partition_applies_nothing(
        #[case] index: usize,
        #[case] rows: &'static [(i32,)],
    ) {
        let got = deliveries::<Numbers>(2, index, false, move |loader| {
            loader.load_rows(rows, -1).expect("host rows");
        });
        assert!(got.is_empty());
    }

    /// A row that cannot be decoded stops the load with its coordinates;
    /// the rows before it stay applied and the rows after it are not read.
    #[test]
    fn load_file_stops_at_a_refused_row_after_the_rows_before_it() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.csv");
        fs::write(&path, b"1,a,true,0.5\n2,b,maybe,0.5\n3,c,false,1.5\n").expect("write");
        let got = deliveries::<Mixed>(1, 0, false, move |loader| {
            let error = loader.load_file(&path, 1).expect_err("maybe is not a bool");
            let (relation, origin, source) = load_parts(error);
            assert_eq!((relation, origin), ("Mixed", Origin::File(path.clone())));
            assert!(matches!(
                source,
                RuntimeError::Malformed {
                    at: Position::Line(2),
                    column: 2,
                    ..
                }
            ));
        });
        assert_eq!(got, vec![((1, intern("a"), true, OrderedFloat(0.5)), 1)]);
    }

    /// A row with cells past the relation's arity is refused, not read down
    /// to the arity.
    #[test]
    fn load_file_refuses_a_row_with_extra_columns() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.csv");
        fs::write(&path, b"1,a,true,0.5,extra\n").expect("write");
        let got = deliveries::<Mixed>(1, 0, false, move |loader| {
            let error = loader.load_file(&path, 1).expect_err("five cells");
            assert!(matches!(
                load_parts(error).2,
                RuntimeError::ExtraColumns {
                    at: Position::Line(1),
                    expected: 4,
                }
            ));
        });
        assert!(got.is_empty());
    }

    #[test]
    fn a_missing_file_is_an_error_that_loads_nothing() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("missing.csv");
        let updates = deliveries::<Numbers>(1, 0, false, move |loader| {
            let error = loader.load_file(&path, 1).expect_err("missing file");
            let (relation, origin, source) = load_parts(error);
            assert_eq!((relation, origin), ("Numbers", Origin::File(path.clone())));
            assert!(matches!(source, RuntimeError::CannotOpen(_)));
        });
        assert!(updates.is_empty());
    }

    #[rstest]
    #[case(Numbers::<0x80>, 0x80)]
    #[case(Numbers::<0xA9>, 0xA9)]
    #[case(Numbers::<0xFF>, 0xFF)]
    fn invalid_delimiters_are_rejected_before_opening_a_file<R: Relation<Tuple = (i32,)>>(
        #[case] _relation: R,
        #[case] delimiter: u8,
    ) {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("missing.csv");
        let mut loader =
            Loader::<R, Ts, Diff>::new(InputSession::new(), 1, 0, false).expect("loader");
        let error = loader.load_file(&path, 1).expect_err("invalid delimiter");
        assert!(matches!(
            load_parts(error).2,
            RuntimeError::InvalidDelimiter { delimiter: actual } if actual == delimiter
        ));
    }

    #[test]
    fn a_line_that_is_not_utf8_stops_the_load_after_the_rows_before_it() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.csv");
        fs::write(&path, b"1\n\xFF\n").expect("write");
        let updates = deliveries::<Numbers>(1, 0, false, move |loader| {
            let error = loader.load_file(&path, 1).expect_err("invalid UTF-8");
            assert!(matches!(
                load_parts(error).2,
                RuntimeError::NotUtf8 {
                    at: Position::Line(2)
                }
            ));
        });
        assert_eq!(updates, vec![((1,), 1)]);
    }

    #[test]
    fn load_file_uses_the_relations_nullary_arity() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.csv");
        fs::write(&path, b"\n").expect("write");
        let got = deliveries::<Flagged>(1, 0, false, move |loader| {
            loader.load_file(&path, 1).expect("file");
        });
        assert_eq!(got, vec![((), 1)]);
    }

    #[test]
    fn the_relations_header_setting_skips_the_first_line_of_each_file() {
        let dir = tempfile::tempdir().expect("temp dir");
        let csv = dir.path().join("rows.csv");
        let with_header = dir.path().join("with_header.csv");
        fs::write(&csv, b"8,header,true,8.5\n1,a,true,0.5\n").expect("write csv");
        fs::write(&with_header, b"9,header,true,9.5\n2,b,false,1.5\n").expect("write header");

        let got = deliveries::<Mixed<true>>(1, 0, false, move |loader| {
            loader.load_file(&csv, 1).expect("csv");
            loader.load_file(&with_header, 2).expect("header");
        });
        assert_eq!(
            got,
            vec![
                ((1, intern("a"), true, OrderedFloat(0.5)), 1),
                ((2, intern("b"), false, OrderedFloat(1.5)), 2),
            ]
        );
    }

    #[rstest]
    #[case(0, false, vec![1, 2])]
    #[case(1, false, vec![3, 4])]
    #[case(0, true, vec![1, 2, 3, 4])]
    #[case(1, true, vec![])]
    fn loads_use_the_worker_settings_from_construction(
        #[case] index: usize,
        #[case] uses_ord: bool,
        #[case] expected: Vec<i32>,
    ) {
        let got = deliveries::<WithFacts>(2, index, uses_ord, |loader| {
            let rows = [
                (1, "a".to_string()),
                (2, "b".to_string()),
                (3, "c".to_string()),
                (4, "d".to_string()),
            ];
            loader.load_rows(&rows, 1).expect("host rows");
        });
        assert_eq!(
            got.into_iter().map(|((n, _), _)| n).collect::<Vec<_>>(),
            expected
        );
    }

    #[test]
    fn ord_loads_the_whole_file_on_worker_zero() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.csv");
        fs::write(&path, b"1,a\n2,b\n").expect("write");
        let got = deliveries::<WithFacts<b','>>(4, 0, true, move |loader| {
            loader.load_file(&path, 1).expect("file");
        });
        assert_eq!(got, vec![((1, intern("a")), 1), ((2, intern("b")), 1)]);
    }

    #[test]
    fn ord_skips_other_workers_before_opening_a_reader() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.csv");
        fs::write(&path, b"\xFF\n\xFF\n").expect("write");
        let got = deliveries::<WithFacts<0xA9>>(2, 1, true, move |loader| {
            // An invalid delimiter fails at open, even for an empty byte range.
            loader.load_file(&path, 1).expect("no reader opened");
            loader.load_put("invalid", 1, 1).expect("no reader opened");
            loader.inline_facts(1);
        });
        assert!(got.is_empty());
    }

    #[test]
    fn ord_applies_every_put_on_worker_zero() {
        let got = deliveries::<WithFacts>(4, 0, true, |loader| {
            loader.load_put("1\ta", 3, 1).expect("put");
        });
        assert_eq!(got, vec![((1, intern("a")), 1)]);
    }

    #[rstest]
    #[case(0, 0, false)]
    #[case(0, 0, true)]
    #[case(2, 2, false)]
    #[case(2, 3, true)]
    fn invalid_worker_coordinates_are_rejected(
        #[case] peers: usize,
        #[case] index: usize,
        #[case] uses_ord: bool,
    ) {
        let result = Loader::<Mixed, Ts, Diff>::new(InputSession::new(), peers, index, uses_ord);
        assert!(matches!(result,
            Err(RuntimeError::InvalidWorker { peers: actual_peers, index: actual_index })
                if actual_peers == peers && actual_index == index
        ));
    }

    /// A file, host rows, a put, and an inline fact all give rows as
    /// declared, and each reaches the dataflow as the relation loads it.
    /// SQLite input goes through the same call and is not repeated here.
    #[test]
    fn a_text_or_host_source_loads_a_row_as_the_relation_holds_it() {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.csv");
        fs::write(&path, b"4,d\n").expect("write");
        let file = deliveries::<Reordered>(1, 0, false, move |loader| {
            loader.load_file(&path, 1).expect("file");
        });
        assert_eq!(file, vec![((intern("d"), 4), 1)]);

        let rows = deliveries::<Reordered>(1, 0, false, |loader| {
            loader
                .load_rows(&[(1, "a".to_string())], 1)
                .expect("host rows");
        });
        assert_eq!(rows, vec![((intern("a"), 1), 1)]);

        let put = deliveries::<Reordered>(1, 0, false, |loader| {
            loader.load_put("2,b", 0, -1).expect("put");
        });
        assert_eq!(put, vec![((intern("b"), 2), -1)]);

        let facts = deliveries::<Reordered>(1, 0, false, |loader| loader.inline_facts(1));
        assert_eq!(facts, vec![((intern("c"), 3), 1)]);
    }

    #[test]
    fn load_put_applies_the_owned_tuple() {
        let got = deliveries::<Mixed<true>>(1, 0, false, |loader| {
            loader.load_put("7,z,true,2.5", 0, -1).expect("put");
        });
        assert_eq!(got, vec![((7, intern("z"), true, OrderedFloat(2.5)), -1)]);
    }

    #[test]
    fn a_refused_put_is_the_calls_error() {
        let got = deliveries::<Mixed>(1, 0, false, |loader| {
            let err = loader
                .load_put("x,z,true,2.5", 0, 1)
                .expect_err("x is not i32");
            let (relation, origin, source) = load_parts(err);
            assert_eq!((relation, origin), ("Mixed", Origin::Put));
            assert!(
                matches!(
                    source,
                    RuntimeError::Malformed {
                        at: Position::Put,
                        column: 0,
                        ..
                    }
                ),
                "got: {source}"
            );
        });
        assert!(got.is_empty());
    }

    #[test]
    fn a_non_owner_does_not_decode_a_put() {
        let updates = deliveries::<Numbers>(2, 0, false, |loader| {
            loader
                .load_put("invalid", 1, 1)
                .expect("not this worker's put");
        });
        assert!(updates.is_empty());
    }

    #[rstest]
    #[case(0)]
    #[case(1)]
    fn text_puts_validate_delimiters_before_selecting_the_owner(#[case] index: usize) {
        let mut loader =
            Loader::<Flagged<0xA9>, Ts, Diff>::new(InputSession::new(), 2, index, false)
                .expect("loader");
        let error = loader.load_put("", 0, 1).expect_err("invalid delimiter");
        assert!(matches!(
            load_parts(error).2,
            RuntimeError::InvalidDelimiter { delimiter: 0xA9 }
        ));
    }

    /// A nullary relation's fact is a put of empty text: the owner of each
    /// ordinal applies it with the weight given.
    #[test]
    fn an_empty_put_asserts_a_nullary_fact() {
        let got = deliveries::<Flagged>(1, 0, false, |loader| {
            loader.load_put("", 0, 1).expect("fact");
            loader.load_put("", 1, -1).expect("fact");
        });
        assert_eq!(got, vec![((), -1), ((), 1)]);
    }

    /// An empty put on a relation with columns is refused at its first
    /// column: the empty text is one empty cell, which no column type
    /// accepts.
    #[test]
    fn an_empty_put_on_a_relation_with_columns_is_refused() {
        let got = deliveries::<Numbers>(1, 0, false, |loader| {
            let err = load_parts(loader.load_put("", 0, 1).expect_err("no columns")).2;
            assert!(
                matches!(
                    &err,
                    RuntimeError::Malformed { at: Position::Put, column: 0, value, .. }
                        if value.is_empty()
                ),
                "got: {err}"
            );
        });
        assert!(got.is_empty());
    }

    /// A host's row keeps a string column as a `String`, and its cells
    /// split at the relation's delimiter, here `,`.
    #[test]
    fn decode_put_gives_the_hosts_row() {
        let row = decode_put::<Mixed, (i32, String, bool, f64)>("7,z,true,2.5").expect("row");
        assert_eq!(row, (7, "z".to_owned(), true, 2.5));
    }

    #[test]
    fn decode_put_names_the_relation_of_a_refused_row() {
        let error = decode_put::<Mixed, (i32, String, bool, f64)>("x,z,true,2.5")
            .expect_err("x is not i32");
        let (relation, origin, source) = load_parts(error);
        assert_eq!((relation, origin), ("Mixed", Origin::Put));
        assert!(
            matches!(
                source,
                RuntimeError::Malformed {
                    at: Position::Put,
                    column: 0,
                    ..
                }
            ),
            "got: {source}"
        );
    }

    #[test]
    fn decode_put_refuses_a_non_ascii_delimiter() {
        let error = decode_put::<Flagged<0xA9>, ()>("").expect_err("invalid delimiter");
        assert!(matches!(
            load_parts(error),
            (
                "Flagged",
                Origin::Put,
                RuntimeError::InvalidDelimiter { delimiter: 0xA9 }
            )
        ));
    }

    /// A put's text is one line without its terminator, as a file's reader
    /// gives it. Text holding a `\n` is refused, rather than decoded with
    /// the `\n` in its last cell.
    // Cases: text.
    #[rstest]
    #[case::newline("1\ta\n")]
    #[case::crlf("1\ta\r\n")]
    #[case::two_lines("1\ta\nb")]
    fn decode_put_refuses_text_holding_a_line_terminator(#[case] text: &str) {
        let error = decode_put::<WithFacts, (i32, String)>(text).expect_err("a line terminator");
        let (relation, origin, source) = load_parts(error);
        assert_eq!((relation, origin), ("WithFacts", Origin::Put));
        assert!(
            matches!(
                &source,
                RuntimeError::LineTerminator { at: Position::Put, text: refused } if refused == text
            ),
            "got: {source}"
        );
    }

    /// A `\r` is a cell's data in a put, even at its end, as it is in the
    /// line a file's reader gives: the reader strips one `\r` before the
    /// `\n`, so a file holding `1\ta\r\r\n` gives the line `1\ta\r`.
    // Cases: the file's bytes, the line its reader gives, that line's cell.
    #[rstest]
    #[case::inside(b"1\ta\rb\n", "1\ta\rb", "a\rb")]
    #[case::at_the_end(b"1\ta\r\r\n", "1\ta\r", "a\r")]
    fn decode_put_keeps_a_carriage_return_as_a_file_does(
        #[case] content: &[u8],
        #[case] line: &str,
        #[case] cell: &str,
    ) {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("rows.tsv");
        fs::write(&path, content).expect("write");
        let file = deliveries::<WithFacts>(1, 0, false, move |loader| {
            loader.load_file(&path, 1).expect("file");
        });
        assert_eq!(file, vec![((1, intern(cell)), 1)]);

        let row = decode_put::<WithFacts, (i32, String)>(line).expect("row");
        assert_eq!(row, (1, cell.to_owned()));
    }

    #[test]
    fn facts_apply_on_worker_zero_only() {
        let on_zero = deliveries::<WithFacts>(2, 0, false, |loader| loader.inline_facts(2));
        assert_eq!(on_zero, vec![((1, intern("a")), 2), ((2, intern("b")), 2)]);

        let on_one = deliveries::<WithFacts>(2, 1, false, |loader| loader.inline_facts(2));
        assert!(on_one.is_empty());
    }

    #[test]
    fn a_slot_that_cannot_decode_text_still_loads_host_rows() {
        let got = deliveries::<HostOnly>(1, 0, false, |loader| {
            let rows = vec![(7, "a".to_string()), (8, "b".to_string())];
            loader.load_rows(&rows, 1).expect("host rows");
        });
        assert_eq!(
            got,
            vec![
                (
                    HostOnlySlot {
                        a: 7,
                        b: intern("a")
                    },
                    1
                ),
                (
                    HostOnlySlot {
                        a: 8,
                        b: intern("b")
                    },
                    1
                ),
            ]
        );
    }

    #[test]
    fn batch_close_flushes_pending_updates_and_releases_the_input() {
        timely::execute_directly(|worker| {
            let updates = Rc::new(RefCell::new(Vec::new()));
            let mut session = InputSession::<Ts, (i32,), Diff>::new();
            let probe = worker.dataflow::<Ts, _, _>(|scope| {
                let updates = Rc::clone(&updates);
                let (probe, _) = session
                    .to_collection(scope)
                    .inspect(move |update| updates.borrow_mut().push(*update))
                    .probe();
                probe
            });
            let mut loader =
                Loader::<Numbers, Ts, Diff>::new(session, 1, 0, false).expect("loader");
            loader.load_rows(&[(7,)], 3).expect("rows");
            loader.close();
            worker.step_while(|| !probe.done());
            assert_eq!(*updates.borrow(), vec![((7,), 0, 3)]);
        });
    }

    #[test]
    fn incremental_updates_use_the_current_epoch_and_publish_on_flush() {
        timely::execute_directly(|worker| {
            let updates = Rc::new(RefCell::new(Vec::new()));
            let mut session = InputSession::<Ts, (i32,), Diff>::new();
            let probe = worker.dataflow::<Ts, _, _>(|scope| {
                let updates = Rc::clone(&updates);
                let (probe, _) = session
                    .to_collection(scope)
                    .inspect(move |update| updates.borrow_mut().push(*update))
                    .probe();
                probe
            });
            let mut loader =
                Loader::<Numbers, Ts, Diff>::new(session, 1, 0, false).expect("loader");
            loader.load_rows(&[(7,)], 1).expect("initial rows");
            loader.advance_to(1);
            loader.flush();
            worker.step_while(|| probe.less_than(&1));
            assert_eq!(*updates.borrow(), vec![((7,), 0, 1)]);

            loader.load_rows(&[(7,)], -1).expect("retraction");
            loader.load_rows(&[(8,)], 1).expect("insertion");
            loader.advance_to(2);
            loader.flush();
            worker.step_while(|| probe.less_than(&2));
            assert_eq!(
                *updates.borrow(),
                vec![((7,), 0, 1), ((7,), 1, -1), ((8,), 1, 1)]
            );
            loader.close();
        });
    }

    #[test]
    fn close_is_idempotent() {
        let mut loader =
            Loader::<Mixed, Ts, Diff>::new(InputSession::new(), 1, 0, false).expect("valid worker");
        loader.close();
        loader.close();
    }

    #[rstest]
    #[case(0, false)]
    #[case(1, true)]
    #[should_panic(expected = "relation `Mixed`: loaded after close")]
    fn a_closed_loader_refuses_to_load_even_when_excluded(
        #[case] index: usize,
        #[case] uses_ord: bool,
    ) {
        let mut loader = Loader::<Mixed, Ts, Diff>::new(InputSession::new(), 2, index, uses_ord)
            .expect("valid worker");
        loader.close();
        loader.inline_facts(1);
    }
}
