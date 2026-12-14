//! Shared output collection and consumption for one relation.
//!
//! [`Emitter`] owns published batches and independent size reports.
//! [`Worker`] buffers inspected updates locally and publishes at an engine
//! boundary. Writers consume the same batches as typed library results.

use std::cell::RefCell;
use std::convert::Infallible;
use std::fmt;
use std::fmt::Debug;
use std::io;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;

use rayon::iter::IntoParallelRefMutIterator;
use rayon::iter::ParallelIterator;
#[cfg(feature = "sqlite")]
use rusqlite::Transaction;

#[cfg(feature = "sqlite")]
use crate::error::RuntimeError;
use crate::io::Relation;
#[cfg(feature = "sqlite")]
use crate::io::SqliteLayout;
#[cfg(feature = "sqlite")]
use crate::io::output::encode::sqlite::EncodeField;
#[cfg(feature = "sqlite")]
use crate::io::output::encode::sqlite::SqliteTable;
use crate::io::output::sort;
use crate::io::output::writer::Writer;
use crate::io::output::writer::file::FileWriter;
use crate::io::output::writer::host::HostResult;
use crate::io::output::writer::host::HostWriter;
#[cfg(feature = "sqlite")]
use crate::io::output::writer::sqlite::TableWriter;
use crate::io::output::writer::stdout::StdoutWriter;

type Updates<D, T> = Vec<(D, T, i32)>;

// =============================================================================
// Emitter
// =============================================================================

/// Collects and emits one relation independently of engine scheduling.
///
/// Clones share published updates and counts. Every worker must publish after
/// its dataflow has completed the requested time. The engine must then exclude
/// publication until consumption finishes; this type does not advance epochs
/// or wait on probes or barriers.
///
/// # Panics
///
/// Operations on shared state panic if a previous operation poisoned its lock.
pub struct Emitter<R: Relation, T> {
    state: Arc<State<R, T>>,
}

impl<R: Relation, T> Emitter<R, T> {
    /// Starts `relation` with no rows and no count change.
    pub fn new(relation: R) -> Self {
        Self {
            state: Arc::new(State {
                relation,
                shared: Mutex::new(Shared {
                    published: Vec::new(),
                    spare: Vec::new(),
                    size: 0,
                }),
            }),
        }
    }
}

impl<R: Relation, T> Emitter<R, T> {
    /// Creates a worker-local producer. Clone it for an inspection closure.
    pub fn worker(&self) -> Worker<R, T> {
        Worker {
            emitter: self.clone(),
            local: Rc::new(RefCell::new(Vec::new())),
        }
    }

    /// Adds `delta` to the count change of the epoch in progress,
    /// independently of retained rows.
    pub fn record_size(&self, delta: i32) {
        self.shared().size += delta;
    }

    /// Returns the count change recorded since the last take and resets it,
    /// so an epoch that recorded no change takes zero.
    pub fn take_size(&self) -> i32 {
        std::mem::take(&mut self.shared().size)
    }

    /// Takes the batch count, clamping a negative count to zero.
    pub fn batch_size(&self) -> usize {
        self.take_size().max(0) as usize
    }

    /// Takes the count change and writes it on stdout as the change at
    /// `time`, the epoch whose updates were recorded.
    pub fn emit_size(&self, time: &T) -> io::Result<()>
    where
        T: Debug,
    {
        StdoutWriter::write_size(self.relation().name(), time, self.take_size())
    }

    fn relation(&self) -> &R {
        &self.state.relation
    }

    fn shared(&self) -> MutexGuard<'_, Shared<R::Tuple, T>> {
        self.state.shared.lock().expect("output buffer poisoned")
    }
}

// Sorting batches on Rayon's pool requires transferable rows and timestamps,
// and a relation its lanes can share to compare them.
impl<R: Relation + Sync, T: Send> Emitter<R, T>
where
    R::Tuple: Send,
{
    /// Consumes published updates into the inferred host result.
    ///
    /// Batch vectors follow declared ordering and limits. `INCREMENTAL`
    /// vectors hold `(row, weight)` pairs in publication order, bypassing
    /// ordering and limits. Owned fields move into the returned vector.
    /// Nullary results are a `bool` presence flag in batch mode and an `i32`
    /// net weight in incremental mode; neither uses ordering or limits.
    pub fn emit_host<const INCREMENTAL: bool, S: HostResult>(&self) -> S
    where
        HostWriter<S>: Writer<R, T, INCREMENTAL, Output = S, Error = Infallible>,
    {
        let relation = self.relation();
        let mut shared = self.shared();
        let ordered = !INCREMENTAL && relation.arity() > 0;
        let capacity = if relation.arity() == 0 {
            0
        } else {
            let rows = shared.published.iter().map(Vec::len).sum();
            if ordered && relation.is_ordered() {
                relation.limit().map_or(rows, |limit| limit.min(rows))
            } else {
                rows
            }
        };
        Self::emit::<_, INCREMENTAL>(
            relation,
            &mut shared,
            ordered,
            HostWriter::new(S::with_capacity(capacity)),
        )
        .unwrap_or_else(|never| match never {})
    }

    /// Writes published rows to stdout in declared output order, retaining
    /// timestamps and signed weights. A sink error discards remaining rows.
    pub fn emit_stdout(&self) -> io::Result<()>
    where
        StdoutWriter: Writer<R, T, Output = (), Error = io::Error>,
    {
        let relation = self.relation();
        let writer = StdoutWriter::new(relation.name(), relation.arity());
        Self::emit::<_, false>(relation, &mut self.shared(), true, writer)
    }

    /// Creates or truncates a file and consumes published rows into it,
    /// separating columns with [`Relation::output_delimiter`].
    ///
    /// Incremental rows include signed weights. Unordered, non-nullary output
    /// formats bounded waves in parallel. A write or flush error may leave a
    /// partial file; a create error leaves the published rows untouched.
    pub fn emit_file<const INCREMENTAL: bool>(&self, path: &Path) -> io::Result<()>
    where
        FileWriter: Writer<R, T, INCREMENTAL, Output = (), Error = io::Error>,
    {
        let relation = self.relation();
        let writer = FileWriter::create(path, relation.output_delimiter(), relation.arity())?;
        Self::emit::<_, INCREMENTAL>(relation, &mut self.shared(), true, writer)
    }

    /// Consumes rows into a table within the supplied transaction. `reset`
    /// replaces that table, preserving other tables. In the dictionary
    /// `layout` a symbol column stores ids, which the database's symbol
    /// table resolves; the plain layout cannot store one. Batch output obeys
    /// ordering and limits; incremental history preserves every change with
    /// its logical timestamp and an insertion flag. Weights other than +/-1
    /// are rejected. The caller commits the transaction after all relations.
    /// Failure consumes buffered rows, so the caller must stop execution.
    #[cfg(feature = "sqlite")]
    pub fn emit_sqlite<const INCREMENTAL: bool>(
        &self,
        transaction: &Transaction<'_>,
        columns: &[&str],
        reset: bool,
        layout: SqliteLayout,
    ) -> Result<(), RuntimeError>
    where
        R: SqliteTable,
        T: EncodeField,
    {
        let relation = self.relation();
        let writer = TableWriter::new::<INCREMENTAL>(
            relation.name(),
            transaction,
            relation.schema(columns)?,
            reset,
            layout,
        )?;
        Self::emit::<_, INCREMENTAL>(relation, &mut self.shared(), !INCREMENTAL, writer)
    }

    fn emit<W, const INCREMENTAL: bool>(
        relation: &R,
        shared: &mut Shared<R::Tuple, T>,
        ordered: bool,
        mut writer: W,
    ) -> Result<W::Output, W::Error>
    where
        W: Writer<R, T, INCREMENTAL>,
    {
        if ordered && relation.is_ordered() {
            Self::drain(relation, shared, |row| writer.write_row(row))?;
        } else {
            let result = writer.write_batch(&mut shared.published);
            shared.recycle();
            result?;
        }
        writer.finish()
    }

    #[inline]
    fn drain<E>(
        relation: &R,
        shared: &mut Shared<R::Tuple, T>,
        mut sink: impl FnMut((R::Tuple, T, i32)) -> Result<(), E>,
    ) -> Result<(), E> {
        let result = (|| {
            if relation.is_ordered() {
                let compare =
                    |a: &(R::Tuple, T, i32), b: &(R::Tuple, T, i32)| relation.compare(&a.0, &b.0);
                if let Some(limit) = relation.limit() {
                    if limit == 0 {
                        return Ok(());
                    }
                    // Keep top-k's consuming flatten: retaining empty worker
                    // allocations beside its full merged vector doubles the
                    // tuple storage. Other drains recycle worker buffers.
                    let rows = shared.published.drain(..).flatten().collect();
                    for row in sort::topk(rows, limit, compare) {
                        sink(row)?;
                    }
                } else {
                    shared
                        .published
                        .par_iter_mut()
                        .for_each(|rows| rows.sort_by(compare));
                    sort::drain_merge(&mut shared.published, compare, sink)?;
                }
            } else {
                for rows in &mut shared.published {
                    rows.drain(..).try_for_each(&mut sink)?;
                }
            }
            Ok(())
        })();
        shared.recycle();
        result
    }
}

impl<R: Relation, T> Clone for Emitter<R, T> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
        }
    }
}

impl<R: Relation, T> Debug for Emitter<R, T> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Emitter")
            .field("relation", &self.relation().name())
            .finish_non_exhaustive()
    }
}

// =============================================================================
// Worker
// =============================================================================

/// Buffers one worker's updates locally; clones share that same local buffer.
///
/// # Panics
///
/// Publishing or reclaiming storage panics if shared state is poisoned.
pub struct Worker<R: Relation, T> {
    emitter: Emitter<R, T>,
    local: Rc<RefCell<Updates<R::Tuple, T>>>,
}

impl<R: Relation, T> Worker<R, T> {
    /// Copies an inspected update into local storage as its declared row.
    /// Shared storage is accessed only when local storage has no capacity
    /// to reuse.
    #[inline]
    pub fn record(&self, row: &R::Stored, time: &T, diff: i32)
    where
        T: Clone,
    {
        let mut local = self.local.borrow_mut();
        if local.capacity() == 0
            && let Some(spare) = self.emitter.shared().spare.pop()
        {
            *local = spare;
        }
        local.push((self.emitter.relation().restore(row), time.clone(), diff));
    }

    /// Publishes this batch without copying rows. Repeated calls publish
    /// empty batches until more updates arrive.
    pub fn publish(&self) {
        self.emitter.shared().published.push(self.local.take());
    }
}

impl<R: Relation, T> Clone for Worker<R, T> {
    fn clone(&self) -> Self {
        Self {
            emitter: self.emitter.clone(),
            local: Rc::clone(&self.local),
        }
    }
}

impl<R: Relation, T> Debug for Worker<R, T> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Worker")
            .field("relation", &self.emitter.relation().name())
            .finish_non_exhaustive()
    }
}

// =============================================================================
// State
// =============================================================================

/// What an emitter's clones share: the relation beside its updates, so a
/// clone copies neither.
struct State<R: Relation, T> {
    relation: R,
    shared: Mutex<Shared<R::Tuple, T>>,
}

// =============================================================================
// Shared
// =============================================================================

#[derive(Debug)]
struct Shared<D, T> {
    published: Vec<Updates<D, T>>,
    spare: Vec<Updates<D, T>>,
    /// The count change recorded since the last take.
    size: i32,
}

impl<D, T> Shared<D, T> {
    fn recycle(&mut self) {
        for mut rows in self.published.drain(..) {
            rows.clear();
            if rows.capacity() > 0 {
                self.spare.push(rows);
            }
        }
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::fs;

    use rstest::rstest;

    use super::*;

    struct Numbers<const ORDERED: bool = false, const LIMIT: usize = { usize::MAX }>;

    impl<const ORDERED: bool, const LIMIT: usize> Relation for Numbers<ORDERED, LIMIT> {
        type Tuple = (i32,);
        type Loaded = Self::Tuple;
        type Stored = Self::Tuple;

        fn name(&self) -> &str {
            "Numbers"
        }

        fn arity(&self) -> usize {
            1
        }

        fn is_ordered(&self) -> bool {
            ORDERED
        }

        fn limit(&self) -> Option<usize> {
            if LIMIT == usize::MAX {
                None
            } else {
                Some(LIMIT)
            }
        }

        fn load(&self, row: Self::Tuple) -> Self::Loaded {
            row
        }

        fn restore(&self, row: &Self::Stored) -> Self::Tuple {
            *row
        }
    }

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

    #[test]
    fn updates_are_visible_only_after_publication_and_consumed_once() {
        let emitter = Emitter::<Numbers, u32>::new(Numbers);
        let worker = emitter.worker();
        let inspector = worker.clone();
        inspector.record(&(7,), &4, -2);
        assert_eq!(emitter.emit_host::<true, Vec<_>>(), []);
        worker.publish();
        assert_eq!(emitter.emit_host::<true, Vec<_>>(), [((7,), -2)]);
        assert_eq!(emitter.emit_host::<true, Vec<_>>(), []);
        worker.publish();
        assert_eq!(emitter.emit_host::<true, Vec<_>>(), []);
    }

    /// A stored row reaches the results as the declared row it restores to.
    #[test]
    fn recorded_rows_are_restored_to_their_declared_rows() {
        struct Swapped;
        impl Relation for Swapped {
            type Tuple = (i32, i64);
            type Loaded = Self::Tuple;
            type Stored = (i64, i32);

            fn name(&self) -> &str {
                "Swapped"
            }

            fn arity(&self) -> usize {
                2
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                (row.1, row.0)
            }
        }
        let emitter = Emitter::<Swapped, u32>::new(Swapped);
        let worker = emitter.worker();
        worker.record(&(5, 3), &0, 1);
        worker.publish();
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), [(3, 5)]);
    }

    /// Host results omit timestamps and stdout cannot accept a test sink.
    #[test]
    fn worker_publication_preserves_timestamps_weights_and_row_order() {
        let emitter = Emitter::<Numbers, u32>::new(Numbers);
        for (value, time, weight) in [(9, 3, -2), (2, 4, 0), (7, 4, 3)] {
            let other = emitter.clone();
            std::thread::spawn(move || {
                let worker = other.worker();
                worker.record(&(value,), &time, weight);
                worker.publish();
            })
            .join()
            .unwrap();
        }
        let mut rows = Vec::new();
        Emitter::<Numbers, u32>::drain(emitter.relation(), &mut emitter.shared(), |row| {
            rows.push(row);
            Ok::<_, Infallible>(())
        })
        .expect("drain rows");
        assert_eq!(rows, [((9,), 3, -2), ((2,), 4, 0), ((7,), 4, 3)]);
    }

    #[test]
    fn ordered_snapshots_merge_worker_partitions() {
        let emitter = Emitter::<Numbers<true>, u32>::new(Numbers);
        for rows in [[9, 1, 5], [4, 7, 2]] {
            let worker = emitter.worker();
            for row in rows {
                worker.record(&(row,), &0, 1);
            }
            worker.publish();
        }
        assert_eq!(
            emitter.emit_host::<false, Vec<_>>(),
            [(1,), (2,), (4,), (5,), (7,), (9,)]
        );
    }

    #[test]
    fn equal_order_keys_keep_publication_and_partition_order() {
        struct Keyed;
        impl Relation for Keyed {
            type Tuple = (i32, i32);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Keyed"
            }

            fn arity(&self) -> usize {
                2
            }

            fn is_ordered(&self) -> bool {
                true
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                *row
            }
            fn compare(&self, a: &Self::Tuple, b: &Self::Tuple) -> Ordering {
                a.0.cmp(&b.0)
            }
        }
        let emitter = Emitter::<Keyed, u32>::new(Keyed);
        for rows in [[(2, 10), (1, 11), (1, 12)], [(1, 20), (2, 21), (1, 22)]] {
            let worker = emitter.worker();
            for row in rows {
                worker.record(&row, &0, 1);
            }
            worker.publish();
        }
        assert_eq!(
            emitter.emit_host::<false, Vec<_>>(),
            [(1, 11), (1, 12), (1, 20), (1, 22), (2, 10), (2, 21)]
        );
    }

    #[test]
    fn limit_does_not_change_the_independent_count() {
        let emitter = Emitter::<Numbers<true, 2>, u32>::new(Numbers);
        let worker = emitter.worker();
        for value in [5, 1, 3] {
            worker.record(&(value,), &0, 1);
        }
        worker.publish();
        emitter.record_size(3);
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), [(1,), (3,)]);
        assert_eq!(emitter.batch_size(), 3);
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), []);
    }

    /// Output values cannot reveal whether worker storage was retained.
    #[test]
    fn zero_limit_discards_rows_and_reuses_worker_storage() {
        let emitter = Emitter::<Numbers<true, 0>, u32>::new(Numbers);
        let worker = emitter.worker();
        worker.record(&(8,), &0, 1);
        let storage = (
            worker.local.borrow().as_ptr(),
            worker.local.borrow().capacity(),
        );
        worker.publish();
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), []);
        assert_eq!(emitter.emit_host::<true, Vec<_>>(), []);
        worker.record(&(9,), &1, -1);
        assert_eq!(
            (
                worker.local.borrow().as_ptr(),
                worker.local.borrow().capacity()
            ),
            storage,
        );
        worker.publish();
        assert_eq!(emitter.emit_host::<true, Vec<_>>(), [((9,), -1)]);
    }

    #[test]
    fn incremental_library_deltas_bypass_ordering_and_limit() {
        let emitter = Emitter::<Numbers<true, 1>, u32>::new(Numbers);
        let worker = emitter.worker();
        for (row, diff) in [(9, -1), (2, 3), (9, 1)] {
            worker.record(&(row,), &6, diff);
        }
        worker.publish();
        assert_eq!(
            emitter.emit_host::<true, Vec<_>>(),
            [((9,), -1), ((2,), 3), ((9,), 1)]
        );
    }

    /// Output values cannot reveal whether worker storage was retained.
    #[rstest]
    #[case(false)]
    #[case(true)]
    fn completed_drains_reuse_worker_allocations(#[case] ordered: bool) {
        fn check<const ORDERED: bool>() {
            let emitter = Emitter::<Numbers<ORDERED>, u32>::new(Numbers);
            let worker = emitter.worker();
            for row in 0..64 {
                worker.record(&(row,), &0, 1);
            }
            let pointer = worker.local.borrow().as_ptr();
            let capacity = worker.local.borrow().capacity();
            worker.publish();
            assert_eq!(emitter.emit_host::<false, Vec<_>>().len(), 64);
            worker.record(&(65,), &1, -1);
            assert_eq!(worker.local.borrow().as_ptr(), pointer);
            assert_eq!(worker.local.borrow().capacity(), capacity);
            worker.publish();
            assert_eq!(emitter.emit_host::<true, Vec<_>>(), [((65,), -1)]);
        }
        if ordered {
            check::<true>();
        } else {
            check::<false>();
        }
    }

    /// Inspect's required clone precedes the measured ownership transfer.
    /// The collected string's allocation is only accessible through storage.
    #[test]
    fn owned_strings_move_from_collected_rows_into_library_results() {
        struct Text;
        impl Relation for Text {
            type Tuple = (String,);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Text"
            }

            fn arity(&self) -> usize {
                1
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                row.clone()
            }
        }
        let emitter = Emitter::<Text, u32>::new(Text);
        let worker = emitter.worker();
        worker.record(&("owned".to_owned(),), &0, 1);
        let pointer = worker.local.borrow()[0].0.0.as_ptr();
        worker.publish();
        let result = emitter.emit_host::<false, Vec<_>>();
        assert_eq!(result[0].0, "owned");
        assert_eq!(result[0].0.as_ptr(), pointer);
    }

    /// The scalar result API cannot expose row buffer allocations.
    #[test]
    fn count_only_epochs_do_not_allocate_row_buffers() {
        let emitter = Emitter::<Numbers, u32>::new(Numbers);
        emitter.record_size(-4);
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), []);
        let shared = emitter.shared();
        assert_eq!(shared.size, -4);
        assert_eq!(shared.published.capacity(), 0);
        assert_eq!(shared.spare.capacity(), 0);
    }

    /// An epoch's count change is the sum of what it recorded, and taking
    /// it leaves nothing for the next epoch: one that records no change
    /// reports zero rather than the previous epoch's change.
    #[test]
    fn a_taken_count_change_sums_the_epoch_and_resets() {
        let emitter = Emitter::<Numbers, u32>::new(Numbers);
        assert_eq!(emitter.take_size(), 0);
        emitter.record_size(3);
        emitter.record_size(-4);
        assert_eq!(emitter.take_size(), -1);
        assert_eq!(emitter.take_size(), 0);
    }

    /// A batch count is a snapshot size, so a negative change clamps to an
    /// empty relation.
    #[test]
    fn a_batch_count_clamps_a_negative_change_to_zero() {
        let emitter = Emitter::<Numbers, u32>::new(Numbers);
        emitter.record_size(-4);
        assert_eq!(emitter.batch_size(), 0);
        emitter.record_size(2);
        assert_eq!(emitter.batch_size(), 2);
    }

    #[test]
    fn nullary_snapshots_and_deltas_use_presence_and_net_weight() {
        let emitter = Emitter::<Flag, u32>::new(Flag);
        let worker = emitter.worker();
        assert!(!emitter.emit_host::<false, bool>());
        worker.record(&(), &0, -2);
        worker.publish();
        assert!(emitter.emit_host::<false, bool>());
        assert!(!emitter.emit_host::<false, bool>());
        worker.record(&(), &1, -3);
        worker.record(&(), &1, 1);
        worker.publish();
        assert_eq!(emitter.emit_host::<true, i32>(), -2);
        assert_eq!(emitter.emit_host::<true, i32>(), 0);
    }

    #[test]
    fn nullary_host_results_bypass_ordering_and_limit() {
        #[derive(Debug)]
        struct LimitedFlag;

        impl Relation for LimitedFlag {
            type Tuple = ();
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "LimitedFlag"
            }

            fn arity(&self) -> usize {
                0
            }

            fn is_ordered(&self) -> bool {
                true
            }

            fn limit(&self) -> Option<usize> {
                Some(0)
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                *row
            }
        }

        let emitter = Emitter::<LimitedFlag, u32>::new(LimitedFlag);
        let worker = emitter.worker();
        worker.record(&(), &0, 1);
        worker.publish();
        let present: bool = emitter.emit_host::<false, _>();
        assert!(present);

        worker.record(&(), &1, -2);
        worker.record(&(), &1, 1);
        worker.publish();
        let delta: i32 = emitter.emit_host::<true, _>();
        assert_eq!(delta, -1);
    }

    #[rstest]
    #[case(false, "9\t-2\n1\t+3\n")]
    #[case(true, "1\t+3\n9\t-2\n")]
    fn file_output_uses_shared_rows_and_declared_order(
        #[case] ordered: bool,
        #[case] expected: &str,
    ) {
        fn write<const ORDERED: bool>(path: &Path) {
            let emitter = Emitter::<Numbers<ORDERED>, u32>::new(Numbers);
            let worker = emitter.worker();
            worker.record(&(9,), &4, -2);
            worker.record(&(1,), &4, 3);
            worker.publish();
            emitter.emit_file::<true>(path).unwrap();
            assert_eq!(emitter.emit_host::<true, Vec<_>>(), []);
            worker.record(&(2,), &5, 1);
            worker.publish();
            assert_eq!(emitter.emit_host::<true, Vec<_>>(), [((2,), 1)]);
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.tsv");
        if ordered {
            write::<true>(&path);
        } else {
            write::<false>(&path);
        }
        assert_eq!(fs::read_to_string(path).unwrap(), expected);
    }

    #[test]
    fn file_creation_errors_preserve_published_rows() {
        let dir = tempfile::tempdir().unwrap();
        let emitter = Emitter::<Numbers, u32>::new(Numbers);
        let worker = emitter.worker();
        worker.record(&(8,), &0, 1);
        worker.publish();
        let error = emitter.emit_file::<false>(&dir.path().join("missing/out"));
        assert_eq!(error.unwrap_err().kind(), io::ErrorKind::NotFound);
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), [(8,)]);
    }

    #[test]
    fn file_output_uses_its_relations_output_delimiter() {
        struct Pair;
        impl Relation for Pair {
            type Tuple = (i32, i32);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Pair"
            }

            fn arity(&self) -> usize {
                2
            }

            fn input_delimiter(&self) -> u8 {
                b','
            }

            fn output_delimiter(&self) -> u8 {
                b'|'
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                *row
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.txt");
        let emitter = Emitter::<Pair, u32>::new(Pair);
        let worker = emitter.worker();
        worker.record(&(7, 8), &0, -2);
        worker.publish();
        emitter.emit_file::<true>(&path).unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), "7|8|-2\n");
    }

    #[test]
    fn typed_output_does_not_use_text_delimiters() {
        struct Typed;
        impl Relation for Typed {
            type Tuple = (String,);
            type Loaded = Self::Tuple;
            type Stored = Self::Tuple;

            fn name(&self) -> &str {
                "Typed"
            }

            fn arity(&self) -> usize {
                1
            }

            fn input_delimiter(&self) -> u8 {
                0xFF
            }

            fn output_delimiter(&self) -> u8 {
                0xFF
            }

            fn load(&self, row: Self::Tuple) -> Self::Loaded {
                row
            }

            fn restore(&self, row: &Self::Stored) -> Self::Tuple {
                row.clone()
            }
        }
        let emitter = Emitter::<Typed, u32>::new(Typed);
        let worker = emitter.worker();
        worker.record(&("a,b|c".to_owned(),), &0, 1);
        worker.publish();
        assert_eq!(
            emitter.emit_host::<false, Vec<_>>(),
            [("a,b|c".to_owned(),)]
        );
        worker.record(&("a,b|c".to_owned(),), &1, -1);
        worker.publish();
        assert_eq!(
            emitter.emit_host::<true, Vec<_>>(),
            [(("a,b|c".to_owned(),), -1)]
        );
    }

    /// The public sinks cannot inject a failure at a chosen row boundary.
    #[rstest]
    #[case(Emitter::<Numbers, u32>::new(Numbers))]
    #[case(Emitter::<Numbers<true>, u32>::new(Numbers))]
    #[case(Emitter::<Numbers<true, 1>, u32>::new(Numbers))]
    fn failed_delivery_discards_rows_without_finishing<const ORDERED: bool, const LIMIT: usize>(
        #[case] emitter: Emitter<Numbers<ORDERED, LIMIT>, u32>,
    ) {
        struct Failing;

        impl<R: Relation, T> Writer<R, T> for Failing {
            type Output = ();
            type Error = &'static str;

            fn write_row(&mut self, _: (R::Tuple, T, i32)) -> Result<(), Self::Error> {
                Err("sink failure")
            }

            fn write_batch(
                &mut self,
                _: &mut [Vec<(R::Tuple, T, i32)>],
            ) -> Result<(), Self::Error> {
                Err("sink failure")
            }

            fn finish(self) -> Result<(), Self::Error> {
                panic!("failed delivery must not finish");
            }
        }

        let worker = emitter.worker();
        worker.record(&(8,), &0, 1);
        worker.record(&(9,), &0, 1);
        worker.publish();
        let result = Emitter::<Numbers<ORDERED, LIMIT>, u32>::emit::<_, false>(
            emitter.relation(),
            &mut emitter.shared(),
            true,
            Failing,
        );
        assert_eq!(result, Err("sink failure"));
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), []);
        worker.record(&(7,), &1, 1);
        worker.publish();
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), [(7,)]);
    }

    /// Injecting a completion failure requires an internal writer.
    #[rstest]
    #[case(Emitter::<Numbers, u32>::new(Numbers))]
    #[case(Emitter::<Numbers<true>, u32>::new(Numbers))]
    #[case(Emitter::<Numbers<true, 1>, u32>::new(Numbers))]
    fn failed_completion_does_not_replay_rows<const ORDERED: bool, const LIMIT: usize>(
        #[case] emitter: Emitter<Numbers<ORDERED, LIMIT>, u32>,
    ) {
        struct Failing;

        impl<R: Relation, T> Writer<R, T> for Failing {
            type Output = ();
            type Error = &'static str;

            fn write_row(&mut self, _: (R::Tuple, T, i32)) -> Result<(), Self::Error> {
                Ok(())
            }

            fn write_batch(
                &mut self,
                _: &mut [Vec<(R::Tuple, T, i32)>],
            ) -> Result<(), Self::Error> {
                Ok(())
            }

            fn finish(self) -> Result<(), Self::Error> {
                Err("completion failure")
            }
        }

        let worker = emitter.worker();
        worker.record(&(8,), &0, 1);
        worker.record(&(9,), &0, 1);
        worker.publish();
        let result = Emitter::<Numbers<ORDERED, LIMIT>, u32>::emit::<_, false>(
            emitter.relation(),
            &mut emitter.shared(),
            true,
            Failing,
        );
        assert_eq!(result, Err("completion failure"));
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), []);
        worker.record(&(7,), &1, 1);
        worker.publish();
        assert_eq!(emitter.emit_host::<false, Vec<_>>(), [(7,)]);
    }
}
