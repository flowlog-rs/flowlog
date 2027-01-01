//! [`lookup`] probes an arrangement with unarranged rows, each
//! answered with the values it matches as of its own time;
//! [`lookup_range`] answers each with only the values within its bounds.
//! [`Answers`] is where the two differ, and [`Pending`] groups the rows
//! by time until they can be answered.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::mem;
use std::ops::Bound;
use std::ops::Range;

use differential_dataflow::AsCollection;
use differential_dataflow::Data;
use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::consolidation::consolidate;
use differential_dataflow::difference::IsZero;
use differential_dataflow::difference::Multiply;
use differential_dataflow::difference::Semigroup;
use differential_dataflow::hashable::Hashable;
use differential_dataflow::operators::arrange::Arranged;
use differential_dataflow::trace::BatchCursor;
use differential_dataflow::trace::BatchDiff;
use differential_dataflow::trace::BatchVal;
use differential_dataflow::trace::BatchValOwn;
use differential_dataflow::trace::Cursor;
use differential_dataflow::trace::Navigable;
use differential_dataflow::trace::TraceReader;
use differential_dataflow::trace::cursor::CursorList;
use differential_dataflow::trace::implementations::containers::BatchContainer;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::InputCapability;
use timely::dataflow::operators::generic::Operator;
use timely::progress::Timestamp;

use super::Reader;
use super::Version;
use crate::diff::Weight;

// =============================================================================
// Lookup
// =============================================================================

/// Soft activation budget, charged per row and per answer, or in a
/// [`lookup_range`] per value read within a row's bounds, answer or not.
// A worker runs one operator at a time, so answering a large group at
// once stalls the rest of the dataflow and queues all of its output
// before anything downstream runs. The million-unit scale follows
// Differential's join budget per input, but counts answers and rows
// here, not output records. An activation may stop between any two
// answers, even within a key, where Differential's join finishes the
// key; it then keeps how many rows the key has and what its `Answers`
// needs to go on from there, so that the rows are scanned once however
// many activations answer them. Reading a key's values and running the
// output iterator can exceed the budget. Tests use eight units to
// exercise resumption with small, explicit expectations.
const FUEL: usize = if cfg!(test) { 8 } else { 1_000_000 };

// Follows differential-dogs3 0.26's `half_join`:
// https://github.com/TimelyDataflow/differential-dataflow/tree/e7c2470
// See `dogsdogsdogs/src/operators/half_join.rs` at that revision.
// It diverges as follows:
//
// - `Version` tokens replace its `strict` flag and its `frontier_func`
//   compaction closure; the compaction is derived here.
// - A row sees updates by the clock's own order and is ready once no
//   frontier time is visible to it, where `half_join` compares under
//   `Ord` against the frontier's least time; so `New` runs on clocks
//   that order their times only partly.
// - A visible update is at or before the row, so a match lands at the
//   row's time with one summed weight per value, where `half_join` puts
//   the join of the two times in the data, to be delayed later.
// - Weights multiply by Differential's `Multiply`, which the presence
//   weights implement, rather than by `Mul`.
// - Rows wait per time, each time under its own capability, where
//   `half_join` holds one capability set for everything staged and
//   stamps each unit of work's output with all of it.
// - `lookup` reads each key's values once per run of rows with that key,
//   where `half_join` reads them for each row, and `Outer` may emit the
//   run value by value, where `half_join` emits row by row.
// - Yielding uses `FUEL` between any two answers, keeping a key stopped
//   within for the next activation. The upstream driver accepts a
//   time/output-count yield function at container boundaries, but its
//   default wrapper disables yielding.
// - An activation takes one cursor over the trace's batches, where
//   `half_join` holds batches for each unit of work; the compaction bound
//   keeps answers fixed in between.
// - `lookup_range` lets a row bound the values it is answered with, and
//   seeks them, where `half_join` answers each row with all of its key's
//   values.

/// For each row `(k, d)` at time `t` with weight `r`, seeks `k` in
/// `arranged` and, for each value `v` there whose updates `version` lets
/// `t` see sum to a nonzero `w`, emits every item of `logic(k, d, v)` at
/// `t` with weight `r.multiply(&w)`.
///
/// Rows are exchanged by the hash of their key, as the arrangement's keys
/// are, and wait until no update still to come is visible to them. Rows
/// waiting together at one time are consolidated before being answered,
/// with equal rows' weights summed. Later arrivals at that same time form
/// another group and may produce more updates for an already answered row.
///
/// A group is answered key by key, and `outer` orders each key's answers:
/// [`Outer::Rows`] emits them row by row, [`Outer::Values`] value by
/// value.
///
/// The rows' weight must be at least the arrangement's, in the order
/// [`diff`](crate::diff) gives the weights, and the output keeps it.
/// Presence rows against a signed arrangement would be unsound: a
/// presence row may arrive twice and still count once, so each copy
/// would match while the mirrored [`Old`](super::Old) lookup takes back
/// only one. A row at epochs 0 and 1 against a value added at 0 and
/// removed at 2 would leave a count of one for a pair that is gone.
/// Static rows against an appending arrangement are rejected too; lift
/// such rows first. In practice the changing side drives the rows, and a
/// static arrangement is a whole join under one [`New`](super::New).
///
/// ```compile_fail,E0271
/// use differential_dataflow::VecCollection;
/// use flowlog_runtime::diff;
/// use flowlog_runtime::operators::New;
/// use flowlog_runtime::operators::Outer;
/// use flowlog_runtime::operators::arrange;
/// use flowlog_runtime::operators::lookup;
///
/// fn static_rows<'scope>(
///     rows: VecCollection<'scope, u32, (u64, u64), diff::Static>,
///     values: VecCollection<'scope, u32, (u64, u64), diff::Mutable>,
/// ) {
///     let values = arrange(values, "Values");
///     lookup(rows, values, "Lookup", New, Outer::Rows, |_, _, _| None::<u64>);
/// }
/// ```
///
/// One term of a join, not a join: an update that reaches `arranged` and
/// is not visible to a row is never matched with it, so the lookup equals
/// the join of the two only when every update of `arranged` is visible to
/// every row, as a static relation's are to `New`: all at the scope's
/// minimum time, whenever they arrive. [`Version`] says how one lookup
/// per changing side adds up to the join.
///
/// # Panics
///
/// Panics if a row's time is not at or after some time of the stamp of
/// the message that carries it, as every update of a collection is.
#[must_use]
pub fn lookup<'scope, Tr, K, D, R, V, I, L>(
    rows: VecCollection<'scope, Tr::Time, (K, D), R>,
    arranged: Arranged<'scope, Tr>,
    name: &str,
    version: V,
    outer: Outer,
    logic: L,
) -> VecCollection<'scope, Tr::Time, I::Item, R>
where
    Tr: TraceReader<Batch: Navigable> + 'static,
    BatchCursor<Tr>: Cursor<Time = Tr::Time, KeyContainer: BatchContainer<Owned = K>>,
    K: ExchangeData + Hashable,
    D: ExchangeData,
    R: Weight + Multiply<BatchDiff<Tr>, Output = R>,
    BatchDiff<Tr>: Weight,
    V: Version<Tr::Time>,
    I: IntoIterator<Item: Data>,
    L: FnMut(&K, &D, BatchVal<'_, Tr>) -> I + 'static,
{
    probe::<_, _, _, _, _, _, _, _, timely::container::CapacityContainerBuilder<Vec<_>>>(
        rows, arranged, name, version, outer, logic,
    )
}

/// Looks up rows as [`lookup`] does. The closure sees matches in
/// `outer` order, then each buffer combines equal outputs at equal times
/// and emits them in row and time order.
#[must_use]
pub fn lookup_consolidated<'scope, Tr, K, D, R, V, I, L>(
    rows: VecCollection<'scope, Tr::Time, (K, D), R>,
    arranged: Arranged<'scope, Tr>,
    name: &str,
    version: V,
    outer: Outer,
    logic: L,
) -> VecCollection<'scope, Tr::Time, I::Item, R>
where
    Tr: TraceReader<Batch: Navigable> + 'static,
    BatchCursor<Tr>: Cursor<Time = Tr::Time, KeyContainer: BatchContainer<Owned = K>>,
    K: ExchangeData + Hashable,
    D: ExchangeData,
    R: Weight + Multiply<BatchDiff<Tr>, Output = R>,
    BatchDiff<Tr>: Weight,
    V: Version<Tr::Time>,
    I: IntoIterator<Item: Data>,
    L: FnMut(&K, &D, BatchVal<'_, Tr>) -> I + 'static,
{
    probe::<
        _,
        _,
        _,
        _,
        _,
        _,
        _,
        _,
        differential_dataflow::consolidation::ConsolidatingContainerBuilder<Vec<_>>,
    >(rows, arranged, name, version, outer, logic)
}

/// A [`lookup`] that answers each row with only the values of its key
/// within the row's bounds, which `bounds` gives in the order the
/// arrangement keeps a key's values in; `logic` runs on the pairs within.
/// Bounds that cross hold no value.
///
/// A row seeks its lower bound among its key's values and reads on to
/// its upper, so it is answered in time that grows with the values
/// within its bounds and not with the key's. A key's answers come row by
/// row, each row's in the values' order. The weights, times and
/// readiness are [`lookup`]'s.
///
/// `logic` still decides each pair: the bounds only spare it the pairs
/// outside, so `logic` may test more than they do.
///
/// # Panics
///
/// Panics as [`lookup`] does.
#[must_use]
pub fn lookup_range<'scope, Tr, K, D, R, V, I, L>(
    rows: VecCollection<'scope, Tr::Time, (K, D), R>,
    arranged: Arranged<'scope, Tr>,
    name: &str,
    version: V,
    bounds: impl Fn(&D) -> (Bound<BatchValOwn<Tr>>, Bound<BatchValOwn<Tr>>) + 'static,
    logic: L,
) -> VecCollection<'scope, Tr::Time, I::Item, R>
where
    Tr: TraceReader<Batch: Navigable> + 'static,
    BatchCursor<Tr>: Cursor<Time = Tr::Time, KeyContainer: BatchContainer<Owned = K>>,
    K: ExchangeData + Hashable,
    D: ExchangeData,
    R: Weight + Multiply<BatchDiff<Tr>, Output = R>,
    BatchDiff<Tr>: Weight,
    V: Version<Tr::Time>,
    I: IntoIterator<Item: Data>,
    L: FnMut(&K, &D, BatchVal<'_, Tr>) -> I + 'static,
{
    probe::<_, _, _, _, _, _, _, _, timely::container::CapacityContainerBuilder<Vec<_>>>(
        rows,
        arranged,
        name,
        version,
        Window { bounds },
        logic,
    )
}

/// Answers each of `rows` with the values of its key in `arranged` that
/// `answers` gives it, in the order `answers` gives, as [`lookup`] and
/// [`lookup_range`] document.
#[must_use]
fn probe<'scope, Tr, K, D, R, V, A, I, L, CB>(
    rows: VecCollection<'scope, Tr::Time, (K, D), R>,
    arranged: Arranged<'scope, Tr>,
    name: &str,
    version: V,
    answers: A,
    mut logic: L,
) -> VecCollection<'scope, Tr::Time, I::Item, R>
where
    Tr: TraceReader<Batch: Navigable> + 'static,
    BatchCursor<Tr>: Cursor<Time = Tr::Time, KeyContainer: BatchContainer<Owned = K>>,
    K: ExchangeData + Hashable,
    D: ExchangeData,
    R: Weight + Multiply<BatchDiff<Tr>, Output = R>,
    BatchDiff<Tr>: Weight,
    V: Version<Tr::Time>,
    A: Answers<D, BatchCursor<Tr>> + 'static,
    CB: timely::container::ContainerBuilder<Container = Vec<(I::Item, Tr::Time, R)>>
        + timely::container::PushInto<(I::Item, Tr::Time, R)>
        + 'static,
    I: IntoIterator<Item: Data>,
    L: FnMut(&K, &D, BatchVal<'_, Tr>) -> I + 'static,
{
    let Arranged { stream, trace } = arranged;
    let mut reader = Reader::new(trace);
    let exchange = Exchange::new(|((key, _), ..): &((K, D), Tr::Time, R)| key.hashed().into());
    let scope = rows.scope();
    rows.inner
        .binary_frontier::<_, CB, _, _, _, _>(stream, exchange, Pipeline, name, move |_, info| {
            let activator = scope.activator_for(info.address);
            let mut pending = Pending {
                waiting: Vec::new(),
                ready: VecDeque::new(),
            };
            let mut stopped: Option<Stopped<A::Kept>> = None;
            move |(input, input_frontier), (batches, batch_frontier), output| {
                input.for_each(|capability, data| pending.insert(&capability, data));
                // The batches are read through the trace; their stream only
                // tells which updates may still arrive.
                batches.for_each(|_, _| {});
                let frontier = batch_frontier.frontier();
                pending.release(|time| version.ready(frontier, time));

                if !pending.ready.is_empty() {
                    let (mut cursor, storage) = reader.cursor();
                    // The cursor seeks a key as the batches lend it, which
                    // only a container of their keys can build.
                    let mut seek = <BatchCursor<Tr> as Cursor>::KeyContainer::with_capacity(1);
                    let mut matches = Vec::new();
                    let mut fuel = FUEL;
                    'answer: while let Some(group) = pending.ready.front_mut() {
                        let time = group.capability.time();
                        let mut session = output.session_with_builder(&group.capability);
                        cursor.rewind_keys(&storage);
                        let unanswered = &group.rows[group.answered..];
                        // A run stopped within comes first, as long as it was:
                        // finding its end again would read all its rows at
                        // each activation that resumes it.
                        let kept = stopped.as_ref().map_or(0, |stopped| stopped.rows);
                        let (resumed, rest) = unanswered.split_at(kept);
                        let runs = (kept > 0)
                            .then_some(resumed)
                            .into_iter()
                            .chain(rest.chunk_by(|((left, _), _), ((right, _), _)| left == right));
                        for run in runs {
                            if fuel == 0 {
                                break 'answer;
                            }
                            let ((key, _), _) = &run[0];
                            let answer = |row: &((K, D), R), value: BatchVal<'_, Tr>, sum: &_| {
                                let ((_, data), weight) = row;
                                let weight = weight.multiply(sum);
                                let items = logic(key, data, value).into_iter();
                                session
                                    .give_iterator(items.map(|item| (item, time.clone(), weight)));
                            };
                            seek.clear();
                            seek.push_own(key);
                            let read = Read {
                                cursor: &mut cursor,
                                storage: &storage,
                                key: seek.index(0),
                                version,
                                time,
                                matches: &mut matches,
                            };
                            let progress = stopped.take().map(|stopped| stopped.kept);
                            if let Some(kept) =
                                answers.answer(read, progress, run, &mut fuel, answer)
                            {
                                stopped = Some(Stopped {
                                    rows: run.len(),
                                    kept,
                                });
                                break 'answer;
                            }
                            group.answered += run.len();
                        }
                        drop(session);
                        pending.ready.pop_front();
                    }
                    if !pending.ready.is_empty() {
                        activator.activate();
                    }
                }

                // Rows still to come arrive at or after the input frontier.
                let to_come = input_frontier.frontier();
                reader.advance(version, to_come.iter().chain(pending.times()));
            }
        })
        .as_collection()
}

// =============================================================================
// Answers
// =============================================================================

/// How a run of rows with one key is answered with the key's values:
/// which values each row gets, and in what order the answers come. `D`
/// is the rows' data and `C` the cursor of a batch.
trait Answers<D, C: Cursor> {
    /// What a run stopped within keeps for the activation that resumes
    /// it.
    type Kept;

    /// Passes the unanswered answers of `rows`, a run with the key `read`
    /// reads, to `answer`, at no less than a unit of `fuel` each and one
    /// more for each row, matched or not. `kept` is what the run kept
    /// when it last stopped. Returns `None` once every answer is passed,
    /// or what to keep if the fuel ran out first.
    #[must_use]
    fn answer<K, R, V: Version<C::Time>>(
        &self,
        read: Read<'_, '_, C, V>,
        kept: Option<Self::Kept>,
        rows: &[((K, D), R)],
        fuel: &mut usize,
        answer: impl FnMut(&((K, D), R), C::Val<'_>, &C::Diff),
    ) -> Option<Self::Kept>;
}

/// What an activation reads one key's values with.
struct Read<'read, 'storage, C: Cursor, V> {
    /// Over every batch of `storage`. Between two rewinds of its keys, the
    /// keys read must not decrease.
    cursor: &'read mut CursorList<C>,
    storage: &'storage Vec<C::Storage>,
    key: C::Key<'read>,
    /// A value counts with the sum of its updates that `version` lets a
    /// row at `time` see, when that is not zero.
    version: V,
    time: &'read C::Time,
    /// Scratch for a key's values, whatever it held.
    matches: &'read mut Vec<(C::Val<'storage>, C::Diff)>,
}

/// The outer loop of a [`lookup`]'s answer to a key: over the key's rows,
/// or over the values they match.
// The order changes no answer, only how sorted the output arrives where
// it is next arranged, which sorts and merges it at a cost that grows
// with its disorder. Differential's join emits a key's pairs with its
// left input outer, so a lookup in place of a join keeps the join's
// order by taking the outer loop over the side that was its left input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outer {
    /// Each row, with every value it matches in turn.
    Rows,
    /// Each value, with every row of its key in turn.
    Values,
}

/// Every row with every value of its key, the outer loop over the rows or
/// over the values. The key's values are read once, and copied only when
/// the run stops within.
impl<D, C: Cursor> Answers<D, C> for Outer {
    type Kept = Values<C>;

    fn answer<K, R, V: Version<C::Time>>(
        &self,
        read: Read<'_, '_, C, V>,
        kept: Option<Values<C>>,
        rows: &[((K, D), R)],
        fuel: &mut usize,
        mut answer: impl FnMut(&((K, D), R), C::Val<'_>, &C::Diff),
    ) -> Option<Values<C>> {
        if let Some(mut kept) = kept {
            let Values {
                values,
                sums,
                position,
            } = &mut kept;
            let value = |index| (values.index(index), &sums[index]);
            let answered = self.pass(position, rows, sums.len(), value, fuel, &mut answer);
            return (!answered).then_some(kept);
        }
        let Read {
            cursor,
            storage,
            key,
            version,
            time,
            matches,
        } = read;
        read_values(cursor, storage, key, version, time, matches);
        let mut position = Position::default();
        let value = |index: usize| (matches[index].0, &matches[index].1);
        if self.pass(&mut position, rows, matches.len(), value, fuel, &mut answer) {
            return None;
        }
        // With the values outer, the values before the position are
        // answered for every row; with the rows outer, only the last row
        // still reads values, and not those it has answered.
        let spent = match self {
            Self::Rows if position.outer + 1 == rows.len() => mem::take(&mut position.inner),
            Self::Rows => 0,
            Self::Values => mem::take(&mut position.outer),
        };
        Some(Values::keep(&matches[spent..], position))
    }
}

impl Outer {
    /// Passes the unanswered answers of `rows`, a run with one key that
    /// matches `values` values, to `answer`, at a unit of `fuel` each and,
    /// once the run is answered, one more for each row. `value` yields the
    /// value at a position, with its sum. Returns `true` once every answer
    /// is passed, or `false`, with `position` at the next, if the fuel ran
    /// out first.
    #[must_use]
    fn pass<Row, Value: Copy, Sum: Copy>(
        self,
        position: &mut Position,
        rows: &[Row],
        values: usize,
        value: impl Fn(usize) -> (Value, Sum),
        fuel: &mut usize,
        mut answer: impl FnMut(&Row, Value, Sum),
    ) -> bool {
        let answered = position.answer(self, rows.len(), values, fuel, |outers, inners| {
            let values = |range: Range<usize>| range.map(&value);
            answer_block(self, rows, outers, inners, values, &mut answer);
        });
        // The rows are charged once the run is answered, however many
        // calls that takes: until then the answers alone spend the fuel.
        if answered {
            *fuel = fuel.saturating_sub(rows.len());
        }
        answered
    }
}

/// The values a row is answered with, among those of its key: the ones
/// within the row's bounds.
struct Window<Bounds> {
    /// The bounds a row with the given data matches values within.
    bounds: Bounds,
}

/// Row by row, each with the values within its bounds, in their order,
/// at a unit of fuel for each value read there, whether or not the row
/// sees it. No value is copied: a run stopped within keeps where it
/// stopped, and seeks there again.
impl<D, C, Bounds> Answers<D, C> for Window<Bounds>
where
    C: Cursor<Storage: Navigable<Cursor = C> + Clone>,
    Bounds: Fn(&D) -> (Bound<C::ValOwn>, Bound<C::ValOwn>),
{
    type Kept = Reached<C::ValOwn>;

    fn answer<K, R, V: Version<C::Time>>(
        &self,
        read: Read<'_, '_, C, V>,
        kept: Option<Reached<C::ValOwn>>,
        rows: &[((K, D), R)],
        fuel: &mut usize,
        mut answer: impl FnMut(&((K, D), R), C::Val<'_>, &C::Diff),
    ) -> Option<Reached<C::ValOwn>> {
        let (mut cursor, batches) = cursor_at(read.storage, read.key);
        let mut reached = kept.unwrap_or(Reached {
            row: 0,
            value: None,
        });
        // A cursor seeks and compares a value as the batches lend it,
        // which only a container of their values can build.
        let mut first = C::ValContainer::with_capacity(1);
        let mut last = C::ValContainer::with_capacity(1);
        while let Some(row) = rows.get(reached.row) {
            if *fuel == 0 {
                return Some(reached);
            }
            let ((_, data), _) = row;
            let (lower, upper) = (self.bounds)(data);
            // A row resumed starts at the value it stopped before, which
            // its lower bound admits.
            let (start, after) = match (reached.value.take(), lower) {
                (Some(value), _) | (None, Bound::Included(value)) => (Some(value), false),
                (None, Bound::Excluded(value)) => (Some(value), true),
                (None, Bound::Unbounded) => (None, false),
            };
            cursor.rewind_vals(&batches);
            if let Some(start) = &start {
                first.clear();
                first.push_own(start);
                let start = first.index(0);
                cursor.seek_val(&batches, start);
                let at = cursor.get_val(&batches);
                if after && at == Some(C::ValContainer::reborrow(start)) {
                    cursor.step_val(&batches);
                }
            }
            let end = match &upper {
                Bound::Unbounded => None,
                Bound::Included(value) | Bound::Excluded(value) => {
                    last.clear();
                    last.push_own(value);
                    Some(last.index(0))
                }
            };
            while let Some(value) = cursor.get_val(&batches) {
                let within = end.is_none_or(|end| {
                    // Values are invariant in their lifetime, so they
                    // compare only once narrowed to a common one.
                    let value = C::ValContainer::reborrow(value);
                    match value.cmp(&C::ValContainer::reborrow(end)) {
                        Ordering::Less => true,
                        Ordering::Equal => matches!(upper, Bound::Included(_)),
                        Ordering::Greater => false,
                    }
                });
                if !within {
                    break;
                }
                // A value the row does not see costs its read all the
                // same, so bounds full of updates still to come for the
                // row, or cancelled by its time, yield like any others.
                if *fuel == 0 {
                    reached.value = Some(C::owned_val(value));
                    return Some(reached);
                }
                if let Some(sum) = visible(&mut cursor, &batches, read.version, read.time) {
                    answer(row, value, &sum);
                }
                *fuel -= 1;
                cursor.step_val(&batches);
            }
            // Each row is charged as it is done, so a run of rows whose
            // bounds hold no value, sought all the same, still yields: a
            // lookup on no key has all its rows in one run.
            *fuel = fuel.saturating_sub(1);
            reached = Reached {
                row: reached.row + 1,
                value: None,
            };
        }
        None
    }
}

/// Returns a cursor at `key` over the batches of `batches` that hold it,
/// with those batches; the cursor has no key when none does.
// A cursor over every batch of a trace must not seek a value, as
// `Reader::cursor` says. Every batch here is at `key`, so this one seeks
// them safely.
#[must_use]
fn cursor_at<B: Navigable + Clone>(
    batches: &[B],
    key: <B::Cursor as Cursor>::Key<'_>,
) -> (CursorList<B::Cursor>, Vec<B>) {
    type Keys<B> = <<B as Navigable>::Cursor as Cursor>::KeyContainer;
    let mut cursors = Vec::new();
    let mut holding = Vec::new();
    for batch in batches {
        let mut cursor = batch.cursor();
        cursor.seek_key(batch, key);
        // Keys are invariant in their lifetime, so they compare only once
        // narrowed to a common one.
        if cursor.get_key(batch) == Some(Keys::<B>::reborrow(key)) {
            cursors.push(cursor);
            holding.push(batch.clone());
        }
    }
    (CursorList::new(cursors, &holding), holding)
}

/// Passes `answer` one block of a key's answers, in the order `outer`
/// gives: each of the `outers` with each of the `inners`, which are ranges
/// of `rows` and of the key's values, or the reverse. `values` yields the
/// values in a range, each with its sum.
fn answer_block<Row, Value, Sum, Values>(
    outer: Outer,
    rows: &[Row],
    outers: Range<usize>,
    inners: Range<usize>,
    values: impl Fn(Range<usize>) -> Values,
    mut answer: impl FnMut(&Row, Value, Sum),
) where
    Value: Copy,
    Sum: Copy,
    Values: Iterator<Item = (Value, Sum)>,
{
    match outer {
        Outer::Rows => {
            for row in &rows[outers] {
                for (value, sum) in values(inners.clone()) {
                    answer(row, value, sum);
                }
            }
        }
        Outer::Values => {
            let rows = &rows[inners];
            for (value, sum) in values(outers) {
                for row in rows {
                    answer(row, value, sum);
                }
            }
        }
    }
}

/// Collects into `matches` each value of `key` whose updates a row at
/// `time` sees sum to nonzero, with that sum. Between two rewinds of the
/// cursor's keys, the keys sought must not decrease.
fn read_values<'storage, C: Cursor, V: Version<C::Time>>(
    cursor: &mut C,
    storage: &'storage C::Storage,
    key: C::Key<'_>,
    version: V,
    time: &C::Time,
    matches: &mut Vec<(C::Val<'storage>, C::Diff)>,
) {
    matches.clear();
    cursor.seek_key(storage, key);
    // Keys are invariant in their lifetime, so they compare only once
    // narrowed to a common one.
    if cursor.get_key(storage) != Some(<C::KeyContainer as BatchContainer>::reborrow(key)) {
        return;
    }
    while let Some(value) = cursor.get_val(storage) {
        if let Some(sum) = visible(cursor, storage, version, time) {
            matches.push((value, sum));
        }
        cursor.step_val(storage);
    }
}

/// Sums the updates of the cursor's current value that a row at `time`
/// sees; `None` when they sum to zero.
#[must_use]
fn visible<C: Cursor, V: Version<C::Time>>(
    cursor: &mut C,
    storage: &C::Storage,
    version: V,
    time: &C::Time,
) -> Option<C::Diff> {
    let mut sum: Option<C::Diff> = None;
    cursor.map_times(storage, |update, diff| {
        if version.sees(&C::owned_time(update), time) {
            let diff = C::owned_diff(diff);
            match sum.as_mut() {
                Some(sum) => sum.plus_equals(&diff),
                None => sum = Some(diff),
            }
        }
    });
    sum.filter(|sum| !sum.is_zero())
}

// =============================================================================
// Runs stopped within
// =============================================================================

/// The progress of answering a run of rows with one key: next comes the
/// `inner`th answer of its `outer`th row, or value, as the run's
/// [`Answers`] counts them.
#[derive(Debug, Default, Clone, Copy)]
struct Position {
    outer: usize,
    inner: usize,
}

impl Position {
    /// Passes the unanswered answers of a run of `rows` rows matching
    /// `values` values to `answer`, in the order `outer` gives, at a unit
    /// of `fuel` each. They pass in blocks: a range of outer rows or values,
    /// each with the same range of inner values or rows. A run answered
    /// whole is one block. Returns `true` once every answer is passed, or
    /// `false`, with `self` at the next, if the fuel ran out first.
    #[must_use]
    fn answer(
        &mut self,
        outer: Outer,
        rows: usize,
        values: usize,
        fuel: &mut usize,
        mut answer: impl FnMut(Range<usize>, Range<usize>),
    ) -> bool {
        let (outers, inners) = match outer {
            Outer::Rows => (rows, values),
            Outer::Values => (values, rows),
        };
        if inners == 0 {
            return true;
        }
        while self.outer < outers {
            if *fuel == 0 {
                return false;
            }
            if self.inner == 0 && *fuel >= inners {
                // As many whole outer rows or values as the fuel affords.
                let whole = (outers - self.outer).min(*fuel / inners);
                answer(self.outer..self.outer + whole, 0..inners);
                *fuel -= whole * inners;
                self.outer += whole;
            } else {
                // The rest of one, or as much of it as the fuel affords.
                let afforded = (inners - self.inner).min(*fuel);
                let end = self.inner + afforded;
                answer(self.outer..self.outer + 1, self.inner..end);
                *fuel -= afforded;
                if end == inners {
                    *self = Self {
                        outer: self.outer + 1,
                        inner: 0,
                    };
                } else {
                    self.inner = end;
                }
            }
        }
        true
    }
}

/// A run an activation stopped within, with what it kept so that the next
/// activation answers the rest without finding the run's end again.
// Only the front ready group's first unanswered run can be stopped within:
// the group stays at the front until it is answered, and its rows do not
// change once it is ready. Neither do the values, as no update still to
// come is visible to a ready group.
#[derive(Debug)]
struct Stopped<Kept> {
    /// The number of rows in the run, from the group's first unanswered
    /// row.
    rows: usize,
    kept: Kept,
}

/// What a run [`Outer`] answers keeps when it stops within: the values
/// its key matches, read once however many activations answer the run,
/// and how far it is answered. The values are copied only here, so a run
/// answered within one activation reads them in place.
#[derive(Debug)]
struct Values<C: Cursor> {
    values: C::ValContainer,
    sums: Vec<C::Diff>,
    position: Position,
}

impl<C: Cursor> Values<C> {
    #[must_use]
    fn keep(matches: &[(C::Val<'_>, C::Diff)], position: Position) -> Self {
        let mut values = C::ValContainer::with_capacity(matches.len());
        let mut sums = Vec::with_capacity(matches.len());
        for (value, sum) in matches {
            values.push_ref(*value);
            sums.push(sum.clone());
        }
        Self {
            values,
            sums,
            position,
        }
    }
}

/// Where a run a range answers stopped: at the `row`th of its rows,
/// before `value` of those within that row's bounds, or before the first
/// of them.
#[derive(Debug)]
struct Reached<Value> {
    row: usize,
    value: Option<Value>,
}

// =============================================================================
// Pending rows
// =============================================================================

/// Rows at one time, held under a capability at that time.
#[derive(Debug)]
struct Group<T: Timestamp, K, D, R> {
    capability: Capability<T>,
    /// Consolidated, and so sorted by key, once ready.
    rows: Vec<((K, D), R)>,
    /// How many rows, from the front, are answered.
    answered: usize,
}

/// The rows not yet answered: groups waiting for the arrangement, one per
/// time, and groups ready to answer, in the order they became ready.
#[derive(Debug)]
struct Pending<T: Timestamp, K, D, R> {
    waiting: Vec<Group<T, K, D, R>>,
    ready: VecDeque<Group<T, K, D, R>>,
}

impl<T: Timestamp, K: Ord, D: Ord, R: Semigroup> Pending<T, K, D, R> {
    /// Moves `rows` into the waiting group at each row's time, making one
    /// under `capability` where there is none.
    ///
    /// # Panics
    ///
    /// Panics if a row's time is not at or after some time of
    /// `capability`'s stamp.
    fn insert(&mut self, capability: &InputCapability<T>, rows: &mut Vec<((K, D), T, R)>) {
        let updates = rows.drain(..);
        for (row, time, weight) in updates {
            // Rows of a message mostly share a time, so the latest group is
            // the likeliest.
            let held = self
                .waiting
                .iter()
                .rposition(|group| *group.capability.time() == time);
            let index = match held {
                Some(index) => index,
                None => {
                    let capability = capability.delayed(&time, 0);
                    self.waiting.push(Group {
                        capability,
                        rows: Vec::new(),
                        answered: 0,
                    });
                    self.waiting.len() - 1
                }
            };
            self.waiting[index].rows.push((row, weight));
        }
    }

    /// Moves each waiting group whose time is `ready` to the back of the
    /// ready queue, consolidated, dropping groups that consolidate away.
    fn release(&mut self, ready: impl Fn(&T) -> bool) {
        let released = self
            .waiting
            .extract_if(.., |group| ready(group.capability.time()));
        for mut group in released {
            consolidate(&mut group.rows);
            if !group.rows.is_empty() {
                self.ready.push_back(group);
            }
        }
    }

    /// The time of every group, waiting or ready.
    #[must_use = "pending times must be included in the compaction bound"]
    fn times(&self) -> impl Iterator<Item = &T> {
        let groups = self.waiting.iter().chain(&self.ready);
        groups.map(|group| group.capability.time())
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::cmp::Ordering;
    use std::collections::BTreeSet;
    use std::hash::Hash;
    use std::hash::Hasher;
    // Inspect callbacks are 'static; shared buffers let the test retain
    // access while the dataflow owns the callbacks.
    use std::rc::Rc;

    use differential_dataflow::consolidation::consolidate_updates;
    use differential_dataflow::input::Input;
    use differential_dataflow::operators::iterate::Variable;
    use rstest::rstest;
    use serde::Deserialize;
    use serde::Serialize;
    use timely::dataflow::operators::probe::Handle;
    use timely::order::Product;
    use timely::progress::frontier::AntichainRef;

    use super::*;
    use crate::diff;
    use crate::operators::New;
    use crate::operators::Old;
    use crate::operators::arrange;
    use crate::operators::dedup;
    use crate::operators::join;
    use crate::time::Epoch;
    use crate::time::EpochLoop;
    use crate::time::Iteration;
    use crate::time::Once;
    use crate::time::OnceLoop;

    #[derive(Debug, Clone, Copy)]
    enum Evaluation {
        Join,
        Lookup,
    }

    /// Runs `build` over two static inputs, `left` and `right`, outside any
    /// loop, and returns the rows it produces as a set.
    fn rows_of<B>(left: Vec<(u64, u64)>, right: Vec<(u64, u64)>, build: B) -> BTreeSet<(u64, u64)>
    where
        B: for<'scope> Fn(
                VecCollection<'scope, Once, (u64, u64), diff::Static>,
                VecCollection<'scope, Once, (u64, u64), diff::Static>,
            ) -> VecCollection<'scope, Once, (u64, u64), diff::Static>
            + Send
            + Sync
            + 'static,
    {
        timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(BTreeSet::new()));
            let (mut l, mut r) = worker.dataflow::<Once, _, _>(|scope| {
                let (l, lc) = scope.new_collection::<(u64, u64), diff::Static>();
                let (r, rc) = scope.new_collection::<(u64, u64), diff::Static>();
                let seen = Rc::clone(&seen);
                build(lc, rc).inspect(move |(row, ..)| {
                    seen.borrow_mut().insert(*row);
                });
                (l, r)
            });
            for row in &left {
                l.update(*row, diff::Static);
            }
            for row in &right {
                r.update(*row, diff::Static);
            }
            l.close();
            r.close();
            while worker.step() {}
            seen.take()
        })
    }

    #[test]
    fn a_lookup_yields_what_a_join_yields() {
        let left = vec![(1, 10), (2, 10), (3, 20), (4, 30)];
        let right = vec![(10, 100), (10, 101), (20, 200)];
        let looked_up = rows_of(left.clone(), right.clone(), |l, r| {
            lookup(
                l.map(|(x, y)| (y, x)),
                arrange(r, "Right"),
                "Lookup",
                New,
                Outer::Rows,
                |_, &x, &z| Some((x, z)),
            )
        });
        let joined = rows_of(left, right, |l, r| {
            join(
                arrange(l.map(|(x, y)| (y, x)), "Left"),
                arrange(r, "Right"),
                "Join",
                |_, &x, &z| Some((x, z)),
            )
        });
        assert_eq!(looked_up, joined);
        assert_eq!(
            looked_up,
            BTreeSet::from([(1, 100), (1, 101), (2, 100), (2, 101), (3, 200)])
        );
    }

    /// Key 10 keeps its values in the order of their tens, which each row
    /// bounds; the row `(4, 30)` has no key to find, and the bounds of
    /// `(30, 10)` hold no value.
    #[test]
    fn a_range_lookup_yields_the_pairs_within_each_rows_bounds() {
        let left = vec![(3, 10), (6, 10), (9, 10), (4, 30), (30, 10)];
        let right = vec![(10, 17), (10, 26), (10, 35), (10, 44)];
        let rows = rows_of(left, right, |l, r| {
            lookup_range(
                l.map(|(x, y)| (y, x)),
                arrange(r.map(|(k, v)| (k, (v / 10, v % 10))), "Right"),
                "Lookup",
                New,
                |&x| (Bound::Included((x / 3, 0)), Bound::Excluded((x / 3 + 2, 0))),
                |_, &x, &(tens, ones)| Some((x, tens * 10 + ones)),
            )
        });
        assert_eq!(
            rows,
            BTreeSet::from([(3, 17), (3, 26), (6, 26), (6, 35), (9, 35), (9, 44)])
        );
    }

    // Cases: lower, upper, which of the values 1, 3, 5 are within.
    #[rstest]
    #[case(Bound::Unbounded, Bound::Unbounded, &[1, 3, 5])]
    #[case(Bound::Included(3), Bound::Unbounded, &[3, 5])]
    #[case(Bound::Excluded(3), Bound::Unbounded, &[5])]
    #[case(Bound::Excluded(2), Bound::Unbounded, &[3, 5])]
    #[case(Bound::Unbounded, Bound::Included(3), &[1, 3])]
    #[case(Bound::Unbounded, Bound::Excluded(3), &[1])]
    #[case(Bound::Included(2), Bound::Excluded(5), &[3])]
    #[case(Bound::Excluded(5), Bound::Unbounded, &[])]
    #[case(Bound::Included(4), Bound::Excluded(2), &[])]
    fn a_range_lookup_yields_the_values_within_its_bounds(
        #[case] lower: Bound<u64>,
        #[case] upper: Bound<u64>,
        #[case] expected: &[u64],
    ) {
        let right = vec![(10, 1), (10, 3), (10, 5)];
        let rows = rows_of(vec![(10, 0)], right, move |l, r| {
            let values = arrange(r, "Right");
            let logic = |_: &u64, &data: &u64, &value: &u64| Some((data, value));
            lookup_range(l, values, "Lookup", New, move |_| (lower, upper), logic)
        });
        let expected = expected.iter().map(|&value| (0, value)).collect();
        assert_eq!(rows, expected);
    }

    /// The values arrive an epoch apart, so in batches of their own, and
    /// key 20 is in only one of them. A row sums a value's updates across
    /// the batches: 100 is gone by epoch 2, where it was there at epoch 0.
    #[test]
    fn a_range_lookup_reads_a_keys_values_across_batches() {
        let mut output = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, vc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                lookup_range(
                    rc,
                    arrange(vc, "Values"),
                    "Lookup",
                    New,
                    |_| (Bound::Included(100), Bound::Excluded(300)),
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |update| seen.borrow_mut().push(*update));
                (rows, values)
            });
            let epochs: [&[((u64, u64), i32)]; 3] = [
                &[((10, 100), 1), ((10, 300), 1)],
                &[((10, 200), 1), ((20, 150), 1)],
                &[((10, 100), -1), ((10, 250), 1)],
            ];
            rows.update_at((10, 1), 0, 1);
            for (epoch, updates) in (0..).zip(epochs) {
                for &(value, diff) in updates {
                    values.update_at(value, epoch, diff);
                }
                values.advance_to(epoch + 1);
                values.flush();
                rows.advance_to(epoch + 1);
                rows.flush();
                for _ in 0..10 {
                    worker.step();
                }
            }
            for data in [10, 20, 30] {
                rows.update_at((data, 2), 3, 1);
            }
            rows.close();
            values.close();
            while worker.step() {}
            seen.take()
        });
        output.sort_unstable();
        assert_eq!(
            output,
            vec![
                ((1, 100), 0, 1),
                ((2, 150), 3, 1),
                ((2, 200), 3, 1),
                ((2, 250), 3, 1),
            ]
        );
    }

    /// Three rows with one key match four values each, twelve answers
    /// against a fuel of eight: the lookup stops within the second row's
    /// bounds, resumes there, and neither loses nor repeats an answer.
    #[test]
    fn a_range_lookup_beyond_the_fuel_yields_and_resumes_in_full() {
        let mut output = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<Once, _, _>(|scope| {
                let (rows, rc) = scope.new_collection::<(u64, u64), diff::Static>();
                let (values, vc) = scope.new_collection::<(u64, u64), diff::Static>();
                let seen = Rc::clone(&seen);
                lookup_range(
                    rc,
                    arrange(vc, "Values"),
                    "Lookup",
                    New,
                    |&data| (Bound::Included(data), Bound::Excluded(data + 4)),
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |(pair, ..)| seen.borrow_mut().push(*pair));
                (rows, values)
            });
            for data in [0, 1, 2] {
                rows.update((10, data), diff::Static);
            }
            for value in 0..8 {
                values.update((10, value), diff::Static);
            }
            rows.close();
            values.close();
            while worker.step() {}
            seen.take()
        });
        output.sort_unstable();
        assert_eq!(
            output,
            vec![
                (0, 0),
                (0, 1),
                (0, 2),
                (0, 3),
                (1, 1),
                (1, 2),
                (1, 3),
                (1, 4),
                (2, 2),
                (2, 3),
                (2, 4),
                (2, 5),
            ]
        );
    }

    /// Twenty rows with one key, none with a value within its bounds, cost
    /// a unit each against a fuel of eight: the lookup yields among them
    /// though it answers nothing.
    #[test]
    fn rows_whose_bounds_hold_no_value_still_spend_the_fuel() {
        let (done, yielded, output) = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let searched = Rc::new(Cell::new(0));
            let probe = Handle::new();
            let (mut rows, mut values) = worker.dataflow::<Once, _, _>(|scope| {
                let (rows, rc) = scope.new_collection::<(u64, u64), diff::Static>();
                let (values, vc) = scope.new_collection::<(u64, u64), diff::Static>();
                let seen = Rc::clone(&seen);
                let searched = Rc::clone(&searched);
                lookup_range(
                    rc,
                    arrange(vc, "Values"),
                    "Lookup",
                    New,
                    move |&data| {
                        searched.set(searched.get() + 1);
                        (Bound::Excluded(data), Bound::Unbounded)
                    },
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |(pair, ..)| seen.borrow_mut().push(*pair))
                .probe_with(&probe);
                (rows, values)
            });
            values.update((10, 0), diff::Static);
            for data in 0..20 {
                rows.update((10, data), diff::Static);
            }
            rows.close();
            values.close();
            let mut yielded = false;
            let done = (0..1_000).any(|_| {
                worker.step();
                yielded |= (1..20).contains(&searched.get());
                probe.done()
            });
            (done, yielded, seen.take())
        });
        assert!(done, "lookup did not finish within 1,000 scheduler steps");
        assert!(
            yielded,
            "all rows were searched without returning control to the worker"
        );
        assert_eq!(output, vec![]);
    }

    /// One row at epoch 0 bounds twenty values that arrive at epoch 1,
    /// none of which it sees. Reading them costs a unit each against a
    /// fuel of eight, so the row is sought three times: before the
    /// first value, the ninth, and the seventeenth.
    #[test]
    fn values_a_row_does_not_see_still_spend_the_fuel() {
        let (sought, output) = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sought = Rc::new(Cell::new(0));
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, vc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                let sought = Rc::clone(&sought);
                lookup_range(
                    rc,
                    arrange(vc, "Values"),
                    "Lookup",
                    New,
                    move |_| {
                        sought.set(sought.get() + 1);
                        (Bound::Unbounded, Bound::Unbounded)
                    },
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |update| seen.borrow_mut().push(*update));
                (rows, values)
            });
            rows.update_at((10, 0), 0, 1);
            for value in 0..20 {
                values.update_at((10, value), 1, 1);
            }
            rows.close();
            values.close();
            while worker.step() {}
            (sought.get(), seen.take())
        });
        assert_eq!(sought, 3);
        assert_eq!(output, vec![]);
    }

    /// `logic` returns any number of rows per match, so a lookup carries a
    /// filter with it.
    #[test]
    fn logic_can_drop_a_match() {
        let rows = rows_of(vec![(1, 10), (5, 10)], vec![(10, 3), (10, 7)], |l, r| {
            lookup(
                l.map(|(x, y)| (y, x)),
                arrange(r, "Right"),
                "Lookup",
                New,
                Outer::Rows,
                |_, &x, &z| (z > x).then_some((x, z)),
            )
        });
        assert_eq!(rows, BTreeSet::from([(1, 3), (1, 7), (5, 7)]));
    }

    #[test]
    fn logic_can_emit_multiple_rows_per_match() {
        let rows = rows_of(vec![(10, 1)], vec![(10, 3)], |rows, values| {
            lookup(
                rows,
                arrange(values, "Values"),
                "Lookup",
                New,
                Outer::Rows,
                |_, &data, &value| [(data, value), (data, value + 1)],
            )
        });
        assert_eq!(rows, BTreeSet::from([(1, 3), (1, 4)]));
    }

    /// Rows are routed by their key's hash, as the arrangement is, so on
    /// several workers each row probes the worker that holds its key.
    #[test]
    fn rows_reach_the_worker_that_holds_their_key() {
        const KEYS: u64 = 8;
        let mut actual: Vec<(u64, u64)> = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut l, mut r) = worker.dataflow::<Once, _, _>(|scope| {
                let (l, lc) = scope.new_collection::<(u64, u64), diff::Static>();
                let (r, rc) = scope.new_collection::<(u64, u64), diff::Static>();
                let seen = Rc::clone(&seen);
                lookup(
                    lc.map(|(x, y)| (y, x)),
                    arrange(rc, "Right"),
                    "Lookup",
                    New,
                    Outer::Rows,
                    |_, &x, &z| Some((x, z)),
                )
                .inspect(move |(row, ..)| seen.borrow_mut().push(*row));
                (l, r)
            });
            if worker.index() == 0 {
                for key in 0..KEYS {
                    l.update((key, key), diff::Static);
                    r.update((key, key + 100), diff::Static);
                }
            }
            l.close();
            r.close();
            while worker.step() {}
            seen.take()
        })
        .unwrap()
        .join()
        .into_iter()
        .flat_map(Result::unwrap)
        .collect();
        actual.sort_unstable();
        assert_eq!(
            actual,
            vec![
                (0, 100),
                (1, 101),
                (2, 102),
                (3, 103),
                (4, 104),
                (5, 105),
                (6, 106),
                (7, 107)
            ]
        );
    }

    /// A row is answered once the arrangement's frontier passes its time,
    /// with both inputs still open; a row later than the capability of the
    /// message that carried it waits under its own time, and that earlier
    /// capability is released meanwhile.
    #[test]
    fn rows_are_answered_at_their_own_time_while_the_inputs_stay_open() {
        let (early, mut all) = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let probe = Handle::new();
            let (mut l, mut r) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (l, lc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (r, rc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                lookup(
                    lc.map(|(x, y)| (y, x)),
                    arrange(rc, "Right"),
                    "Lookup",
                    New,
                    Outer::Rows,
                    |_, &x, &z| Some((x, z)),
                )
                .inspect(move |update| seen.borrow_mut().push(*update))
                .probe_with(&probe);
                (l, r)
            });
            // Bounded, so a capability held too long fails instead of
            // hanging the test.
            let mut passed = |epoch: Epoch| {
                (0..1_000).any(|_| {
                    worker.step();
                    !probe.less_equal(&epoch)
                })
            };
            r.update((10, 100), 1);
            r.advance_to(1);
            r.flush();
            // One message under epoch 0's capability carries a row at each
            // of epochs 0 and 1.
            l.update_at((1, 10), 0, 1);
            l.update_at((2, 10), 1, 1);
            l.advance_to(1);
            l.flush();
            assert!(
                passed(0),
                "epoch 0 is released while the row at epoch 1 waits"
            );
            let early = seen.borrow().clone();
            r.update((10, 101), 1);
            r.advance_to(2);
            r.flush();
            l.advance_to(2);
            l.flush();
            assert!(
                passed(1),
                "the row at epoch 1 is answered once the arrangement passes it"
            );
            l.close();
            r.close();
            while worker.step() {}
            (early, seen.take())
        });
        assert_eq!(early, vec![((1, 100), 0, 1)]);
        all.sort_unstable();
        assert_eq!(
            all,
            vec![((1, 100), 0, 1), ((2, 100), 1, 1), ((2, 101), 1, 1)]
        );
    }

    /// Equal waiting rows share one answer with their weights summed;
    /// rows that cancel out are not answered at all.
    #[test]
    fn equal_waiting_rows_are_answered_once() {
        let output = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, vc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                lookup(
                    rc,
                    arrange(vc, "Values"),
                    "Lookup",
                    New,
                    Outer::Rows,
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |update| seen.borrow_mut().push(*update));
                (rows, values)
            });
            values.update((10, 100), 1);
            for (row, weight) in [((10, 1), 1), ((10, 1), 1), ((10, 2), 1), ((10, 2), -1)] {
                rows.update(row, weight);
            }
            rows.close();
            values.close();
            while worker.step() {}
            seen.take()
        });
        // As the operator emits it, before anything downstream consolidates.
        assert_eq!(output, vec![((1, 100), 0, 2)]);
    }

    /// A value whose updates up to a row's time cancel out is not matched,
    /// though the arrangement still holds them.
    #[test]
    fn a_value_gone_by_the_row_time_is_not_matched() {
        let output = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, vc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                lookup(
                    rc,
                    arrange(vc, "Values"),
                    "Lookup",
                    New,
                    Outer::Rows,
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |update| seen.borrow_mut().push(*update));
                (rows, values)
            });
            values.update_at((10, 100), 0, 1);
            values.update_at((10, 100), 1, -1);
            // The row at epoch 0 holds compaction back, so the row at epoch
            // 1 reads both updates rather than none.
            rows.update_at((10, 1), 0, 1);
            rows.update_at((10, 2), 1, 1);
            rows.close();
            values.close();
            while worker.step() {}
            seen.take()
        });
        // As the operator emits it, before anything downstream consolidates.
        assert_eq!(output, vec![((1, 100), 0, 1)]);
    }

    #[test]
    fn a_waiting_row_is_answered_as_of_its_time_while_later_rows_run_ahead() {
        let mut output = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, vc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                lookup(
                    rc,
                    arrange(vc, "Values"),
                    "Lookup",
                    New,
                    Outer::Rows,
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |update| seen.borrow_mut().push(*update));
                (rows, values)
            });
            rows.update_at((10, 1), 5, 1);
            rows.advance_to(10);
            rows.flush();
            // One batch an epoch, each merged into the trace under whatever
            // compaction the lookup allows by then.
            for epoch in 0..5 {
                values.update((10, 100 + u64::from(epoch)), 1);
                values.advance_to(epoch + 1);
                values.flush();
                for _ in 0..10 {
                    worker.step();
                }
            }
            rows.close();
            values.close();
            while worker.step() {}
            seen.take()
        });
        output.sort_unstable();
        assert_eq!(
            output,
            vec![
                ((1, 100), 5, 1),
                ((1, 101), 5, 1),
                ((1, 102), 5, 1),
                ((1, 103), 5, 1),
                ((1, 104), 5, 1),
            ]
        );
    }

    // Cases: outer loop.
    #[rstest]
    #[case(Outer::Rows)]
    #[case(Outer::Values)]
    fn a_lookup_combines_equal_prefixes_in_its_output_buffer(#[case] outer: Outer) {
        let output = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<Once, _, _>(|scope| {
                let (rows, rows_stream) = scope.new_collection::<(u64, u64), diff::Static>();
                let (values, values_stream) = scope.new_collection::<(u64, u64), diff::Static>();
                let seen = Rc::clone(&seen);
                lookup_consolidated(
                    rows_stream,
                    arrange(values_stream, "Values"),
                    "Lookup",
                    New,
                    outer,
                    move |&key, &row, &value| {
                        Some((
                            key,
                            match outer {
                                Outer::Rows => row,
                                Outer::Values => value,
                            },
                        ))
                    },
                )
                .inspect(move |(answer, ..)| seen.borrow_mut().push(*answer));
                (rows, values)
            });
            for item in [2, 1] {
                rows.update((10, item), diff::Static);
                values.update((10, item), diff::Static);
            }
            rows.close();
            values.close();
            while worker.step() {}
            seen.take()
        });
        assert_eq!(output, [(10, 1), (10, 2)]);
    }

    /// A key's answers come out row by row or value by value, as `outer`
    /// says.
    // Cases: outer, the answers as emitted.
    #[rstest]
    #[case(Outer::Rows, vec![(1, 100), (1, 101), (2, 100), (2, 101)])]
    #[case(Outer::Values, vec![(1, 100), (2, 100), (1, 101), (2, 101)])]
    fn outer_orders_a_keys_answers(#[case] outer: Outer, #[case] expected: Vec<(u64, u64)>) {
        let output = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rows_stream) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, values_stream) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                lookup(
                    rows_stream,
                    arrange(values_stream, "Values"),
                    "Lookup",
                    New,
                    outer,
                    |_, &data, &value| Some((data, value)),
                )
                .inspect(move |(answer, ..)| seen.borrow_mut().push(*answer));
                (rows, values)
            });
            for value in [101, 100] {
                values.update((10, value), 1);
            }
            for data in [2, 1] {
                rows.update((10, data), 1);
            }
            rows.close();
            values.close();
            while worker.step() {}
            seen.take()
        });
        // As the operator emits it, before anything downstream sorts it.
        assert_eq!(output, expected);
    }

    /// The group must yield before it finishes, then resume where it
    /// stopped, within a key's rows or at the next key, without losing or
    /// repeating an answer.
    // Cases: outer.
    #[rstest]
    #[case(Outer::Rows)]
    #[case(Outer::Values)]
    fn a_group_beyond_the_fuel_yields_and_resumes_in_full(#[case] outer: Outer) {
        let (done, yielded, mut output) = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let calls = Rc::new(Cell::new(0));
            let probe = Handle::new();
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rows_stream) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, values_stream) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                let calls = Rc::clone(&calls);
                lookup(
                    rows_stream,
                    arrange(values_stream, "Values"),
                    "Lookup",
                    New,
                    outer,
                    move |&key, &data, &value| {
                        calls.set(calls.get() + 1);
                        Some((key, data, value))
                    },
                )
                .inspect(move |update| seen.borrow_mut().push(*update))
                .probe_with(&probe);
                (rows, values)
            });
            // Four rows per key and time cost twelve units, exceeding the
            // test budget of eight before the next key is reached.
            for key in 0..2 {
                for value in 0..2 {
                    values.update((key, value), 1);
                }
                for data in 0..8 {
                    rows.update_at((key, data), Epoch::from(data % 2 == 1), 1);
                }
            }
            rows.close();
            values.close();
            let mut yielded = false;
            let done = (0..1_000).any(|_| {
                worker.step();
                yielded |= (1..32).contains(&calls.get());
                probe.done()
            });
            (done, yielded, seen.take())
        });
        assert!(done, "lookup did not finish within 1,000 scheduler steps");
        assert!(
            yielded,
            "all matches ran without returning control to the worker"
        );
        output.sort_unstable();
        assert_eq!(
            output,
            vec![
                ((0, 0, 0), 0, 1),
                ((0, 0, 1), 0, 1),
                ((0, 1, 0), 1, 1),
                ((0, 1, 1), 1, 1),
                ((0, 2, 0), 0, 1),
                ((0, 2, 1), 0, 1),
                ((0, 3, 0), 1, 1),
                ((0, 3, 1), 1, 1),
                ((0, 4, 0), 0, 1),
                ((0, 4, 1), 0, 1),
                ((0, 5, 0), 1, 1),
                ((0, 5, 1), 1, 1),
                ((0, 6, 0), 0, 1),
                ((0, 6, 1), 0, 1),
                ((0, 7, 0), 1, 1),
                ((0, 7, 1), 1, 1),
                ((1, 0, 0), 0, 1),
                ((1, 0, 1), 0, 1),
                ((1, 1, 0), 1, 1),
                ((1, 1, 1), 1, 1),
                ((1, 2, 0), 0, 1),
                ((1, 2, 1), 0, 1),
                ((1, 3, 0), 1, 1),
                ((1, 3, 1), 1, 1),
                ((1, 4, 0), 0, 1),
                ((1, 4, 1), 0, 1),
                ((1, 5, 0), 1, 1),
                ((1, 5, 1), 1, 1),
                ((1, 6, 0), 0, 1),
                ((1, 6, 1), 0, 1),
                ((1, 7, 0), 1, 1),
                ((1, 7, 1), 1, 1),
            ]
        );
    }

    /// A key whose answers outrun the fuel yields among them, even within
    /// one row's or one value's, resumes in the order `outer` says, and
    /// reads the key's values once; the next key then reads its own. Each
    /// answer carries its row's weight times its value's, resumed or not.
    // Cases: outer, rows of the key, values of the key.
    #[rstest]
    #[case(Outer::Rows, 4, 4)]
    #[case(Outer::Values, 4, 4)]
    #[case(Outer::Rows, 4, 3)]
    #[case(Outer::Values, 3, 4)]
    #[case(Outer::Rows, 1, 20)]
    #[case(Outer::Values, 20, 1)]
    fn a_key_beyond_the_fuel_yields_within_its_answers(
        #[case] outer: Outer,
        #[case] row_count: u64,
        #[case] value_count: u64,
    ) {
        let answers = row_count * value_count;
        let (done, yielded, asked, output) = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let calls = Rc::new(Cell::new(0));
            let probe = Handle::new();
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rows_stream) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (values, values_stream) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                let calls = Rc::clone(&calls);
                lookup(
                    rows_stream,
                    arrange(values_stream, "Values"),
                    "Lookup",
                    Counted,
                    outer,
                    move |_, &data, &value| {
                        calls.set(calls.get() + 1);
                        Some((data, value))
                    },
                )
                .inspect(move |(answer, _, weight)| seen.borrow_mut().push((*answer, *weight)))
                .probe_with(&probe);
                (rows, values)
            });
            // One key at one time, with more answers than the test budget
            // of eight, each value with one update, and after it a key with
            // one answer. Each value weighs its own negative count and each
            // row two, so an answer given another value's sum shows.
            for value in 100..100 + value_count {
                values.update((10, value), value_weight(value));
            }
            for data in 0..row_count {
                rows.update((10, data), 2);
            }
            values.update((11, 200), 1);
            rows.update((11, 0), 1);
            rows.close();
            values.close();
            ASKED.set(0);
            let mut yielded = false;
            let done = (0..1_000).any(|_| {
                worker.step();
                yielded |= (1..answers).contains(&calls.get());
                probe.done()
            });
            (done, yielded, ASKED.get(), seen.take())
        });
        assert!(done, "lookup did not finish within 1,000 scheduler steps");
        assert!(
            yielded,
            "the key's answers ran without returning control to the worker"
        );
        assert_eq!(
            asked,
            usize::try_from(value_count + 1).unwrap(),
            "each key's values were not read exactly once"
        );
        let answer = |data, value| ((data, value), 2 * value_weight(value));
        let mut expected: Vec<((u64, u64), diff::Mutable)> = match outer {
            Outer::Rows => (0..row_count)
                .flat_map(|data| (100..100 + value_count).map(move |value| answer(data, value)))
                .collect(),
            Outer::Values => (100..100 + value_count)
                .flat_map(|value| (0..row_count).map(move |data| answer(data, value)))
                .collect(),
        };
        expected.push(((0, 200), 1));
        // As the operator emits it, across its activations.
        assert_eq!(output, expected);
    }

    /// Returns the weight the fuel test gives `value` of its first key:
    /// -2 for 100, -3 for 101, and so on.
    fn value_weight(value: u64) -> diff::Mutable {
        98 - diff::Mutable::try_from(value).unwrap()
    }

    /// Each call passes at most its fuel in answers, in blocks, and the
    /// next call takes up where it stopped: within a row's values here,
    /// then within the one row of a longer run.
    // Cases: rows, values, the blocks each call of eight units passes.
    #[rstest]
    #[case(2, 5, vec![vec![(0..1, 0..5), (1..2, 0..3)], vec![(1..2, 3..5)]])]
    #[case(
        1,
        20,
        vec![vec![(0..1, 0..8)], vec![(0..1, 8..16)], vec![(0..1, 16..20)]],
    )]
    #[case(3, 4, vec![vec![(0..2, 0..4)], vec![(2..3, 0..4)]])]
    fn each_call_answers_no_more_than_its_fuel(
        #[case] rows: usize,
        #[case] values: usize,
        #[case] expected: Vec<Vec<(Range<usize>, Range<usize>)>>,
    ) {
        let mut position = Position::default();
        let mut calls = Vec::new();
        loop {
            let mut fuel = 8;
            let mut blocks = Vec::new();
            let answered =
                position.answer(Outer::Rows, rows, values, &mut fuel, |outers, inners| {
                    blocks.push((outers, inners));
                });
            calls.push(blocks);
            if answered {
                break;
            }
        }
        assert_eq!(calls, expected);
    }

    thread_local! {
        /// The number of times [`Counted`] has been asked on this thread
        /// whether a row sees an update.
        static ASKED: Cell<usize> = const { Cell::new(0) };
    }

    /// [`New`], counting in [`ASKED`] each update it is asked about while
    /// a key's values are read.
    #[derive(Debug, Clone, Copy)]
    struct Counted;

    impl super::super::sealed::Version for Counted {}

    impl<T: Timestamp> Version<T> for Counted {
        fn sees(self, update: &T, row: &T) -> bool {
            ASKED.set(ASKED.get() + 1);
            New.sees(update, row)
        }

        fn compaction(self, row: &T) -> T {
            New.compaction(row)
        }

        fn ready(self, frontier: AntichainRef<'_, T>, row: &T) -> bool {
            New.ready(frontier, row)
        }
    }

    /// A key stopped within resumes without its rows scanned again for
    /// where they end, so they are scanned once however many activations
    /// answer the key.
    // Cases: outer.
    #[rstest]
    #[case(Outer::Rows)]
    #[case(Outer::Values)]
    fn a_key_stopped_within_resumes_without_scanning_its_rows(#[case] outer: Outer) {
        // Rows of one key matching one value: an answer each, so eight
        // activations at the test budget of eight. A scan compares each row
        // but the last with the next.
        const ROWS: usize = 64;
        let (done, first, answers, compared) = timely::execute_directly(move |worker| {
            let calls = Rc::new(Cell::new(0));
            let probe = Handle::new();
            let (mut rows, mut values) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (rows, rows_stream) = scope.new_collection::<(Key, u64), diff::Mutable>();
                let (values, values_stream) = scope.new_collection::<(Key, u64), diff::Mutable>();
                let calls = Rc::clone(&calls);
                lookup(
                    rows_stream,
                    arrange(values_stream, "Values"),
                    "Lookup",
                    New,
                    outer,
                    move |_, _, _| {
                        calls.set(calls.get() + 1);
                        Some(())
                    },
                )
                .probe_with(&probe);
                (rows, values)
            });
            values.update((Key(10), 100), 1);
            for data in 0..ROWS {
                rows.update((Key(10), u64::try_from(data).unwrap()), 1);
            }
            rows.close();
            values.close();
            // Counts from the first activation that answers, so only the
            // resumptions.
            let mut first = None;
            let done = (0..1_000).any(|_| {
                worker.step();
                if first.is_none() && calls.get() > 0 {
                    first = Some(calls.get());
                    COMPARED.set(0);
                }
                probe.done()
            });
            (done, first, calls.get(), COMPARED.get())
        });
        assert!(done, "lookup did not finish within 1,000 scheduler steps");
        assert_eq!(answers, ROWS);
        assert!(
            first.is_some_and(|first| first < ROWS),
            "the key's answers ran without returning control to the worker"
        );
        assert!(
            compared < ROWS - 1,
            "resuming the key compared keys {compared} times, as many as a scan of its rows"
        );
    }

    thread_local! {
        /// The number of times [`Key`]s have been compared for equality on
        /// this thread.
        static COMPARED: Cell<usize> = const { Cell::new(0) };
    }

    /// A `u64` key, counting in [`COMPARED`] each equality comparison.
    #[derive(Debug, Clone, Copy, Serialize, Deserialize)]
    struct Key(u64);

    impl PartialEq for Key {
        fn eq(&self, other: &Self) -> bool {
            COMPARED.set(COMPARED.get() + 1);
            self.0 == other.0
        }
    }

    impl Eq for Key {}

    impl PartialOrd for Key {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Key {
        fn cmp(&self, other: &Self) -> Ordering {
            self.0.cmp(&other.0)
        }
    }

    impl Hash for Key {
        fn hash<H: Hasher>(&self, state: &mut H) {
            self.0.hash(state);
        }
    }

    /// Deterministic pseudo-random edges among `nodes` nodes.
    #[must_use]
    fn edges(nodes: u64, count: usize, mut state: u64) -> Vec<(u64, u64)> {
        let mut next = move || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 33) % nodes
        };
        (0..count).map(|_| (next(), next())).collect()
    }

    /// Computes `T(x, z) :- T(x, y), E(y, w), T(w, z)` from seed `S` in a
    /// batch loop, by binary joins or by one lookup chain per occurrence
    /// of `T`.
    fn fixpoint(
        seed: Vec<(u64, u64)>,
        extend: Vec<(u64, u64)>,
        evaluation: Evaluation,
    ) -> BTreeSet<(u64, u64)> {
        timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(BTreeSet::new()));
            let (mut s, mut e) = worker.dataflow::<Once, _, _>(|scope| {
                let (s, sc) = scope.new_collection::<(u64, u64), diff::Static>();
                let (e, ec) = scope.new_collection::<(u64, u64), diff::Static>();
                let e_by_y = arrange(ec.clone(), "E by y");
                let e_by_w = arrange(ec.map(|(y, w)| (w, y)), "E by w");
                let seen = Rc::clone(&seen);
                scope
                    .iterative::<u16, _, _>(|inner| {
                        let (variable, t) = Variable::new(inner, Product::new((), 1));
                        // Named so the arrangements below resolve before `set`.
                        let t: VecCollection<'_, OnceLoop, (u64, u64), diff::Static> = t;
                        let e_by_y = e_by_y.enter(inner);
                        let e_by_w = e_by_w.enter(inner);
                        let t_by_w = arrange(t.clone(), "T by w");
                        let t_by_y = arrange(t.clone().map(|(x, y)| (y, x)), "T by y");
                        let derived = match evaluation {
                            Evaluation::Lookup => {
                                // The chain driven by the first T reads the
                                // second as it stood before this iteration; the
                                // chain driven by the second reads the first as
                                // it stands now, so a derivation from two new
                                // rows is made by the second chain alone.
                                let first = lookup(
                                    t.clone().map(|(x, y)| (y, x)),
                                    e_by_y,
                                    "E by y",
                                    New,
                                    Outer::Rows,
                                    |_, &x, &w| Some((w, x)),
                                );
                                let first = lookup(
                                    first,
                                    t_by_w,
                                    "old T by w",
                                    Old,
                                    Outer::Rows,
                                    |_, &x, &z| Some((x, z)),
                                );
                                let second = lookup(
                                    t.clone(),
                                    e_by_w,
                                    "E by w",
                                    New,
                                    Outer::Rows,
                                    |_, &z, &y| Some((y, z)),
                                );
                                let second = lookup(
                                    second,
                                    t_by_y,
                                    "new T by y",
                                    New,
                                    Outer::Rows,
                                    |_, &z, &x| Some((x, z)),
                                );
                                first.concat(second)
                            }
                            Evaluation::Join => {
                                let te = join(t_by_y, e_by_y, "T join E", |_, &x, &w| Some((w, x)));
                                join(arrange(te, "TE by w"), t_by_w, "TE join T", |_, &x, &z| {
                                    Some((x, z))
                                })
                            }
                        };
                        let next = dedup(derived.concat(sc.enter(inner)));
                        variable.set(next.clone());
                        next.leave(scope)
                    })
                    .inspect(move |(row, ..)| {
                        seen.borrow_mut().insert(*row);
                    });
                (s, e)
            });
            for row in &seed {
                s.update(*row, diff::Static);
            }
            for row in &extend {
                e.update(*row, diff::Static);
            }
            s.close();
            e.close();
            while worker.step() {}
            seen.take()
        })
    }

    /// Two lookup chains, one reading the other occurrence of the relation
    /// as it stood before the iteration and one as it stands now, derive
    /// exactly the fixpoint the binary joins derive.
    #[test]
    fn lookup_chains_reach_the_fixpoint_binary_joins_reach() {
        let seed = edges(60, 120, 7);
        let extend = edges(60, 120, 13);
        let joined = fixpoint(seed.clone(), extend.clone(), Evaluation::Join);
        let looked_up = fixpoint(seed, extend, Evaluation::Lookup);
        assert!(joined.len() > 120, "the fixpoint grows past the seed");
        assert_eq!(looked_up, joined);
    }

    // Cases: evaluation.
    #[rstest]
    #[case(Evaluation::Join)]
    #[case(Evaluation::Lookup)]
    fn nonlinear_recursion_reaches_the_transitive_closure(#[case] evaluation: Evaluation) {
        let seed = vec![(1, 2), (2, 3), (3, 4)];
        let extend = vec![(2, 2), (3, 3), (4, 4)];
        assert_eq!(
            fixpoint(seed, extend, evaluation),
            BTreeSet::from([(1, 2), (1, 3), (1, 4), (2, 3), (2, 4), (3, 4)]),
        );
    }

    /// Updates by epoch: `(row, epoch, weight)`.
    type Changes = Vec<((u64, u64), u32, i32)>;

    /// Runs `build` over two signed inputs fed epoch by epoch and returns
    /// every output update, consolidated.
    fn signed_updates<B>(left: Changes, right: Changes, build: B) -> Vec<((u64, u64), u32, i32)>
    where
        B: for<'scope> Fn(
                VecCollection<'scope, Epoch, (u64, u64), diff::Mutable>,
                VecCollection<'scope, Epoch, (u64, u64), diff::Mutable>,
            ) -> VecCollection<'scope, Epoch, (u64, u64), diff::Mutable>
            + Send
            + Sync
            + 'static,
    {
        let mut updates = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut l, mut r) = worker.dataflow::<Epoch, _, _>(|scope| {
                let (l, lc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let (r, rc) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let seen = Rc::clone(&seen);
                build(lc, rc).inspect(move |update| seen.borrow_mut().push(*update));
                (l, r)
            });
            let last = left
                .iter()
                .chain(&right)
                .map(|(_, e, _)| *e)
                .max()
                .unwrap_or(0);
            for epoch in 0..=last {
                let left_updates = left.iter().filter(|(_, time, _)| *time == epoch);
                for (row, _, weight) in left_updates {
                    l.update(*row, *weight);
                }
                let right_updates = right.iter().filter(|(_, time, _)| *time == epoch);
                for (row, _, weight) in right_updates {
                    r.update(*row, *weight);
                }
                l.advance_to(epoch + 1);
                r.advance_to(epoch + 1);
            }
            l.close();
            r.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut updates);
        updates
    }

    /// Across epochs of inserts and deletes on both sides, a lookup from
    /// each side's changes, one reading the other as of its epoch and one
    /// as of before it, emits exactly the updates a join emits.
    #[test]
    fn two_lookups_emit_the_updates_a_join_emits_across_epochs() {
        let left: Changes = vec![
            ((1, 10), 0, 1),
            ((2, 10), 0, 1),
            ((3, 20), 1, 1),
            ((1, 10), 2, -1),
            ((4, 10), 2, 1),
        ];
        let right: Changes = vec![
            ((10, 100), 0, 1),
            ((20, 200), 0, 1),
            ((10, 101), 1, 1),
            ((10, 100), 2, -1),
            ((20, 201), 2, 1),
        ];
        let joined = signed_updates(left.clone(), right.clone(), |l, r| {
            join(
                arrange(l.map(|(x, y)| (y, x)), "Left by y"),
                arrange(r, "Right"),
                "Join",
                |_, &x, &z| Some((x, z)),
            )
        });
        let looked_up = signed_updates(left, right, |l, r| {
            let from_left = lookup(
                l.clone().map(|(x, y)| (y, x)),
                arrange(r.clone(), "Right"),
                "Left looks up right",
                New,
                Outer::Rows,
                |_, &x, &z| Some((x, z)),
            );
            let from_right = lookup(
                r,
                arrange(l.map(|(x, y)| (y, x)), "Left by y"),
                "Right looks up left",
                Old,
                Outer::Rows,
                |_, &z, &x| Some((x, z)),
            );
            from_left.concat(from_right)
        });
        assert_eq!(looked_up, joined);
        assert_eq!(
            looked_up,
            vec![
                ((1, 100), 0, 1),
                ((1, 100), 2, -1),
                ((1, 101), 1, 1),
                ((1, 101), 2, -1),
                ((2, 100), 0, 1),
                ((2, 100), 2, -1),
                ((2, 101), 1, 1),
                ((3, 200), 1, 1),
                ((3, 201), 2, 1),
                ((4, 101), 2, 1),
            ]
        );
    }

    /// Inside a mutable loop, whose clock orders its times only partly, a
    /// lookup against a relation fixed from the first epoch yields what a
    /// join yields, as the rows change from epoch to epoch.
    #[test]
    fn a_lookup_in_a_mutable_loop_yields_what_a_join_yields() {
        /// Every node each start reaches by hops, one lookup or join a step.
        fn reachable(starts: Changes, hops: Changes, evaluation: Evaluation) -> Changes {
            signed_updates(starts, hops, move |starts, hops| {
                let scope = starts.scope();
                let hops = arrange(hops, "Hops");
                scope.iterative::<Iteration, _, _>(|inner| {
                    let (variable, reach) = Variable::new(inner, Product::new(0, 1));
                    // Named so the arrangements below resolve before `set`.
                    let reach: VecCollection<'_, EpochLoop, (u64, u64), diff::Mutable> = reach;
                    let hops = hops.enter(inner);
                    let by_node = reach.map(|(start, node)| (node, start));
                    let step = match evaluation {
                        Evaluation::Lookup => lookup(
                            by_node,
                            hops,
                            "Step",
                            New,
                            Outer::Rows,
                            |_, &start, &next| Some((start, next)),
                        ),
                        Evaluation::Join => {
                            let by_node = arrange(by_node, "Reach by node");
                            join(by_node, hops, "Step", |_, &start, &next| {
                                Some((start, next))
                            })
                        }
                    };
                    let next = dedup(step.concat(starts.enter(inner)));
                    variable.set(next.clone());
                    next.leave(scope)
                })
            })
        }
        let starts: Changes = vec![
            ((1, 10), 0, 1),
            ((2, 20), 0, 1),
            ((3, 30), 1, 1),
            ((1, 10), 2, -1),
        ];
        let hops: Changes = vec![((10, 20), 0, 1), ((20, 30), 0, 1), ((30, 10), 0, 1)];
        let joined = reachable(starts.clone(), hops.clone(), Evaluation::Join);
        let looked_up = reachable(starts, hops, Evaluation::Lookup);
        assert_eq!(looked_up, joined);
        assert_eq!(
            looked_up,
            vec![
                ((1, 10), 0, 1),
                ((1, 10), 2, -1),
                ((1, 20), 0, 1),
                ((1, 20), 2, -1),
                ((1, 30), 0, 1),
                ((1, 30), 2, -1),
                ((2, 10), 0, 1),
                ((2, 20), 0, 1),
                ((2, 30), 0, 1),
                ((3, 10), 1, 1),
                ((3, 20), 1, 1),
                ((3, 30), 1, 1),
            ]
        );
    }
}
