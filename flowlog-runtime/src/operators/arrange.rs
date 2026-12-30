//! Arrangements for generated FlowLog rules, by key or by self, kept as
//! sets where the weight asks for it.
//!
//! [`arrange`] and [`arrange_self`] select by weight.
//! `diff::Static` and `diff::Mutable` arrange as differential does.
//! `diff::Append` arranges as a set: a pair the trace already holds is
//! dropped before it becomes a batch, so the trace holds each pair once,
//! at its first time.
//!
//! [`arrange_set`] is the operator behind that and behind the
//! signed input dedup: differential's `arrange_core` driving a
//! [`SetBatcher`], which passes each extracted chain of updates through
//! the weight's [`SetRewrite`] before building its batch. The rewrite
//! reads the trace as it stands below the chain and changes or drops the
//! chain's updates so that the trace stays a set. The trace then holds
//! what the rewrite decided, and so does the batch stream, which makes the
//! trace the operator's only state.
//!
//! [`arrange_keys`] arranges keys by themselves, as differential's
//! `arrange_by_self` does, in one operator instead of two: its batcher,
//! [`Paired`], pairs each key with `()` as the key arrives.

use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::batcher::Batcher;
use differential_dataflow::batcher::Extract;
use differential_dataflow::batcher::merge::MergeBatcher;
use differential_dataflow::batcher::merge::Sealer;
use differential_dataflow::batcher::merge::vec::VecMerger;
use differential_dataflow::difference::Semigroup;
use differential_dataflow::hashable::Hashable;
use differential_dataflow::lattice::Lattice;
use differential_dataflow::logging::Logger;
use differential_dataflow::operators::arrange::Arranged;
use differential_dataflow::operators::arrange::TraceAgent;
use differential_dataflow::operators::arrange::arrangement::arrange_core;
use differential_dataflow::trace::BatchCursor;
use differential_dataflow::trace::Cursor;
use differential_dataflow::trace::Navigable;
use differential_dataflow::trace::Trace;
use differential_dataflow::trace::TraceReader;
use differential_dataflow::trace::cursor::cursor_list;
use differential_dataflow::trace::implementations::ContainerChunker;
use differential_dataflow::trace::implementations::KeyBatcher;
use differential_dataflow::trace::implementations::KeyBuilder;
use differential_dataflow::trace::implementations::KeySpine;
use differential_dataflow::trace::implementations::ValBuilder;
use differential_dataflow::trace::implementations::ValSpine;
use timely::dataflow::channels::pact::Exchange;
use timely::order::TotalOrder;
use timely::progress::Antichain;
use timely::progress::Timestamp;
use timely::progress::frontier::AntichainRef;

use crate::diff;

/// Arranges a `(key, value)` collection by key, under the name FlowLog
/// gives the step, as a set when its weight is `diff::Append`.
pub fn arrange<C: Arrange>(collection: C, name: &str) -> C::Arranged {
    collection.arrange(name)
}

/// Arranges a key-only collection by itself, under the name FlowLog gives
/// the step, as a set when its weight is `diff::Append`.
pub fn arrange_self<C: ArrangeSelf>(collection: C, name: &str) -> C::Arranged {
    collection.arrange_self(name)
}

// =============================================================================
// Arrange
// =============================================================================

/// Compile-time dispatch behind [`arrange`].
pub trait Arrange: Sized {
    /// The arrangement, the same type whichever weight selects it.
    type Arranged;

    /// See [`arrange`].
    fn arrange(self, name: &str) -> Self::Arranged;
}

/// Compile-time dispatch behind [`arrange_self`].
pub trait ArrangeSelf: Sized {
    /// The arrangement, the same type whichever weight selects it.
    type Arranged;

    /// See [`arrange_self`].
    fn arrange_self(self, name: &str) -> Self::Arranged;
}

/// Arranges a weight as differential does, with no rewrite.
macro_rules! arrange {
    ($weight:ty) => {
        impl<'scope, T, K, V> Arrange for VecCollection<'scope, T, (K, V), $weight>
        where
            T: Timestamp + Lattice + Ord,
            K: ExchangeData + Hashable,
            V: ExchangeData,
        {
            type Arranged = Arranged<'scope, TraceAgent<ValSpine<K, V, T, $weight>>>;

            fn arrange(self, name: &str) -> Self::Arranged {
                self.arrange_by_key_named(name)
            }
        }

        impl<'scope, T, K> ArrangeSelf for VecCollection<'scope, T, K, $weight>
        where
            T: Timestamp + Lattice + Ord,
            K: ExchangeData + Hashable,
        {
            type Arranged = Arranged<'scope, TraceAgent<KeySpine<K, T, $weight>>>;

            fn arrange_self(self, name: &str) -> Self::Arranged {
                arrange_keys(self, name, KeyBatcher::new)
            }
        }
    };
}

// A static collection is a set already: every update is at its scope's
// minimum time, where the batcher consolidates repeats. A signed one
// carries counts by design.
arrange!(diff::Static);
arrange!(diff::Mutable);

impl<'scope, T, K, V> Arrange for VecCollection<'scope, T, (K, V), diff::Append>
where
    T: Timestamp + Lattice + TotalOrder,
    K: ExchangeData + Hashable,
    V: ExchangeData,
{
    type Arranged = Arranged<'scope, TraceAgent<ValSpine<K, V, T, diff::Append>>>;

    fn arrange(self, name: &str) -> Self::Arranged {
        arrange_set::<
            K,
            V,
            T,
            diff::Append,
            ValBuilder<K, V, T, diff::Append>,
            ValSpine<K, V, T, diff::Append>,
        >(|batcher| self.arrange_named(name, batcher))
    }
}

impl<'scope, T, K> ArrangeSelf for VecCollection<'scope, T, K, diff::Append>
where
    T: Timestamp + Lattice + TotalOrder,
    K: ExchangeData + Hashable,
{
    type Arranged = Arranged<'scope, TraceAgent<KeySpine<K, T, diff::Append>>>;

    fn arrange_self(self, name: &str) -> Self::Arranged {
        arrange_set::<
            K,
            (),
            T,
            diff::Append,
            KeyBuilder<K, T, diff::Append>,
            KeySpine<K, T, diff::Append>,
        >(|batcher| arrange_keys(self, name, batcher))
    }
}

// =============================================================================
// Key arrangement
// =============================================================================

/// Arranges `keys` by themselves, as differential's `arrange_by_self`
/// does: each key goes to the worker its hash picks, where the batcher
/// that `batcher` builds receives it paired with `()`.
///
/// `name` names the operator in timely's log. Where the arrangement
/// stands in for one that a differential operator such as
/// `threshold_total` builds for itself, pass the name differential gives
/// it, so a profile reads the same either way.
///
/// Differential pairs the keys in a `map` of its own before arranging
/// them, which is an operator of its own. Pairing them in the batcher
/// instead makes the arrangement one operator, as one by key is.
pub(super) fn arrange_keys<'scope, K, T, R, B>(
    keys: VecCollection<'scope, T, K, R>,
    name: &str,
    batcher: impl FnOnce(Option<Logger>, usize) -> B,
) -> Arranged<'scope, TraceAgent<KeySpine<K, T, R>>>
where
    K: ExchangeData + Hashable,
    T: Timestamp + Lattice + Ord,
    R: ExchangeData + Semigroup,
    B: Batcher<
            Vec<Update<K, (), T, R>>,
            Time = T,
            Output: Into<<KeySpine<K, T, R> as TraceReader>::Batch>,
        > + 'static,
{
    // Differential routes a pair by the hash of its key alone, so a bare
    // key reaches the worker its pair would, and arrangements built either
    // way place a key alike.
    let exchange = Exchange::new(|(key, ..): &(K, T, R)| key.hashed().into());
    arrange_core(keys.inner, exchange, name, move |logger, operator_id| {
        Paired {
            batcher: batcher(logger, operator_id),
            pairs: Vec::new(),
        }
    })
}

/// A batcher of keys that pairs each with `()` for `batcher`.
struct Paired<B, K, T, R> {
    batcher: B,
    /// The pairs of the keys being inserted, kept empty between inserts
    /// so its allocation serves the next.
    pairs: Vec<Update<K, (), T, R>>,
}

impl<B, K, T, R> Batcher<Vec<(K, T, R)>> for Paired<B, K, T, R>
where
    B: Batcher<Vec<Update<K, (), T, R>>>,
{
    fn insert(&mut self, keys: &mut Vec<(K, T, R)>) {
        let pairs = keys
            .drain(..)
            .map(|(key, time, diff)| ((key, ()), time, diff));
        self.pairs.extend(pairs);
        self.batcher.insert(&mut self.pairs);
        // `insert` may leave the container it drains in any state.
        self.pairs.clear();
    }
}

impl<B: Extract, K, T, R> Extract for Paired<B, K, T, R> {
    type Time = B::Time;
    type Output = B::Output;

    fn extract<'a>(
        &'a mut self,
        upper: AntichainRef<'_, B::Time>,
    ) -> (Option<B::Output>, AntichainRef<'a, B::Time>) {
        self.batcher.extract(upper)
    }
}

// =============================================================================
// Set arrangement
// =============================================================================

/// One update of a `(key, value)` collection.
type Update<K, V, T, R> = ((K, V), T, R);

/// One chunk of an extracted chain: updates sorted by pair then time.
type Chunk<K, V, T, R> = Vec<Update<K, V, T, R>>;

/// Differential's merge batcher for vector updates, with each extracted
/// chain handed back unbuilt.
pub(super) type ChainBatcher<K, V, T, R> =
    MergeBatcher<ContainerChunker<Chunk<K, V, T, R>>, VecMerger<(K, V), T, R>, Unsealed>;

/// Builds a [`SetBatcher`] from the logger and operator id that
/// `arrange_core` passes its batcher's constructor.
type NewSetBatcher<K, V, T, R, Bu, Tr> =
    Box<dyn FnOnce(Option<Logger>, usize) -> SetBatcher<K, V, T, R, Bu, Tr>>;

/// Arranges as a set: `arrange` builds the arrangement, exchanging updates
/// by key, around the batcher it is handed, and each chain that batcher
/// extracts passes through `R`'s [`SetRewrite`] before `Bu` builds it
/// into a batch.
pub(super) fn arrange_set<'scope, K, V, T, R, Bu, Tr>(
    arrange: impl FnOnce(NewSetBatcher<K, V, T, R, Bu, Tr>) -> Arranged<'scope, TraceAgent<Tr>>,
) -> Arranged<'scope, TraceAgent<Tr>>
where
    K: ExchangeData,
    V: ExchangeData,
    T: Timestamp + TotalOrder,
    R: ExchangeData + SetRewrite<K, V, Tr>,
    Bu: Sealer<Chunk<K, V, T, R>, Output: Into<Tr::Batch>> + 'static,
    Tr: Trace<Time = T> + 'static,
{
    // `arrange_core` builds the batcher before the trace it feeds, so the
    // batcher reaches that trace through a cell filled here, once both
    // exist and before the dataflow runs.
    let lookup = Rc::new(RefCell::new(None));
    let batcher_lookup = Rc::clone(&lookup);
    let arranged = arrange(Box::new(move |logger, operator_id| SetBatcher {
        batcher: MergeBatcher::new(logger, operator_id),
        lookup: batcher_lookup,
        builder: PhantomData,
    }));
    let mut handle = arranged.trace.clone();
    // The rewrite reads whole spans, never a cut through the trace, so this
    // handle leaves merging to the trace's other readers.
    handle.set_physical_compaction(Antichain::new().borrow());
    *lookup.borrow_mut() = Some(handle);
    arranged
}

/// A [`ChainBatcher`] that runs `R`'s [`SetRewrite`] on each extracted
/// chain before `Bu` builds it into a batch.
pub(super) struct SetBatcher<K, V, T, R, Bu, Tr>
where
    K: ExchangeData,
    V: ExchangeData,
    T: Timestamp,
    R: ExchangeData + Semigroup,
    Tr: TraceReader,
{
    batcher: ChainBatcher<K, V, T, R>,
    /// The rewrite's own handle on the trace this batcher feeds.
    lookup: Rc<RefCell<Option<TraceAgent<Tr>>>>,
    builder: PhantomData<Bu>,
}

impl<K, V, T, R, Bu, Tr> Batcher<Vec<Update<K, V, T, R>>> for SetBatcher<K, V, T, R, Bu, Tr>
where
    K: ExchangeData,
    V: ExchangeData,
    T: Timestamp + TotalOrder,
    R: ExchangeData + SetRewrite<K, V, Tr>,
    Bu: Sealer<Chunk<K, V, T, R>>,
    Tr: TraceReader<Time = T>,
{
    fn insert(&mut self, container: &mut Vec<Update<K, V, T, R>>) {
        self.batcher.insert(container);
    }
}

impl<K, V, T, R, Bu, Tr> Extract for SetBatcher<K, V, T, R, Bu, Tr>
where
    K: ExchangeData,
    V: ExchangeData,
    T: Timestamp + TotalOrder,
    R: ExchangeData + SetRewrite<K, V, Tr>,
    Bu: Sealer<Chunk<K, V, T, R>>,
    Tr: TraceReader<Time = T>,
{
    type Time = T;
    type Output = Bu::Output;

    fn extract<'a>(
        &'a mut self,
        upper: AntichainRef<'_, T>,
    ) -> (Option<Bu::Output>, AntichainRef<'a, T>) {
        let (chain, retained) = self.batcher.extract(upper);
        let mut lookup = self.lookup.borrow_mut();
        let lookup = lookup
            .as_mut()
            .expect("arrange_set fills the lookup before the dataflow runs");
        let batch = chain.and_then(|mut chain| {
            // `arrange_core` inserts this batch only after extraction
            // returns, so the trace contains only previously emitted updates.
            let below = lookup
                .batches_through(Antichain::new().borrow())
                .expect("a trace yields every batch through the empty frontier");
            R::rewrite(below, &mut chain);
            chain.retain(|chunk| !chunk.is_empty());
            Bu::seal(&mut chain)
        });
        // The rewrite reads counts and presence, never times, so this
        // handle lets the trace advance its times to `upper`. A frontier
        // advance with no update never reaches the batcher and leaves the
        // bound behind until one does. That costs nothing: every time in
        // the trace lies at or below the bound, and on a total clock advancing
        // them to it merges them as far as advancing to the frontier would.
        lookup.set_logical_compaction(upper);
        (batch, retained)
    }
}

/// A [`Sealer`] whose output is the extracted chain itself, so the
/// rewrite can run before the batch is built.
pub(super) struct Unsealed;

impl<C> Sealer<C> for Unsealed {
    type Output = Vec<C>;

    fn seal(chain: &mut Vec<C>) -> Option<Vec<C>> {
        (!chain.is_empty()).then(|| std::mem::take(chain))
    }
}

// =============================================================================
// SetRewrite
// =============================================================================

/// How a weight keeps an arrangement a set: a rewrite of each extracted
/// chain against the trace below it, before the chain becomes a batch.
pub(super) trait SetRewrite<K, V, Tr: TraceReader>: Semigroup + Sized {
    /// Rewrites `chain`, sorted by pair then time and consolidated, against
    /// `below`: all previously emitted trace batches. Logical compaction
    /// may have advanced their update times to the chain's first time;
    /// rewrites must use counts and presence, not timestamp comparisons.
    /// The chunks must stay sorted; empty chunks are removed afterwards.
    fn rewrite(below: Vec<Tr::Batch>, chain: &mut [Chunk<K, V, Tr::Time, Self>]);
}

/// A signed arrangement is a set when it holds each key's membership: a
/// positive net on an absent key becomes `+1` and makes it present, a
/// negative net on a present key becomes `-1` and makes it absent, and
/// anything else is dropped. A key's updates in one chain apply in time
/// order. Membership is read through one merged cursor over the batches
/// below the chain, as `threshold_total` reads its counts; the clock is
/// total so that those batches contain the preceding updates and their
/// weights sum to the key's count.
impl<K, T> SetRewrite<K, (), KeySpine<K, T, diff::Mutable>> for diff::Mutable
where
    K: ExchangeData,
    T: Timestamp + Lattice + TotalOrder,
{
    fn rewrite(
        below: Vec<<KeySpine<K, T, diff::Mutable> as TraceReader>::Batch>,
        chain: &mut [Chunk<K, (), T, diff::Mutable>],
    ) {
        let (mut cursor, storage) = cursor_list(below);
        let mut last: Option<(K, bool)> = None;
        for chunk in chain.iter_mut() {
            for ((key, ()), _, diff) in chunk.iter_mut() {
                if !matches!(&last, Some((seen, _)) if seen == key) {
                    let mut count: i64 = 0;
                    cursor.seek_key(&storage, key);
                    if cursor.get_key(&storage) == Some(key) {
                        cursor.map_times(&storage, |_, d| count += i64::from(*d));
                    }
                    last = Some((key.clone(), count > 0));
                }
                let present = &mut last.as_mut().expect("set above").1;
                if *diff > 0 && !*present {
                    *diff = 1;
                    *present = true;
                } else if *diff < 0 && *present {
                    *diff = -1;
                    *present = false;
                } else {
                    *diff = 0;
                }
            }
            chunk.retain(|(_, _, diff)| *diff != 0);
        }
    }
}

/// An append arrangement is a set when it holds each pair once, at its
/// first time: an update whose pair the trace holds below the chain, or
/// that an earlier update of the chain announces, is dropped. The clock is
/// total so that "below the chain" is every earlier time.
///
/// Each batch below the chain is probed through its own cursor rather
/// than one merged cursor over all of them: `CursorList::seek_val`
/// forwards to every batch, including one whose keys are exhausted, which
/// indexes past that batch's offsets.
impl<K, V, T, Tr> SetRewrite<K, V, Tr> for diff::Append
where
    K: ExchangeData,
    V: ExchangeData,
    T: Timestamp + Lattice + TotalOrder,
    Tr: Trace<Time = T, Batch: Navigable + Clone> + 'static,
    for<'a> BatchCursor<Tr>: Cursor<Key<'a> = &'a K, Val<'a> = &'a V, Time = T>,
{
    fn rewrite(below: Vec<Tr::Batch>, chain: &mut [Chunk<K, V, T, diff::Append>]) {
        let mut cursors: Vec<_> = below.iter().map(|batch| (batch.cursor(), batch)).collect();
        let mut last: Option<(K, V)> = None;
        for chunk in chain.iter_mut() {
            chunk.retain(|((key, val), ..)| {
                if last.as_ref().is_some_and(|(k, v)| k == key && v == val) {
                    return false;
                }
                last = Some((key.clone(), val.clone()));
                !cursors.iter_mut().any(|(cursor, batch)| {
                    cursor.seek_key(batch, key);
                    cursor.get_key(batch) == Some(key) && {
                        cursor.seek_val(batch, val);
                        cursor.get_val(batch) == Some(val)
                    }
                })
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::collections::HashMap;
    use std::rc::Rc;

    use differential_dataflow::consolidation::consolidate_updates;
    use differential_dataflow::input::Input;
    use rstest::rstest;
    use timely::dataflow::Stream;
    use timely::dataflow::operators::probe::Handle;
    use timely::logging::TimelyEvent;
    use timely::logging::TimelyEventBuilder;
    use timely::order::Product;

    use super::*;
    use crate::operators::join;
    use crate::profile;
    use crate::time::LexLoop;

    type Row = (u64, char);

    /// Runs `updates`, one inner vector per epoch, through `arrange`,
    /// and returns the arranged collection's updates consolidated.
    fn arranged_updates<R>(updates: Vec<Vec<(Row, R)>>) -> Vec<(Row, u32, R)>
    where
        R: ExchangeData + Semigroup + Sync,
        for<'scope> VecCollection<'scope, u32, Row, R>:
            Arrange<Arranged = Arranged<'scope, TraceAgent<ValSpine<u64, char, u32, R>>>>,
    {
        let mut actual = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let probe = Handle::new();
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, rows) = scope.new_collection::<Row, R>();
                let seen = Rc::clone(&seen);
                arrange(rows, "Arrange")
                    .as_collection(|key, val| (*key, *val))
                    .inspect(move |update| seen.borrow_mut().push(update.clone()))
                    .probe_with(&probe);
                input
            });
            for (epoch, updates) in updates.into_iter().enumerate() {
                for (row, diff) in updates {
                    input.update(row, diff);
                }
                let next = epoch as u32 + 1;
                input.advance_to(next);
                input.flush();
                worker.step_while(|| probe.less_than(&next));
            }
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        actual
    }

    /// An append pair is arranged once, at its first epoch, however often
    /// later epochs or the same epoch announce it again; other values under
    /// the same key are kept.
    #[test]
    fn append_arranges_each_pair_once_at_its_first_time() {
        let actual = arranged_updates(vec![
            vec![
                ((1, 'a'), diff::Append),
                ((1, 'a'), diff::Append),
                ((2, 'b'), diff::Append),
            ],
            vec![((1, 'a'), diff::Append), ((1, 'c'), diff::Append)],
            vec![((2, 'b'), diff::Append), ((3, 'd'), diff::Append)],
        ]);
        assert_eq!(
            actual,
            vec![
                ((1, 'a'), 0, diff::Append),
                ((1, 'c'), 1, diff::Append),
                ((2, 'b'), 0, diff::Append),
                ((3, 'd'), 2, diff::Append),
            ]
        );
    }

    #[test]
    fn append_remembers_pairs_across_empty_epochs() {
        let actual = arranged_updates(vec![
            vec![((1, 'a'), diff::Append)],
            vec![],
            vec![],
            vec![((1, 'a'), diff::Append), ((1, 'b'), diff::Append)],
            vec![],
            vec![((1, 'b'), diff::Append)],
        ]);
        assert_eq!(
            actual,
            vec![((1, 'a'), 0, diff::Append), ((1, 'b'), 3, diff::Append)]
        );
    }

    /// A static collection arranges as differential does, with no rewrite:
    /// a pair announced at two epochs is held at both.
    #[test]
    fn static_arranges_every_announcement() {
        let actual = arranged_updates(vec![
            vec![((1, 'a'), diff::Static), ((1, 'a'), diff::Static)],
            vec![((1, 'a'), diff::Static)],
        ]);
        assert_eq!(
            actual,
            vec![((1, 'a'), 0, diff::Static), ((1, 'a'), 1, diff::Static)]
        );
    }

    /// A signed collection keeps its counts: arranging is differential's.
    #[test]
    fn signed_arranges_with_its_counts() {
        let actual = arranged_updates(vec![
            vec![((1, 'a'), 2), ((2, 'b'), 1)],
            vec![((1, 'a'), 1), ((2, 'b'), -1)],
        ]);
        assert_eq!(
            actual,
            vec![
                ((1, 'a'), 0, 2),
                ((1, 'a'), 1, 1),
                ((2, 'b'), 0, 1),
                ((2, 'b'), 1, -1)
            ]
        );
    }

    /// A pair announced twice inside one batch, at two times the frontier
    /// skipped past together, is still arranged once.
    #[test]
    fn append_keeps_the_first_of_two_times_in_one_batch() {
        let mut actual = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, rows) = scope.new_collection::<Row, diff::Append>();
                let seen = Rc::clone(&seen);
                arrange(rows, "Arrange")
                    .as_collection(|key, val| (*key, *val))
                    .inspect(move |update| seen.borrow_mut().push(*update));
                input
            });
            input.update((1, 'a'), diff::Append);
            input.advance_to(1);
            input.update((1, 'a'), diff::Append);
            input.update((2, 'b'), diff::Append);
            input.advance_to(2);
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(
            actual,
            vec![((1, 'a'), 0, diff::Append), ((2, 'b'), 1, diff::Append)]
        );
    }

    /// A key-only append collection arranges by itself as a set too.
    #[test]
    fn append_arranges_keys_by_self_once() {
        let mut actual = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let probe = Handle::new();
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, keys) = scope.new_collection::<u64, diff::Append>();
                let seen = Rc::clone(&seen);
                arrange_self(keys, "Arrange")
                    .as_collection(|key, ()| *key)
                    .inspect(move |update| seen.borrow_mut().push(*update))
                    .probe_with(&probe);
                input
            });
            for (epoch, keys) in [vec![1, 2, 2], vec![1, 3], vec![3]].into_iter().enumerate() {
                for key in keys {
                    input.update(key, diff::Append);
                }
                let next = epoch as u32 + 1;
                input.advance_to(next);
                input.flush();
                worker.step_while(|| probe.less_than(&next));
            }
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(
            actual,
            vec![
                (1, 0, diff::Append),
                (2, 0, diff::Append),
                (3, 1, diff::Append)
            ]
        );
    }

    /// The case the set arrangement exists for: a pair announced at two
    /// epochs, read as `+1` by a signed join, is retracted in full when the
    /// signed side deletes, because the join met it once.
    #[test]
    fn a_signed_join_against_a_set_arrangement_cancels_exactly() {
        let mut actual = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let probe = Handle::new();
            let (mut rows, mut marks) = worker.dataflow::<u32, _, _>(|scope| {
                let (rows, pairs) = scope.new_collection::<(u64, ()), diff::Append>();
                let (marks, keys) = scope.new_collection::<(u64, ()), diff::Mutable>();
                let seen = Rc::clone(&seen);
                join(
                    arrange(keys, "Marks"),
                    arrange(pairs, "Pairs"),
                    "Join",
                    |key, _, _| Some(*key),
                )
                .inspect(move |update| seen.borrow_mut().push(*update))
                .probe_with(&probe);
                (rows, marks)
            });
            rows.update((5, ()), diff::Append);
            marks.update((5, ()), 1);
            rows.advance_to(1);
            marks.advance_to(1);
            rows.update((5, ()), diff::Append);
            rows.advance_to(3);
            marks.advance_to(3);
            marks.update((5, ()), -1);
            rows.close();
            marks.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(actual, vec![(5, 0, 1), (5, 3, -1)]);
    }

    /// The set arrangement routes an update by its key alone, as
    /// differential's own arrangements do, so both place a key on the same
    /// worker and a join across them meets every match on many workers.
    #[test]
    fn a_set_arrangement_places_each_key_where_differential_does() {
        const KEYS: u64 = 64;
        let mut actual: Vec<_> = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut marks) = worker.dataflow::<u32, _, _>(|scope| {
                let (rows, pairs) = scope.new_collection::<(u64, ()), diff::Append>();
                let (marks, keys) = scope.new_collection::<(u64, ()), diff::Mutable>();
                let seen = Rc::clone(&seen);
                join(
                    arrange(keys, "Marks"),
                    arrange(pairs, "Pairs"),
                    "Join",
                    |key, _, _| Some(*key),
                )
                .inspect(move |update| seen.borrow_mut().push(*update));
                (rows, marks)
            });
            if worker.index() == 0 {
                for key in 0..KEYS {
                    rows.update((key, ()), diff::Append);
                    marks.update((key, ()), 1);
                }
            }
            rows.close();
            marks.close();
            while worker.step() {}
            seen.take()
        })
        .unwrap()
        .join()
        .into_iter()
        .flat_map(Result::unwrap)
        .collect();
        consolidate_updates(&mut actual);
        assert_eq!(actual, (0..KEYS).map(|key| (key, 0, 1)).collect::<Vec<_>>());
    }

    /// `arrange_keys` routes a bare key by its hash, as differential routes
    /// a pair by its key's, so an arrangement by self places a key where one
    /// by key places its pairs, and a join across them meets every match on
    /// many workers.
    #[test]
    fn an_arrangement_by_self_places_each_key_where_one_by_key_does() {
        const KEYS: u64 = 64;
        let mut actual: Vec<_> = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut keys, mut rows) = worker.dataflow::<u32, _, _>(|scope| {
                let (keys, by_self) = scope.new_collection::<u64, diff::Mutable>();
                let (rows, pairs) = scope.new_collection::<Row, diff::Mutable>();
                let seen = Rc::clone(&seen);
                join(
                    arrange_self(by_self, "Keys"),
                    arrange(pairs, "Pairs"),
                    "Join",
                    |key, (), &val| Some((*key, val)),
                )
                .inspect(move |update| seen.borrow_mut().push(*update));
                (keys, rows)
            });
            if worker.index() == 0 {
                for key in 0..KEYS {
                    keys.update(key, 1);
                    rows.update((key, 'a'), 1);
                }
            }
            keys.close();
            rows.close();
            while worker.step() {}
            seen.take()
        })
        .unwrap()
        .join()
        .into_iter()
        .flat_map(Result::unwrap)
        .collect();
        consolidate_updates(&mut actual);
        assert_eq!(
            actual,
            (0..KEYS).map(|key| ((key, 'a'), 0, 1)).collect::<Vec<_>>()
        );
    }

    /// An arrangement by self is the arrangement alone, one operator, as
    /// one by key is: its keys pair with `()` in its batcher, not in a map.
    // Cases: weight.
    #[rstest]
    #[case::static_relation(diff::Static)]
    #[case::mutable_relation(1)]
    #[case::append_relation(diff::Append)]
    fn an_arrangement_by_self_is_one_operator<R>(#[case] _weight: R)
    where
        R: ExchangeData + Semigroup,
        for<'scope> VecCollection<'scope, u32, u64, R>: ArrangeSelf,
    {
        let operators = timely::execute_directly(|worker| {
            let operators = Rc::new(RefCell::new(Vec::new()));
            let log = Rc::clone(&operators);
            worker
                .log_register()
                .expect("execute_directly enables logging")
                .insert::<TimelyEventBuilder, _>("timely", move |_, events| {
                    for (_, event) in events.iter().flatten() {
                        if let TimelyEvent::Operates(operator) = event {
                            log.borrow_mut().push(operator.name.clone());
                        }
                    }
                });
            worker.dataflow::<u32, _, _>(|scope| {
                let (_input, keys) = scope.new_collection::<u64, R>();
                arrange_self(keys, "Arrange: by self");
            });
            while worker.step() {}
            operators.take()
        });
        // Timely logs a scope after the operators in it.
        assert_eq!(operators, ["Input", "Arrange: by self", "Dataflow"]);
    }

    /// An arrangement sends each update to the worker its key's hash
    /// picks, and Timely reads only the hash's low bits when the worker
    /// count is a power of two. Keys whose columns are correlated must still
    /// reach every worker, none with twice its even share: under
    /// differential 0.25's FNV hash, `(x, x)` keys reached 8 of 32 workers
    /// (#432).
    // Cases: key shape.
    #[rstest]
    #[case::diagonal(|x: i32| (x, x))]
    #[case::successor(|x: i32| (x, x + 1))]
    #[case::scaled(|x: i32| (x.wrapping_mul(4096), x.wrapping_mul(4096)))]
    fn correlated_keys_reach_every_worker(#[case] key: fn(i32) -> (i32, i32)) {
        const KEYS: usize = 1 << 16;
        const WORKERS: usize = 32;
        let shares: Vec<usize> = timely::execute(timely::Config::process(WORKERS), move |worker| {
            let share = Rc::new(Cell::new(0));
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, rows) = scope.new_collection::<((i32, i32), ()), diff::Static>();
                let share = Rc::clone(&share);
                arrange(rows, "Arrange")
                    .as_collection(|key, ()| *key)
                    .inspect(move |_| share.set(share.get() + 1));
                input
            });
            if worker.index() == 0 {
                for x in 0..KEYS as i32 {
                    input.update((key(x), ()), diff::Static);
                }
            }
            input.close();
            while worker.step() {}
            share.get()
        })
        .unwrap()
        .join()
        .into_iter()
        .map(Result::unwrap)
        .collect();
        let largest = shares.iter().copied().max().unwrap();
        assert!(
            shares.iter().all(|&share| share > 0),
            "keys per worker: {shares:?}"
        );
        assert!(largest < 2 * KEYS / WORKERS, "keys per worker: {shares:?}");
    }

    /// The profiler counts a channel's records as batches, not tuples, when
    /// the type timely logs for the channel mentions `Batch`
    /// (`profile::ships_batches`). So the type must mention it out of every
    /// arrangement FlowLog builds, in its own scope or entered into a loop,
    /// and out of no collection.
    // Cases: weight.
    #[rstest]
    #[case::static_relation(diff::Static)]
    #[case::mutable_relation(1)]
    #[case::append_relation(diff::Append)]
    fn a_channel_type_mentions_batch_exactly_when_it_ships_batches<R>(#[case] _weight: R)
    where
        R: ExchangeData + Semigroup,
        for<'scope> VecCollection<'scope, u32, Row, R>:
            Arrange<Arranged = Arranged<'scope, TraceAgent<ValSpine<u64, char, u32, R>>>>,
        for<'scope> VecCollection<'scope, u32, u64, R>:
            ArrangeSelf<Arranged = Arranged<'scope, TraceAgent<KeySpine<u64, u32, R>>>>,
    {
        /// The scope address and output port that timely logs as the
        /// source of every channel out of `stream`.
        fn origin<T: Timestamp, C>(stream: &Stream<'_, T, C>) -> (Vec<usize>, (usize, usize)) {
            let source = stream.name();
            (stream.scope().addr().to_vec(), (source.node, source.port))
        }

        let (channels, origins) = timely::execute_directly(|worker| {
            let channels = Rc::new(RefCell::new(Vec::new()));
            let log = Rc::clone(&channels);
            worker
                .log_register()
                .expect("execute_directly enables logging")
                .insert::<TimelyEventBuilder, _>("timely", move |_, events| {
                    for (_, event) in events.iter().flatten() {
                        if let TimelyEvent::Channels(channel) = event {
                            log.borrow_mut().push(channel.clone());
                        }
                    }
                });
            let origins = worker.dataflow::<u32, _, _>(|scope| {
                let mut origins = Vec::new();
                let (_input, rows) = scope.new_collection::<Row, R>();
                origins.push(("rows", origin(&rows.inner)));
                let by_key = arrange(rows.clone(), "Arrange: by key");
                let by_self = arrange_self(rows.map(|(key, _)| key), "Arrange: by self");
                origins.push(("by key", origin(&by_key.stream)));
                origins.push(("by self", origin(&by_self.stream)));
                scope.iterative::<u16, _, _>(|inner| {
                    let by_key = by_key.enter(inner);
                    let by_self = by_self.enter(inner);
                    origins.push(("by key, entered", origin(&by_key.stream)));
                    origins.push(("by self, entered", origin(&by_self.stream)));
                    let rows = by_key.as_collection(|key, val| (*key, *val));
                    origins.push(("rows in the loop", origin(&rows.inner)));
                    rows.leave(scope);
                    by_self.as_collection(|key, ()| *key).leave(scope);
                });
                origins
            });
            while worker.step() {}
            (channels.take(), origins)
        });
        // Every channel out of one stream carries that stream's type.
        let types: HashMap<_, _> = channels
            .into_iter()
            .map(|channel| ((channel.scope_addr, channel.source), channel.typ))
            .collect();
        let ships_batches: Vec<_> = origins
            .iter()
            .map(|(stream, origin)| {
                let typ = types
                    .get(origin)
                    .unwrap_or_else(|| panic!("no channel out of {stream}"));
                (*stream, profile::ships_batches(typ))
            })
            .collect();
        assert_eq!(
            ships_batches,
            vec![
                ("rows", false),
                ("by key", true),
                ("by self", true),
                ("by key, entered", true),
                ("by self, entered", true),
                ("rows in the loop", false),
            ]
        );
    }

    /// The set arrangement compiles at the total clocks an append
    /// collection lives at, and the pass-through weights at every clock.
    #[test]
    fn every_supported_weight_and_clock_pairing_arranges() {
        fn admits<T: Timestamp + Lattice + Ord>()
        where
            VecCollection<'static, T, Row, diff::Static>: Arrange,
            VecCollection<'static, T, u64, diff::Static>: ArrangeSelf,
            VecCollection<'static, T, Row, diff::Mutable>: Arrange,
            VecCollection<'static, T, u64, diff::Mutable>: ArrangeSelf,
        {
        }
        fn admits_append<T: Timestamp + Lattice + TotalOrder>()
        where
            VecCollection<'static, T, Row, diff::Append>: Arrange,
            VecCollection<'static, T, u64, diff::Append>: ArrangeSelf,
        {
        }
        admits::<()>();
        admits::<u32>();
        admits::<Product<(), u16>>();
        admits::<Product<u32, u16>>();
        admits::<LexLoop>();
        admits_append::<u32>();
        admits_append::<LexLoop>();
    }
}
