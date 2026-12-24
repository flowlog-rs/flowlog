//! Merge overlaps while expanding one or two static output leaves.
//! The first join pairs a static range with the second leaf's lookup
//! keys. Each owner merges the matching runs for its output prefixes.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::binary_heap::PeekMut;
use std::mem;
use std::ops::Range;
use std::sync::Arc;

use differential_dataflow::AsCollection;
use differential_dataflow::Data;
use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::hashable::Hashable;
use differential_dataflow::operators::arrange::Arranged;
use differential_dataflow::trace::implementations::OffsetList;
use serde::Deserialize;
use serde::Serialize;
use timely::communication::Push;
use timely::container::CapacityContainerBuilder;
use timely::dataflow::StreamVec;
use timely::dataflow::channels::Message;
use timely::dataflow::channels::pact::DistributorPact;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::channels::pushers::exchange::Distributor;
use timely::dataflow::channels::pushers::exchange::DrainContainerDistributor;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::Operator;
use timely::progress::Stamp;
use timely::progress::Timestamp;

use super::Leaf;
use super::batch::Entered;
use crate::diff::Static;
use crate::time::OnceLoop;

/// A range of static values and the keys to probe at the second leaf.
#[derive(Clone, Debug)]
pub struct References<'scope, X: 'static, Z: 'static>(
    StreamVec<'scope, OnceLoop, (Leaf<X>, Vec<Z>, OnceLoop)>,
);

/// Groups matching rows of one iteration by their first lookup key.
/// Each group retains the static range and owns its sorted second keys.
#[must_use]
pub fn reference_groups<'scope, K, Z, X>(
    rows: VecCollection<'scope, OnceLoop, (K, Z), Static>,
    leaf: Arranged<'scope, Entered<K, X>>,
    name: &str,
) -> References<'scope, X, Z>
where
    K: ExchangeData + Hashable,
    Z: ExchangeData + Sync,
    X: ExchangeData + Sync,
{
    let exchange = Exchange::new(|((key, _), ..): &((K, Z), OnceLoop, Static)| key.hashed().into());
    let stream = rows
        .inner
        .binary_frontier(leaf.stream, exchange, Pipeline, name, move |_, _| {
            let mut batches = Vec::new();
            let mut pending = BTreeMap::new();
            move |(input, frontier), (parts, settled), output| {
                parts.for_each(|_, data| {
                    batches.extend(data.drain(..).filter_map(|span| span.inner));
                });
                input.for_each(|cap, data| {
                    for (pair, time, _) in data.drain(..) {
                        let (_, pairs) = pending
                            .entry(time)
                            .or_insert_with(|| (cap.delayed(&time, 0), Vec::new()));
                        pairs.push(pair);
                    }
                });
                if settled.frontier().less_equal(&OnceLoop::minimum()) {
                    return;
                }
                while let Some(entry) = pending.first_entry() {
                    let time = *entry.key();
                    if frontier.frontier().less_equal(&time) {
                        break;
                    }
                    let (cap, mut pairs) = entry.remove();
                    pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                    let mut session = output.session(&cap);
                    for batch in &batches {
                        let storage = &batch.inner().storage;
                        let all = &storage.keys.0;
                        let mut position = 0;
                        for group in pairs.chunk_by(|a, b| a.0 == b.0) {
                            let key = &group[0].0;
                            let mut step = 1;
                            while position + step < all.len() && &all[position + step] < key {
                                position += step;
                                step *= 2;
                            }
                            let stop = all.len().min(position + step + 1);
                            position += all[position..stop].partition_point(|k| k < key);
                            if all.get(position) == Some(key) {
                                let (start, end) = storage.vals.bounds(position);
                                let xs = Leaf {
                                    values: Arc::clone(&storage.vals.vals.0),
                                    range: start..end,
                                };
                                position += 1;
                                let mut keys: Vec<_> =
                                    group.iter().map(|(_, k)| k.clone()).collect();
                                keys.sort_unstable();
                                session.give((xs, keys, time));
                            }
                        }
                    }
                }
            }
        });
    References(stream)
}

/// Maps fixed-width signed key ranges to offsets in the sorted shard.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Fences {
    low: i64,
    shift: u32,
    starts: Vec<u32>,
}
fn ordered<K: 'static>(k: &K) -> Option<i64> {
    (k as &dyn std::any::Any)
        .downcast_ref::<(i32,)>()
        .map(|x| i64::from(x.0))
}
impl Fences {
    fn build<K: 'static>(keys: &[K]) -> Self {
        if keys.len() < 64 || keys.len() > u32::MAX as usize {
            return Self::default();
        }
        let Some(low) = ordered(&keys[0]) else {
            return Self::default();
        };
        let high = ordered(keys.last().unwrap()).unwrap();
        let scale = (((high - low) as u64 + 1) * 4).div_ceil(keys.len() as u64);
        let shift = scale.next_power_of_two().trailing_zeros();
        let mut starts = Vec::with_capacity(((high - low) >> shift) as usize + 2);
        for (i, key) in keys.iter().enumerate() {
            let slot = ((ordered(key).unwrap() - low) >> shift) as usize;
            if starts.len() <= slot {
                starts.resize(slot + 1, i as u32);
            }
        }
        starts.push(keys.len() as u32);
        Self { low, shift, starts }
    }
    #[inline]
    fn seek<K: Ord + 'static>(&self, keys: &[K], k: &K) -> Option<usize> {
        if let Some(val) = ordered(k)
            && !self.starts.is_empty()
        {
            let slot = ((val - self.low) >> self.shift) as usize;
            if slot >= self.starts.len() - 1 {
                return None;
            }
            let lo = self.starts[slot] as usize;
            let hi = self.starts[slot + 1] as usize;
            let page = &keys[lo..hi];
            let pos = if page.len() <= 20 {
                page.iter().position(|x| x == k)?
            } else {
                page.binary_search(k).ok()?
            };
            Some(lo + pos)
        } else {
            keys.binary_search(k).ok()
        }
    }
}
#[derive(Debug, Serialize, Deserialize)]
struct Shard<Z, W> {
    fences: Fences,
    keys: Arc<Vec<Z>>,
    offsets: Arc<OffsetList>,
    values: Arc<Vec<W>>,
}

#[derive(Debug)]
struct Index<Z, W> {
    entries: usize,
    keys: usize,
    shards: Vec<Arc<Shard<Z, W>>>,
    order: Vec<(usize, usize)>,
}

/// The position of a sorted value group within the published index.
#[derive(Debug)]
struct Run {
    shard: usize,
    range: Range<usize>,
}

impl<Z: Hashable + Ord + 'static, W> Index<Z, W> {
    fn find(&self, z: &Z) -> Option<Run> {
        let hash: u64 = z.hashed().into();
        let source = (hash % self.shards.len() as u64) as usize;
        let shard = &self.shards[source];
        let i = shard.fences.seek(&shard.keys, z)?;
        Some(self.run(source, i))
    }

    fn run(&self, source: usize, i: usize) -> Run {
        let shard = &self.shards[source];
        if shard.keys.len() == shard.values.len() {
            return Run {
                shard: source,
                range: i..i + 1,
            };
        }
        let offsets = &shard.offsets;
        Run {
            shard: source,
            range: offsets.index(i)..offsets.index(i + 1),
        }
    }

    fn values(&self, run: Run) -> &[W] {
        &self.shards[run.shard].values[run.range]
    }

    /// Enumerates the static rows reached from at least one delta row.
    /// For dense inputs a scan can stop at the first witness per key.
    /// For sparse inputs the merged keys drive individual probes.
    fn matches<'a>(
        &mut self,
        rows: impl ExactSizeIterator<Item = &'a [Z]> + Clone,
        mut emit: impl FnMut(Run),
    ) where
        Z: 'a,
    {
        // Bound the scan by twice the number of input values even if
        // none of the probes succeeds and every row must be checked.
        let visits = rows.clone().map(<[Z]>::len).sum::<usize>();
        if visits.saturating_mul(2) < self.keys.saturating_mul(rows.len()) {
            union(rows, |z| {
                if let Some(run) = self.find(z) {
                    emit(run);
                }
            });
            return;
        }
        if self.order.is_empty() {
            for (s, shard) in self.shards.iter().enumerate() {
                self.order.extend((0..shard.keys.len()).map(|i| (s, i)));
            }
            self.order
                .sort_unstable_by_key(|&(s, i)| &self.shards[s].keys[i]);
        }
        let mut cursors: Vec<_> = rows.collect();
        for &(s, i) in &self.order {
            let z = &self.shards[s].keys[i];
            if cursors.iter_mut().any(|cursor| {
                while let Some((head, rest)) = cursor.split_first() {
                    if head >= z {
                        return head == z;
                    }
                    *cursor = rest;
                }
                false
            }) {
                emit(self.run(s, i));
            }
        }
    }
}

type Partition<Z, W> = (u64, usize, Arc<Shard<Z, W>>);

/// Each partition has a single outer time. Publish its batch handles
/// once so owners of output prefixes can read any second-leaf key.
fn publish<'scope, Z: ExchangeData + Sync, W: ExchangeData + Sync>(
    leaf: Arranged<'scope, Entered<Z, W>>,
) -> StreamVec<'scope, OnceLoop, Partition<Z, W>> {
    let peers = leaf.stream.scope().peers();
    let source = leaf.stream.scope().index();
    leaf.stream
        .unary(Pipeline, "Share lookup partition", move |_, _| {
            move |input, output| {
                input.for_each(|cap, data| {
                    let mut session = output.session(&cap);
                    for batch in data.drain(..).filter_map(|span| span.inner) {
                        let storage = &batch.inner().storage;
                        let shard = Arc::new(Shard {
                            fences: Fences::build(&storage.keys.0),
                            keys: Arc::clone(&storage.keys.0),
                            offsets: Arc::clone(&storage.vals.offs.0),
                            values: Arc::clone(&storage.vals.vals.0),
                        });
                        session.give_iterator(
                            (0..peers as u64).map(|dest| (dest, source, Arc::clone(&shard))),
                        );
                    }
                });
            }
        })
}

#[derive(Debug)]
struct Round<X, Z> {
    cap: Capability<OnceLoop>,
    batches: Vec<(Leaf<X>, Vec<Z>)>,
    // Several prefixes can reuse one batch of second keys.
    rows: Vec<(X, usize)>,
    next: usize,
}

/// Expands against a settled arrangement at the loop's least time when
/// the projection only needs `x` and `w`. All witnesses `z` for the
/// same pair in one iteration yield one call to `logic`. The head still
/// checks earlier iterations and other rules.
#[must_use]
pub fn expand_union<'scope, Z, X, W, D>(
    references: References<'scope, X, Z>,
    arranged: Arranged<'scope, Entered<Z, W>>,
    name: &str,
    mut logic: impl FnMut(&X, &W) -> Option<D> + 'static,
) -> VecCollection<'scope, OnceLoop, D, Static>
where
    Z: ExchangeData + Sync + Hashable,
    X: ExchangeData + Hashable + Sync,
    W: ExchangeData + Sync,
    D: Data,
{
    let peers = references.0.scope().peers();
    let local = references.0.scope().index();
    let rows = references
        .0
        .unary(Pipeline, "Route static groups", move |_, _| {
            let mut seen = vec![false; peers];
            let mut owners = Vec::new();
            move |input, output| {
                input.for_each_stamp(|cap, containers| {
                    let mut session = output.session(&cap);
                    let groups = containers.flat_map(|data| data.drain(..));
                    for (xs, keys, time) in groups {
                        for x in xs.values() {
                            let worker = owner(x, peers);
                            if !mem::replace(&mut seen[worker], true) {
                                owners.push(worker);
                            }
                        }
                        // Send the keys once per owner. The last owner can
                        // take the original vector.
                        let Some(last) = owners.pop() else {
                            continue;
                        };
                        seen[last] = false;
                        for worker in owners.drain(..) {
                            seen[worker] = false;
                            session.give((worker, xs.clone(), keys.clone(), time));
                        }
                        session.give((last, xs, keys, time));
                    }
                });
            }
        });
    let by_x = Exchange::new(|row: &(usize, Leaf<X>, Vec<Z>, OnceLoop)| row.0 as u64);
    let route = Exchange::new(|packet: &Partition<Z, W>| packet.0);
    let scope = rows.scope();
    let partitions = publish(arranged);
    rows.binary_frontier(partitions, by_x, route, name, move |_, info| {
        let empty = Arc::new(Shard {
            fences: Fences::default(),
            keys: Arc::default(),
            values: Arc::default(),
            offsets: Arc::new(OffsetList::with_capacity(0)),
        });
        let mut index = Index {
            entries: 0,
            keys: 0,
            shards: vec![empty; scope.peers()],
            order: Vec::new(),
        };
        let mut buckets = None;
        let mut matches = Vec::new();
        let activator = scope.activator_for(info.address);
        let mut pending = BTreeMap::new();
        let mut tail = Default::default();
        move |(input, frontier), (parts, static_frontier), output| {
            parts.for_each(|_, data| {
                for (_, source, shard) in data.drain(..) {
                    index.entries += shard.values.len();
                    index.keys += shard.keys.len();
                    index.shards[source] = shard;
                }
            });
            input.for_each(|cap, data| {
                for (_, xs, keys, time) in data.drain(..) {
                    let round = pending.entry(time).or_insert_with(|| Round {
                        cap: cap.delayed(&time, 0),
                        batches: Vec::new(),
                        rows: Vec::new(),
                        next: 0,
                    });
                    round.batches.push((xs, keys));
                }
            });
            if static_frontier.frontier().less_equal(&OnceLoop::minimum()) {
                return;
            }
            let mut fuel = if cfg!(test) { 8_usize } else { 131_072 };
            while let Some(mut entry) = pending.first_entry() {
                let time = *entry.key();
                if frontier.frontier().less_equal(&time) {
                    break;
                }
                let round = entry.get_mut();
                let mut session = output.session(&round.cap);
                // Only the earliest closed round can yield. Keep its
                // unfinished container until that round completes.
                mem::swap(session.builder(), &mut tail);
                if round.next == 0 {
                    for (id, (xs, _)) in round.batches.iter().enumerate() {
                        for x in xs.values() {
                            if owner(x, peers) == local {
                                round.rows.push((x.clone(), id));
                            }
                        }
                    }
                    round.rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                }
                let groups = round.rows[round.next..].chunk_by(|a, b| a.0 == b.0);
                for group in groups {
                    index.matches(
                        group.iter().map(|(_, id)| round.batches[*id].1.as_slice()),
                        |run| matches.push(run),
                    );
                    let answer = |w: &W| {
                        if let Some(item) = logic(&group[0].0, w) {
                            fuel = fuel.saturating_sub(1);
                            session.give((item, time, Static));
                        }
                    };
                    // Only rank the static values when the cost of
                    // merging the runs would cover a full scan.
                    let visits: usize = matches.iter().map(|run| run.range.len()).sum();
                    let work =
                        visits.saturating_mul(matches.len().checked_ilog2().unwrap_or(0) as usize);
                    if work >= index.entries && !matches.is_empty() {
                        let buckets = buckets.get_or_insert_with(|| Buckets::new(&index));
                        buckets.merge(matches.drain(..), answer);
                    } else {
                        union(matches.drain(..).map(|run| index.values(run)), answer);
                    }
                    round.next += group.len();
                    if fuel == 0 {
                        mem::swap(session.builder(), &mut tail);
                        activator.activate();
                        return;
                    }
                }
                drop(session);
                entry.remove();
            }
        }
    })
    .as_collection()
}

fn owner<X: Hashable>(x: &X, peers: usize) -> usize {
    let h: u64 = x.hashed().into();
    (h % peers as u64) as usize
}

/// An ordered queue for merging many overlapping runs. Each bucket
/// links the runs currently headed by the same value. Advancing a run
/// always moves it to a later bucket, so no heap comparisons are needed.
#[derive(Debug)]
struct Buckets<W> {
    labels: Vec<W>,
    ranks: Vec<Vec<usize>>,
    heads: Vec<usize>,
}

impl<W: Ord + Clone> Buckets<W> {
    const END: usize = usize::MAX;

    fn new<Z>(index: &Index<Z, W>) -> Self {
        let mut labels: Vec<_> = index
            .shards
            .iter()
            .flat_map(|shard| shard.values.iter())
            .cloned()
            .collect();
        labels.sort_unstable();
        labels.dedup();
        let ranks = index
            .shards
            .iter()
            .map(|part| {
                part.values
                    .iter()
                    .map(|w| {
                        labels
                            .binary_search(w)
                            .expect("the labels include every static value")
                    })
                    .collect()
            })
            .collect();
        Self {
            heads: vec![Self::END; labels.len()],
            labels,
            ranks,
        }
    }

    fn merge(&mut self, runs: impl ExactSizeIterator<Item = Run>, mut emit: impl FnMut(&W)) {
        let mut cursors = Vec::with_capacity(runs.len());
        let mut low = self.labels.len();
        let mut high = 0;
        for run in runs {
            if let Some((&head, tail)) = self.ranks[run.shard][run.range].split_first() {
                low = low.min(head);
                high = high.max(head);
                let next = mem::replace(&mut self.heads[head], cursors.len());
                cursors.push((tail, next));
            }
        }
        while low <= high {
            let mut id = mem::replace(&mut self.heads[low], Self::END);
            if id != Self::END {
                emit(&self.labels[low]);
            }
            while id != Self::END {
                let (values, link) = cursors[id];
                if let Some((&next, tail)) = values.split_first() {
                    high = high.max(next);
                    cursors[id] = (tail, mem::replace(&mut self.heads[next], id));
                }
                id = link;
            }
            low += 1;
        }
    }
}

/// The inputs are strictly increasing. Merge equal heads before
/// advancing to the next value, without building the union as a set.
fn union<'a, V: Ord + 'a>(
    runs: impl ExactSizeIterator<Item = &'a [V]>,
    mut emit: impl FnMut(&'a V),
) {
    if runs.len() <= 1 {
        runs.flatten().for_each(emit);
        return;
    }
    let mut heads = Vec::with_capacity(runs.len());
    let mut tails = Vec::with_capacity(runs.len());
    for run in runs {
        if let Some((first, tail)) = run.split_first() {
            heads.push(Reverse((first, tails.len())));
            tails.push(tail);
        }
    }
    let mut heads = BinaryHeap::from(heads);
    let mut last = None;
    while let Some(mut top) = heads.peek_mut() {
        let Reverse((value, index)) = *top;
        if last != Some(value) {
            emit(value);
            last = Some(value);
        }
        match tails[index].split_first() {
            Some((next, tail)) => {
                tails[index] = tail;
                *top = Reverse((next, index));
            }
            None => {
                PeekMut::pop(top);
            }
        }
    }
}

/// Keep the original container when local prefix groups suffice.
struct LocalBatch<D> {
    own: usize,
    local: std::rc::Rc<std::cell::Cell<bool>>,
    by_prefix: D,
    used: bool,
}
impl<C: Default, D: Distributor<C>> Distributor<C> for LocalBatch<D> {
    fn partition<T: Clone, P: Push<Message<T, C>>>(
        &mut self,
        rows: &mut C,
        stamp: &Stamp<T>,
        outputs: &mut [P],
    ) {
        if self.local.get() {
            Message::push_at(rows, stamp.clone(), &mut outputs[self.own]);
        } else {
            self.used = true;
            self.by_prefix.partition(rows, stamp, outputs);
        }
    }
    fn flush<T: Clone, P: Push<Message<T, C>>>(&mut self, stamp: &Stamp<T>, outputs: &mut [P]) {
        if self.used {
            self.by_prefix.flush(stamp, outputs);
            self.used = false;
        }
    }
    fn relax(&mut self) {
        if !self.local.get() {
            self.by_prefix.relax();
        }
    }
}

/// Keeps prefixes together unless demand for their owner is high.
/// Merges each worker's sorted runs independently. Projection must use
/// only the prefix and the value, and the head must be idempotent.
#[must_use]
pub fn transpose_expand<'scope, Z, X, W, D>(
    rows: VecCollection<'scope, OnceLoop, (Z, X), Static>,
    arranged: Arranged<'scope, Entered<Z, W>>,
    name: &str,
    mut logic: impl FnMut(&X, &W) -> Option<D> + 'static,
) -> VecCollection<'scope, OnceLoop, D, Static>
where
    Z: ExchangeData + Sync + Hashable,
    X: ExchangeData + Hashable,
    W: ExchangeData + Sync + Copy,
    D: Data,
{
    let peers = rows.inner.scope().peers();
    let sparse = std::rc::Rc::new(std::cell::Cell::new(true));
    let sender = rows.inner.scope().index() as u64;
    let stay = sparse.clone();
    let mut requested = vec![0usize; peers];
    let mut total = 0;
    let mut epoch = OnceLoop::minimum();
    let assign = move |((y, x), time, _): &((Z, X), OnceLoop, Static)| {
        if *time != epoch {
            requested.fill(0);
            total = 0;
            epoch = *time;
        }
        let hx: u64 = x.hashed().into();
        let primary = (hx % peers as u64) as usize;
        let allowance = 256 + 2 * (total / peers);
        total += 1;
        requested[primary] += 1;
        // Count original demand so a spill cannot make a hot destination
        // immediately eligible again. The head absorbs cross-worker repeats.
        if requested[primary] <= allowance {
            hx
        } else {
            y.hashed().into()
        }
    };
    let by_x = DistributorPact(move |n| LocalBatch {
        local: stay,
        own: sender as usize,
        by_prefix: DrainContainerDistributor::<
            CapacityContainerBuilder<Vec<((Z, X), OnceLoop, Static)>>,
            _,
        >::new(assign, n),
        used: false,
    });
    let route = Exchange::new(|packet: &Partition<Z, W>| packet.0);
    let scope = rows.inner.scope();
    let partitions = publish(arranged);
    rows.inner
        .binary_frontier(partitions, by_x, route, name, move |_, info| {
            let empty = Arc::new(Shard {
                fences: Fences::default(),
                keys: Arc::default(),
                values: Arc::default(),
                offsets: Arc::new(OffsetList::with_capacity(0)),
            });
            let mut index = Index {
                entries: 0,
                keys: 0,
                shards: vec![empty; scope.peers()],
                order: Vec::new(),
            };
            let mut matches = Vec::new();

            let activator = scope.activator_for(info.address);
            let mut pending = BTreeMap::new();
            let mut spare = Vec::new();
            let mut tail = Default::default();
            move |(input, frontier), (parts, static_frontier), output| {
                parts.for_each(|_, data| {
                    for (_, source, shard) in data.drain(..) {
                        index.entries += shard.values.len();
                        index.keys += shard.keys.len();
                        index.shards[source] = shard;
                    }
                });
                input.for_each(|cap, data| {
                    for ((y, x), time, _) in data.drain(..) {
                        let round = pending.entry(time).or_insert_with(|| Delta {
                            cap: cap.delayed(&time, 0),
                            pairs: mem::take(&mut spare),
                            next: 0,
                        });
                        round.pairs.push((x, y));
                    }
                });
                if static_frontier.frontier().less_equal(&OnceLoop::minimum()) {
                    return;
                }
                // The average static fanout estimates how many repeated answers
                // a cross-worker shuffle could avoid per input row.
                sparse.set(index.entries < 2 * index.keys);
                let mut fuel = if cfg!(test) { 8_usize } else { 131_072 };
                while let Some(mut entry) = pending.first_entry() {
                    let time = *entry.key();
                    if frontier.frontier().less_equal(&time)
                        && (!sparse.get() || entry.get().pairs.len() > 131_072)
                    {
                        break;
                    }
                    let round = entry.get_mut();
                    let mut session = output.session(&round.cap);
                    // Resume a partial output container before sending another one.
                    mem::swap(session.builder(), &mut tail);
                    if round.next == 0 {
                        round.pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                    }
                    let groups = round.pairs[round.next..].chunk_by(|a, b| a.0 == b.0);
                    for group in groups {
                        matches.extend(group.iter().filter_map(|(_, y)| index.find(y)));
                        let answer = |w: &W| {
                            if let Some(item) = logic(&group[0].0, w) {
                                fuel = fuel.saturating_sub(1);
                                session.give((item, time, Static));
                            }
                        };
                        bound_tree(matches.drain(..).map(|run| index.values(run)), answer);
                        round.next += group.len();
                        if fuel == 0 && !frontier.frontier().less_equal(&time) {
                            mem::swap(session.builder(), &mut tail);
                            activator.activate();
                            return;
                        }
                    }
                    drop(session);
                    spare = entry.remove().pairs;
                    spare.clear();
                }
            }
        })
        .as_collection()
}

#[derive(Debug)]
struct Delta<X, Z> {
    cap: Capability<OnceLoop>,
    pairs: Vec<(X, Z)>,
    next: usize,
}

#[derive(Clone, Copy, Debug)]
struct PlayerHead<V> {
    key: V,
    slot: usize,
}

fn compete<V: Ord + Copy>(a: PlayerHead<V>, b: PlayerHead<V>) -> (PlayerHead<V>, PlayerHead<V>) {
    let earlier = a.key <= b.key;
    let lo = PlayerHead {
        key: a.key.min(b.key),
        slot: if earlier { a.slot } else { b.slot },
    };
    let hi = PlayerHead {
        key: a.key.max(b.key),
        slot: if earlier { b.slot } else { a.slot },
    };
    (lo, hi)
}

/// Merges sorted sets. Each internal node remembers only the loser of
/// its last match. An exhausted run can point to the largest real value
/// because the union needs just one copy of that value.
fn bound_tree<'a, V: Ord + Copy + 'a>(
    runs: impl ExactSizeIterator<Item = &'a [V]>,
    mut emit: impl FnMut(&V),
) {
    if runs.len() <= 1 {
        runs.flatten().for_each(emit);
        return;
    }
    let mut tails = Vec::with_capacity(runs.len());
    let mut winners = Vec::with_capacity(runs.len());
    let mut maximum = None;
    for run in runs {
        if let Some((&key, tail)) = run.split_first() {
            maximum = maximum.max(run.last().copied());
            winners.push(PlayerHead {
                key,
                slot: tails.len(),
            });
            tails.push(tail);
        }
    }
    let Some(maximum) = maximum else { return };
    let n = tails.len();
    let mut losers = winners.clone();
    for i in (1..n).rev() {
        let l = (2 * i) % n;
        let r = (2 * i + 1) % n;
        (winners[i], losers[i]) = compete(winners[l], winners[r]);
    }
    let mut best = winners[1 % n];
    let mut last = None;
    while best.key != maximum {
        if last != Some(best.key) {
            emit(&best.key);
            last = Some(best.key);
        }
        let mut p = (best.slot + n) >> 1;
        best.key = tails[best.slot]
            .split_off_first()
            .copied()
            .unwrap_or(maximum);
        while p != 0 {
            (best, losers[p]) = compete(best, losers[p]);
            p >>= 1;
        }
    }
    emit(&maximum);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_handles_empty_runs_and_a_shared_maximum() {
        let runs: [&[i32]; 6] = [&[1, 8, 9], &[], &[0, 2, 9], &[3, 8], &[0, 1, 4], &[1, 3, 9]];
        let mut seen = Vec::new();
        bound_tree(runs.into_iter(), |v| seen.push(*v));
        assert_eq!(seen, [0, 1, 2, 3, 4, 8, 9]);
    }

    #[test]
    fn sparse_key_ranges_include_both_i32_endpoints_and_skip_holes() {
        let mut keys = vec![(i32::MIN,)];
        keys.extend((-100..100).map(|x| (x,)));
        keys.push((i32::MAX,));
        let index = Fences::build(&keys);
        assert_eq!(index.seek(&keys, &(i32::MIN,)), Some(0));
        assert_eq!(index.seek(&keys, &(0,)), Some(101));
        assert_eq!(index.seek(&keys, &(100,)), None);
        assert_eq!(index.seek(&keys, &(i32::MAX,)), Some(201));
    }
}
