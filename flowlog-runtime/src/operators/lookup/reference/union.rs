//! The join key chooses the worker that probes each static leaf.
//! Only matched runs are routed by output prefix for the final merge.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::binary_heap::PeekMut;
use std::marker::PhantomData;
use std::mem;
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
use timely::dataflow::StreamVec;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::Operator;
use timely::dataflow::operators::vec::Broadcast;
use timely::progress::Timestamp;

use super::Groups;
use super::Leaf;
use super::batch::Entered;
use super::probe;
use crate::diff::Static;
use crate::time::OnceLoop;

/// A physical index in the generated plan. Two layouts of the same
/// relation can have identical Rust key and value types.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Arrangement<const ID: u64>;

/// A shared input for all the lookups on one index in a loop.
#[derive(Clone, Copy, Debug)]
pub struct BoundArrangement<const ID: u64, T>(T);

impl<const ID: u64> Arrangement<ID> {
    /// Binds the index once at loop entry. Every reader infers its identity
    /// from this binding, including both occurrences of a self-join.
    #[must_use]
    pub fn bind<T>(arranged: &T) -> BoundArrangement<ID, &T> {
        BoundArrangement(arranged)
    }
}

/// The block supplies the partition. All projected columns of this
/// occurrence read the same run of rows.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
#[repr(transparent)]
struct Ref<A>(u32, #[serde(skip)] PhantomData<A>);

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
struct Partition<const ARR: u64> {
    id: usize,
    high: u32,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Located<const ARR: u64> {
    id: usize,
    high: u32,
    offset: Ref<Arrangement<ARR>>,
}

impl<const ARR: u64> Located<ARR> {
    fn new(id: usize, slot: usize) -> Self {
        Self {
            id,
            high: ((slot as u64) >> 32) as u32,
            offset: Ref(slot as u32, PhantomData),
        }
    }
    fn partition(self) -> Partition<ARR> {
        Partition {
            id: self.id,
            high: self.high,
        }
    }
}

#[derive(Clone, Debug)]
struct Shard<V, const ARR: u64> {
    id: usize,
    values: Arc<Vec<V>>,
    offsets: Arc<OffsetList>,
}

impl<V: Serialize, const ARR: u64> Serialize for Shard<V, ARR> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        (
            self.id,
            self.values.as_slice(),
            self.offsets.as_ref().into_iter().collect::<Vec<_>>(),
        )
            .serialize(serializer)
    }
}
impl<'de, V: Deserialize<'de>, const ARR: u64> Deserialize<'de> for Shard<V, ARR> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (id, values, ends) = <(usize, Vec<V>, Vec<usize>)>::deserialize(deserializer)?;
        let mut offsets = OffsetList::with_capacity(ends.len());
        for end in ends {
            offsets.push(end);
        }
        Ok(Self {
            id,
            values: Arc::new(values),
            offsets: Arc::new(offsets),
        })
    }
}

struct Columns<V, const ARR: u64>(Vec<Option<Shard<V, ARR>>>);

impl<V, const ARR: u64> Columns<V, ARR> {
    fn insert(&mut self, shard: Shard<V, ARR>) {
        let id = shard.id;
        if id >= self.0.len() {
            self.0.resize_with(id + 1, || None);
        }
        self.0[id] = Some(shard);
    }
    fn window(&self, p: Partition<ARR>) -> Window<'_, V, ARR> {
        let shard = self.0[p.id]
            .as_ref()
            .expect("every static batch is bound before expansion");
        Window {
            shard,
            base: ((p.high as u64) << 32) as usize,
        }
    }
}
#[derive(Clone, Copy)]
struct Window<'a, V, const ARR: u64> {
    shard: &'a Shard<V, ARR>,
    base: usize,
}

impl<'a, V, const ARR: u64> Window<'a, V, ARR> {
    fn values(&self, offset: Ref<Arrangement<ARR>>) -> &'a [V] {
        let slot = self.base + offset.0 as usize;
        let offsets = &self.shard.offsets;
        if offsets.len() == self.shard.values.len() + 1 {
            return &self.shard.values[slot..slot + 1];
        }
        &self.shard.values[offsets.index(slot)..offsets.index(slot + 1)]
    }
}

type Bindings<'scope, V, const ARR: u64> = StreamVec<'scope, OnceLoop, Shard<V, ARR>>;

/// Publish the two sealed columns once. The probe and this reader see
/// the same nonempty batches from the same local stream in FIFO order.
fn publish<'scope, const ARR: u64, K: ExchangeData, V: ExchangeData + Sync>(
    index: BoundArrangement<ARR, &Arranged<'scope, Entered<K, V>>>,
) -> Bindings<'scope, V, ARR> {
    let arranged = index.0;
    let scope = arranged.stream.scope();
    let mut id = scope.index();
    let peers = scope.peers();
    arranged
        .stream
        .clone()
        .unary(Pipeline, "Bind static columns", move |_, _| {
            move |input, output| {
                input.for_each(|cap, data| {
                    let mut session = output.session(&cap);
                    for batch in data.drain(..).filter_map(|span| span.inner) {
                        let storage = &batch.inner().storage;
                        session.give(Shard {
                            id,
                            values: Arc::clone(&storage.vals.vals.0),
                            offsets: Arc::clone(&storage.vals.offs.0),
                        });
                        id += peers;
                    }
                });
            }
        })
        .broadcast()
}

type ReferenceUpdate<Z, const ARR: u64> = ((Z, Located<ARR>), OnceLoop, Static);

/// Keeps the second key by value and carries the first lookup's source
/// arrangement in the type. Column handles travel only on the static input.
#[derive(Clone, Debug)]
pub struct References<'scope, X: 'static, Z: 'static, const ARR: u64> {
    rows: StreamVec<'scope, OnceLoop, ReferenceUpdate<Z, ARR>>,
    columns: Bindings<'scope, X, ARR>,
}

/// Keeps one reference to the matched run alongside the next key.
#[must_use]
pub fn reference_groups<'scope, const ARR: u64, K, Z, X>(
    rows: VecCollection<'scope, OnceLoop, (K, Z), Static>,
    index: BoundArrangement<ARR, &Arranged<'scope, Entered<K, X>>>,
    name: &str,
) -> References<'scope, X, Z, ARR>
where
    K: ExchangeData + Hashable,
    Z: ExchangeData + Sync,
    X: ExchangeData + Sync,
{
    let columns = publish(index);
    let rows = probe(rows, index.0.clone(), name, |_, key, _, id, slot, emit| {
        emit((key.clone(), Located::new(id, slot)))
    });
    References {
        rows: rows.inner,
        columns,
    }
}

fn products<'scope, const L: u64, const R: u64, Z, W>(
    rows: VecCollection<'scope, OnceLoop, (Z, Located<L>), Static>,
    index: BoundArrangement<R, &Arranged<'scope, Entered<Z, W>>>,
    name: &str,
) -> VecCollection<'scope, OnceLoop, (Located<L>, Located<R>), Static>
where
    Z: ExchangeData + Hashable,
    W: ExchangeData + Sync,
{
    probe(rows, index.0.clone(), name, |_, xs, _, id, slot, emit| {
        emit((*xs, Located::new(id, slot)))
    })
}

/// Both the input pairs and static keys must be sorted by the lookup
/// key. An absent key leaves the cursor at the next possible match.
fn probe_groups<K: Ord, V>(
    pairs: &[(K, V)],
    keys: &[K],
    mut matched: impl FnMut(usize, &[(K, V)]),
) {
    let mut position = 0;
    let groups = pairs.chunk_by(|a, b| a.0 == b.0);
    for group in groups {
        let key = &group[0].0;
        let mut step = 1;
        while position + step < keys.len() && &keys[position + step] < key {
            position += step;
            step *= 2;
        }
        let stop = keys.len().min(position + step + 1);
        position += keys[position..stop].partition_point(|k| k < key);
        if keys.get(position) == Some(key) {
            matched(position, group);
            position += 1;
        }
    }
}

/// Prefixes for one destination, grouped by the static run they read.
/// Each count consumes that many consecutive prefixes from this packet.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Packet<X, W> {
    destination: usize,
    time: OnceLoop,
    functional: bool,
    prefixes: Vec<X>,
    groups: Vec<(Leaf<W>, usize)>,
}

/// Sends one reference per matched key and destination. No static
/// values need to leave their arrangement within a process.
fn route_groups<'scope, Z, X, W>(
    rows: VecCollection<'scope, OnceLoop, (Z, X), Static>,
    leaf: Arranged<'scope, Entered<Z, W>>,
) -> StreamVec<'scope, OnceLoop, Packet<X, W>>
where
    Z: ExchangeData + Hashable + Sync,
    X: ExchangeData + Hashable,
    W: ExchangeData + Sync,
{
    let peers = rows.inner.scope().peers();
    let local = rows.inner.scope().index();
    let by_key = Exchange::new(|((key, _), ..): &((Z, X), OnceLoop, Static)| key.hashed().into());
    rows.inner.binary_frontier(
        leaf.stream,
        by_key,
        Pipeline,
        "Lookup static groups",
        move |_, _| {
            let mut batches = Vec::new();
            let mut functional = true;
            let mut pending = BTreeMap::new();
            let mut spare = Vec::new();
            let mut requested = vec![0usize; peers];
            let mut counts = vec![0usize; peers];
            let mut touched = Vec::new();
            move |(input, frontier), (parts, settled), output| {
                parts.for_each(|_, data| {
                    for span in data.drain(..) {
                        if let Some(batch) = span.inner {
                            let storage = &batch.inner().storage;
                            functional &= batches.is_empty()
                                && storage.keys.0.len() == storage.vals.vals.0.len();
                            batches.push(Groups::new(batch));
                        }
                    }
                });
                input.for_each(|cap, data| {
                    for (pair, time, _) in data.drain(..) {
                        let (_, pairs) = pending
                            .entry(time)
                            .or_insert_with(|| (cap.delayed(&time, 0), mem::take(&mut spare)));
                        pairs.push(pair);
                    }
                });
                if settled.frontier().less_equal(&OnceLoop::minimum()) {
                    return;
                }
                while let Some(entry) = pending.first_entry() {
                    let time = *entry.key();
                    // A single-valued shard can pass a partial round straight
                    // to the local merge without waiting for more prefixes.
                    if !functional && frontier.frontier().less_equal(&time) {
                        break;
                    }
                    let (cap, mut pairs) = entry.remove();
                    pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                    let destinations = if functional { 1 } else { peers };
                    let mut packets: Vec<_> = (0..destinations)
                        .map(|destination| Packet {
                            destination: if functional { local } else { destination },
                            time,
                            functional,
                            prefixes: Vec::new(),
                            groups: Vec::new(),
                        })
                        .collect();
                    requested.fill(0);
                    let mut total = 0;
                    for batch in &batches {
                        probe_groups(&pairs, &batch.keys, |slot, group| {
                            for (_, x) in group {
                                let dest = if functional {
                                    0
                                } else {
                                    // Leave excess work at the key owner when
                                    // a hot prefix would overload one worker.
                                    let primary = owner(x, peers);
                                    let allowance = 256 + 2 * (total / peers);
                                    total += 1;
                                    requested[primary] += 1;
                                    if requested[primary] <= allowance {
                                        primary
                                    } else {
                                        local
                                    }
                                };
                                if counts[dest] == 0 {
                                    touched.push(dest);
                                }
                                counts[dest] += 1;
                                packets[dest].prefixes.push(x.clone());
                            }
                            for dest in touched.drain(..) {
                                let run = batch.leaf(slot);
                                packets[dest]
                                    .groups
                                    .push((run, mem::take(&mut counts[dest])));
                            }
                        });
                    }
                    let nonempty = packets.into_iter().filter(|p| !p.groups.is_empty());
                    output.session(&cap).give_iterator(nonempty);
                    pairs.clear();
                    spare = pairs;
                }
            }
        },
    )
}

/// Each group of right runs ends at an exclusive offset.
#[derive(Debug, Serialize, Deserialize)]
struct Products<const R: u64> {
    ends: Vec<u32>,
    offsets: Vec<Ref<Arrangement<R>>>,
}

impl<const R: u64> Products<R> {
    fn runs(&self, slot: u32) -> &[Ref<Arrangement<R>>] {
        let i = slot as usize;
        let start = if i == 0 { 0 } else { self.ends[i - 1] };
        &self.offsets[start as usize..self.ends[i] as usize]
    }
}

/// Routing reads each x to choose its owner. Keep that x alongside
/// the group number so the owner can build its sort index directly.
#[derive(Clone, Debug)]
struct OffsetBlock<X, const R: u64> {
    right: Partition<R>,
    data: Arc<Products<R>>,
    selected: Vec<(X, u32)>,
}

impl<X: Serialize, const R: u64> Serialize for OffsetBlock<X, R> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut selected = Vec::with_capacity(self.selected.len());
        let mut ends = Vec::new();
        let mut offsets = Vec::new();
        for group in self.selected.chunk_by(|a, b| a.1 == b.1) {
            let id = ends.len() as u32;
            offsets.extend_from_slice(self.data.runs(group[0].1));
            ends.push(offsets.len() as u32);
            selected.extend(group.iter().map(|(x, _)| (x, id)));
        }
        (self.right, selected, Products { ends, offsets }).serialize(serializer)
    }
}

impl<'de, X: Deserialize<'de>, const R: u64> Deserialize<'de> for OffsetBlock<X, R> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (right, selected, data) =
            <(Partition<R>, Vec<(X, u32)>, Products<R>)>::deserialize(deserializer)?;
        Ok(Self {
            right,
            data: Arc::new(data),
            selected,
        })
    }
}

type RefPair<const L: u64, const R: u64> = (Ref<Arrangement<L>>, Ref<Arrangement<R>>);

/// A partial block survives input container boundaries until its time
/// closes. Each output destination receives at most one copy of a pair.
#[derive(Debug)]
struct Routing<const L: u64, const R: u64> {
    cap: Capability<OnceLoop>,
    buffers: BTreeMap<(Partition<L>, Partition<R>), Vec<RefPair<L, R>>>,
    count: usize,
}

#[derive(Debug)]
struct Round<X, const R: u64> {
    cap: Capability<OnceLoop>,
    blocks: Vec<OffsetBlock<X, R>>,
    rows: Vec<(X, usize, u32)>,
    next: usize,
}

/// Expands against a settled arrangement at the loop's least time when
/// the projection only needs `x` and `w`. All witnesses `z` for the
/// same pair in one iteration yield one call to `logic`. The head still
/// checks earlier iterations and other rules.
#[must_use]
pub fn expand_union<'scope, const R: u64, const L: u64, Z, X, W, D>(
    references: References<'scope, X, Z, L>,
    index: BoundArrangement<R, &Arranged<'scope, Entered<Z, W>>>,
    name: &str,
    mut logic: impl FnMut(&X, &W) -> Option<D> + 'static,
) -> VecCollection<'scope, OnceLoop, D, Static>
where
    Z: ExchangeData + Sync + Hashable,
    X: ExchangeData + Hashable + Sync,
    W: ExchangeData + Sync,
    D: Data,
{
    expand_union_into(references, index, name, move |x, w, emit| {
        if let Some(item) = logic(x, w) {
            emit(item);
        }
    })
}

/// Merges the outer groups before streaming the nested matches.
#[must_use]
pub fn expand_union_into<'scope, const R: u64, const L: u64, Z, X, W, D>(
    references: References<'scope, X, Z, L>,
    index: BoundArrangement<R, &Arranged<'scope, Entered<Z, W>>>,
    name: &str,
    mut logic: impl FnMut(&X, &W, &mut dyn FnMut(D)) + 'static,
) -> VecCollection<'scope, OnceLoop, D, Static>
where
    Z: ExchangeData + Sync + Hashable,
    X: ExchangeData + Hashable + Sync,
    W: ExchangeData + Sync,
    D: Data,
{
    let left = references.columns;
    let right = publish(index);
    let pairs = products(references.rows.as_collection(), index, name);
    let peers = pairs.inner.scope().peers();
    let rows = pairs.inner.binary_frontier(
        left,
        Pipeline,
        Pipeline,
        "Route static groups",
        move |_, _| {
            let mut columns = Columns::<X, L>(Vec::new());
            let mut pending = BTreeMap::new();
            move |(input, frontier), (parts, settled), output| {
                parts.for_each(|_, data| {
                    for shard in data.drain(..) {
                        columns.insert(shard);
                    }
                });
                if settled.frontier().less_equal(&OnceLoop::minimum()) {
                    return;
                }
                let mut flush = |batch: &mut Routing<L, R>| {
                    let mut session = output.session(&batch.cap);
                    let time = *batch.cap.time();
                    for ((left, right), mut pairs) in mem::take(&mut batch.buffers) {
                        pairs.sort_unstable_by_key(|pair| pair.0);
                        let mut packs = vec![Vec::new(); peers];
                        let offsets = pairs.iter().map(|pair| pair.1).collect();
                        let mut ends = Vec::new();
                        let mut end = 0;
                        let window = columns.window(left);
                        for slice in pairs.chunk_by(|a, b| a.0 == b.0) {
                            let slot = ends.len() as u32;
                            end += slice.len() as u32;
                            ends.push(end);
                            for x in window.values(slice[0].0) {
                                packs[owner(x, peers)].push((x.clone(), slot));
                            }
                        }
                        let data = Arc::new(Products { ends, offsets });
                        for (d, selected) in packs.into_iter().enumerate() {
                            if !selected.is_empty() {
                                let pack = OffsetBlock {
                                    right,
                                    selected,
                                    data: Arc::clone(&data),
                                };
                                session.give((d, time, pack));
                            }
                        }
                    }
                    batch.count = 0;
                };
                input.for_each(|cap, data| {
                    for ((xs, ws), time, _) in data.drain(..) {
                        let batch = pending.entry(time).or_insert_with(|| Routing {
                            cap: cap.delayed(&time, 0),
                            buffers: BTreeMap::new(),
                            count: 0,
                        });
                        batch
                            .buffers
                            .entry((xs.partition(), ws.partition()))
                            .or_default()
                            .push((xs.offset, ws.offset));
                        batch.count += 1;
                        // At most 2 MiB of offset pairs per open time before fanout.
                        let limit = if cfg!(test) { 4 } else { 262_144 };
                        if batch.count == limit {
                            flush(batch);
                        }
                    }
                });
                while let Some(entry) = pending.first_entry() {
                    if frontier.frontier().less_equal(entry.key()) {
                        break;
                    }
                    let mut batch = entry.remove();
                    if batch.count != 0 {
                        flush(&mut batch);
                    }
                }
            }
        },
    );
    let by_x = Exchange::new(|row: &(usize, OnceLoop, OffsetBlock<X, R>)| row.0 as u64);

    let scope = rows.scope();
    rows.binary_frontier(
        right,
        by_x,
        Pipeline,
        "Merge static products",
        move |_, info| {
            let mut ws = Columns::<W, R>(Vec::new());
            let activator = scope.activator_for(info.address);
            let mut pending = BTreeMap::new();
            let mut tail = Default::default();
            let mut buckets = None;
            let mut entries = 0;
            move |(input, frontier), (parts, settled), output| {
                parts.for_each(|_, data| {
                    for column in data.drain(..) {
                        entries += column.values.len();
                        ws.insert(column);
                    }
                });
                input.for_each(|cap, data| {
                    for (_, time, block) in data.drain(..) {
                        let round = pending.entry(time).or_insert_with(|| Round {
                            cap: cap.delayed(&time, 0),
                            blocks: Vec::new(),
                            rows: Vec::new(),
                            next: 0,
                        });
                        round.blocks.push(block);
                    }
                });

                if settled.frontier().less_equal(&OnceLoop::minimum()) {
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
                        let count = round.blocks.iter().map(|block| block.selected.len()).sum();
                        round.rows.reserve_exact(count);
                        for (id, block) in round.blocks.iter_mut().enumerate() {
                            for (x, slot) in mem::take(&mut block.selected) {
                                round.rows.push((x, id, slot));
                            }
                        }
                        round.rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                    }
                    let groups = round.rows[round.next..].chunk_by(|a, b| a.0 == b.0);
                    for group in groups {
                        let segments = group.iter().map(|(_, id, slot)| {
                            let block = &round.blocks[*id];
                            (block.right, block.data.runs(*slot))
                        });
                        let runs = segments.clone().flat_map(|(right, offsets)| {
                            let window = ws.window(right);
                            offsets.iter().map(move |&w| window.values(w))
                        });

                        let answer = |w: &W| {
                            logic(&group[0].0, w, &mut |item| {
                                fuel = fuel.saturating_sub(1);
                                session.give((item, time, Static));
                            });
                        };
                        let count: usize = segments.clone().map(|(_, offsets)| offsets.len()).sum();
                        if count == 1 {
                            runs.flatten().for_each(answer);
                        } else {
                            let cost = count.ilog2() as usize;
                            let dense = count.saturating_mul(cost) >= entries
                                || runs
                                    .clone()
                                    .map(<[W]>::len)
                                    .sum::<usize>()
                                    .saturating_mul(cost)
                                    >= entries;
                            // Ranking visits the sealed values once, independent of the
                            // number of witnesses carried by the current iteration.
                            if dense {
                                let table = buckets.get_or_insert_with(|| Buckets::new(&ws));
                                table.merge(segments, answer);
                            } else {
                                union(count, runs, answer);
                            }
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
        },
    )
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
struct Buckets<W, const R: u64> {
    labels: Vec<W>,
    base: Vec<usize>,
    ranks: Vec<usize>,
    heads: Vec<usize>,
    cursors: Vec<RunCursor>,
}

#[derive(Debug)]
struct RunCursor {
    start: usize,
    end: usize,
    position: usize,
    next: usize,
}

impl<W: Ord + Clone, const R: u64> Buckets<W, R> {
    fn new(columns: &Columns<W, R>) -> Self {
        let mut labels: Vec<_> = columns
            .0
            .iter()
            .flatten()
            .flat_map(|column| column.values.iter().cloned())
            .collect();
        labels.sort_unstable();
        labels.dedup();
        let mut base = Vec::with_capacity(columns.0.len());
        let mut ranks = Vec::new();
        let mut cursors = Vec::new();
        for column in &columns.0 {
            base.push(cursors.len());
            let Some(column) = column else { continue };
            let first = ranks.len();
            ranks.extend(column.values.iter().map(|w| {
                labels
                    .binary_search(w)
                    .expect("every static value has a rank")
            }));
            let mut start = first;
            for offset in column.offsets.as_ref().into_iter().skip(1) {
                let end = first + offset;
                cursors.push(RunCursor {
                    start,
                    end,
                    position: end,
                    next: usize::MAX,
                });
                start = end;
            }
        }
        Self {
            heads: vec![usize::MAX; labels.len()],
            ranks,
            cursors,
            labels,
            base,
        }
    }

    /// Multiple witnesses for the same prefix can point at the same
    /// static run. Queue its cursor once and exhaust it before reuse.
    fn merge<'a>(
        &mut self,
        segments: impl Iterator<Item = (Partition<R>, &'a [Ref<Arrangement<R>>])>,
        mut emit: impl FnMut(&W),
    ) {
        let mut low = self.labels.len();
        let mut high = 0;
        for (partition, offsets) in segments {
            let base = self.base[partition.id] + ((partition.high as u64) << 32) as usize;
            for offset in offsets {
                let slot = base + offset.0 as usize;
                let cursor = &mut self.cursors[slot];
                if cursor.position != cursor.end || cursor.start == cursor.end {
                    continue;
                }
                cursor.position = cursor.start;
                let head = self.ranks[cursor.position];
                low = low.min(head);
                high = high.max(head);
                cursor.next = mem::replace(&mut self.heads[head], slot);
            }
        }
        while low <= high {
            let mut id = mem::replace(&mut self.heads[low], usize::MAX);
            if id != usize::MAX {
                emit(&self.labels[low]);
            }
            while id != usize::MAX {
                let cursor = &mut self.cursors[id];
                let link = cursor.next;
                cursor.position += 1;
                if cursor.position != cursor.end {
                    let next = self.ranks[cursor.position];
                    high = high.max(next);
                    cursor.next = mem::replace(&mut self.heads[next], id);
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
    count: usize,
    runs: impl Iterator<Item = &'a [V]>,
    mut emit: impl FnMut(&'a V),
) {
    let mut heads = Vec::with_capacity(count);
    let mut tails = Vec::with_capacity(count);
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

/// Probes by join key, then groups matched runs by output prefix.
/// Single-valued shards and excess work for a hot prefix stay local.
/// The projection must use only the prefix and the value. The head must
/// deduplicate pairs across workers and batches.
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
    transpose_expand_into(rows, arranged, name, move |x, w, emit| {
        if let Some(item) = logic(x, w) {
            emit(item);
        }
    })
}

/// Merges the outer groups before streaming the nested matches.
#[must_use]
pub fn transpose_expand_into<'scope, Z, X, W, D>(
    rows: VecCollection<'scope, OnceLoop, (Z, X), Static>,
    arranged: Arranged<'scope, Entered<Z, W>>,
    name: &str,
    mut logic: impl FnMut(&X, &W, &mut dyn FnMut(D)) + 'static,
) -> VecCollection<'scope, OnceLoop, D, Static>
where
    Z: ExchangeData + Sync + Hashable,
    X: ExchangeData + Hashable,
    W: ExchangeData + Sync + Copy,
    D: Data,
{
    let scope = rows.inner.scope();
    let packets = route_groups(rows, arranged);
    let by_worker = Exchange::new(|packet: &Packet<X, W>| packet.destination as u64);
    packets
        .unary_frontier(by_worker, name, move |_, info| {
            let activator = scope.activator_for(info.address);
            let mut pending = BTreeMap::new();
            let mut spare = Vec::new();
            let mut tail = Default::default();
            move |(input, frontier), output| {
                input.for_each(|cap, data| {
                    for packet in data.drain(..) {
                        let round = pending.entry(packet.time).or_insert_with(|| Delta {
                            cap: cap.delayed(&packet.time, 0),
                            pairs: mem::take(&mut spare),
                            runs: Vec::new(),
                            functional: true,
                            next: 0,
                        });
                        round.functional &= packet.functional;
                        let mut prefixes = packet.prefixes.into_iter();
                        round.pairs.reserve(prefixes.len());
                        for (run, count) in packet.groups {
                            let slot = round.runs.len();
                            round.runs.push(run);
                            let rows = prefixes.by_ref().take(count).map(|x| (x, slot));
                            round.pairs.extend(rows);
                        }
                    }
                });
                let mut fuel = if cfg!(test) { 8_usize } else { 131_072 };
                while let Some(mut entry) = pending.first_entry() {
                    let time = *entry.key();
                    // A partial round can receive more runs for a prefix.
                    // Drain it only when all current output fits in the budget.
                    let open = frontier.frontier().less_equal(&time);
                    if open && (!entry.get().functional || entry.get().pairs.len() > fuel) {
                        break;
                    }
                    let round = entry.get_mut();
                    let mut session = output.session(&round.cap);
                    mem::swap(session.builder(), &mut tail);
                    if round.next == 0 {
                        round.pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                    }
                    let groups = round.pairs[round.next..].chunk_by(|a, b| a.0 == b.0);
                    for group in groups {
                        let runs = group.iter().map(|(_, slot)| round.runs[*slot].values());
                        bound_tree(runs, |w| {
                            logic(&group[0].0, w, &mut |item| {
                                fuel = fuel.saturating_sub(1);
                                session.give((item, time, Static));
                            });
                        });
                        round.next += group.len();
                        if fuel == 0 && !open {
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
struct Delta<X, W> {
    cap: Capability<OnceLoop>,
    pairs: Vec<(X, usize)>,
    runs: Vec<Leaf<W>>,
    functional: bool,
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
    fn each_static_reference_occupies_one_offset() {
        type ArcBySrc = Arrangement<17>;
        type ArcByDst = Arrangement<29>;
        assert_eq!(size_of::<Ref<ArcBySrc>>(), 4);
        assert_eq!(size_of::<(Ref<ArcBySrc>, Ref<ArcByDst>)>(), 8);
    }

    #[test]
    fn equal_offsets_resolve_in_different_partitions_after_exchange() {
        use timely::Bincode;
        use timely::bytes::arc::BytesMut;
        use timely::communication::Bytesable;
        let mut columns = Columns::<i32, 17>(Vec::new());
        for (id, values) in [(1, vec![3, 4]), (0, vec![1, 2])] {
            let mut offsets = OffsetList::with_capacity(2);
            offsets.push(0);
            offsets.push(2);
            let shard = Shard::<_, 17> {
                id,
                values: Arc::new(values),
                offsets: Arc::new(offsets),
            };
            let mut data = Vec::new();
            Bincode::from(shard).into_bytes(&mut data);
            columns.insert(
                Bincode::<Shard<i32, 17>>::from_bytes(BytesMut::from(data).freeze()).payload,
            );
        }
        let packet = OffsetBlock::<i32, 17> {
            right: Located::new(1, 0).partition(),
            selected: vec![(1, 0), (2, 0), (3, 2)],
            data: Arc::new(Products {
                ends: vec![2, 3, 5],
                offsets: vec![
                    Ref(4, PhantomData),
                    Ref(5, PhantomData),
                    Ref(6, PhantomData),
                    Ref(0, PhantomData),
                    Ref(7, PhantomData),
                ],
            }),
        };
        let mut data = Vec::new();
        Bincode::from(packet).into_bytes(&mut data);
        let decoded =
            Bincode::<OffsetBlock<i32, 17>>::from_bytes(BytesMut::from(data).freeze()).payload;
        assert_eq!(decoded.selected, [(1, 0), (2, 0), (3, 1)]);
        assert_eq!(decoded.data.ends, [2, 4]);
        assert_eq!(
            decoded.data.runs(0),
            [Ref(4, PhantomData), Ref(5, PhantomData)]
        );
        assert_eq!(
            decoded.data.runs(1),
            [Ref(0, PhantomData), Ref(7, PhantomData)]
        );
        let z = decoded.data.runs(1)[0];
        assert_eq!(
            columns
                .window(Located::<17>::new(0, 0).partition())
                .values(Ref(0, PhantomData)),
            [1, 2]
        );
        assert_eq!(columns.window(decoded.right).values(z), [3, 4]);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn high_slot_bits_distinguish_equal_offsets() {
        let low = Located::<17>::new(4, 3);
        let high = Located::<17>::new(4, (1usize << 32) + 3);
        assert_eq!(low.offset, high.offset);
        assert_ne!(low.partition(), high.partition());
    }

    #[test]
    fn two_static_lookups_keep_one_offset_per_matched_leaf() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use timely::dataflow::operators::core::ToStream;

        use crate::operators::arrange_leaf;
        let (mut first, mut second, mut result) = timely::execute_directly(|worker| {
            let first = Rc::new(RefCell::new(Vec::new()));
            let second = Rc::new(RefCell::new(Vec::new()));
            let result = Rc::new(RefCell::new(Vec::new()));
            let left_output = Rc::clone(&first);
            let pair_output = Rc::clone(&second);
            let answers = Rc::clone(&result);
            worker.dataflow::<(), _, _>(|scope| {
                let edges = [(1, 10), (1, 11), (2, 20), (2, 21), (3, 31)]
                    .into_iter()
                    .map(|pair| (pair, (), Static))
                    .to_stream(scope)
                    .as_collection();
                let other = [(2, 40), (2, 41), (3, 51)]
                    .into_iter()
                    .map(|pair| (pair, (), Static))
                    .to_stream(scope)
                    .as_collection();
                let leaf = arrange_leaf(edges, "First leaf");
                let target = arrange_leaf(other, "Other leaf");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let rows = [(1, 2), (1, 3), (1, 4), (4, 2)]
                        .into_iter()
                        .map(|row| (row, OnceLoop::new((), 1), Static))
                        .to_stream(inner)
                        .as_collection();
                    let leaf = leaf.enter(inner);
                    let target = target.enter(inner);
                    let left = Arrangement::<17>::bind(&leaf);
                    let right = Arrangement::<29>::bind(&target);
                    let refs = reference_groups(rows, left, "First");
                    refs.rows
                        .clone()
                        .as_collection()
                        .inspect(move |((w, xs), ..)| {
                            left_output.borrow_mut().push((*w, xs.offset))
                        });
                    products(refs.rows.clone().as_collection(), right, "Second").inspect(
                        move |((x, z), ..)| pair_output.borrow_mut().push((x.offset, z.offset)),
                    );
                    expand_union(refs, right, "Expand", |x, w| Some((*x, *w)))
                        .inspect(move |(pair, ..)| answers.borrow_mut().push(*pair));
                });
            });
            while worker.step() {}
            (first.take(), second.take(), result.take())
        });
        first.sort_unstable();
        second.sort_unstable();
        result.sort_unstable();
        let x = Ref::<Arrangement<17>>(0, PhantomData);
        let z = Ref::<Arrangement<29>>(0, PhantomData);
        assert_eq!(first, [(2, x), (3, x), (4, x)]);
        assert_eq!(second, [(x, z), (x, Ref(1, PhantomData))]);
        assert_eq!(
            result,
            [(10, 40), (10, 41), (10, 51), (11, 40), (11, 41), (11, 51)]
        );
    }

    #[test]
    fn identical_references_share_a_cursor_only_within_one_prefix() {
        let mut columns = Columns::<i32, 17>(Vec::new());
        for (id, values) in [(0, vec![2, 4, 7]), (2, vec![1, 4, 9])] {
            let mut offsets = OffsetList::with_capacity(3);
            for end in [0, 2, 3] {
                offsets.push(end);
            }
            columns.insert(Shard {
                id,
                values: Arc::new(values),
                offsets: Arc::new(offsets),
            });
        }
        let mut buckets = Buckets::new(&columns);
        let first = Located::new(0, 0).partition();
        let other = Located::new(2, 0).partition();
        let refs = [
            Ref(0, PhantomData),
            Ref(0, PhantomData),
            Ref(1, PhantomData),
        ];
        let mut rows = Vec::new();
        buckets.merge(
            [(first, &refs[..]), (other, &refs[..]), (first, &refs[..])].into_iter(),
            |v| rows.push(*v),
        );
        assert_eq!(rows, [1, 2, 4, 7, 9]);
        rows.clear();
        buckets.merge([(first, &refs[..2])].into_iter(), |v| rows.push(*v));
        assert_eq!(rows, [2, 4]);
    }

    #[test]
    fn merge_handles_empty_runs_and_a_shared_maximum() {
        let runs: [&[i32]; 6] = [&[1, 8, 9], &[], &[0, 2, 9], &[3, 8], &[0, 1, 4], &[1, 3, 9]];
        let mut seen = Vec::new();
        bound_tree(runs.into_iter(), |v| seen.push(*v));
        assert_eq!(seen, [0, 1, 2, 3, 4, 8, 9]);
    }

    /// Expansion hides how many times each lookup key was matched.
    #[test]
    fn one_match_covers_all_prefixes_for_a_key_across_gaps() {
        let pairs = [(0, 7), (1, 8), (1, 9), (2, 3), (14, 8), (17, 6)];
        let keys = [1, 4, 5, 7, 9, 12, 14, 16];
        let mut matches = Vec::new();
        probe_groups(&pairs, &keys, |slot, group| {
            matches.push((slot, group.to_vec()))
        });
        assert_eq!(matches, [(0, vec![(1, 8), (1, 9)]), (6, vec![(14, 8)])]);
    }
}
