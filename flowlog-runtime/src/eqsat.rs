//! Equality saturation: the rebuild behind `union<T>` relations.
//!
//! An e-graph here is a set of tables plus a union-find over e-class ids.
//! A `union<T>` table maps its key (every other column) to one e-class id;
//! a set table has no union column and keeps each canonical row once; an
//! `eqrel` relation stores nothing and turns each row `(a, b)` into a union.
//!
//! The loop runs one round per egglog iteration. Rules at round `k` read the
//! canonical tables of round `k - 1` and their outputs, together with the
//! round's seeds, go to [`rebuild`], which inserts them, merges e-classes
//! on key collisions, and repairs rows until every table is canonical
//! again (congruence closure). Its output is the exact change to the
//! canonical tables, `-old` and `+new`, so the tables in the loop always
//! hold one copy of each canonical row.
//!
//! The rebuild is sharded. Rows live on the worker that owns the hash of
//! their table and canonical key. The union-find is sharded too: each id
//! has a home worker, which makes the merge the id loses, and a worker
//! that stores a row naming an id watches the id at its home, which tells
//! it of that merge. So a worker knows the merges of the ids its rows name,
//! not every merge: a row it stores may name a merged-away id, until the
//! news comes and the row is repaired. One round runs as passes of a nested
//! scope: a pass takes the news of merges, makes the merges it is home to,
//! repairs the rows that name a merged-away id, and inserts the rows routed
//! to it, which may find more collisions. A round ends when a pass finds
//! nothing new.
//!
//! Fresh terms come from [`skolem`], which a rule computes from a tag and
//! the canonical ids it builds on. A fresh id names a term, not a class:
//! the worker owning the term's key looks the key up, and the term takes
//! the class already there, or else an id minted for the round. A row that
//! names a fresh id outside its union column waits until the term has its
//! class. Minted ids order by age: facts' own ids, below [`ID_LIMIT`],
//! first. The smaller id of a merge leads, so an existing class always
//! absorbs a new one and only rows of the current round need repair. A
//! round asserts every row a positive update brings; a negative update only
//! says a merge took a match away, and an e-graph keeps every term it has.
//! A term can come back in a later round, and not always beside a row that
//! defines it: the worker home to a fresh id remembers the first class it
//! named and merges any later one with it, so every row naming a term
//! names one class.
//!
//! Generated code reaches the rebuild through [`rows`], which turns a
//! rule's tuples into [`Row`]s, and [`table`], which turns rebuilt rows
//! back: the changes a loop feeds back and the rows it leaves with.
//! [`limit`] stops a loop after the rounds `.run` asks for.

use std::collections::BTreeMap;
use std::collections::hash_map::Entry;

use differential_dataflow::AsCollection;
use differential_dataflow::VecCollection;
use rustc_hash::FxHashMap;
use rustc_hash::FxHashSet;
use serde::Deserialize;
use serde::Serialize;
use timely::PartialOrder;
use timely::dataflow::StreamVec;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::Concat;
use timely::dataflow::operators::ConnectLoop;
use timely::dataflow::operators::Enter;
use timely::dataflow::operators::Feedback;
use timely::dataflow::operators::InputCapability;
use timely::dataflow::operators::Leave;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::vec::Filter;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::operators::vec::Partition;
use timely::order::Product;
use timely::progress::frontier::MutableAntichain;

use crate::diff;
use crate::diff::Weight;
use crate::time::OnceLoop;

/// Most columns a row of an e-graph table can have.
pub const ARITY: usize = 4;

/// Marks an id [`skolem`] made: a term's name, which the rebuild replaces
/// with the term's class.
pub const FRESH: i64 = 1 << 62;

/// Bits of a minted id below its round.
const ROUND_SHIFT: u32 = 48;

/// Facts' own ids lie in `0..ID_LIMIT`; an id the rebuild mints lies above.
pub const ID_LIMIT: i64 = 1 << ROUND_SHIFT;

/// Rounds a loop can run, the seeds' round 0 among them. A minted id holds
/// one past its round in the bits between [`ID_LIMIT`] and [`FRESH`], so
/// even an id minted in round 0 lies above every fact's own id and below
/// every fresh one.
const MAX_ROUND: u16 = (1 << (62 - ROUND_SHIFT)) - 1;

/// The time of one rebuild pass: the loop's round, then the pass.
type Pass = Product<OnceLoop, u32>;

/// Rows of weight `R` per table, a collection each in the schemas' order.
type PerTable<'scope, R> = Vec<VecCollection<'scope, OnceLoop, Row, R>>;

/// A row of any e-graph table, its columns padded to [`ARITY`].
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Row {
    /// The table, as an index into the rebuild's schemas.
    pub rel: u16,
    /// The columns; those past the table's arity are zero.
    pub cols: [i64; ARITY],
}

impl Row {
    /// A row of table `rel` with the given columns.
    ///
    /// # Panics
    ///
    /// Panics if there are more than [`ARITY`] columns.
    #[must_use]
    pub fn new(rel: u16, cols: &[i64]) -> Self {
        let mut padded = [0; ARITY];
        padded[..cols.len()].copy_from_slice(cols);
        Self { rel, cols: padded }
    }
}

/// How the rebuild reads the rows of one table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Schema {
    /// Columns in use.
    pub arity: u8,
    /// The `union<T>` column, if any; the other columns form the key.
    pub value: Option<u8>,
    /// Bit `c` is set when column `c` holds an e-class id.
    pub ids: u8,
    /// Rows are unions to apply, not rows to keep.
    pub eqrel: bool,
}

impl Schema {
    /// A table of `arity` columns, with `value` as its `union<T>` column
    /// and the columns of the bitmask `ids` holding e-class ids.
    ///
    /// # Panics
    ///
    /// Panics if `arity` exceeds [`ARITY`] or `value` is not one of the
    /// id columns.
    #[must_use]
    pub const fn table(arity: u8, value: Option<u8>, ids: u8) -> Self {
        assert!(
            arity as usize <= ARITY,
            "an e-graph table has too many columns"
        );
        if let Some(value) = value {
            assert!(ids >> value & 1 == 1, "the union column must hold ids");
        }
        Self {
            arity,
            value,
            ids,
            eqrel: false,
        }
    }

    /// An `eqrel` relation: each row `(a, b)` unions two e-classes.
    #[must_use]
    pub const fn eqrel() -> Self {
        Self {
            arity: 2,
            value: None,
            ids: 0b11,
            eqrel: true,
        }
    }

    fn is_id(&self, column: usize) -> bool {
        self.ids >> column & 1 == 1
    }

    /// The union column of `row`, if it holds a fresh id: `row` is then a
    /// term, new to the rule that made it.
    fn fresh_value(&self, row: &Row) -> Option<usize> {
        self.value
            .map(usize::from)
            .filter(|&value| is_fresh(row.cols[value]))
    }

    /// The row with its union column cleared.
    fn key(&self, row: &Row) -> [i64; ARITY] {
        let mut key = row.cols;
        if let Some(value) = self.value {
            key[value as usize] = 0;
        }
        key
    }
}

/// A fresh e-class id for the term a rule builds from `args`.
///
/// The first argument should be a tag naming the term's place in the rule,
/// the rest the canonical ids and values it is built from. Equal arguments
/// give equal ids, so every row that names the term names the same class,
/// whichever round asserts it. The id keeps 62 bits of the arguments'
/// hash; the rebuild replaces it with the term's class; see the
/// [module docs](self).
#[must_use]
pub fn skolem(args: &[i64]) -> i64 {
    let mut hash = 0x243F_6A88_85A3_08D3_u64;
    for &arg in args {
        hash = mix(hash ^ arg as u64);
    }
    FRESH | (hash as i64 & (FRESH - 1))
}

/// An integer column, as the rebuild and [`skolem`] hold it: its bits in an
/// `i64`.
pub trait Column: Copy {
    /// The value's bits as an `i64`; a `u64` wraps.
    fn bits(self) -> i64;

    /// The value whose [`bits`](Self::bits) are `bits`.
    ///
    /// # Panics
    ///
    /// Panics if no value of the type has those bits, as for a fresh id in
    /// a column narrower than 64 bits.
    fn from_bits(bits: i64) -> Self;
}

impl Column for i64 {
    #[inline]
    fn bits(self) -> i64 {
        self
    }

    #[inline]
    fn from_bits(bits: i64) -> Self {
        bits
    }
}

impl Column for u64 {
    #[inline]
    fn bits(self) -> i64 {
        self as i64
    }

    #[inline]
    fn from_bits(bits: i64) -> Self {
        bits as Self
    }
}

macro_rules! narrow_column {
    ($($ty:ty),*) => {$(
        impl Column for $ty {
            #[inline]
            fn bits(self) -> i64 {
                i64::from(self)
            }

            #[inline]
            fn from_bits(bits: i64) -> Self {
                Self::try_from(bits).expect("an e-graph value does not fit its column")
            }
        }
    )*};
}

narrow_column!(i8, i16, i32, u8, u16, u32);

/// A row of an e-graph table as rules hold it: a tuple of up to [`ARITY`]
/// integer columns.
pub trait Tuple: Sized {
    /// The row of table `rel` with these columns.
    fn to_row(&self, rel: u16) -> Row;

    /// The columns of `row`.
    ///
    /// # Panics
    ///
    /// Panics if a column of `row` does not fit its type; see
    /// [`Column::from_bits`].
    fn from_row(row: &Row) -> Self;
}

macro_rules! tuple {
    ($(($($column:ident $index:tt),+))+) => {$(
        impl<$($column: Column),+> Tuple for ($($column,)+) {
            #[inline]
            fn to_row(&self, rel: u16) -> Row {
                let mut cols = [0; ARITY];
                $(cols[$index] = self.$index.bits();)+
                Row { rel, cols }
            }

            #[inline]
            fn from_row(row: &Row) -> Self {
                ($($column::from_bits(row.cols[$index]),)+)
            }
        }
    )+};
}

// One shape per width up to `ARITY`.
tuple! {
    (A 0)
    (A 0, B 1)
    (A 0, B 1, C 2)
    (A 0, B 1, C 2, D 3)
}

/// Returns `true` for an id [`skolem`] made: its top two bits are `01`, so
/// no negative id counts.
const fn is_fresh(id: i64) -> bool {
    id >> 62 == 1
}

/// The splitmix64 finalizer.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The worker hash of a row with key `key` in table `rel`. It only spreads
/// rows over the workers, so a cheap hash serves: each column times its own
/// odd constant, summed, then mixed once.
fn route(rel: u16, key: &[i64; ARITY]) -> u64 {
    const SCALES: [u64; ARITY] = [
        0xA076_1D64_78BD_642F,
        0xE703_7ED1_A0B4_28DB,
        0x8EBC_6AF0_9C88_C6E3,
        0x5899_65CC_7537_4CC3,
    ];
    let sum = key
        .iter()
        .zip(SCALES)
        .fold(u64::from(rel), |sum, (&column, scale)| {
            sum.wrapping_add((column as u64).wrapping_mul(scale))
        });
    mix(sum)
}

/// The worker hash of e-class id `id`, whose worker is the id's home: the
/// one to make the merge the id loses. A minted id's home is the worker
/// that minted it, which mostly holds the term it was minted for.
fn home(id: i64) -> u64 {
    if id < ID_LIMIT {
        mix(id as u64)
    } else {
        // `Ids` mints worker `index`'s ids at `index` modulo the worker
        // count, below `ID_LIMIT`.
        (id & (ID_LIMIT - 1)) as u64
    }
}

/// The merges one worker knows of, as a union-find over e-class ids. Each
/// merge points the root that lost at a smaller id of its class, so a
/// class's root, once every merge is known, is its least id.
struct UnionFind {
    parent: FxHashMap<i64, i64>,
    /// A bit for the hash of each id `parent` holds, so most roots, their
    /// bits clear, are found without a lookup.
    seen: Vec<u64>,
    /// `seen` has `1 << shift` bits.
    shift: u32,
}

impl Default for UnionFind {
    fn default() -> Self {
        Self {
            parent: FxHashMap::default(),
            seen: vec![0; 1 << 10],
            shift: 16,
        }
    }
}

/// The word and bit of `id` in a [`UnionFind`] filter of `1 << shift` bits.
const fn seen_bit(shift: u32, id: i64) -> (usize, u64) {
    let hash = (id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - shift);
    ((hash >> 6) as usize, 1 << (hash & 63))
}

impl UnionFind {
    fn find(&mut self, id: i64) -> i64 {
        if !self.may_hold(id) {
            return id;
        }
        let Some(&first) = self.parent.get(&id) else {
            return id;
        };
        if !self.may_hold(first) {
            // Most ids point straight at their root, which the filter
            // clears without a lookup.
            return first;
        }
        let mut root = first;
        while let Some(&next) = self.parent.get(&root) {
            root = next;
        }
        if root != first {
            let mut node = id;
            while node != root {
                node = self.parent.insert(node, root).unwrap_or(root);
            }
        }
        root
    }

    /// Returns `false` if `parent` surely lacks `id`, a root then.
    fn may_hold(&self, id: i64) -> bool {
        let (word, bit) = seen_bit(self.shift, id);
        self.seen[word] & bit != 0
    }

    /// Records that `loser`, a root here, lost a merge to `winner`, a
    /// smaller id of its class.
    fn lose(&mut self, loser: i64, winner: i64) {
        debug_assert!(winner < loser);
        self.parent.insert(loser, winner);
        if self.parent.len() << 3 > 1 << self.shift {
            // Keep the filter at least eight bits an id, so few roots pass it.
            self.shift += 1;
            self.seen = vec![0; 1 << (self.shift - 6)];
            for &id in self.parent.keys() {
                let (word, bit) = seen_bit(self.shift, id);
                self.seen[word] |= bit;
            }
        } else {
            let (word, bit) = seen_bit(self.shift, loser);
            self.seen[word] |= bit;
        }
    }
}

/// A row this worker holds, live until a repair moves it away.
#[derive(Clone, Copy)]
struct Slot {
    row: Row,
    live: bool,
    /// The loop's tables hold `row`, as the last round to change the slot
    /// left it.
    shown: bool,
    /// The last round to change the slot.
    round: u16,
}

/// A message about a fresh id, from one worker to another.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
enum Note {
    /// A term, a row whose union column is fresh, for the worker owning its
    /// key to give a class, and the worker that asks.
    Ask(Row, u32),
    /// For the worker that asked, a term's fresh id and the id of its class.
    Answer(u32, i64, i64),
    /// For a fresh id's home worker, the fresh id and an id it names.
    Named(i64, i64),
}

/// A message about a merge, from one worker to another: kept apart from
/// the [`Note`]s, a row's size, as merges are many and small.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
enum Merge {
    /// For the home of the first id, the larger, two ids of one class.
    Union(i64, i64),
    /// For a worker watching an id, the id and the smaller id of its class
    /// it lost to.
    Lost(u32, i64, i64),
    /// For an id's home, the id and a worker storing a row that names it.
    Watch(i64, u32),
}

/// The ids one worker mints for new e-classes: one past the round in the
/// bits from [`ROUND_SHIFT`] up, below them the worker's index plus a
/// multiple of the worker count, so no two workers mint one id.
struct Ids {
    round: i64,
    next: i64,
    index: i64,
    peers: i64,
}

impl Ids {
    fn begin(&mut self, round: u16) {
        self.round = (i64::from(round) + 1) << ROUND_SHIFT;
        self.next = self.index;
    }

    /// # Panics
    ///
    /// Panics if the round has minted 2^48 ids across the workers.
    fn mint(&mut self) -> i64 {
        assert!(self.next < ID_LIMIT, "a round made too many e-classes");
        let id = self.round | self.next;
        self.next += self.peers;
        id
    }
}

/// One worker's share of the e-graph.
struct Shard {
    schemas: Vec<Schema>,
    /// The merges lost by the ids this worker is home to, and those it has
    /// news of.
    classes: UnionFind,
    /// Per root this worker is home to and word of 64 workers, the workers
    /// watching it, a bit each.
    watchers: FxHashMap<(i64, u32), u64>,
    /// Per table, each canonical key's union column (0 if it has none), as
    /// last seen: an id of the row's class, not always its root.
    tables: Vec<FxHashMap<[i64; ARITY], i64>>,
    slots: Vec<Slot>,
    /// Slots that died in an earlier round, for new rows to reuse.
    free: Vec<u32>,
    /// Slots whose row named an id when it was stored. Entries go stale as
    /// rows move; a repair skips those, and redoes nothing for a reused
    /// slot whose row is canonical. This worker watches each id here it is
    /// not home to.
    uses: FxHashMap<i64, Vec<u32>>,
    /// Per fresh id this worker is home to, the first id it named.
    first: FxHashMap<i64, i64>,
    ids: Ids,
    /// The round the passes are for.
    round: u16,
    /// The id each fresh id names here this round.
    names: FxHashMap<i64, i64>,
    /// The fresh ids of the terms waiting here.
    pending: FxHashSet<i64>,
    /// The fresh ids of the terms this worker has asked about, unanswered.
    asked: FxHashSet<i64>,
    /// Rows naming a fresh id that names no id here yet.
    waiting: Vec<Row>,
    /// Slots the round has changed, each once.
    changed: Vec<u32>,
    /// Rows the round has taken from the loop's tables.
    retracted: Vec<(Row, i32)>,
    index: u64,
    peers: u64,
    /// This worker, as an asker.
    me: u32,
}

/// What one pass on one worker takes in.
#[derive(Default)]
struct Inbox {
    /// Rows to store, or to send on to their owners.
    rows: Vec<Row>,
    merges: Vec<Merge>,
    notes: Vec<Note>,
    /// Rows this worker asserted that name a fresh id outside their union
    /// column.
    waiting: Vec<Row>,
}

/// What one pass on one worker sends on.
#[derive(Default)]
struct Sent {
    /// Rows for another worker, or for the next pass.
    rows: Vec<Row>,
    /// Pairs of ids of one class, for the home of the larger to merge in
    /// the next pass.
    unions: Vec<(i64, i64)>,
    merges: Vec<Merge>,
    notes: Vec<Note>,
}

impl Shard {
    fn new(schemas: Vec<Schema>, index: usize, peers: usize) -> Self {
        let tables = schemas.iter().map(|_| FxHashMap::default()).collect();
        Self {
            schemas,
            classes: UnionFind::default(),
            watchers: FxHashMap::default(),
            tables,
            slots: Vec::new(),
            free: Vec::new(),
            uses: FxHashMap::default(),
            first: FxHashMap::default(),
            ids: Ids {
                round: 0,
                next: 0,
                index: index as i64,
                peers: peers as i64,
            },
            round: 0,
            names: FxHashMap::default(),
            pending: FxHashSet::default(),
            asked: FxHashSet::default(),
            waiting: Vec::new(),
            changed: Vec::new(),
            retracted: Vec::new(),
            index: index as u64,
            peers: peers as u64,
            me: u32::try_from(index).expect("too many workers"),
        }
    }

    /// Starts round `round`.
    fn begin(&mut self, round: u16) {
        self.round = round;
        self.ids.begin(round);
    }

    /// Notes that the round changes `slot`, before it does so: a row the
    /// loop's tables hold leaves them.
    fn change(&mut self, slot: u32) {
        let entry = &mut self.slots[slot as usize];
        if entry.round != self.round {
            entry.round = self.round;
            self.changed.push(slot);
        }
        if entry.shown {
            entry.shown = false;
            self.retracted.push((entry.row, -1));
        }
    }

    /// Ends the round: returns its net change to the loop's tables, every
    /// row the round left out and every live row it changed, and frees the
    /// slots it killed. A row stored and repaired within the round never
    /// reaches the tables.
    fn end_round(&mut self) -> Vec<(Row, i32)> {
        debug_assert!(self.waiting.is_empty() && self.asked.is_empty());
        self.names.clear();
        self.pending.clear();
        let mut changes = std::mem::take(&mut self.retracted);
        let mut changed = std::mem::take(&mut self.changed);
        for slot in changed.drain(..) {
            let entry = &mut self.slots[slot as usize];
            if entry.live {
                entry.shown = true;
                changes.push((entry.row, 1));
            } else {
                self.free.push(slot);
            }
        }
        self.changed = changed;
        changes
    }

    /// The rows the loop's tables hold, each once.
    fn held(&self) -> impl Iterator<Item = Row> + '_ {
        self.slots
            .iter()
            .filter_map(|slot| slot.shown.then_some(slot.row))
    }

    fn canonical(&mut self, mut row: Row) -> Row {
        let schema = self.schemas[row.rel as usize];
        for column in 0..schema.arity as usize {
            if schema.is_id(column) {
                row.cols[column] = self.classes.find(row.cols[column]);
            }
        }
        row
    }

    /// Returns `true` if this worker owns the row of table `rel` under
    /// `key`.
    fn owns(&self, rel: u16, key: &[i64; ARITY]) -> bool {
        self.peers == 1 || route(rel, key) % self.peers == self.index
    }

    /// Returns `true` if this worker is home to e-class id `id`.
    fn is_home(&self, id: i64) -> bool {
        self.peers == 1 || home(id) % self.peers == self.index
    }

    /// Runs one pass: takes the news of merges, makes the merges this
    /// worker is home to, repairs the rows they leave stale, takes the
    /// other notes, places the rows, answers the asks, and settles the rows
    /// waiting on fresh ids.
    fn pass(&mut self, inbox: Inbox, sent: &mut Sent) {
        let Inbox {
            rows,
            merges,
            notes,
            mut waiting,
        } = inbox;
        let mut losers = Vec::new();
        // The news first, so the merges here meet the classes it makes;
        // then the merges, so a watch finds a merge of this pass.
        for &merge in &merges {
            if let Merge::Lost(_, loser, winner) = merge {
                self.classes.lose(loser, winner);
                losers.push(loser);
            }
        }
        for &merge in &merges {
            if let Merge::Union(a, b) = merge {
                self.union(a, b, &mut losers, sent);
            }
        }
        for &merge in &merges {
            if let Merge::Watch(id, watcher) = merge {
                self.watched(id, watcher, sent);
            }
        }
        let mut moved = Vec::new();
        for loser in losers {
            for slot in self.uses.remove(&loser).unwrap_or_default() {
                self.repair(slot, &mut moved, sent);
            }
        }
        let mut asks = Vec::new();
        for note in notes {
            match note {
                Note::Ask(term, asker) => asks.push((term, asker)),
                Note::Answer(_, fresh, id) => self.learn(fresh, id),
                Note::Named(fresh, id) => self.check(fresh, id, sent),
            }
        }
        // Rows go first, so an ask finds the class a row brings.
        for row in rows {
            self.place(row, true, sent);
        }
        for row in moved {
            self.place(row, false, sent);
        }
        for (term, asker) in asks {
            self.answer(term, asker, sent);
        }
        for row in &waiting {
            if let Some(value) = self.schemas[row.rel as usize].fresh_value(row) {
                self.pending.insert(row.cols[value]);
            }
        }
        take_all(&mut self.waiting, &mut waiting);
        self.settle(sent);
    }

    /// Merges the classes of `a` and `b` if this worker is home to the
    /// root that loses: notes it among `losers` and tells the workers
    /// watching it. Otherwise sends the merge on to that root's home, which
    /// knows more of it.
    fn union(&mut self, a: i64, b: i64, losers: &mut Vec<i64>, sent: &mut Sent) {
        let (a, b) = (self.classes.find(a), self.classes.find(b));
        if a == b {
            return;
        }
        let (winner, loser) = if a < b { (a, b) } else { (b, a) };
        if !self.is_home(loser) {
            sent.unions.push((loser, winner));
            return;
        }
        // Every merge an id loses is made at its home, so a root here is a
        // root, and `winner`, smaller, lies outside its class.
        self.classes.lose(loser, winner);
        losers.push(loser);
        if self.peers == 1 {
            return;
        }
        for word in 0..self.peers.div_ceil(64) as u32 {
            let Some(mut bits) = self.watchers.remove(&(loser, word)) else {
                continue;
            };
            while bits != 0 {
                let watcher = word * 64 + bits.trailing_zeros();
                sent.merges.push(Merge::Lost(watcher, loser, winner));
                bits &= bits - 1;
            }
        }
    }

    /// Has `watcher` told of the merge `id`, an id this worker is home to,
    /// loses: now, if it has lost one.
    fn watched(&mut self, id: i64, watcher: u32, sent: &mut Sent) {
        let root = self.classes.find(id);
        if root == id {
            *self.watchers.entry((id, watcher / 64)).or_default() |= 1 << (watcher % 64);
        } else {
            sent.merges.push(Merge::Lost(watcher, id, root));
        }
    }

    /// Learns that fresh id `fresh` names `id`: the rows here that name it
    /// take `id`.
    fn learn(&mut self, fresh: i64, id: i64) {
        self.names.insert(fresh, id);
        self.pending.remove(&fresh);
        self.asked.remove(&fresh);
    }

    /// Tells the home worker of fresh id `fresh` that it names `id`.
    fn register(&mut self, fresh: i64, id: i64, sent: &mut Sent) {
        if self.peers == 1 || mix(fresh as u64) % self.peers == self.index {
            self.check(fresh, id, sent);
        } else {
            sent.notes.push(Note::Named(fresh, id));
        }
    }

    /// Checks `id`, an id fresh id `fresh` names, against the first id it
    /// named, this worker being its home: one term, so the two merge.
    fn check(&mut self, fresh: i64, id: i64, sent: &mut Sent) {
        match self.first.entry(fresh) {
            Entry::Vacant(vacant) => {
                vacant.insert(id);
            }
            Entry::Occupied(mut first) => {
                let root = self.classes.find(*first.get());
                *first.get_mut() = root;
                let id = self.classes.find(id);
                if root != id {
                    sent.unions.push((root, id));
                }
            }
        }
    }

    /// Stores a row naming no fresh id, sends it on to its owner, or
    /// applies it as a union. A row the exchange `routed` here by its key
    /// is this worker's if it is canonical.
    fn place(&mut self, row: Row, routed: bool, sent: &mut Sent) {
        let canonical = self.canonical(row);
        let schema = self.schemas[row.rel as usize];
        if schema.eqrel {
            let [a, b, ..] = canonical.cols;
            if a != b {
                sent.unions.push((a, b));
            }
            return;
        }
        let key = schema.key(&canonical);
        if (routed && canonical == row) || self.owns(row.rel, &key) {
            self.store(canonical, key, schema, sent);
        } else {
            sent.rows.push(canonical);
        }
    }

    /// Gives `asked`, a term `asker` asked about, its class, and tells the
    /// asker and the home of its fresh id.
    fn answer(&mut self, asked: Row, asker: u32, sent: &mut Sent) {
        let schema = self.schemas[asked.rel as usize];
        let value = schema.fresh_value(&asked).expect("an ask is about a term");
        let fresh = asked.cols[value];
        let mut term = self.canonical(asked);
        let key = schema.key(&term);
        // The ask came here by its key, so a canonical term is this
        // worker's.
        let id = if term == asked || self.owns(term.rel, &key) {
            self.look_up(term, key, value, sent)
        } else {
            // A merge has moved the key since the ask: the term takes a new
            // id, which merges with any class under the key once the term
            // reaches the key's owner.
            let id = self.ids.mint();
            term.cols[value] = id;
            sent.rows.push(term);
            id
        };
        self.register(fresh, id, sent);
        if asker == self.me {
            self.learn(fresh, id);
        } else {
            sent.notes.push(Note::Answer(asker, fresh, id));
        }
    }

    /// The class of `term`, a canonical row this worker owns whose union
    /// column `value` is fresh: the class under its key, or else a new id,
    /// stored as the term's.
    fn look_up(&mut self, mut term: Row, key: [i64; ARITY], value: usize, sent: &mut Sent) -> i64 {
        match self.tables[term.rel as usize].entry(key) {
            Entry::Occupied(mut held) => {
                let root = self.classes.find(*held.get());
                *held.get_mut() = root;
                root
            }
            Entry::Vacant(vacant) => {
                let id = self.ids.mint();
                vacant.insert(id);
                term.cols[value] = id;
                self.keep(term, sent);
                id
            }
        }
    }

    /// Settles the waiting rows it can. A row whose fresh ids, but a term's
    /// own, all name ids takes them; a term then gets its class, here or by
    /// an ask, and any other row is placed.
    fn settle(&mut self, sent: &mut Sent) {
        while !self.waiting.is_empty() {
            let mut learned = false;
            for row in std::mem::take(&mut self.waiting) {
                let row = match self.substitute(row, sent) {
                    Ok(row) => row,
                    Err(row) => {
                        self.waiting.push(row);
                        continue;
                    }
                };
                let schema = self.schemas[row.rel as usize];
                let Some(value) = schema.fresh_value(&row) else {
                    self.place(row, false, sent);
                    continue;
                };
                let fresh = row.cols[value];
                let term = self.canonical(row);
                let key = schema.key(&term);
                if self.owns(term.rel, &key) {
                    let id = self.look_up(term, key, value, sent);
                    self.register(fresh, id, sent);
                    self.learn(fresh, id);
                    learned = true;
                } else {
                    sent.notes.push(Note::Ask(term, self.me));
                    self.asked.insert(fresh);
                }
            }
            if !learned {
                if !self.asked.is_empty() {
                    // The answers come in a later pass.
                    break;
                }
                // The rest wait on terms that wait on them: their fresh ids
                // take new ids.
                self.pending.clear();
            }
        }
    }

    /// `row` with each fresh id it names, but a term's own, replaced by the
    /// id it names here; or, if one is a term's still waiting, the row so
    /// far. A fresh id no term here defines, as when the row defining it
    /// cancelled against a lost match, takes a new id, which its home
    /// merges with any other id it names.
    fn substitute(&mut self, mut row: Row, sent: &mut Sent) -> Result<Row, Row> {
        let schema = self.schemas[row.rel as usize];
        for column in 0..schema.arity as usize {
            let fresh = row.cols[column];
            if !schema.is_id(column) || !is_fresh(fresh) || schema.value == Some(column as u8) {
                continue;
            }
            row.cols[column] = match self.names.get(&fresh) {
                Some(&id) => id,
                None if self.pending.contains(&fresh) => return Err(row),
                None => {
                    let id = self.ids.mint();
                    self.names.insert(fresh, id);
                    self.register(fresh, id, sent);
                    id
                }
            };
        }
        Ok(row)
    }

    /// Canonicalizes a stored row. A row whose key keeps its value is
    /// updated in place; any other leaves to be stored again.
    fn repair(&mut self, slot: u32, moved: &mut Vec<Row>, sent: &mut Sent) {
        let Slot { row: old, live, .. } = self.slots[slot as usize];
        if !live {
            return;
        }
        let new = self.canonical(old);
        if new == old {
            return;
        }
        self.change(slot);
        let schema = self.schemas[old.rel as usize];
        let key = schema.key(&old);
        if schema.key(&new) == key {
            // Only the union column changed, to a root.
            self.slots[slot as usize].row = new;
            let value = new.cols[schema.value.expect("a key change otherwise") as usize];
            self.name(value, slot, sent);
        } else {
            self.slots[slot as usize].live = false;
            self.tables[old.rel as usize].remove(&key);
            moved.push(new);
        }
    }

    /// Stores a canonical row this worker owns, or merges its union column
    /// with the row already under its key.
    fn store(&mut self, row: Row, key: [i64; ARITY], schema: Schema, sent: &mut Sent) {
        let value = schema.value.map(usize::from);
        match self.tables[row.rel as usize].entry(key) {
            Entry::Occupied(mut held) => {
                if let Some(value) = value {
                    // A repair leaves the table's id as it was, and so in
                    // the row's class.
                    let root = self.classes.find(*held.get());
                    *held.get_mut() = root;
                    if root != row.cols[value] {
                        sent.unions.push((root, row.cols[value]));
                    }
                }
            }
            Entry::Vacant(vacant) => {
                vacant.insert(value.map_or(0, |value| row.cols[value]));
                self.keep(row, sent);
            }
        }
    }

    /// Holds `row`, new under its key, in a slot, and notes the ids it
    /// names.
    fn keep(&mut self, row: Row, sent: &mut Sent) {
        let stored = Slot {
            row,
            live: true,
            shown: false,
            round: self.round,
        };
        let slot = if let Some(slot) = self.free.pop() {
            self.slots[slot as usize] = stored;
            slot
        } else {
            self.slots.push(stored);
            u32::try_from(self.slots.len() - 1).expect("too many rows for one worker")
        };
        self.changed.push(slot);
        let schema = self.schemas[row.rel as usize];
        for column in 0..schema.arity as usize {
            if schema.is_id(column) {
                self.name(row.cols[column], slot, sent);
            }
        }
    }

    /// Notes that the row in `slot` names `id`. The first row here to name
    /// an id this worker is not home to has it watch the id.
    #[inline]
    fn name(&mut self, id: i64, slot: u32, sent: &mut Sent) {
        let slots = match self.uses.entry(id) {
            Entry::Occupied(slots) => slots.into_mut(),
            Entry::Vacant(vacant) => {
                if self.peers > 1 && home(id) % self.peers != self.index {
                    sent.merges.push(Merge::Watch(id, self.me));
                }
                vacant.insert(Vec::new())
            }
        };
        slots.push(slot);
    }
}

/// Returns `true` if `row` names a fresh id outside its union column, and
/// so waits for the term it names to have a class.
///
/// # Panics
///
/// Panics if `row`, of round 0, the facts' round, names an id that is
/// neither fresh nor in `0..ID_LIMIT`.
fn waits(row: &Row, schema: &Schema, round: u16) -> bool {
    let mut waits = false;
    for column in 0..schema.arity as usize {
        let id = row.cols[column];
        if !schema.is_id(column) {
            continue;
        }
        if is_fresh(id) {
            waits |= schema.value != Some(column as u8);
        } else if round == 0 {
            assert!(
                (0..ID_LIMIT).contains(&id),
                "a fact's e-class id {id} is outside 0..2^48"
            );
        }
    }
    waits
}

/// The rows one round brings [`rebuild`], gathered until the round has
/// brought them all.
struct Gathered {
    /// Where the round's rows and asks go out, at its first pass, and its
    /// waiting rows, at the pass its asks have answers.
    at: [Capability<Pass>; 3],
    /// Terms, rows whose union columns are fresh, each once: many matches
    /// build the same term.
    made: FxHashSet<Row>,
    /// Rows naming no fresh id.
    rows: Vec<Row>,
    /// Other rows naming a fresh id outside their union column.
    waiting: Vec<Row>,
}

impl Gathered {
    fn add(&mut self, row: Row, schema: &Schema, round: u16) {
        if schema.fresh_value(&row).is_some() {
            self.made.insert(row);
        } else if waits(&row, schema, round) {
            self.waiting.push(row);
        } else {
            self.rows.push(row);
        }
    }

    /// The round's rows, apart, as worker `me` asserts them.
    fn assert(&mut self, schemas: &[Schema], round: u16, me: u32) -> Asserted {
        let mut asks = Vec::new();
        for term in std::mem::take(&mut self.made) {
            if waits(&term, &schemas[term.rel as usize], round) {
                self.waiting.push(term);
            } else {
                asks.push(Note::Ask(term, me));
            }
        }
        Asserted {
            rows: std::mem::take(&mut self.rows),
            asks,
            waiting: std::mem::take(&mut self.waiting),
        }
    }
}

/// What one round asserts, from one worker.
struct Asserted {
    /// Rows naming no fresh id, for their owners' first pass.
    rows: Vec<Row>,
    /// Asks about the terms naming no fresh id but their own, for their
    /// owners' first pass.
    asks: Vec<Note>,
    /// Rows naming a fresh id outside their union column, for this worker
    /// to settle once its asks have answers.
    waiting: Vec<Row>,
}

/// Work held for one pass on one worker.
struct Held {
    capabilities: [Capability<Pass>; 4],
    inbox: Inbox,
}

/// Rebuilds the e-graph of `schemas` from the rows asserted each round.
///
/// `input` holds, at each round, the rows the round's rules and seeds
/// assert, as [`Row`]s indexed into `schemas`. Each row with a positive
/// update is asserted; the other updates are ignored: a rule loses a match
/// only to a merge, which leaves the match's canonical form, and an e-graph
/// keeps every term it has.
///
/// Returns, per table in `schemas` order, the change to the canonical table
/// at each round, each canonical row held once, for the loop to feed back,
/// and the rows the table holds once the loop ends, each once, for it to
/// leave with.
///
/// Each union column and id column must hold ids from [`skolem`], or ids
/// of classes: a fact's own ids, those of round 0, must lie in
/// `0..ID_LIMIT`.
///
/// # Panics
///
/// Panics if a round reaches 2^14 - 1 or makes 2^48 e-classes, a row names
/// a table `schemas` lacks, or a fact names an id outside `0..ID_LIMIT`.
#[must_use]
pub fn rebuild<'scope>(
    input: VecCollection<'scope, OnceLoop, Row, diff::Mutable>,
    schemas: Vec<Schema>,
) -> (
    PerTable<'scope, diff::Mutable>,
    PerTable<'scope, diff::Static>,
) {
    let tables = schemas.len() as u64;
    let scope = input.scope();
    let rows = input.inner;
    let (changes, last) = scope.scoped::<Pass, _, _>("EqsatRebuild", |inner| {
        let (rows_back, rows_again) =
            inner.feedback::<Vec<Row>>(Product::new(Default::default(), 1));
        let (merges_back, merges_again) =
            inner.feedback::<Vec<Merge>>(Product::new(Default::default(), 1));
        let (notes_back, notes_again) =
            inner.feedback::<Vec<Note>>(Product::new(Default::default(), 1));

        let assert_schemas = schemas.clone();
        let me = u32::try_from(inner.index()).expect("too many workers");
        // A round's waiting rows reach the pass its asks have answers in:
        // the first, if one worker asks itself.
        let answered = u32::from(inner.peers() > 1);
        let mut builder = OperatorBuilder::new("EqsatAssert".to_owned(), inner);
        let mut asserting = builder.new_input(rows.enter(inner), Pipeline);
        let (mut asserted_out, asserted) = builder.new_output::<Vec<Row>>();
        let (mut asks_out, asks) = builder.new_output::<Vec<Note>>();
        let (mut waiting_out, waiting) = builder.new_output::<Vec<Row>>();
        builder.build(move |_| {
            let mut rounds: Vec<Gathered> = Vec::new();
            move |frontiers| {
                asserting.for_each(|capability, data| {
                    // Rows come in runs of one round.
                    let mut last: Option<(OnceLoop, usize)> = None;
                    for (row, time, weight) in data.drain(..) {
                        if weight <= 0 {
                            continue;
                        }
                        let index = match last {
                            Some((at, index)) if at == time => index,
                            _ => {
                                let pass = Product::new(time, 0);
                                let held = rounds
                                    .iter()
                                    .rposition(|gathered| *gathered.at[0].time() == pass);
                                held.unwrap_or_else(|| {
                                    let settling = Product::new(time, answered);
                                    rounds.push(Gathered {
                                        at: [
                                            capability.delayed(&pass, 0),
                                            capability.delayed(&pass, 1),
                                            capability.delayed(&settling, 2),
                                        ],
                                        made: FxHashSet::default(),
                                        rows: Vec::new(),
                                        waiting: Vec::new(),
                                    });
                                    rounds.len() - 1
                                })
                            }
                        };
                        last = Some((time, index));
                        rounds[index].add(row, &assert_schemas[row.rel as usize], time.inner);
                    }
                });
                let mut asserted_out = asserted_out.activate();
                let mut asks_out = asks_out.activate();
                let mut waiting_out = waiting_out.activate();
                rounds.retain_mut(|gathered| {
                    if frontiers[0].frontier().less_equal(gathered.at[0].time()) {
                        return true;
                    }
                    let round = gathered.at[0].time().outer.inner;
                    assert!(round < MAX_ROUND, "an e-graph loop ran out of rounds");
                    let Asserted {
                        mut rows,
                        mut asks,
                        mut waiting,
                    } = gathered.assert(&assert_schemas, round, me);
                    let [rows_at, asks_at, waiting_at] = &gathered.at;
                    if !rows.is_empty() {
                        asserted_out.give(rows_at, &mut rows);
                    }
                    if !asks.is_empty() {
                        asks_out.give(asks_at, &mut asks);
                    }
                    if !waiting.is_empty() {
                        waiting_out.give(waiting_at, &mut waiting);
                    }
                    false
                });
            }
        });

        let route_schemas = schemas.clone();
        let exchange = Exchange::new(move |row: &Row| {
            route(row.rel, &route_schemas[row.rel as usize].key(row))
        });
        let to_home = Exchange::new(|merge: &Merge| match *merge {
            Merge::Union(id, _) | Merge::Watch(id, _) => home(id),
            Merge::Lost(worker, ..) => u64::from(worker),
        });
        let note_schemas = schemas.clone();
        let deliver = Exchange::new(move |note: &Note| match *note {
            Note::Ask(term, _) => route(term.rel, &note_schemas[term.rel as usize].key(&term)),
            Note::Answer(asker, ..) => u64::from(asker),
            Note::Named(fresh, _) => mix(fresh as u64),
        });
        let mut builder = OperatorBuilder::new("EqsatMerge".to_owned(), inner);
        let mut rows_in = builder.new_input(asserted.concat(rows_again), exchange);
        let mut merges_in = builder.new_input(merges_again, to_home);
        let mut notes_in = builder.new_input(asks.concat(notes_again), deliver);
        let mut waiting_in = builder.new_input(waiting, Pipeline);
        let (mut changes_out, changes) = builder.new_output::<Vec<(Row, OnceLoop, i32)>>();
        let (mut rows_out, rows_next) = builder.new_output::<Vec<Row>>();
        let (mut merges_out, merges_next) = builder.new_output::<Vec<Merge>>();
        let (mut notes_out, notes_next) = builder.new_output::<Vec<Note>>();
        let (mut last_out, last) = builder.new_output::<Vec<(Row, OnceLoop, diff::Static)>>();
        let mut shard = Shard::new(schemas, inner.index(), inner.peers());
        builder.build(move |mut capabilities| {
            // Where the rows the tables hold at the end go out, kept at the
            // round the shard last ended.
            let mut last_at = capabilities.pop();
            let mut held: BTreeMap<(u16, u32), Held> = BTreeMap::new();
            // Where the changes of the round the shard is in go out.
            let mut gathering: Option<Capability<Pass>> = None;
            move |frontiers| {
                rows_in.for_each(|capability, data| {
                    take_all(&mut hold(&mut held, &capability).inbox.rows, data);
                });
                merges_in.for_each(|capability, data| {
                    take_all(&mut hold(&mut held, &capability).inbox.merges, data);
                });
                notes_in.for_each(|capability, data| {
                    take_all(&mut hold(&mut held, &capability).inbox.notes, data);
                });
                waiting_in.for_each(|capability, data| {
                    take_all(&mut hold(&mut held, &capability).inbox.waiting, data);
                });
                let mut changes_out = changes_out.activate();
                let mut rows_out = rows_out.activate();
                let mut merges_out = merges_out.activate();
                let mut notes_out = notes_out.activate();
                loop {
                    // A round ends once no input can bring it another pass.
                    if let Some(changes_at) = gathering.take_if(|changes_at| {
                        let round = changes_at.time().outer.inner;
                        !frontiers.iter().any(|frontier| {
                            frontier
                                .frontier()
                                .iter()
                                .any(|time| time.outer.inner <= round)
                        })
                    }) {
                        let round = changes_at.time().outer;
                        let mut changes: Vec<_> = shard
                            .end_round()
                            .into_iter()
                            .map(|(row, weight)| (row, round, weight))
                            .collect();
                        if !changes.is_empty() {
                            changes_out.give(&changes_at, &mut changes);
                        }
                        if let Some(last_at) = &mut last_at {
                            last_at.downgrade(&Product::new(round, 0));
                        }
                    }
                    let Some(entry) = held.first_entry() else {
                        break;
                    };
                    let pass = *entry.get().capabilities[0].time();
                    let pending = |frontier: &MutableAntichain<Pass>| {
                        frontier.frontier().iter().any(|time| {
                            time.less_equal(&pass) || time.outer.inner < pass.outer.inner
                        })
                    };
                    if frontiers.iter().any(pending) {
                        break;
                    }
                    let Held {
                        capabilities: [changes_at, rows_at, merges_at, notes_at],
                        inbox,
                    } = entry.remove();
                    if gathering.is_none() {
                        shard.begin(pass.outer.inner);
                        gathering = Some(changes_at);
                    }
                    let mut sent = Sent::default();
                    shard.pass(inbox, &mut sent);
                    if !sent.rows.is_empty() {
                        rows_out.give(&rows_at, &mut sent.rows);
                    }
                    if !sent.unions.is_empty() {
                        // Copies of a new term from many workers meet one
                        // stored row, so they find one merge many times.
                        for union in &mut sent.unions {
                            if union.0 < union.1 {
                                *union = (union.1, union.0);
                            }
                        }
                        sent.unions.sort_unstable();
                        sent.unions.dedup();
                        let unions = sent.unions.iter();
                        sent.merges.extend(unions.map(|&(a, b)| Merge::Union(a, b)));
                    }
                    if !sent.merges.is_empty() {
                        merges_out.give(&merges_at, &mut sent.merges);
                    }
                    if !sent.notes.is_empty() {
                        notes_out.give(&notes_at, &mut sent.notes);
                    }
                }
                // The loop has ended once no input can bring another pass.
                if held.is_empty()
                    && gathering.is_none()
                    && frontiers
                        .iter()
                        .all(|frontier| frontier.frontier().is_empty())
                    && let Some(last_at) = last_at.take()
                {
                    let round = last_at.time().outer;
                    let mut last_out = last_out.activate();
                    let mut batch = Vec::with_capacity(LAST_BATCH);
                    for row in shard.held() {
                        batch.push((row, round, diff::Static));
                        if batch.len() == LAST_BATCH {
                            last_out.give(&last_at, &mut batch);
                            batch.clear();
                        }
                    }
                    if !batch.is_empty() {
                        last_out.give(&last_at, &mut batch);
                    }
                }
            }
        });
        rows_next.connect_loop(rows_back);
        merges_next.connect_loop(merges_back);
        notes_next.connect_loop(notes_back);
        (changes.leave(scope), last.leave(scope))
    });
    (split(changes, tables), split(last, tables))
}

/// The rows of `stream` per table, each table's apart.
fn split<'scope, R: 'static>(
    stream: StreamVec<'scope, OnceLoop, (Row, OnceLoop, R)>,
    tables: u64,
) -> PerTable<'scope, R> {
    stream
        .partition(tables, |update| (u64::from(update.0.rel), update))
        .into_iter()
        .map(AsCollection::as_collection)
        .collect()
}

/// Rows a message of the tables' last rows holds.
const LAST_BATCH: usize = 1 << 13;

/// Moves `data` onto the end of `held`, with no copy if `held` is empty.
fn take_all<T>(held: &mut Vec<T>, data: &mut Vec<T>) {
    if held.is_empty() {
        std::mem::swap(held, data);
    } else {
        held.append(data);
    }
}

/// The work held for the pass of `capability`.
fn hold<'a>(
    held: &'a mut BTreeMap<(u16, u32), Held>,
    capability: &InputCapability<Pass>,
) -> &'a mut Held {
    // Every message inside the rebuild goes out under one capability.
    let pass = capability.stamp().expect_singleton();
    held.entry((pass.outer.inner, pass.inner))
        .or_insert_with(|| Held {
            capabilities: [0, 1, 2, 3].map(|port| capability.delayed(pass, port)),
            inbox: Inbox::default(),
        })
}

/// The rows `collection` asserts into table `rel`, for [`rebuild`]: those
/// of its positive updates, as the rebuild ignores the others.
#[must_use]
pub fn rows<'scope, D, R>(
    collection: VecCollection<'scope, OnceLoop, D, R>,
    rel: u16,
) -> VecCollection<'scope, OnceLoop, Row, diff::Mutable>
where
    D: Tuple + Clone + 'static,
    R: Weight,
{
    collection
        .inner
        .flat_map(move |(tuple, time, weight)| {
            let weight = weight.count();
            (weight > 0).then(|| (tuple.to_row(rel), time, weight))
        })
        .as_collection()
}

/// A table's rows from [`rebuild`], its changes or its last rows, as
/// tuples.
#[must_use]
pub fn table<'scope, D, R>(
    rows: VecCollection<'scope, OnceLoop, Row, R>,
) -> VecCollection<'scope, OnceLoop, D, R>
where
    D: Tuple + Clone + 'static,
    R: Clone + 'static,
{
    rows.inner
        .map(|(row, time, weight)| (D::from_row(&row), time, weight))
        .as_collection()
}

/// The changes of a loop's first `rounds` rounds. Fed back alone, they let
/// the rules run `rounds` times, as egglog's `(run rounds)` does, or fewer
/// if the e-graph saturates first.
#[must_use]
pub fn limit<'scope, D>(
    changes: VecCollection<'scope, OnceLoop, D, diff::Mutable>,
    rounds: u16,
) -> VecCollection<'scope, OnceLoop, D, diff::Mutable>
where
    D: Clone + 'static,
{
    changes
        .inner
        .filter(move |(_, time, _)| time.inner < rounds)
        .as_collection()
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use differential_dataflow::input::Input;
    use differential_dataflow::operators::iterate::Variable;
    use flowlog_common::MAX_EGRAPH_ARITY;
    use flowlog_common::MAX_EGRAPH_ROUNDS;
    use rstest::rstest;

    use super::*;

    type Table<'scope> = VecCollection<'scope, OnceLoop, Row, diff::Mutable>;

    /// The tables `rules` leave from `facts` on `peers` workers, after
    /// `rounds` rounds or at saturation, each row with the sum of its
    /// changes. Checks the rows the loop leaves with are those changes.
    fn saturate(
        peers: usize,
        schemas: &[Schema],
        facts: &[Row],
        rounds: Option<u16>,
        rules: for<'scope> fn(Table<'scope>) -> Table<'scope>,
    ) -> Vec<(Row, i32)> {
        let (schemas, facts) = (schemas.to_vec(), facts.to_vec());
        let seen: Vec<_> = timely::execute(timely::Config::process(peers), move |worker| {
            let summed = Rc::new(RefCell::new(Vec::new()));
            let held = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<(), _, _>(|scope| {
                let (input, seeds) = scope.new_collection::<Row, diff::Mutable>();
                let (summed, held) = (Rc::clone(&summed), Rc::clone(&held));
                let (changes, last) = scope.iterative::<u16, _, _>(|inner| {
                    let (variable, tables) = Variable::new(inner, Product::new((), 1));
                    let (changes, last) =
                        rebuild(seeds.enter(inner).concat(rules(tables)), schemas.clone());
                    let (changes, last) = (merge(changes), merge(last));
                    let limit = rounds.unwrap_or(u16::MAX);
                    variable.set(
                        changes
                            .clone()
                            .inner
                            .filter(move |(_, time, _)| time.inner < limit)
                            .as_collection(),
                    );
                    (changes.leave(scope), last.leave(scope))
                });
                changes
                    .consolidate()
                    .inspect(move |&(row, (), weight)| summed.borrow_mut().push((row, weight)));
                last.inspect(move |&(row, (), _)| held.borrow_mut().push(row));
                input
            });
            if worker.index() == 0 {
                for &row in &facts {
                    input.update(row, 1);
                }
            }
            input.close();
            while worker.step() {}
            (summed.take(), held.take())
        })
        .unwrap()
        .join()
        .into_iter()
        .map(Result::unwrap)
        .collect();
        let (mut rows, mut held): (Vec<_>, Vec<_>) = (Vec::new(), Vec::new());
        for (summed, last) in seen {
            rows.extend(summed);
            held.extend(last);
        }
        rows.sort_unstable();
        held.sort_unstable();
        let kept: Vec<_> = rows.iter().map(|&(row, _)| row).collect();
        assert!(rows.iter().all(|&(_, weight)| weight == 1));
        assert_eq!(held, kept);
        rows
    }

    /// Every table's rows from [`rebuild`] as one collection.
    fn merge<R: diff::Weight>(
        tables: Vec<VecCollection<'_, OnceLoop, Row, R>>,
    ) -> VecCollection<'_, OnceLoop, Row, R> {
        let mut tables = tables.into_iter();
        let first = tables.next().expect("a test e-graph has a table");
        first.concatenate(tables)
    }

    fn no_rules(tables: Table<'_>) -> Table<'_> {
        tables.filter(|_| false)
    }

    /// `Mul(x, y) = a, Mul(a, z) = e` gives `Mul(x, Mul(y, z)) = e`, and
    /// `Mul(y, z) = a, Mul(x, a) = e` gives `Mul(Mul(x, y), z) = e`.
    fn associativity(tables: Table<'_>) -> Table<'_> {
        let by_left = tables
            .clone()
            .map(|row| (row.cols[0], (row.cols[1], row.cols[2])))
            .arrange_by_key();
        let by_right = tables
            .clone()
            .map(|row| (row.cols[1], (row.cols[0], row.cols[2])))
            .arrange_by_key();
        let by_value = tables
            .map(|row| (row.cols[2], (row.cols[0], row.cols[1])))
            .arrange_by_key();
        let right = by_value.clone().join_core(by_left, |_, &(x, y), &(z, e)| {
            let t = skolem(&[1, y, z]);
            [Row::new(0, &[y, z, t]), Row::new(0, &[x, t, e])]
        });
        let left = by_value.join_core(by_right, |_, &(y, z), &(x, e)| {
            let t = skolem(&[2, x, y]);
            [Row::new(0, &[x, y, t]), Row::new(0, &[t, z, e])]
        });
        right.concat(left)
    }

    /// The left-nested product of `leaves` copies of leaf `1`, the product
    /// of the first `k` leaves named `k`.
    fn chain(leaves: i64) -> Vec<Row> {
        (2..=leaves).map(|k| Row::new(0, &[k - 1, 1, k])).collect()
    }

    /// Merging two children merges their parents, and the parents' parents,
    /// across tables, workers, and repairs in place.
    #[rstest]
    fn a_union_closes_over_congruence(#[values(1, 2, 3, 4)] peers: usize) {
        let schemas = [
            Schema::table(2, Some(1), 0b11),
            Schema::table(2, Some(1), 0b11),
            Schema::table(2, Some(1), 0b11),
            Schema::table(1, None, 0b1),
            Schema::eqrel(),
        ];
        let facts = [
            Row::new(0, &[1, 3]),
            Row::new(0, &[2, 4]),
            Row::new(1, &[3, 5]),
            Row::new(1, &[4, 6]),
            Row::new(2, &[7, 2]),
            Row::new(3, &[4]),
            Row::new(3, &[3]),
            Row::new(4, &[1, 2]),
        ];
        let expected = [
            Row::new(0, &[1, 3]),
            Row::new(1, &[3, 5]),
            Row::new(2, &[7, 1]),
            Row::new(3, &[3]),
        ];
        let expected: Vec<_> = expected.into_iter().map(|row| (row, 1)).collect();
        assert_eq!(saturate(peers, &schemas, &facts, None, no_rules), expected);
    }

    /// A chain of merges, its links made at the homes of many ids, reaches
    /// every row naming an id it merges away, however late the row's
    /// worker learns of it: rows under `n` ids one chain merges collide
    /// into one.
    #[rstest]
    fn a_chain_of_merges_reaches_every_row(#[values(1, 3, 8)] peers: usize) {
        let schemas = [Schema::table(2, Some(1), 0b11), Schema::eqrel()];
        let n = 50;
        let rows = (1..=n).map(|k| Row::new(0, &[k, 1000 + k]));
        let merges = (1..n).map(|k| Row::new(1, &[k + 1, k]));
        let facts: Vec<_> = rows.chain(merges).collect();
        assert_eq!(
            saturate(peers, &schemas, &facts, None, no_rules),
            [(Row::new(0, &[1, 1001]), 1)]
        );
    }

    /// Associativity over `n` equal leaves saturates to every split of
    /// every sub-product, `n (n - 1) / 2` products, each held once.
    #[rstest]
    fn associativity_saturates_to_every_split(
        #[values(1, 2, 4)] peers: usize,
        #[values(4, 21)] leaves: i64,
    ) {
        let schemas = [Schema::table(3, Some(2), 0b111)];
        let rows = saturate(peers, &schemas, &chain(leaves), None, associativity);
        assert_eq!(rows.len() as i64, leaves * (leaves - 1) / 2);
        let mut classes: Vec<_> = rows.iter().map(|(row, _)| row.cols[2]).collect();
        classes.sort_unstable();
        classes.dedup();
        assert_eq!(classes, (2..=leaves).collect::<Vec<_>>());
    }

    /// Associativity over `n` distinct leaves saturates to every split of
    /// every run of two or more leaves: `(n - 1) n (n + 1) / 6` products in
    /// `n (n - 1) / 2` classes. Past a merge, a rule firing can rebuild a
    /// term in one row while the row defining it cancels against a lost
    /// match; the term must still name its class.
    #[rstest]
    fn associativity_over_distinct_leaves_saturates(#[values(1, 2, 4)] peers: usize) {
        let leaves = 6;
        let product = |k: i64| if k == 1 { 1 } else { 100 + k };
        let facts: Vec<_> = (2..=leaves)
            .map(|k| Row::new(0, &[product(k - 1), k, product(k)]))
            .collect();
        let schemas = [Schema::table(3, Some(2), 0b111)];
        let rows = saturate(peers, &schemas, &facts, None, associativity);
        assert_eq!(rows.len() as i64, (leaves - 1) * leaves * (leaves + 1) / 6);
        let mut classes: Vec<_> = rows.iter().map(|(row, _)| row.cols[2]).collect();
        classes.sort_unstable();
        classes.dedup();
        assert_eq!(classes.len() as i64, leaves * (leaves - 1) / 2);
    }

    /// A run of one round applies the rules once.
    #[rstest]
    fn a_run_limit_stops_the_rounds(#[values(1, 3)] peers: usize) {
        let schemas = [Schema::table(3, Some(2), 0b111)];
        let rows = saturate(peers, &schemas, &chain(4), Some(1), associativity);
        let rows: Vec<_> = rows.into_iter().map(|(row, _)| row.cols).collect();
        assert_eq!(
            rows,
            [
                [1, 1, 2, 0],
                [1, 2, 3, 0],
                [2, 1, 3, 0],
                [2, 2, 4, 0],
                [3, 1, 4, 0]
            ]
        );
    }

    /// A fresh id among the facts takes an id above every fact's own id,
    /// so it never names a fact's class.
    #[test]
    fn a_fresh_fact_stays_apart_from_the_facts_ids() {
        let schemas = [Schema::table(2, Some(1), 0b11)];
        let facts = [Row::new(0, &[1, 2]), Row::new(0, &[2, skolem(&[7])])];
        let rows = saturate(1, &schemas, &facts, None, no_rules);
        let fresh = rows
            .iter()
            .find(|(row, _)| row.cols[0] == 2)
            .expect("both facts stay")
            .0
            .cols[1];
        assert!(fresh >= ID_LIMIT && !is_fresh(fresh), "{fresh:#x}");
    }

    /// The compiler's e-graph limits are the rebuild's: a table's columns
    /// fill a row, and the longest `.run`, which reaches its round count,
    /// reaches the last round a minted id holds.
    #[test]
    fn the_compilers_limits_fit_the_rebuild() {
        assert_eq!(ARITY, MAX_EGRAPH_ARITY);
        assert_eq!(MAX_EGRAPH_ROUNDS + 1, u32::from(MAX_ROUND));
    }
}
