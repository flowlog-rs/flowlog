//! Partition routing for arrangements without changing their keys or row equality.

use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::difference::Semigroup;
use differential_dataflow::hashable::Hashable;
use differential_dataflow::lattice::Lattice;
use differential_dataflow::operators::arrange::Arranged;
use differential_dataflow::operators::arrange::TraceAgent;
use differential_dataflow::operators::arrange::arrangement::arrange_core;
use differential_dataflow::trace::implementations::KeyBatcher;
use differential_dataflow::trace::implementations::KeySpine;
use differential_dataflow::trace::implementations::ValBatcher;
use differential_dataflow::trace::implementations::ValSpine;
use timely::dataflow::channels::Message;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::Timestamp;

/// A partition hash and a proof that input already has that partition.
///
/// The hash must agree for equal complete keys. A local partition requires
/// every input update to be on the worker selected by that hash. Join and
/// lookup inputs must use identical hashes for matching keys.
#[derive(Debug)]
pub struct Partition<K> {
    pub(super) hash: fn(&K) -> u64,
    pub(super) local: bool,
}

impl<K> Copy for Partition<K> {}

impl<K> Clone for Partition<K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K: Hashable> Partition<K> {
    /// Specifies routing without changing complete-key equality or ordering.
    ///
    /// `local` requires proof that input is already partitioned by `hash`.
    /// Partitioned operators apply this policy only when
    /// `FLOWLOG_SUBSET_PARTITION=1`; otherwise they exchange by the full key.
    pub fn new(hash: fn(&K) -> u64, local: bool) -> Self {
        Self { hash, local }
    }

    pub(super) fn full() -> Self {
        Self {
            hash: |key| key.hashed().into(),
            local: false,
        }
    }

    pub(super) fn enabled(self) -> Self {
        if std::env::var("FLOWLOG_SUBSET_PARTITION").as_deref() == Ok("1") {
            Self {
                local: self.local
                    && std::env::var("FLOWLOG_SUBSET_FORCE_EXCHANGE").as_deref() != Ok("1"),
                ..self
            }
        } else {
            Self::full()
        }
    }
}

/// Selects a local channel or exchange once, before dataflow execution.
/// Boxed endpoints avoid duplicating large operator bodies for both pacts;
/// their indirect calls occur once per message rather than once per row.
pub(super) enum RoutePact<P> {
    Local,
    Exchange(P),
}

impl<P> RoutePact<P> {
    pub(super) fn new(local: bool, exchange: P) -> Self {
        if local {
            Self::Local
        } else {
            Self::Exchange(exchange)
        }
    }
}

impl<T, C, P> ParallelizationContract<T, C> for RoutePact<P>
where
    T: 'static,
    C: timely::Accountable + 'static,
    P: ParallelizationContract<T, C>,
{
    type Pusher = Box<dyn timely::communication::Push<Message<T, C>>>;
    type Puller = Box<dyn timely::communication::Pull<Message<T, C>>>;

    fn connect(
        self,
        worker: &timely::worker::Worker,
        identifier: usize,
        address: std::rc::Rc<[usize]>,
        logging: Option<timely::logging::TimelyLogger>,
    ) -> (Self::Pusher, Self::Puller) {
        match self {
            Self::Local => {
                let (push, pull) = Pipeline.connect(worker, identifier, address, logging);
                (Box::new(push), Box::new(pull))
            }
            Self::Exchange(pact) => {
                let (push, pull) = pact.connect(worker, identifier, address, logging);
                (Box::new(push), Box::new(pull))
            }
        }
    }
}

pub(super) fn operator_name<'name>(name: &'name str, default: &'name str) -> &'name str {
    if name.is_empty() { default } else { name }
}

/// Checks local routing only in an explicitly enabled diagnostic run.
/// No observer or per-row branch is added to ordinary runs.
pub(super) fn validate_partition<'scope, T, D, R, F>(
    collection: VecCollection<'scope, T, D, R>,
    name: &str,
    local: bool,
    hash: F,
) -> VecCollection<'scope, T, D, R>
where
    T: Timestamp,
    D: Clone + 'static,
    R: Clone + 'static,
    F: Fn(&D) -> u64 + 'static,
{
    if !local || std::env::var("FLOWLOG_SUBSET_VALIDATE").as_deref() != Ok("1") {
        return collection;
    }
    let scope = collection.scope();
    let worker = scope.index();
    let peers = scope.peers() as u64;
    let name = name.to_owned();
    let mut reported = false;
    collection.inspect_batch(move |_, updates| {
        if reported {
            return;
        }
        for (row, _, _) in updates {
            let hash = hash(row);
            // Timely uses a mask for powers of two, modulo otherwise.
            // They select the same worker for a power-of-two peer count.
            let expected = (hash % peers) as usize;
            if expected != worker {
                eprintln!(
                    "FLOWLOG_SUBSET_INVALID {{\"name\":{:?},\"worker\":{},\"expected\":{},\"hash\":{}}}",
                    name, worker, expected, hash,
                );
                reported = true;
                break;
            }
        }
    })
}

pub(super) fn arrange_key_partitioned<'scope, T, K, V, R>(
    collection: VecCollection<'scope, T, (K, V), R>,
    name: &str,
    partition: Partition<K>,
) -> Arranged<'scope, TraceAgent<ValSpine<K, V, T, R>>>
where
    T: Timestamp + Lattice,
    K: ExchangeData + Hashable,
    V: ExchangeData,
    R: ExchangeData + Semigroup,
{
    let hash = partition.hash;
    let collection = validate_partition(collection, name, partition.local, move |row| hash(&row.0));
    let exchange = Exchange::new(move |update: &((K, V), T, R)| hash(&update.0.0));
    arrange_core(
        collection.inner,
        StatsPact::new_routed(
            RoutePact::new(partition.local, exchange),
            name,
            partition.local,
        ),
        name,
        ValBatcher::new,
    )
}

pub(super) fn arrange_self_partitioned<'scope, T, K, R>(
    collection: VecCollection<'scope, T, K, R>,
    name: &str,
    partition: Partition<K>,
) -> Arranged<'scope, TraceAgent<KeySpine<K, T, R>>>
where
    T: Timestamp + Lattice,
    K: ExchangeData + Hashable,
    R: ExchangeData + Semigroup,
{
    let hash = partition.hash;
    let collection = validate_partition(collection, name, partition.local, hash);
    let exchange = Exchange::new(move |update: &((K, ()), T, R)| hash(&update.0.0));
    arrange_core(
        collection.map(|key| (key, ())).inner,
        StatsPact::new_routed(
            RoutePact::new(partition.local, exchange),
            name,
            partition.local,
        ),
        name,
        KeyBatcher::new,
    )
}

/// Counts received records per exchange without adding dataflow operators.
pub(super) struct StatsPact<P> {
    pact: P,
    stats: Option<PartitionStats>,
}

impl<P> StatsPact<P> {
    pub(super) fn new_routed(pact: P, name: &str, local: bool) -> Self {
        let stats = (std::env::var("FLOWLOG_PARTITION_STATS").as_deref() == Ok("1")).then(|| {
            PartitionStats {
                name: name.to_owned(),
                local,
                subset: std::env::var("FLOWLOG_SUBSET_PARTITION").as_deref() == Ok("1"),
                worker: 0,
                channel: 0,
                rows: 0,
                local_rows: 0,
                messages: 0,
            }
        });
        Self { pact, stats }
    }
}

impl<T, C: timely::Accountable, P: ParallelizationContract<T, C>> ParallelizationContract<T, C>
    for StatsPact<P>
{
    type Pusher = P::Pusher;
    type Puller = StatsPuller<P::Puller>;

    fn connect(
        mut self,
        worker: &timely::worker::Worker,
        identifier: usize,
        address: std::rc::Rc<[usize]>,
        logging: Option<timely::logging::TimelyLogger>,
    ) -> (Self::Pusher, Self::Puller) {
        let (pusher, puller) = self.pact.connect(worker, identifier, address, logging);
        if let Some(stats) = &mut self.stats {
            stats.worker = worker.index();
            stats.channel = identifier;
        }
        (
            pusher,
            StatsPuller {
                puller,
                stats: self.stats,
            },
        )
    }
}

pub(super) struct StatsPuller<P> {
    puller: P,
    stats: Option<PartitionStats>,
}

impl<T, C: timely::Accountable, P: timely::communication::Pull<Message<T, C>>>
    timely::communication::Pull<Message<T, C>> for StatsPuller<P>
{
    fn pull(&mut self) -> &mut Option<Message<T, C>> {
        let message = self.puller.pull();
        if let (Some(stats), Some(message)) = (&mut self.stats, message.as_ref()) {
            let rows = message.data.record_count();
            stats.rows += rows;
            stats.local_rows += if stats.local || message.from == stats.worker {
                rows
            } else {
                0
            };
            stats.messages += 1;
        }
        message
    }
}

struct PartitionStats {
    name: String,
    subset: bool,
    local: bool,
    worker: usize,
    channel: usize,
    rows: i64,
    local_rows: i64,
    messages: u64,
}

impl Drop for PartitionStats {
    fn drop(&mut self) {
        eprintln!(
            "FLOWLOG_PARTITION_STATS {{\"subset\":{},\"pipeline\":{},\"worker\":{},\"channel\":{},\"rows\":{},\"local_rows\":{},\"messages\":{},\"name\":{:?}}}",
            self.subset,
            self.local,
            self.worker,
            self.channel,
            self.rows,
            self.local_rows,
            self.messages,
            self.name,
        );
    }
}

#[cfg(test)]
mod tests {
    use differential_dataflow::hashable::Hashable;

    #[test]
    fn multicolumn_join_matches_the_complete_key_across_workers() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use differential_dataflow::input::Input;

        use crate::diff;
        use crate::operators::flowlog_arrange;
        use crate::operators::flowlog_join;

        let guards = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut left, mut right) = worker.dataflow::<(), _, _>(|scope| {
                let (left, rows) = scope.new_collection::<((u64, u64), u64), diff::Static>();
                let (right, values) = scope.new_collection::<((u64, u64), u64), diff::Static>();
                let output = Rc::clone(&seen);
                flowlog_join(
                    flowlog_arrange(rows, "CompositeLeft"),
                    flowlog_arrange(values, "CompositeRight"),
                    "CompositeJoin",
                    |&key, &left, &right| Some((key, left, right)),
                )
                .inspect(move |(row, ..)| output.borrow_mut().push(*row));
                (left, right)
            });
            match worker.index() {
                0 => {
                    left.update(((1, 10), 100), diff::Static);
                    left.update(((1, 20), 200), diff::Static);
                }
                1 => {
                    right.update(((1, 10), 7), diff::Static);
                    right.update(((1, 30), 9), diff::Static);
                }
                2 => left.update(((2, 10), 300), diff::Static),
                3 => right.update(((2, 10), 11), diff::Static),
                _ => unreachable!(),
            }
            left.close();
            right.close();
            while worker.step() {}
            Rc::unwrap_or_clone(seen).into_inner()
        })
        .unwrap();
        let mut actual: Vec<_> = guards.join().into_iter().flat_map(Result::unwrap).collect();
        actual.sort();
        assert_eq!(actual, vec![((1, 10), 100, 7), ((2, 10), 300, 11)]);
    }

    #[test]
    fn multicolumn_lookup_reaches_the_arrangement_partition() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use differential_dataflow::input::Input;

        use crate::diff;
        use crate::operators::New;
        use crate::operators::flowlog_arrange;
        use crate::operators::flowlog_lookup;

        let guards = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<(), _, _>(|scope| {
                let (rows, queries) = scope.new_collection::<((u64, u64), u64), diff::Static>();
                let (values, entries) = scope.new_collection::<((u64, u64), u64), diff::Static>();
                let output = Rc::clone(&seen);
                flowlog_lookup(
                    queries,
                    flowlog_arrange(entries, "CompositeEntries"),
                    "CompositeLookup",
                    New,
                    |&key, &query, &value| Some((key, query, value)),
                )
                .inspect(move |(row, ..)| output.borrow_mut().push(*row));
                (rows, values)
            });
            match worker.index() {
                0 => {
                    rows.update(((1, 10), 100), diff::Static);
                    rows.update(((1, 20), 200), diff::Static);
                }
                1 => values.update(((1, 10), 7), diff::Static),
                2 => rows.update(((2, 10), 300), diff::Static),
                3 => values.update(((2, 10), 11), diff::Static),
                _ => unreachable!(),
            }
            rows.close();
            values.close();
            while worker.step() {}
            Rc::unwrap_or_clone(seen).into_inner()
        })
        .unwrap();
        let mut actual: Vec<_> = guards.join().into_iter().flat_map(Result::unwrap).collect();
        actual.sort();
        assert_eq!(actual, vec![((1, 10), 100, 7), ((2, 10), 300, 11)]);
    }

    #[test]
    fn dedup_keeps_distinct_rows_with_the_same_first_field() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use differential_dataflow::input::Input;

        use crate::diff;
        use crate::operators::flowlog_dedup;

        let guards = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, rows) = scope.new_collection::<(u64, u64), diff::Append>();
                let output = Rc::clone(&seen);
                flowlog_dedup(rows).inspect(move |(row, ..)| output.borrow_mut().push(*row));
                input
            });
            input.update((1, 10), diff::Append);
            input.update((1, 20), diff::Append);
            input.advance_to(1);
            input.update((1, 10), diff::Append);
            input.close();
            while worker.step() {}
            Rc::unwrap_or_clone(seen).into_inner()
        })
        .unwrap();
        let mut actual: Vec<_> = guards.join().into_iter().flat_map(Result::unwrap).collect();
        actual.sort();
        assert_eq!(actual, vec![(1, 10), (1, 20)]);
    }

    #[test]
    fn subset_dedup_and_pipeline_arrange_preserve_complete_join_keys() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use differential_dataflow::input::Input;

        use crate::diff;
        use crate::operators::Partition;
        use crate::operators::flowlog_arrange_partitioned;
        use crate::operators::flowlog_dedup_partitioned;
        use crate::operators::flowlog_join;

        let guards = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut left, mut right) = worker.dataflow::<(), _, _>(|scope| {
                let (left, rows) = scope.new_collection::<(u64, u64, u64), diff::Static>();
                let (right, values) = scope.new_collection::<((u64, u64), u64), diff::Static>();
                let rows = flowlog_dedup_partitioned(
                    rows,
                    "ReverseSubsetDedup",
                    Partition::new(|row| (row.2, row.0).hashed(), false),
                );
                let left_arranged = flowlog_arrange_partitioned(
                    rows.map(|(a, b, c)| ((c, a), b)),
                    "ReverseSubsetPipeline",
                    Partition::new(|key| key.hashed(), true),
                );
                let right_arranged = flowlog_arrange_partitioned(
                    values,
                    "CompleteJoinKey",
                    Partition::new(|key| key.hashed(), false),
                );
                let output = Rc::clone(&seen);
                flowlog_join(
                    left_arranged,
                    right_arranged,
                    "SubsetJoin",
                    |&(c, a), &b, &value| Some((a, b, c, value)),
                )
                .inspect(move |(row, ..)| output.borrow_mut().push(*row));
                (left, right)
            });
            left.update((1, 10, 2), diff::Static);
            match worker.index() {
                0 => left.update((1, 20, 2), diff::Static),
                1 => left.update((1, 10, 3), diff::Static),
                2 => {
                    right.update(((2, 1), 100), diff::Static);
                    right.update(((2, 9), 999), diff::Static);
                }
                3 => right.update(((3, 1), 200), diff::Static),
                _ => unreachable!(),
            }
            left.close();
            right.close();
            while worker.step() {}
            Rc::unwrap_or_clone(seen).into_inner()
        })
        .unwrap();
        let mut actual: Vec<_> = guards.join().into_iter().flat_map(Result::unwrap).collect();
        actual.sort_unstable();
        assert_eq!(
            actual,
            vec![(1, 10, 2, 100), (1, 10, 3, 200), (1, 20, 2, 100)]
        );
    }

    #[test]
    fn subset_lookup_uses_the_same_ordered_projection_as_its_trace() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use differential_dataflow::input::Input;

        use crate::diff;
        use crate::operators::New;
        use crate::operators::Partition;
        use crate::operators::flowlog_arrange_partitioned;
        use crate::operators::flowlog_lookup_partitioned;

        let guards = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let (mut rows, mut values) = worker.dataflow::<(), _, _>(|scope| {
                let (rows, queries) =
                    scope.new_collection::<((u64, u64, u64), u64), diff::Static>();
                let (values, entries) =
                    scope.new_collection::<((u64, u64, u64), u64), diff::Static>();
                let entries = flowlog_arrange_partitioned(
                    entries,
                    "SubsetLookupTrace",
                    Partition::new(|key| (key.2, key.0).hashed(), false),
                );
                let output = Rc::clone(&seen);
                flowlog_lookup_partitioned(
                    queries,
                    entries,
                    "SubsetLookup",
                    Partition::new(|key| (key.2, key.0).hashed(), false),
                    New,
                    |&key, &query, &value| Some((key, query, value)),
                )
                .inspect(move |(row, ..)| output.borrow_mut().push(*row));
                (rows, values)
            });
            match worker.index() {
                0 => {
                    rows.update(((1, 10, 2), 100), diff::Static);
                    rows.update(((1, 20, 2), 200), diff::Static);
                }
                1 => values.update(((1, 10, 2), 7), diff::Static),
                2 => {
                    rows.update(((3, 10, 4), 300), diff::Static);
                    values.update(((1, 30, 2), 9), diff::Static);
                }
                3 => values.update(((3, 10, 4), 11), diff::Static),
                _ => unreachable!(),
            }
            rows.close();
            values.close();
            while worker.step() {}
            Rc::unwrap_or_clone(seen).into_inner()
        })
        .unwrap();
        let mut actual: Vec<_> = guards.join().into_iter().flat_map(Result::unwrap).collect();
        actual.sort_unstable();
        assert_eq!(actual, vec![((1, 10, 2), 100, 7), ((3, 10, 4), 300, 11)]);
    }

    #[test]
    fn append_subset_dedup_retains_complete_rows_across_epochs() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use differential_dataflow::input::Input;

        use crate::diff;
        use crate::operators::Partition;
        use crate::operators::flowlog_arrange_partitioned;
        use crate::operators::flowlog_dedup_partitioned;

        let guards = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, rows) = scope.new_collection::<(u64, u64), diff::Append>();
                let output = Rc::clone(&seen);
                let rows = flowlog_dedup_partitioned(
                    rows,
                    "AppendSubsetDedup",
                    Partition::new(|row| row.1.hashed(), false),
                );
                flowlog_arrange_partitioned(
                    rows.map(|(a, b)| ((b,), (a,))),
                    "AppendSubsetPipeline",
                    Partition::new(|key| key.hashed(), true),
                )
                .as_collection(|&(b,), &(a,)| (a, b))
                .inspect(move |(row, ..)| output.borrow_mut().push(*row));
                input
            });
            input.update((10, 1), diff::Append);
            if worker.index() == 1 {
                input.update((20, 1), diff::Append);
            }
            input.advance_to(1);
            input.update((10, 1), diff::Append);
            input.close();
            while worker.step() {}
            Rc::unwrap_or_clone(seen).into_inner()
        })
        .unwrap();
        let mut actual: Vec<_> = guards.join().into_iter().flat_map(Result::unwrap).collect();
        actual.sort_unstable();
        assert_eq!(actual, vec![(10, 1), (20, 1)]);
    }

    #[test]
    fn mutable_input_subset_preserves_membership_and_retractions() {
        use std::cell::RefCell;
        use std::rc::Rc;

        use differential_dataflow::input::Input;

        use crate::diff;
        use crate::operators::Partition;
        use crate::operators::flowlog_arrange_partitioned;
        use crate::operators::flowlog_input_dedup_partitioned;

        let guards = timely::execute(timely::Config::process(4), |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, rows) = scope.new_collection::<(u64, u64), diff::Mutable>();
                let output = Rc::clone(&seen);
                let rows = flowlog_input_dedup_partitioned(
                    rows,
                    "MutableInputSubset",
                    Partition::new(|row| row.1.hashed(), false),
                );
                flowlog_arrange_partitioned(
                    rows.map(|(a, b)| ((b,), (a,))),
                    "MutableSubsetPipeline",
                    Partition::new(|key| key.hashed(), true),
                )
                .as_collection(|&(b,), &(a,)| (a, b))
                .inspect(move |update| output.borrow_mut().push(*update));
                input
            });
            if worker.index() == 0 {
                input.update((10, 1), 1);
            }
            input.advance_to(1);
            if worker.index() == 1 {
                input.update((20, 1), 1);
            }
            input.advance_to(2);
            if worker.index() == 2 {
                input.update((10, 1), -1);
            }
            input.close();
            while worker.step() {}
            Rc::unwrap_or_clone(seen).into_inner()
        })
        .unwrap();
        let mut actual: Vec<_> = guards.join().into_iter().flat_map(Result::unwrap).collect();
        actual.sort_unstable();
        assert_eq!(
            actual,
            vec![((10, 1), 0, 1), ((10, 1), 2, -1), ((20, 1), 1, 1)]
        );
    }
}
