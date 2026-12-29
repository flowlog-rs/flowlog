//! A static leaf contributes a range of one arranged column. The next
//! lookup carries that range alongside its scalar keys until projection.

mod attach;
mod batch;
mod union;

use std::collections::VecDeque;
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
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::Operator;
use timely::progress::Timestamp;

pub use self::attach::Group;
pub use self::attach::GroupReader;
pub use self::attach::attach;
use self::batch::Entered;
pub use self::batch::arrange_leaf;
pub use self::union::Arrangement;
pub use self::union::BoundArrangement;
pub use self::union::References;
pub use self::union::expand_union;
pub use self::union::expand_union_into;
pub use self::union::reference_groups;
pub use self::union::transpose_expand;
pub use self::union::transpose_expand_into;
use crate::diff::Static;
use crate::time::OnceLoop;

/// A key's slot in a sealed arrangement. Workers in one process share
/// the values and offsets. A network channel sends only the selected values.
#[derive(Clone, Debug)]
pub struct Leaf<V> {
    column: Arc<Column<V>>,
    slot: usize,
}

#[derive(Debug)]
enum Column<V> {
    Arranged {
        values: Arc<Vec<V>>,
        offsets: Arc<OffsetList>,
    },
    Received(Vec<V>),
}

impl<V> Leaf<V> {
    /// Returns the sorted values of the matched key.
    #[must_use]
    pub fn values(&self) -> &[V] {
        self.column.values(self.slot)
    }
}

impl<V> Column<V> {
    fn values(&self, slot: usize) -> &[V] {
        match self {
            Column::Arranged { values, offsets } => {
                &values[offsets.index(slot)..offsets.index(slot + 1)]
            }
            Column::Received(values) => values,
        }
    }
}

impl<V: Serialize> Serialize for Leaf<V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.values().serialize(serializer)
    }
}

impl<'de, V: Deserialize<'de>> Deserialize<'de> for Leaf<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let values = Vec::<V>::deserialize(deserializer)?;
        Ok(Self {
            column: Arc::new(Column::Received(values)),
            slot: 0,
        })
    }
}

/// Maps fixed-width signed key ranges to offsets in the sorted shard.
#[derive(Debug, Default)]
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

/// The key column and its search bounds stay on the probing worker.
#[derive(Debug)]
struct Groups<K, V> {
    fences: Fences,
    keys: Arc<Vec<K>>,
    column: Arc<Column<V>>,
}

impl<K: ExchangeData, V: ExchangeData> Groups<K, V> {
    fn new(batch: batch::Batch<K, V>) -> Self {
        let storage = &batch.inner().storage;
        Self {
            fences: Fences::build(&storage.keys.0),
            keys: Arc::clone(&storage.keys.0),
            column: Arc::new(Column::Arranged {
                values: Arc::clone(&storage.vals.vals.0),
                offsets: Arc::clone(&storage.vals.offs.0),
            }),
        }
    }

    fn slot(&self, key: &K) -> Option<usize> {
        self.fences.seek(&self.keys, key)
    }

    fn leaf(&self, slot: usize) -> Leaf<V> {
        Leaf {
            column: Arc::clone(&self.column),
            slot,
        }
    }
}

/// Probes a settled leaf by its separator. Each matching row receives a
/// reference to all the values of the leaf, including correlated columns.
#[must_use]
pub fn reference_join<'scope, K, D, V, O>(
    rows: VecCollection<'scope, OnceLoop, (K, D), Static>,
    leaf: Arranged<'scope, Entered<K, V>>,
    name: &str,
    mut attach: impl FnMut(&K, &D, &Leaf<V>) -> O + 'static,
) -> VecCollection<'scope, OnceLoop, O, Static>
where
    K: ExchangeData + Hashable,
    D: timely::ExchangeData + Clone,
    V: ExchangeData + Sync,
    O: Clone + 'static,
{
    probe(rows, leaf, name, move |k, d, batch, _, slot, emit| {
        emit(attach(k, d, &batch.leaf(slot)))
    })
}

/// Visits a product only after the final leaf matched. Each input row
/// carries the ranges of the preceding leaves and any scalar head values.
#[must_use]
pub fn expand_join<'scope, K, D, V, O>(
    rows: VecCollection<'scope, OnceLoop, (K, D), Static>,
    leaf: Arranged<'scope, Entered<K, V>>,
    name: &str,
    mut expand: impl FnMut(&K, &D, &[V], &mut dyn FnMut(O)) + 'static,
) -> VecCollection<'scope, OnceLoop, O, Static>
where
    K: ExchangeData + Hashable,
    D: timely::ExchangeData + Clone,
    V: ExchangeData + Sync,
    O: Data,
{
    probe(rows, leaf, name, move |k, d, batch, _, slot, emit| {
        expand(k, d, batch.leaf(slot).values(), emit)
    })
}

fn probe<'scope, K, D, V, O>(
    rows: VecCollection<'scope, OnceLoop, (K, D), Static>,
    leaf: Arranged<'scope, Entered<K, V>>,
    name: &str,
    mut visit: impl FnMut(&K, &D, &Groups<K, V>, usize, usize, &mut dyn FnMut(O)) + 'static,
) -> VecCollection<'scope, OnceLoop, O, Static>
where
    K: ExchangeData + Hashable,
    D: timely::ExchangeData + Clone,
    V: ExchangeData + Sync,
    O: Clone + 'static,
{
    let exchange = Exchange::new(|((key, _), ..): &((K, D), OnceLoop, Static)| key.hashed().into());
    let scope = rows.inner.scope();
    let source = scope.index();
    let peers = scope.peers();
    rows.inner
        .binary_frontier(leaf.stream, exchange, Pipeline, name, move |_, info| {
            let activator = scope.activator_for(info.address);
            let mut batches = Vec::new();
            let mut pending = VecDeque::new();
            let mut tail = Default::default();
            move |(input, progress), (parts, frontier), output| {
                // Each outer batch enters once, at the least loop time. Keep
                // its handle so compaction cannot invalidate a borrowed range.
                parts.for_each(|_, data| {
                    for span in data.drain(..) {
                        if let Some(batch) = span.inner {
                            batches.push(Groups::new(batch));
                        }
                    }
                });
                input.for_each(|cap, data| {
                    if let Some(cap) = cap.retain_least(0) {
                        pending.push_back((cap, mem::take(data).into_iter()));
                    }
                });
                if frontier.frontier().less_equal(&OnceLoop::minimum()) {
                    return;
                }
                // Yield between products so the next operator can drain
                // large outputs without waiting for a whole iteration.
                let mut fuel = if cfg!(test) { 8_usize } else { 131_072 };
                while let Some((cap, mut pairs)) = pending.pop_front() {
                    let mut session = output.session(&cap);
                    mem::swap(session.builder(), &mut tail);
                    for ((key, row), time, _) in &mut pairs {
                        for (ordinal, batch) in batches.iter().enumerate() {
                            if let Some(slot) = batch.slot(&key) {
                                let id = source + ordinal * peers;
                                visit(&key, &row, batch, id, slot, &mut |item| {
                                    fuel = fuel.saturating_sub(1);
                                    session.give((item, time, Static));
                                });
                            }
                        }
                        fuel = fuel.saturating_sub(1);
                        if fuel == 0 {
                            break;
                        }
                    }
                    // Session drop flushes the tail. Save it while more
                    // input can arrive under the same capability, but
                    // always flush before advancing the output time.
                    let waiting = pending.is_empty() && progress.frontier().less_equal(cap.time());
                    let resume = fuel == 0 || waiting;
                    if resume || pending.front().is_some_and(|(next, _)| next == &cap) {
                        mem::swap(session.builder(), &mut tail);
                    }
                    drop(session);
                    if resume {
                        pending.push_front((cap, pairs));
                        if fuel == 0 {
                            activator.activate();
                        }
                        return;
                    }
                }
            }
        })
        .as_collection()
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::cell::RefCell;
    use std::rc::Rc;

    use differential_dataflow::input::Input;
    use timely::container::buffer::default_capacity;
    use timely::dataflow::operators::core::ToStream;

    use super::*;

    /// A leaf travels with each match, so keep its handle to two words.
    #[test]
    fn a_leaf_fits_in_two_words() {
        assert_eq!(size_of::<Leaf<i32>>(), 2 * size_of::<usize>());
    }

    /// Different keys keep disjoint ranges of the same arranged column.
    #[test]
    fn probes_share_the_batch_column() {
        let seen = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            worker.dataflow::<(), _, _>(|scope| {
                let edges: VecCollection<'_, (), (i32, i32), Static> = [(1, 20), (1, 10), (2, 30)]
                    .into_iter()
                    .map(|pair| (pair, (), Static))
                    .to_stream(scope)
                    .as_collection();
                let by_key = arrange_leaf(edges, "Edges");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let rows = [1, 3, 2]
                        .into_iter()
                        .map(|key| ((key, ()), OnceLoop::new((), 1), Static))
                        .to_stream(inner)
                        .as_collection();
                    reference_join(rows, by_key.enter(inner), "Probe", |_, _, group| {
                        group.clone()
                    })
                    .inspect(move |(group, ..)| sink.borrow_mut().push(group.clone()));
                });
            });
            while worker.step() {}
            seen.take()
        });
        assert_eq!(seen.len(), 2);
        assert!(Arc::ptr_eq(&seen[0].column, &seen[1].column));
        assert_eq!(seen[0].values(), &[10, 20]);
        assert_eq!(seen[1].values(), &[30]);
    }

    /// The wider input spans several messages. Each yield leaves the
    /// next product to continue filling the same output message.
    #[test]
    fn expansion_fills_messages_across_inputs_and_yields() {
        const LIMIT: usize = default_capacity::<(usize, OnceLoop, Static)>();
        let seen = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            worker.dataflow::<(), _, _>(|scope| {
                let edges = [(1, 0_usize), (1, 1)]
                    .into_iter()
                    .map(|pair| (pair, (), Static))
                    .to_stream(scope)
                    .as_collection();
                let leaf = arrange_leaf(edges, "Edges");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let rows = (0..=LIMIT)
                        .map(|i| ((1, i), OnceLoop::new((), 1), Static))
                        .to_stream(inner)
                        .as_collection();
                    expand_join(rows, leaf.enter(inner), "Expand", |_, i, values, emit| {
                        for &value in values {
                            emit(2 * i + value);
                        }
                    })
                    .inspect_batch(move |_, updates| {
                        let rows: Vec<_> = updates.iter().map(|&(v, ..)| v).collect();
                        sink.borrow_mut().push(rows);
                    });
                });
            });
            while worker.step() {}
            seen.take()
        });
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[0], (0..LIMIT).collect::<Vec<_>>());
        assert_eq!(seen[1], (LIMIT..2 * LIMIT).collect::<Vec<_>>());
        assert_eq!(seen[2], [2 * LIMIT, 2 * LIMIT + 1]);
    }

    /// An open input can send more rows after the operator runs out of
    /// work. Feedback needs the final partial message to advance.
    #[test]
    fn expansion_flushes_a_partial_message_when_the_input_advances() {
        timely::execute_directly(|worker| {
            let visited = Rc::new(Cell::new(false));
            let first = Rc::clone(&visited);
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            let (mut input, probe) = worker.dataflow::<(), _, _>(|scope| {
                let edges = [((1, 10), (), Static)]
                    .into_iter()
                    .to_stream(scope)
                    .as_collection();
                let leaf = arrange_leaf(edges, "Edges");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let (input, rows) = inner.new_collection::<(i32, i32), Static>();
                    let (probe, _) =
                        expand_join(rows, leaf.enter(inner), "Expand", move |_, i, vs, emit| {
                            first.set(true);
                            emit(i + vs[0]);
                        })
                        .inspect_batch(move |_, updates| {
                            let rows: Vec<_> =
                                updates.iter().map(|&(v, t, _)| (v, t.inner)).collect();
                            sink.borrow_mut().push(rows);
                        })
                        .probe();
                    (input, probe)
                })
            });
            input.update((1, 1), Static);
            input.flush();
            worker.step_while(|| !visited.get());
            input.update((1, 2), Static);
            input.advance_to(OnceLoop::new((), 1));
            input.flush();
            worker.step_while(|| probe.less_than(input.time()));
            assert_eq!(*seen.borrow(), [vec![(11, 0), (12, 0)]]);
            input.update((1, 3), Static);
            input.close();
            while worker.step() {}
            assert_eq!(*seen.borrow(), [vec![(11, 0), (12, 0)], vec![(13, 1)]]);
        });
    }

    /// Overlapping prefixes spend the test budget. The tail must survive
    /// a yield and flush once per iteration.
    #[test]
    fn union_emits_sorted_pairs_once_per_prefix_and_iteration() {
        let seen = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            worker.dataflow::<(), _, _>(|scope| {
                let left: VecCollection<'_, (), (i32, i32), Static> =
                    [(1, 10), (2, 20), (2, 30), (3, 20), (3, 30), (6, 40)]
                        .into_iter()
                        .map(|pair| (pair, (), Static))
                        .to_stream(scope)
                        .as_collection();
                let right: VecCollection<'_, (), (i32, i32), Static> =
                    [(5, 8), (5, 4), (6, 4), (6, -1), (7, 8), (7, 12), (8, 9)]
                        .into_iter()
                        .map(|pair| (pair, (), Static))
                        .to_stream(scope)
                        .as_collection();
                let left = arrange_leaf(left, "Left");
                let right = arrange_leaf(right, "Right");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let rows: VecCollection<'_, OnceLoop, (i32, i32), Static> = [
                        (6, 8, 1),
                        (4, 5, 1),
                        (5, 7, 1),
                        (2, 7, 1),
                        (1, 5, 1),
                        (2, 5, 1),
                        (3, 5, 1),
                        (3, 6, 1),
                        (3, 8, 1),
                        (3, 9, 1),
                        (6, 8, 1),
                        (1, 5, 2),
                    ]
                    .into_iter()
                    .map(|(y, z, t)| ((y, z), OnceLoop::new((), t), Static))
                    .to_stream(inner)
                    .as_collection();
                    let left = left.enter(inner);
                    let right = right.enter(inner);
                    let refs = reference_groups(rows, Arrangement::<1>::bind(&left), "References");
                    expand_union(refs, Arrangement::<2>::bind(&right), "Union", |x, w| {
                        Some((*x, *w))
                    })
                    .inspect_batch(move |_, updates| {
                        let rows: Vec<_> = updates
                            .iter()
                            .map(|&((x, w), time, _)| (time.inner, x, w))
                            .collect();
                        sink.borrow_mut().push(rows);
                    });
                });
            });
            while worker.step() {}
            seen.take()
        });
        assert_eq!(
            seen,
            [
                vec![
                    (1, 10, 4),
                    (1, 10, 8),
                    (1, 20, -1),
                    (1, 20, 4),
                    (1, 20, 8),
                    (1, 20, 9),
                    (1, 20, 12),
                    (1, 30, -1),
                    (1, 30, 4),
                    (1, 30, 8),
                    (1, 30, 9),
                    (1, 30, 12),
                    (1, 40, 9),
                ],
                vec![(2, 10, 4), (2, 10, 8)]
            ]
        );
    }

    #[test]
    fn transposed_runs_merge_only_inside_the_same_iteration_and_prefix() {
        let seen = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            worker.dataflow::<(), _, _>(|scope| {
                let edges: VecCollection<'_, (), (i32, i32), Static> =
                    [(1, 2), (1, 7), (2, 4), (2, 7), (3, 3), (3, 8)]
                        .into_iter()
                        .map(|pair| (pair, (), Static))
                        .to_stream(scope)
                        .as_collection();
                let leaf = arrange_leaf(edges, "Right");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let rows: VecCollection<'_, OnceLoop, (i32, i32), Static> = [
                        (2, 10, 1),
                        (1, 10, 1),
                        (1, 20, 1),
                        (3, 20, 1),
                        (3, 30, 1),
                        (1, 10, 2),
                        (4, 40, 2),
                    ]
                    .into_iter()
                    .map(|(y, x, t)| ((y, x), OnceLoop::new((), t), Static))
                    .to_stream(inner)
                    .as_collection();
                    transpose_expand(rows, leaf.enter(inner), "TransposeExpand", |x, w| {
                        Some((*x, *w))
                    })
                    .inspect_batch(move |_, updates| {
                        sink.borrow_mut()
                            .extend(updates.iter().map(|&((x, w), t, _)| (t.inner, x, w)));
                    });
                });
            });
            while worker.step() {}
            seen.take()
        });
        assert_eq!(
            seen,
            [
                (1, 10, 2),
                (1, 10, 4),
                (1, 10, 7),
                (1, 20, 2),
                (1, 20, 3),
                (1, 20, 7),
                (1, 20, 8),
                (1, 30, 3),
                (1, 30, 8),
                (2, 10, 2),
                (2, 10, 7)
            ]
        );
    }

    #[test]
    fn singleton_probes_emit_before_the_round_closes_and_accept_more_input() {
        timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            let mut input = worker.dataflow::<(), _, _>(|scope| {
                let edges = [((1, 10), (), Static)]
                    .into_iter()
                    .to_stream(scope)
                    .as_collection();
                let leaf = arrange_leaf(edges, "Edges");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let (input, rows) = inner.new_collection::<(i32, i32), Static>();
                    transpose_expand(rows, leaf.enter(inner), "TransposeExpand", |x, w| {
                        Some(x + w)
                    })
                    .inspect(move |&(n, t, _)| sink.borrow_mut().push((t.inner, n)));
                    input
                })
            });
            input.update((1, 1), Static);
            input.flush();
            worker.step_while(|| seen.borrow().is_empty());
            input.update((1, 2), Static);
            input.advance_to(OnceLoop::new((), 1));
            input.update((1, 3), Static);
            input.close();
            while worker.step() {}
            assert_eq!(*seen.borrow(), [(0, 11), (0, 12), (1, 13)]);
        });
    }

    #[test]
    fn sparse_rounds_skip_missing_keys_without_losing_later_matches() {
        let mut seen: Vec<_> = timely::execute(timely::Config::process(3), |worker| {
            let source = worker.index();
            let output = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&output);
            worker.dataflow::<(), _, _>(|scope| {
                let edges = [(1_u16, 10), (6, 60)]
                    .into_iter()
                    .filter(move |_| source == 0)
                    .map(|pair| (pair, (), Static))
                    .to_stream(scope)
                    .as_collection();
                let leaf = arrange_leaf(edges, "Right");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let rows = (1_u16..=96)
                        .filter(move |t| usize::from(*t) % 3 == source)
                        .map(|t| ((t % 8, 42_i32), OnceLoop::new((), t), Static))
                        .to_stream(inner)
                        .as_collection();
                    transpose_expand(rows, leaf.enter(inner), "TransposeExpand", |_, w| Some(*w))
                        .inspect(move |&(w, t, _)| sink.borrow_mut().push((t.inner, w)));
                });
            });
            while worker.step() {}
            output.take()
        })
        .unwrap()
        .join()
        .into_iter()
        .flat_map(Result::unwrap)
        .collect();
        seen.sort_unstable();
        let expected: Vec<_> = (0..12)
            .flat_map(|i| [(8 * i + 1, 10), (8 * i + 6, 60)])
            .collect();
        assert_eq!(seen, expected);
    }

    // Pick the workers explicitly so placement is independent of the hash seed.
    #[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
    struct JoinKey(u64);

    impl Hashable for JoinKey {
        type Output = u64;

        fn hashed(&self) -> u64 {
            // Prefix 30 belongs to the missing key 2. Hashing it would
            // route a prefix before the last lookup has succeeded.
            assert_ne!(self.0, 30);
            self.0
        }
    }

    #[rstest::rstest]
    #[case::one_leaf(false)]
    #[case::two_leaves(true)]
    fn only_matched_runs_reach_the_output_prefix_worker(#[case] two_leaves: bool) {
        let mut seen: Vec<_> = timely::execute(timely::Config::process(4), move |worker| {
            let source = worker.index();
            let output = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&output);
            worker.dataflow::<(), _, _>(|scope| {
                let edges = [(1, 2), (1, 7), (3, 4), (3, 7), (5, 7), (5, 9)]
                    .into_iter()
                    .enumerate()
                    .filter(move |(i, _)| i % 4 == source)
                    .map(|(_, (y, w))| ((JoinKey(y), w), (), Static))
                    .to_stream(scope)
                    .as_collection();
                let right = arrange_leaf(edges, "Right");
                let left = [10, 20, 30, 40]
                    .into_iter()
                    .filter(move |_| source == 0)
                    .map(|x| ((JoinKey(4 * x), JoinKey(x)), (), Static))
                    .to_stream(scope)
                    .as_collection();
                let left = arrange_leaf(left, "Left");
                scope.scoped::<OnceLoop, _, _>("Iterations", |inner| {
                    let rows = [
                        (1, 10, 1),
                        (1, 20, 1),
                        (3, 10, 1),
                        (2, 30, 1),
                        (3, 40, 1),
                        (5, 10, 1),
                        (1, 10, 2),
                        (3, 20, 2),
                    ]
                    .into_iter()
                    .enumerate()
                    .filter(move |(i, _)| i % 4 == source)
                    .map(|(_, (y, x, t))| ((JoinKey(y), JoinKey(x)), OnceLoop::new((), t), Static))
                    .to_stream(inner)
                    .as_collection();
                    let right = right.enter(inner);
                    let pairs = if two_leaves {
                        let left = left.enter(inner);
                        let refs = reference_groups(
                            rows.map(|(y, x)| (JoinKey(4 * x.0), y)),
                            Arrangement::<1>::bind(&left),
                            "First",
                        );
                        expand_union(refs, Arrangement::<2>::bind(&right), "Second", |x, w| {
                            Some((*x, *w))
                        })
                    } else {
                        transpose_expand(rows, right, "TransposeExpand", |x, w| Some((*x, *w)))
                    };
                    pairs.inspect(move |&((x, w), t, _)| {
                        sink.borrow_mut().push((source, t.inner, x.0, w))
                    });
                });
            });
            while worker.step() {}
            output.take()
        })
        .unwrap()
        .join()
        .into_iter()
        .flat_map(Result::unwrap)
        .collect();
        seen.sort_unstable();
        // Keys 1, 3 and 5 live on two workers. Their three witnesses
        // for (10, 7) reach worker 2 and merge before head dedup.
        assert_eq!(
            seen,
            [
                (0, 1, 20, 2),
                (0, 1, 20, 7),
                (0, 1, 40, 4),
                (0, 1, 40, 7),
                (0, 2, 20, 4),
                (0, 2, 20, 7),
                (2, 1, 10, 2),
                (2, 1, 10, 4),
                (2, 1, 10, 7),
                (2, 1, 10, 9),
                (2, 2, 10, 2),
                (2, 2, 10, 7),
            ]
        );
    }
}
