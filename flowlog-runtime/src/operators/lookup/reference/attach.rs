//! Reduce a static branch by passing the position of a matching child
//! group through the parent's arrangement. Only the head reads the group.

use std::cell::OnceCell;
use std::rc::Rc;
use std::sync::Arc;

use differential_dataflow::AsCollection;
use differential_dataflow::Data;
use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::operators::arrange::Arranged;
use differential_dataflow::trace::implementations::OffsetList;
use serde::Deserialize;
use serde::Serialize;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::Operator;

use super::batch::LeafTrace;
use crate::diff::Static;

/// A group position scoped to the static arrangement that supplied it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Group<const ID: u64>(usize);

#[derive(Debug, Serialize, Deserialize)]
struct Column<V> {
    offsets: Arc<OffsetList>,
    values: Arc<Vec<V>>,
}

type Partition<K, V> = (usize, usize, Option<Arc<Vec<K>>>, Arc<Column<V>>);

/// Each worker binds the same ordered set of sealed columns before
/// sending any parent rows. A reference can then cross worker boundaries.
#[derive(Clone, Debug)]
pub struct GroupReader<const ID: u64, V>(Rc<OnceCell<Vec<Arc<Column<V>>>>>);

impl<const ID: u64, V> GroupReader<ID, V> {
    /// Returns the correlated rows of the referenced group.
    ///
    /// # Panics
    ///
    /// Panics if the handle was not produced by this attachment.
    #[must_use]
    pub fn values(&self, group: Group<ID>) -> &[V] {
        let columns = self
            .0
            .get()
            .expect("columns are bound before emitting groups");
        let column = &columns[group.0 % columns.len()];
        let i = group.0 / columns.len();
        &column.values[column.offsets.index(i)..column.offsets.index(i + 1)]
    }
}

/// Matches two static arrangements partitioned by the same key. The
/// parent retains its scalar fields and any earlier references. A child
/// with many values contributes just one handle per matching key.
#[must_use]
pub fn attach<'scope, const ID: u64, K, P, V, O>(
    parent: Arranged<'scope, LeafTrace<K, P>>,
    child: Arranged<'scope, LeafTrace<K, V>>,
    name: &str,
    mut logic: impl FnMut(&K, &P, Group<ID>) -> O + 'static,
) -> (VecCollection<'scope, (), O, Static>, GroupReader<ID, V>)
where
    K: ExchangeData + Sync,
    P: ExchangeData,
    V: ExchangeData + Sync,
    O: Data,
{
    let peers = child.stream.scope().peers();
    let source = child.stream.scope().index();
    let parts = child
        .stream
        .unary(Pipeline, "Share child groups", move |_, _| {
            let mut id = source;
            move |input, output| {
                input.for_each(|cap, data| {
                    let mut session = output.session(&cap);
                    for batch in data.drain(..).filter_map(|span| span.inner) {
                        let storage = &batch.storage;
                        let column = Arc::new(Column {
                            offsets: Arc::clone(&storage.vals.offs.0),
                            values: Arc::clone(&storage.vals.vals.0),
                        });
                        for dest in 0..peers {
                            // Keys stay on the worker that joins the two inputs.
                            let keys = (dest == source).then(|| Arc::clone(&storage.keys.0));
                            session.give((dest, id, keys, Arc::clone(&column)));
                        }
                        id += peers;
                    }
                });
            }
        });
    let columns = Rc::new(OnceCell::new());
    let reader = GroupReader(Rc::clone(&columns));
    let exchange = Exchange::new(|row: &Partition<K, V>| row.0 as u64);
    let rows = parent
        .stream
        .binary_frontier(parts, Pipeline, exchange, name, move |cap, _| {
            let mut cap = Some(cap);
            let mut parents = Vec::new();
            let mut shards = Vec::new();
            move |(input, frontier), (parts, settled), output| {
                input.for_each(|_, data| {
                    parents.extend(data.drain(..).filter_map(|span| span.inner))
                });
                parts.for_each(|_, data| shards.append(data));
                if !frontier.frontier().is_empty() || !settled.frontier().is_empty() {
                    return;
                }
                let Some(cap) = cap.take() else { return };
                // All workers number nonempty shards in the same order.
                // Interleave their slots to encode both indices in one word.
                shards.sort_unstable_by_key(|row| row.1);
                let width = shards.len();
                columns.get_or_init(|| shards.iter().map(|row| Arc::clone(&row.3)).collect());
                let mut session = output.session(&cap);
                for (shard, (_, _, keys, _)) in shards.drain(..).enumerate() {
                    let Some(keys) = keys else { continue };
                    for batch in &parents {
                        let storage = &batch.storage;
                        let mut child = 0;
                        for (i, key) in storage.keys.0.iter().enumerate() {
                            while keys.get(child).is_some_and(|k| k < key) {
                                child += 1;
                            }
                            if keys.get(child) != Some(key) {
                                continue;
                            }
                            let group = Group(child * width + shard);
                            let (lo, hi) = storage.vals.bounds(i);
                            for row in &storage.vals.vals.0[lo..hi] {
                                session.give((logic(key, row, group), (), Static));
                            }
                        }
                    }
                }
                parents.clear();
            }
        });
    (rows.as_collection(), reader)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use timely::dataflow::operators::core::ToStream;

    use super::*;
    use crate::operators::arrange_leaf;

    #[test]
    fn a_second_attachment_preserves_one_row_per_matching_parent() {
        let mut seen = timely::execute_directly(|worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            worker.dataflow::<(), _, _>(|scope| {
                let rows = [(1, (5, 10)), (1, (5, 11)), (2, (6, 12)), (4, (5, 13))]
                    .into_iter()
                    .map(|row| (row, (), Static))
                    .to_stream(scope)
                    .as_collection();
                let children = [(1, 20), (1, 21), (1, 22), (2, 23), (5, 30), (5, 31)]
                    .into_iter()
                    .map(|row| (row, (), Static))
                    .to_stream(scope)
                    .as_collection();
                let children = arrange_leaf(children, "Children");
                let (first, xs) = attach::<1, _, _, _, _>(
                    arrange_leaf(rows, "Parents"),
                    children.clone(),
                    "First",
                    |_, &(key, id), x| (key, (id, x)),
                );
                let (second, ys) = attach::<1, _, _, _, _>(
                    arrange_leaf(first, "Rekey"),
                    children,
                    "Second",
                    |_, &(id, x), y| (id, x, y),
                );
                second.inspect(move |&((id, x, y), ..)| {
                    sink.borrow_mut()
                        .push((id, xs.values(x).to_vec(), ys.values(y).to_vec()));
                });
            });
            while worker.step() {}
            seen.take()
        });
        seen.sort_unstable();
        assert_eq!(
            seen,
            [
                (10, vec![20, 21, 22], vec![30, 31]),
                (11, vec![20, 21, 22], vec![30, 31]),
            ]
        );
    }
}
