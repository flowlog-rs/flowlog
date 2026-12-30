//! Probe sealed presence batches after merging a recursive delta and before sealing its batch.

use std::cell::RefCell;
use std::rc::Rc;

use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::batcher::Batcher;
use differential_dataflow::batcher::Extract;
use differential_dataflow::batcher::merge::Sealer;
use differential_dataflow::hashable::Hashable;
use differential_dataflow::operators::arrange::TraceAgent;
use differential_dataflow::trace::Cursor;
use differential_dataflow::trace::Navigable;
use differential_dataflow::trace::TraceReader;
use differential_dataflow::trace::implementations::KeyBuilder;
use differential_dataflow::trace::implementations::KeySpine;
use timely::progress::Antichain;
use timely::progress::frontier::AntichainRef;

use super::arrange::ChainBatcher;
use super::arrange::arrange_keys;
use crate::diff::Static;
use crate::time::OnceLoop;

type History<K> = KeySpine<K, OnceLoop, Static>;
type Batch<K> = <History<K> as TraceReader>::Batch;
type Rows<K> = Vec<((K, ()), OnceLoop, Static)>;

/// Emits each key once, at its earliest iteration, on a static loop.
pub fn merge_first<'scope, K: ExchangeData + Hashable>(
    input: VecCollection<'scope, OnceLoop, K, Static>,
) -> VecCollection<'scope, OnceLoop, K, Static> {
    let lookup = Rc::new(RefCell::new(None));
    let reader = Rc::clone(&lookup);
    let arranged = arrange_keys(input, "Probe after merge", move |logger, id| Probe {
        merge: ChainBatcher::new(logger, id),
        lookup: reader,
        snapshot: None,
    });
    let mut trace = arranged.trace.clone();
    trace.set_physical_compaction(Antichain::new().borrow());
    *lookup.borrow_mut() = Some(trace);
    arranged.as_collection(|key, ()| key.clone())
}

struct Probe<K: ExchangeData> {
    merge: ChainBatcher<K, (), OnceLoop, Static>,
    lookup: Rc<RefCell<Option<TraceAgent<History<K>>>>>,
    snapshot: Option<Vec<Batch<K>>>,
}

impl<K: ExchangeData> Batcher<Rows<K>> for Probe<K> {
    fn insert(&mut self, rows: &mut Rows<K>) {
        self.merge.insert(rows);
    }
}

impl<K: ExchangeData> Extract for Probe<K> {
    type Time = OnceLoop;
    type Output = <KeyBuilder<K, OnceLoop, Static> as Sealer<Rows<K>>>::Output;

    fn extract<'a>(
        &'a mut self,
        upper: AntichainRef<'_, OnceLoop>,
    ) -> (Option<Self::Output>, AntichainRef<'a, OnceLoop>) {
        let (updates, retained) = self.merge.extract(upper);
        let mut lookup = self.lookup.borrow_mut();
        let trace = lookup
            .as_mut()
            .expect("merge_first installs the trace before scheduling");
        let result = updates.and_then(|mut chunks| {
            {
                let history = self.snapshot.get_or_insert_with(|| {
                    trace
                        .batches_through(Antichain::new().borrow())
                        .expect("the empty frontier covers the entire trace")
                });
                for batch in history {
                    let mut cursor = batch.cursor();
                    for rows in &mut chunks {
                        rows.retain(|((key, ()), ..)| {
                            cursor.seek_key(batch, key);
                            cursor.get_key(batch) != Some(key)
                        });
                    }
                }
            }
            // Several iterations may close at once. The merged chain is
            // ordered by key and time, including across chunk boundaries.
            let mut last = None;
            for rows in &mut chunks {
                rows.dedup_by(|a, b| a.0 == b.0);
                if let Some(prev) = last.as_ref()
                    && rows.first().is_some_and(|r| &r.0 == prev)
                {
                    rows.remove(0);
                }
                if let Some(row) = rows.last() {
                    last = Some(row.0.clone());
                }
            }
            chunks.retain(|rows| !rows.is_empty());
            KeyBuilder::<K, OnceLoop, Static>::seal(&mut chunks)
        });
        self.snapshot = None;
        trace.set_logical_compaction(upper);
        (result, retained)
    }
}
