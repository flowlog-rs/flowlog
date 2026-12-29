//! Static leaf batches use Differential's ordered layout. A value column
//! can outlive its worker when another worker expands a reference to it.

use std::rc::Rc;
use std::sync::Arc;

use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::batcher::merge::MergeBatcher;
use differential_dataflow::batcher::merge::vec::VecMerger;
use differential_dataflow::hashable::Hashable;
use differential_dataflow::operators::arrange::Arranged;
use differential_dataflow::operators::arrange::TraceAgent;
use differential_dataflow::trace::implementations::BatchContainer;
use differential_dataflow::trace::implementations::ContainerChunker;
use differential_dataflow::trace::implementations::OffsetList;
use differential_dataflow::trace::implementations::ord_neu::OrdValBatch;
use differential_dataflow::trace::implementations::ord_neu::OrdValBuilder;
use differential_dataflow::trace::implementations::spine_fueled::Spine;
use differential_dataflow::trace::wrappers::enter::BatchEnter;
use differential_dataflow::trace::wrappers::enter::TraceEnter;
use timely::container::PushInto;

use crate::diff::Static;
use crate::time::OnceLoop;

/// A column is built by one worker and shared only after sealing.
#[derive(Debug)]
pub struct Shared<C>(pub(super) Arc<C>);

impl<C> Shared<C> {
    fn building(&mut self) -> &mut C {
        Arc::get_mut(&mut self.0).expect("only sealed columns are shared")
    }
}

impl<C: PushInto<V>, V> PushInto<V> for Shared<C> {
    fn push_into(&mut self, value: V) {
        self.building().push_into(value);
    }
}

impl<C: BatchContainer> BatchContainer for Shared<C> {
    type Owned = C::Owned;
    type ReadItem<'a> = C::ReadItem<'a>;

    fn into_owned<'a>(item: Self::ReadItem<'a>) -> Self::Owned {
        C::into_owned(item)
    }

    fn push_ref(&mut self, item: Self::ReadItem<'_>) {
        self.building().push_ref(item);
    }

    fn push_own(&mut self, item: &Self::Owned) {
        self.building().push_own(item);
    }

    fn clear(&mut self) {
        self.building().clear();
    }

    fn with_capacity(size: usize) -> Self {
        Self(Arc::new(C::with_capacity(size)))
    }

    fn merge_capacity(a: &Self, b: &Self) -> Self {
        Self(Arc::new(C::merge_capacity(&a.0, &b.0)))
    }

    fn reborrow<'b, 'a: 'b>(item: Self::ReadItem<'a>) -> Self::ReadItem<'b> {
        C::reborrow(item)
    }

    fn index(&self, index: usize) -> Self::ReadItem<'_> {
        self.0.index(index)
    }

    fn len(&self) -> usize {
        self.0.len()
    }
}

type Layout<K, V> = (
    Shared<Vec<K>>,
    Shared<Vec<V>>,
    Vec<()>,
    Vec<Static>,
    Shared<OffsetList>,
);
pub(super) type LeafTrace<K, V> = TraceAgent<Spine<Rc<OrdValBatch<Layout<K, V>>>>>;
pub(super) type Batch<K, V> = BatchEnter<Rc<OrdValBatch<Layout<K, V>>>, OnceLoop>;
pub(super) type Entered<K, V> = TraceEnter<LeafTrace<K, V>, OnceLoop>;
type Chunk<K, V> = Vec<((K, V), (), Static)>;
type Batcher<K, V> = MergeBatcher<
    ContainerChunker<Chunk<K, V>>,
    VecMerger<(K, V), (), Static>,
    OrdValBuilder<Layout<K, V>, Chunk<K, V>>,
>;

/// Arranges a static leaf by key. All ordinary readers see the same
/// arrangement as the references.
#[must_use]
pub fn arrange_leaf<'scope, K: ExchangeData + Hashable, V: ExchangeData>(
    rows: VecCollection<'scope, (), (K, V), Static>,
    name: &str,
) -> Arranged<'scope, LeafTrace<K, V>> {
    rows.arrange_named(name, Batcher::<K, V>::new)
}
