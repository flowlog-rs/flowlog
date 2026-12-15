//! Arrangements: a collection's distinct rows, sorted by key for the join
//! operators to merge.

use super::collection::Collection;
use super::iteration::LoopScope;
use super::iteration::in_loop;

/// Distinct items sorted by key, each a key and a value.
pub trait Arranged {
    /// The key the items are sorted by.
    type Key: Ord;
    /// The value an item holds under its key.
    type Val;

    /// Returns the number of items.
    fn len(&self) -> usize;

    /// Returns the key of item `index`.
    fn key(&self, index: usize) -> &Self::Key;

    /// Returns the value of item `index`.
    fn val(&self, index: usize) -> &Self::Val;

    /// Returns `true` if the items cannot change while the innermost
    /// running loop iterates: they were arranged before the loop ran.
    fn loop_invariant(&self) -> bool;

    /// Returns `true` if there are no items.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the first index at or after `from` whose key is not less
    /// than `key`, or the number of items if there is none.
    fn seek(&self, from: usize, key: &Self::Key) -> usize {
        self.seek_by(from, |item_key, _| item_key < key)
    }

    /// Returns the first index at or after `from` whose item `before`
    /// rejects, or the number of items if there is none. `before` accepts
    /// the items from `from` up to some index, and rejects the rest.
    // Gallops from `from`, then bisects: a merge's next key usually lies
    // near its last, where galloping finds it in few steps.
    fn seek_by(&self, from: usize, before: impl Fn(&Self::Key, &Self::Val) -> bool) -> usize {
        let len = self.len();
        let accepts = |index| before(self.key(index), self.val(index));
        if from >= len || !accepts(from) {
            return from;
        }
        // `accepts(low)` holds throughout.
        let mut low = from;
        let mut step = 1;
        while low + step < len && accepts(low + step) {
            low += step;
            step <<= 1;
        }
        let mut high = (low + step).min(len);
        low += 1;
        while low < high {
            let middle = low + (high - low) / 2;
            if accepts(middle) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// Returns the end of the run of items with the key of item `start`.
    fn run_end(&self, start: usize) -> usize {
        let key = self.key(start);
        let mut end = start + 1;
        while end < self.len() && self.key(end) == key {
            end += 1;
        }
        end
    }
}

// =============================================================================
// Arrangement
// =============================================================================

/// The distinct `(key, value)` pairs of a collection, sorted.
#[derive(Clone)]
pub struct Arrangement<K, V> {
    /// Distinct, and so sorted.
    pairs: Collection<(K, V)>,
    loop_invariant: bool,
}

impl<K, V> Arrangement<K, V> {
    /// Returns the same arrangement inside the loop of `scope`, which it
    /// cannot change in.
    #[must_use]
    pub fn enter(self, _scope: &LoopScope) -> Self {
        Self {
            loop_invariant: true,
            ..self
        }
    }

    /// Returns the collection of what `logic` makes of each `(key, value)`
    /// pair.
    #[must_use]
    pub fn as_collection<D>(&self, mut logic: impl FnMut(&K, &V) -> D) -> Collection<D> {
        let rows = self.pairs.rows().iter();
        Collection::from_vec(rows.map(|(key, value)| logic(key, value)).collect())
    }
}

impl<K: Ord, V> Arranged for Arrangement<K, V> {
    type Key = K;
    type Val = V;

    fn len(&self) -> usize {
        self.pairs.rows().len()
    }

    fn key(&self, index: usize) -> &K {
        &self.pairs.rows()[index].0
    }

    fn val(&self, index: usize) -> &V {
        &self.pairs.rows()[index].1
    }

    fn loop_invariant(&self) -> bool {
        self.loop_invariant
    }
}

/// Arranges `(key, value)` pairs by key.
#[must_use]
pub fn arrange<K, V>(collection: Collection<(K, V)>, _name: &str) -> Arrangement<K, V>
where
    K: Ord + Clone,
    V: Ord + Clone,
{
    Arrangement {
        pairs: collection.into_distinct(),
        loop_invariant: !in_loop(),
    }
}

// =============================================================================
// KeyArrangement
// =============================================================================

/// The distinct keys of a key-only collection, sorted, each holding the
/// value `()`.
// Not an `Arrangement<K, ()>`: pairing each key with `()` would copy the
// keys, where this shares the collection's own.
#[derive(Clone)]
pub struct KeyArrangement<K> {
    /// Distinct, and so sorted.
    keys: Collection<K>,
    loop_invariant: bool,
}

impl<K> KeyArrangement<K> {
    /// Returns the same arrangement inside the loop of `scope`, which it
    /// cannot change in.
    #[must_use]
    pub fn enter(self, _scope: &LoopScope) -> Self {
        Self {
            loop_invariant: true,
            ..self
        }
    }
}

impl<K: Ord> Arranged for KeyArrangement<K> {
    type Key = K;
    type Val = ();

    fn len(&self) -> usize {
        self.keys.rows().len()
    }

    fn key(&self, index: usize) -> &K {
        &self.keys.rows()[index]
    }

    fn val(&self, _index: usize) -> &() {
        &()
    }

    fn loop_invariant(&self) -> bool {
        self.loop_invariant
    }
}

/// Arranges key-only rows by themselves.
#[must_use]
pub fn arrange_self<K: Ord + Clone>(collection: Collection<K>, _name: &str) -> KeyArrangement<K> {
    KeyArrangement {
        keys: collection.into_distinct(),
        loop_invariant: !in_loop(),
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    // Cases: before every key, at a key, between two keys, far from the
    // start, after every key, and from a start already past the key.
    #[rstest]
    #[case::first(0, 0, 0)]
    #[case::present(0, 5, 2)]
    #[case::absent(0, 6, 3)]
    #[case::far(0, 12, 6)]
    #[case::beyond(0, 99, 7)]
    #[case::from_later(5, 2, 5)]
    fn seeking_finds_the_first_key_not_below(
        #[case] from: usize,
        #[case] key: u32,
        #[case] index: usize,
    ) {
        let keys = arrange_self(Collection::from_vec(vec![1, 3, 5, 7, 9, 11, 13]), "K");
        assert_eq!(keys.seek(from, &key), index);
    }
}
