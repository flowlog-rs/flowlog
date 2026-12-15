//! [`Collection`]: the rows an operator computed.

use std::iter;
use std::rc::Rc;

use super::iteration::LoopScope;
use super::iteration::Scope;

/// The rows an operator computed, which may hold a row more than once.
// Generated code clones a collection for each rule that reads it, as a
// dataflow collection is a cheap handle. Sharing the rows keeps each clone
// free, at the cost of copying them out when a sharer consumes them.
#[derive(Clone)]
pub struct Collection<D> {
    /// The rows; `None` when there are none, so an empty collection, the
    /// most common kind in a run, allocates nothing.
    rows: Option<Rc<Vec<D>>>,
    /// Whether `rows` is sorted and free of duplicates.
    distinct: bool,
}

impl<D> Default for Collection<D> {
    fn default() -> Self {
        Self {
            rows: None,
            distinct: true,
        }
    }
}

impl<D> Collection<D> {
    /// Returns the collection of `rows`.
    pub(super) fn from_vec(rows: Vec<D>) -> Self {
        let distinct = rows.len() <= 1;
        Self::with_rows(rows, distinct)
    }

    /// Returns the collection of `rows`, which are sorted and distinct if
    /// `distinct` says so.
    pub(super) fn with_rows(rows: Vec<D>, distinct: bool) -> Self {
        if rows.is_empty() {
            return Self::default();
        }
        Self {
            rows: Some(Rc::new(rows)),
            distinct,
        }
    }

    /// Returns `true` if the collection has no rows.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_none()
    }

    /// Returns the rows, duplicates included.
    pub(super) fn rows(&self) -> &[D] {
        self.rows.as_deref().map_or(&[], Vec::as_slice)
    }

    /// Returns the same collection inside the loop of `scope`: entering
    /// copies nothing.
    #[must_use]
    pub fn enter(self, _scope: &LoopScope) -> Self {
        self
    }

    /// Returns the same collection outside its loop, in `scope`.
    #[must_use]
    pub fn leave(self, _scope: Scope) -> Self {
        self
    }
}

impl<D: Clone> Collection<D> {
    /// Returns the rows of this collection and of each of `others`.
    #[must_use]
    pub fn concatenate(self, others: impl IntoIterator<Item = Self>) -> Self {
        let mut parts = iter::once(self)
            .chain(others)
            .filter(|part| !part.is_empty());
        let Some(first) = parts.next() else {
            return Self::default();
        };
        let Some(second) = parts.next() else {
            // A lone part keeps its rows shared, and distinct if they were.
            return first;
        };
        let mut rows = first.into_vec();
        rows.extend(second.into_vec());
        for part in parts {
            rows.extend(part.into_vec());
        }
        Self::from_vec(rows)
    }

    /// Returns the rows as one vector: moved if no other collection shares
    /// them, cloned if one does.
    pub(super) fn into_vec(self) -> Vec<D> {
        self.rows.map(Rc::unwrap_or_clone).unwrap_or_default()
    }

    /// Returns the rows `keep` accepts: kept in place if no other
    /// collection shares them, cloned if one does.
    pub(super) fn retain(self, mut keep: impl FnMut(&D) -> bool) -> Self {
        let kept = match self.rows.map(Rc::try_unwrap) {
            None => Vec::new(),
            Some(Ok(mut rows)) => {
                rows.retain(&mut keep);
                rows
            }
            Some(Err(shared)) => shared.iter().filter(|row| keep(row)).cloned().collect(),
        };
        // The rows kept from distinct rows, in their order, are distinct.
        Self::with_rows(kept, self.distinct)
    }
}

impl<D: Ord + Clone> Collection<D> {
    /// Returns the collection's distinct rows, sorted.
    pub(super) fn into_distinct(self) -> Self {
        if self.distinct {
            return self;
        }
        let mut rows = self.into_vec();
        // An unstable sort needs no scratch buffer; rows equal under `Ord`
        // are one row of the set, so which of them `dedup` keeps is moot.
        rows.sort_unstable();
        rows.dedup();
        Self::with_rows(rows, true)
    }

    /// Visits each distinct row once, in order.
    pub fn for_each_distinct(&self, mut visit: impl FnMut(&D)) {
        let distinct = self.clone().into_distinct();
        for row in distinct.rows() {
            visit(row);
        }
    }

    /// Returns the number of distinct rows.
    #[must_use]
    pub fn distinct_len(&self) -> usize {
        self.clone().into_distinct().rows().len()
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    // Cases: no part has rows; one part does, and keeps them as they are;
    // several do, and their duplicates go only once they are made distinct.
    #[rstest]
    #[case::empty(vec![vec![], vec![]], &[], &[])]
    #[case::lone_part(vec![vec![], vec![3, 1, 3], vec![]], &[3, 1, 3], &[1, 3])]
    #[case::several_parts(vec![vec![2, 1], vec![], vec![1, 3]], &[2, 1, 1, 3], &[1, 2, 3])]
    fn concatenating_keeps_every_row(
        #[case] parts: Vec<Vec<u32>>,
        #[case] rows: &[u32],
        #[case] distinct: &[u32],
    ) {
        let mut parts = parts.into_iter().map(Collection::from_vec);
        let first = parts.next().expect("a first part");
        let all = first.concatenate(parts);
        assert_eq!(all.rows(), rows);
        let mut seen = Vec::new();
        all.for_each_distinct(|row| seen.push(*row));
        assert_eq!(seen, distinct);
        assert_eq!(all.distinct_len(), distinct.len());
    }
}
