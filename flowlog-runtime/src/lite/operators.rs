//! The operators: each computes its output where it is called.
//!
//! Each takes the arguments of its dataflow namesake, the operator's name
//! included, which a lite operator has no use for. A rule's closure gets
//! each row with the unit time and the presence weight, as the dataflow
//! gives it a static collection's rows.

use std::cmp::Ordering;
use std::ops::Bound;

use super::arrangement::Arranged;
use super::collection::Collection;
use super::iteration::Scope;
use super::iteration::union_with_earlier;
use crate::diff::Static;

/// The version of an arrangement a dataflow lookup reads: its updates up
/// to and including the row's time. A lite arrangement is complete before
/// any row reads it, so a lookup reads all of it.
#[derive(Debug, Clone, Copy)]
pub struct New;

/// The side a dataflow lookup loops over outermost, which orders its
/// output. A lite [`lookup`] loops over its rows either way: the
/// arrangement its output feeds sorts it regardless.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outer {
    /// Each row, with every value it matches in turn.
    Rows,
    /// Each value, with every row of its key in turn.
    Values,
}

// =============================================================================
// Row by row
// =============================================================================

/// Applies `logic` to each row, and collects the rows it returns.
pub fn map<D, D2, I, L>(collection: Collection<D>, _name: &str, mut logic: L) -> Collection<D2>
where
    D: Clone,
    I: IntoIterator<Item = (D2, (), Static)>,
    L: FnMut(D, (), Static) -> I,
{
    let rows = collection.into_vec();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let returned = logic(row, (), Static).into_iter();
        out.extend(returned.map(|(row, (), Static)| row));
    }
    Collection::from_vec(out)
}

/// Keeps the rows `logic` accepts.
pub fn filter<D, L>(collection: Collection<D>, _name: &str, mut logic: L) -> Collection<D>
where
    D: Clone,
    L: FnMut(&D, &(), &Static) -> bool,
{
    collection.retain(|row| logic(row, &(), &Static))
}

/// Rewrites each row in place.
pub fn map_in_place<D, L>(collection: Collection<D>, _name: &str, mut logic: L) -> Collection<D>
where
    D: Clone,
    L: FnMut(&mut D, &mut (), &mut Static),
{
    let mut rows = collection.into_vec();
    for row in &mut rows {
        logic(row, &mut (), &mut Static);
    }
    Collection::from_vec(rows)
}

/// Returns the distinct rows of `collection`.
#[must_use]
pub fn dedup<D: Ord + Clone>(collection: Collection<D>) -> Collection<D> {
    collection.into_distinct()
}

/// Returns the collection of one row, `()`, that a rule whose body has no
/// positive atom reads.
#[must_use]
pub fn unit(_scope: Scope) -> Collection<()> {
    Collection::with_rows(vec![()], true)
}

// =============================================================================
// Joins
// =============================================================================

/// Applies `logic` to each key both arrangements hold, with each pair of
/// their values under it, and collects what it returns.
pub fn join<A1, A2, I, L>(left: A1, right: A2, _name: &str, mut logic: L) -> Collection<I::Item>
where
    A1: Arranged,
    A2: Arranged<Key = A1::Key>,
    I: IntoIterator,
    L: FnMut(&A1::Key, &A1::Val, &A2::Val) -> I,
{
    let mut out = Vec::new();
    let (mut left_start, mut right_start) = (0, 0);
    while left_start < left.len() && right_start < right.len() {
        let (left_key, right_key) = (left.key(left_start), right.key(right_start));
        match left_key.cmp(right_key) {
            Ordering::Less => left_start = left.seek(left_start, right_key),
            Ordering::Greater => right_start = right.seek(right_start, left_key),
            Ordering::Equal => {
                let left_end = left.run_end(left_start);
                let right_end = right.run_end(right_start);
                for left_index in left_start..left_end {
                    for right_index in right_start..right_end {
                        let (left_val, right_val) = (left.val(left_index), right.val(right_index));
                        out.extend(logic(left_key, left_val, right_val));
                    }
                }
                (left_start, right_start) = (left_end, right_end);
            }
        }
    }
    Collection::from_vec(out)
}

/// Applies `logic` to each `(key, value)` pair of `source` whose key
/// `filter` lacks, and collects what it returns.
///
/// A filter arranged in a running loop may grow from one iteration to the
/// next. The dataflow checks a pair once, in the iteration it arrives in,
/// and never takes back a row it returned; so with such a filter, an
/// antijoin also returns every row it returned in the loop's earlier
/// iterations.
pub fn antijoin<A1, A2, D, L>(filter: A1, source: A2, _name: &str, mut logic: L) -> Collection<D>
where
    A1: Arranged,
    A2: Arranged<Key = A1::Key>,
    A1::Key: Clone,
    A2::Val: Clone,
    D: Ord + Clone + 'static,
    L: FnMut((A1::Key, A2::Val)) -> D,
{
    let mut out = Vec::new();
    let (mut filter_start, mut source_start) = (0, 0);
    while source_start < source.len() {
        let key = source.key(source_start);
        let source_end = source.run_end(source_start);
        filter_start = filter.seek(filter_start, key);
        let blocked = filter_start < filter.len() && filter.key(filter_start) == key;
        if !blocked {
            for index in source_start..source_end {
                out.push(logic((key.clone(), source.val(index).clone())));
            }
        }
        source_start = source_end;
    }
    let kept = Collection::from_vec(out);
    if filter.loop_invariant() {
        kept
    } else {
        union_with_earlier(kept)
    }
}

/// Applies `logic` to each `(key, row)` of `rows` with each value
/// `arranged` holds under `key`, and collects what it returns: the join of
/// the two, whatever the `outer` side.
pub fn lookup<K, D, A, I, L>(
    rows: Collection<(K, D)>,
    arranged: A,
    _name: &str,
    _version: New,
    _outer: Outer,
    mut logic: L,
) -> Collection<I::Item>
where
    A: Arranged<Key = K>,
    K: Ord,
    I: IntoIterator,
    L: FnMut(&K, &D, &A::Val) -> I,
{
    let mut out = Vec::new();
    for (key, row) in rows.rows() {
        let mut index = arranged.seek(0, key);
        while index < arranged.len() && arranged.key(index) == key {
            out.extend(logic(key, row, arranged.val(index)));
            index += 1;
        }
    }
    Collection::from_vec(out)
}

/// A [`lookup`] that applies `logic` to each `(key, row)` of `rows` with
/// only the values `arranged` holds under `key` within the row's bounds,
/// which `bounds` gives. Bounds that cross hold no value.
///
/// A row seeks its lower bound among its key's values, which are sorted,
/// and reads on to its upper, so it costs time that grows with the values
/// within its bounds and not with the key's. `logic` still decides each
/// pair: the bounds only spare it the pairs outside.
pub fn lookup_range<K, D, A, I, L>(
    rows: Collection<(K, D)>,
    arranged: A,
    _name: &str,
    _version: New,
    bounds: impl Fn(&D) -> (Bound<A::Val>, Bound<A::Val>),
    mut logic: L,
) -> Collection<I::Item>
where
    A: Arranged<Key = K, Val: Ord>,
    K: Ord,
    I: IntoIterator,
    L: FnMut(&K, &D, &A::Val) -> I,
{
    let mut out = Vec::new();
    for (key, row) in rows.rows() {
        let (lower, upper) = bounds(row);
        let start = arranged.seek(0, key);
        let mut index = arranged.seek_by(start, |item_key, value| {
            item_key == key && below(value, &lower)
        });
        while index < arranged.len()
            && arranged.key(index) == key
            && !above(arranged.val(index), &upper)
        {
            out.extend(logic(key, row, arranged.val(index)));
            index += 1;
        }
    }
    Collection::from_vec(out)
}

/// Returns `true` if `value` lies below the lower bound `lower`.
fn below<V: Ord>(value: &V, lower: &Bound<V>) -> bool {
    match lower {
        Bound::Included(bound) => value < bound,
        Bound::Excluded(bound) => value <= bound,
        Bound::Unbounded => false,
    }
}

/// Returns `true` if `value` lies above the upper bound `upper`.
fn above<V: Ord>(value: &V, upper: &Bound<V>) -> bool {
    match upper {
        Bound::Included(bound) => value > bound,
        Bound::Excluded(bound) => value >= bound,
        Bound::Unbounded => false,
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::lite::arrange;
    use crate::lite::arrange_self;

    fn pairs(pairs: &[(u32, u32)]) -> Collection<(u32, u32)> {
        Collection::from_vec(pairs.to_vec())
    }

    fn distinct<D: Ord + Clone>(collection: &Collection<D>) -> Vec<D> {
        let mut rows = Vec::new();
        collection.for_each_distinct(|row| rows.push(row.clone()));
        rows
    }

    #[test]
    fn a_join_pairs_the_values_of_each_shared_key() {
        let left = arrange(pairs(&[(1, 10), (2, 20), (2, 21), (5, 50)]), "L");
        let right = arrange(pairs(&[(2, 7), (2, 8), (3, 9), (5, 6)]), "R");
        let joined = join(left, right, "J", |key, left, right| {
            Some((*key, *left, *right))
        });
        assert_eq!(
            distinct(&joined),
            [(2, 20, 7), (2, 20, 8), (2, 21, 7), (2, 21, 8), (5, 50, 6)]
        );
    }

    #[test]
    fn an_antijoin_keeps_the_pairs_the_filter_lacks() {
        let filter = arrange_self(Collection::from_vec(vec![2_u32, 4]), "F");
        let source = arrange(pairs(&[(1, 1), (2, 2), (3, 3), (4, 4), (4, 5)]), "S");
        let kept = antijoin(filter, source, "A", |pair| pair);
        assert_eq!(distinct(&kept), [(1, 1), (3, 3)]);
    }

    #[test]
    fn a_lookup_joins_each_row_with_the_values_of_its_key() {
        let arranged = arrange(pairs(&[(1, 10), (2, 20), (2, 21)]), "A");
        let rows = pairs(&[(2, 7), (3, 8), (2, 9)]);
        let found = lookup(rows, arranged, "L", New, Outer::Rows, |key, row, val| {
            Some((*key, *row, *val))
        });
        assert_eq!(
            distinct(&found),
            [(2, 7, 20), (2, 7, 21), (2, 9, 20), (2, 9, 21)]
        );
    }

    /// A range lookup reads only its key's values within the row's bounds,
    /// each bound included, excluded or absent; bounds that cross hold none.
    // Cases: the row's bounds, the values of key 1 it reads.
    #[rstest]
    #[case::included_to_excluded((Bound::Included(3), Bound::Excluded(7)), &[3, 5])]
    #[case::excluded_to_included((Bound::Excluded(3), Bound::Included(7)), &[5, 7])]
    #[case::unbounded((Bound::Unbounded, Bound::Unbounded), &[1, 3, 5, 7])]
    #[case::crossing((Bound::Included(7), Bound::Excluded(3)), &[])]
    fn a_range_lookup_reads_the_values_within_its_bounds(
        #[case] bounds: (Bound<u32>, Bound<u32>),
        #[case] values: &[u32],
    ) {
        let arranged = arrange(
            pairs(&[(0, 4), (1, 1), (1, 3), (1, 5), (1, 7), (2, 4)]),
            "A",
        );
        let rows = Collection::from_vec(vec![(1_u32, bounds)]);
        let found = lookup_range(
            rows,
            arranged,
            "R",
            New,
            |row| *row,
            |_, _, value| Some(*value),
        );
        assert_eq!(distinct(&found), values);
    }

    /// Filtering drops rows in place from a collection no other one shares,
    /// so it must copy those it keeps from a shared one.
    #[test]
    fn filtering_leaves_a_shared_collections_rows() {
        let shared = Collection::from_vec(vec!["b".to_string(), "a".to_string()]);
        let kept = filter(shared.clone(), "F", |row, _, _| row == "a");
        assert_eq!(distinct(&kept), ["a"]);
        assert_eq!(distinct(&shared), ["a", "b"]);
    }
}
