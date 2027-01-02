//! Semilattice merges: a semilattice relation's rows, keyed by every column but
//! the semilattice column, merged to one row per key by the relation's `min`,
//! `max` or own semilattice. Presence rows contribute weights; mutable
//! rows are arranged for reduction. No group is answered without a row.

use differential_dataflow::Data;
use differential_dataflow::ExchangeData;
use differential_dataflow::VecCollection;
use differential_dataflow::difference::Semigroup;
use differential_dataflow::hashable::Hashable;
use differential_dataflow::lattice::Lattice;
use timely::dataflow::Scope;
use timely::order::TotalOrder;
use timely::progress::Timestamp;
use timely::progress::timestamp::Refines;

use super::reduce::Reduction;
use super::reduce::accumulator::Accumulator;
use super::reduce::accumulator::Idempotent;
use super::reduce::presence::lift;
use super::reduce::presence::lower;
use super::reduce::presence::settle;
use super::reduce::signed::reduce;
use super::reduce::signed::replace;
use crate::diff;

/// Merges `rows` by key under `reduction`, an extreme or a
/// [`Semilattice`](super::Semilattice), so a row the collection holds
/// several times merges as one: `split` produces the group key and the
/// merged column, `merge` rebuilds a row from a key and its answer.
///
/// With `diff::Mutable` and `diff::Append`, each answer is replaced
/// through insertions and retractions. `diff::Static` cannot retract an
/// answer, so it emits a new one whenever a later accumulation supersedes
/// it: a recursive merge whose answers can be superseded, as a min's or a
/// max's can, needs [`semilattice_leave`] for its final output.
///
/// A row a later round derives again reaches the merge with nothing
/// deduplicating it first, so a reduction that counts each repeat, such
/// as a sum, is rejected:
///
/// ```compile_fail,E0277
/// use differential_dataflow::VecCollection;
/// use flowlog_runtime::diff;
/// use flowlog_runtime::operators::Sum;
/// use flowlog_runtime::operators::semilattice;
///
/// fn merge<'scope>(rows: VecCollection<'scope, (), (u8, i64), diff::Static>) {
///     semilattice(rows, "Merge", Sum, |row| row, |key: u8, total: i64| {
///         (key, total)
///     });
/// }
/// ```
#[must_use]
pub fn semilattice<'scope, A, T, D, K, V, C, O, R>(
    rows: VecCollection<'scope, T, D, R>,
    name: &str,
    _reduction: A,
    split: impl FnMut(D) -> (K, V) + 'static,
    merge: impl FnMut(K, C) -> O + 'static,
) -> VecCollection<'scope, T, O, R::Output>
where
    A: Reduction<V, C>,
    A::Accumulator: ExchangeData + Idempotent,
    C: ExchangeData,
    T: Timestamp + Lattice,
    R: SemilatticeStrategy<T>,
    D: Data,
    K: ExchangeData + Hashable,
    V: ExchangeData,
    O: Data,
{
    R::semilattice(rows, name, A::contribute, split, merge)
}

/// Produces each group's final `diff::Static` merge after recursion
/// finishes. The input, `split` and `merge` follow the contracts of
/// [`semilattice`].
#[must_use]
pub fn semilattice_leave<'inner, 'outer, A, TInner, TOuter, D, K, V, C, O>(
    rows: VecCollection<'inner, TInner, D, diff::Static>,
    outer: Scope<'outer, TOuter>,
    name: &str,
    _reduction: A,
    split: impl FnMut(D) -> (K, V) + 'static,
    merge: impl FnMut(K, C) -> O + 'static,
) -> VecCollection<'outer, TOuter, O, diff::Static>
where
    A: Reduction<V, C>,
    C: ExchangeData,
    TInner: Timestamp + Refines<TOuter>,
    TOuter: Timestamp + Lattice,
    D: Data,
    K: ExchangeData + Hashable,
    V: Data,
    A::Accumulator: ExchangeData + Idempotent,
    O: Data,
{
    // Collapse iteration timestamps before converting contributions to rows,
    // so consolidation produces one final answer. Each round settled a bound
    // on that answer, and leaving merges every round's bounds at once. An
    // idempotent merge absorbs a looser bound into a tighter one that already
    // covers it, so the consolidated weight is the final extreme.
    let lifted = lift(rows, name, A::contribute, split).leave(outer);
    lower(lifted.consolidate(), name, merge)
}

// =============================================================================
// Strategies
// =============================================================================

/// Merges rows by key using the operations the rows' weight supports.
///
/// `diff::Static` only adds answers and requires totally ordered
/// timestamps. `diff::Append` and `diff::Mutable` replace their answers
/// through insertions and retractions, and also support partially ordered
/// timestamps.
pub trait SemilatticeStrategy<T: Timestamp + Lattice>: Semigroup + Ord + Sized + 'static {
    /// The answers' weight.
    type Output: Semigroup + 'static;

    /// Applies the contracts of [`semilattice`].
    #[must_use]
    fn semilattice<'scope, D, K, V, S, O>(
        rows: VecCollection<'scope, T, D, Self>,
        name: &str,
        contribute: impl Fn(&V) -> S + 'static,
        split: impl FnMut(D) -> (K, V) + 'static,
        merge: impl FnMut(K, S::Value) -> O + 'static,
    ) -> VecCollection<'scope, T, O, Self::Output>
    where
        D: Data,
        K: ExchangeData + Hashable,
        V: ExchangeData,
        S: Accumulator + Idempotent + ExchangeData,
        O: Data;
}

impl<T: Timestamp + TotalOrder + Lattice> SemilatticeStrategy<T> for diff::Static {
    type Output = diff::Static;

    fn semilattice<'scope, D, K, V, S, O>(
        rows: VecCollection<'scope, T, D, Self>,
        name: &str,
        contribute: impl Fn(&V) -> S + 'static,
        split: impl FnMut(D) -> (K, V) + 'static,
        merge: impl FnMut(K, S::Value) -> O + 'static,
    ) -> VecCollection<'scope, T, O, Self>
    where
        D: Data,
        K: ExchangeData + Hashable,
        V: ExchangeData,
        S: Accumulator + Idempotent + ExchangeData,
        O: Data,
    {
        lower(settle(lift(rows, name, contribute, split)), name, merge)
    }
}

impl<T: Timestamp + Lattice> SemilatticeStrategy<T> for diff::Append {
    type Output = diff::Mutable;

    fn semilattice<'scope, D, K, V, S, O>(
        rows: VecCollection<'scope, T, D, Self>,
        name: &str,
        contribute: impl Fn(&V) -> S + 'static,
        split: impl FnMut(D) -> (K, V) + 'static,
        merge: impl FnMut(K, S::Value) -> O + 'static,
    ) -> VecCollection<'scope, T, O, Self::Output>
    where
        D: Data,
        K: ExchangeData + Hashable,
        V: ExchangeData,
        S: Accumulator + Idempotent + ExchangeData,
        O: Data,
    {
        // Rows only arrive, so a key's extreme takes each new row in, where
        // a reduce would read every row of the key again.
        replace(lift(rows, name, contribute, split), name, merge)
    }
}

impl<T: Timestamp + Lattice> SemilatticeStrategy<T> for diff::Mutable {
    type Output = diff::Mutable;

    fn semilattice<'scope, D, K, V, S, O>(
        rows: VecCollection<'scope, T, D, Self>,
        name: &str,
        contribute: impl Fn(&V) -> S + 'static,
        split: impl FnMut(D) -> (K, V) + 'static,
        merge: impl FnMut(K, S::Value) -> O + 'static,
    ) -> VecCollection<'scope, T, O, Self::Output>
    where
        D: Data,
        K: ExchangeData + Hashable,
        V: ExchangeData,
        S: Accumulator + Idempotent + ExchangeData,
        O: Data,
    {
        reduce(
            rows.map(split).arrange_by_key(),
            name,
            contribute,
            None,
            merge,
        )
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::rc::Rc;

    use differential_dataflow::consolidation::consolidate_updates;
    use differential_dataflow::input::Input;
    use rstest::rstest;
    use timely::dataflow::operators::probe::Handle;

    use super::*;
    use crate::operators::reduce::Max;
    use crate::operators::reduce::Min;
    use crate::operators::reduce::Semilattice;
    use crate::time::LexLoop;

    /// A merge keeps one answer per key, the extreme of its rows.
    // Cases: weight, answers.
    #[rstest]
    #[case(diff::Static, vec![((1, 5), (), diff::Static), ((2, 7), (), diff::Static)])]
    #[case(1_i32, vec![((1, 5), (), 1), ((2, 7), (), 1)])]
    fn a_merge_keeps_the_extreme_per_key<R>(
        #[case] weight: R,
        #[case] expected: Vec<((u8, i64), (), R)>,
    ) where
        R: SemilatticeStrategy<(), Output = R> + ExchangeData + Sync,
    {
        let mut actual = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<(), _, _>(|scope| {
                let (input, rows) = scope.new_collection::<(u8, i64), R>();
                let seen = Rc::clone(&seen);
                semilattice(
                    rows,
                    "Merge",
                    Min,
                    |(key, value)| (key, value),
                    |key, value| (key, value),
                )
                .inspect(move |update| seen.borrow_mut().push(update.clone()));
                input
            });
            for row in [(1, 9), (1, 5), (2, 7)] {
                input.update(row, weight.clone());
            }
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(actual, expected);
    }

    /// Sets of flags, merged to their union.
    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Union;

    impl Semilattice for Union {
        type Value = u8;
        type Column = u8;

        fn join(held: &mut u8, new: &u8) {
            *held |= new;
        }
    }

    /// A merge by a semilattice keeps one answer per key, what its
    /// function merges the key's rows to, a value no row may hold.
    // Cases: weight, answers.
    #[rstest]
    #[case(diff::Static, vec![((1, 0b101), (), diff::Static), ((2, 0b010), (), diff::Static)])]
    #[case(1_i32, vec![((1, 0b101), (), 1), ((2, 0b010), (), 1)])]
    fn a_merge_by_a_semilattice_joins_the_rows_per_key<R>(
        #[case] weight: R,
        #[case] expected: Vec<((u8, u8), (), R)>,
    ) where
        R: SemilatticeStrategy<(), Output = R> + ExchangeData + Sync,
    {
        let mut actual = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<(), _, _>(|scope| {
                let (input, rows) = scope.new_collection::<(u8, u8), R>();
                let seen = Rc::clone(&seen);
                semilattice(
                    rows,
                    "Merge",
                    Union,
                    |(key, value)| (key, value),
                    |key, value| (key, value),
                )
                .inspect(move |update| seen.borrow_mut().push(update.clone()));
                input
            });
            for row in [(1, 0b001), (1, 0b100), (2, 0b010)] {
                input.update(row, weight.clone());
            }
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(actual, expected);
    }

    /// A string column merges to its least text per key, as a number does
    /// to its least value.
    // Cases: weight, answers.
    #[rstest]
    #[case(
        diff::Static,
        vec![((1, "apple".into()), (), diff::Static), ((2, "fig".into()), (), diff::Static)]
    )]
    #[case(1_i32, vec![((1, "apple".into()), (), 1), ((2, "fig".into()), (), 1)])]
    fn a_merge_keeps_the_least_text_per_key<R>(
        #[case] weight: R,
        #[case] expected: Vec<((u8, String), (), R)>,
    ) where
        R: SemilatticeStrategy<(), Output = R> + ExchangeData + Sync,
    {
        let mut actual = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<(), _, _>(|scope| {
                let (input, rows) = scope.new_collection::<(u8, String), R>();
                let seen = Rc::clone(&seen);
                semilattice(
                    rows,
                    "Merge",
                    Min,
                    |(key, value)| (key, value),
                    |key, value| (key, value),
                )
                .inspect(move |update| seen.borrow_mut().push(update.clone()));
                input
            });
            for (key, text) in [(1, "pear"), (1, "apple"), (2, "fig")] {
                input.update((key, text.to_string()), weight.clone());
            }
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(actual, expected);
    }

    /// A static loop's merge leaves as one final answer per key, the
    /// extreme over every round, whatever bounds the rounds announced.
    #[test]
    fn a_static_loops_merge_leaves_one_final_answer_per_key() {
        let mut actual = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let mut input = worker.dataflow::<(), _, _>(|scope| {
                let (input, rows) = scope.new_collection::<((u8, i64), u16), diff::Static>();
                let seen = Rc::clone(&seen);
                scope.iterative::<u16, _, _>(|inner| {
                    let rows = rows
                        .enter_at(inner, |(_, round)| *round)
                        .map(|(row, _)| row);
                    semilattice_leave(
                        rows,
                        scope,
                        "MergeLeave",
                        Max,
                        |(key, value)| (key, value),
                        |key, value| (key, value),
                    )
                    .inspect(move |update| seen.borrow_mut().push(*update));
                });
                input
            });
            // Key 1 grows over three rounds, key 2 shrinks: both leave with
            // their largest value only.
            for row in [
                ((1, 1), 0),
                ((1, 5), 1),
                ((1, 3), 2),
                ((2, 9), 0),
                ((2, 4), 1),
            ] {
                input.update(row, diff::Static);
            }
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(
            actual,
            vec![((1, 5), (), diff::Static), ((2, 9), (), diff::Static)]
        );
    }

    // Cases: reduction, signed answers.
    #[rstest]
    #[case(Min, vec![
        ((1, 5), 2, 1), ((1, 9), 0, 1), ((1, 9), 2, -1), ((2, 7), 1, 1),
    ])]
    #[case(Max, vec![
        ((1, 9), 0, 1), ((1, 9), 1, -1), ((1, 12), 1, 1), ((2, 7), 1, 1),
    ])]
    fn append_merge_replaces_only_tightened_bounds<A>(
        #[case] reduction: A,
        #[case] expected: Vec<((u8, i64), u32, diff::Mutable)>,
    ) where
        A: Reduction<i64, i64> + Send + Sync,
        A::Accumulator: ExchangeData + Idempotent,
    {
        let mut actual = timely::execute_directly(move |worker| {
            // The operator's 'static callback and the test both need the
            // results; shared ownership lets the test read them after stepping.
            let seen = Rc::new(RefCell::new(Vec::new()));
            let probe = Handle::new();
            let mut input = worker.dataflow::<u32, _, _>(|scope| {
                let (input, rows) = scope.new_collection::<(u8, i64), diff::Append>();
                let seen = Rc::clone(&seen);
                semilattice(
                    rows,
                    "Merge",
                    reduction,
                    |(key, value)| (key, value),
                    |key, value| (key, value),
                )
                .inspect(move |update| seen.borrow_mut().push(*update))
                .probe_with(&probe);
                input
            });
            let epochs = [
                vec![(1, 9)],
                vec![(1, 12), (2, 7)],
                vec![(1, 5)],
                vec![(1, 5), (1, 9)],
            ];
            let epochs = epochs.into_iter().enumerate();
            for (epoch, rows) in epochs {
                for row in rows {
                    input.update(row, diff::Append);
                }
                let next = epoch as u32 + 1;
                input.advance_to(next);
                input.flush();
                worker.step_while(|| probe.less_than(&next));
            }
            input.close();
            while worker.step() {}
            seen.take()
        });
        consolidate_updates(&mut actual);
        assert_eq!(actual, expected);
    }

    /// Every strategy runs inside a lexicographic loop: its times are
    /// totally ordered, as the `diff::Static` strategy requires.
    #[test]
    fn every_strategy_admits_a_lex_loop() {
        fn admits<R: SemilatticeStrategy<LexLoop>>() {}
        admits::<diff::Static>();
        admits::<diff::Append>();
        admits::<diff::Mutable>();
    }
}
