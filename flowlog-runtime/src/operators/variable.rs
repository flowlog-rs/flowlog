//! Variables: a [`Variable`] holds a relation's rows inside a loop and
//! feeds them back one iteration later. A row with no next iteration, one
//! still changing in the loop's last iteration, is dropped, and its
//! relation reported to the run's [`Loops`], which fail the run or warn.

use differential_dataflow::AsCollection;
use differential_dataflow::VecCollection;
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::CapabilitySet;
use timely::dataflow::operators::ConnectLoop;
use timely::dataflow::operators::Feedback;
use timely::dataflow::operators::InputCapability;
use timely::dataflow::operators::feedback::Handle;
use timely::dataflow::operators::generic::Operator;

use crate::Loops;
use crate::time::Iteration;
use crate::time::LoopClock;

// =============================================================================
// Variable
// =============================================================================

/// The recursive collection of a relation in a loop: empty until
/// [`Variable::set`] feeds it the relation's rows, one iteration later.
pub struct Variable<'scope, T: LoopClock, D: 'static, R: 'static> {
    feedback: Handle<'scope, T, Vec<(D, T, R)>>,
    /// The relation's name as the program spells it, for a report's
    /// message.
    relation_name: &'static str,
    /// The last iteration the loop runs: a row in it has no next one.
    last_iteration: Iteration,
    loops: Loops,
}

impl<'scope, T, D, R> Variable<'scope, T, D, R>
where
    T: LoopClock,
    D: Clone + 'static,
    R: Clone + 'static,
{
    /// Creates the recursive collection of the relation named
    /// `relation_name` in the loop `scope`, with its variable.
    /// `last_iteration` is the loop's [`Loops::last_iteration`], the same
    /// for each of its variables. A row the variable cannot advance past
    /// it is reported to `loops`.
    #[must_use]
    pub fn new(
        scope: Scope<'scope, T>,
        relation_name: &'static str,
        last_iteration: Iteration,
        loops: &Loops,
    ) -> (Self, VecCollection<'scope, T, D, R>) {
        let (feedback, rows) = scope.feedback(T::next_iteration());
        let variable = Self {
            feedback,
            relation_name,
            last_iteration,
            loops: loops.clone(),
        };
        (variable, rows.as_collection())
    }

    /// Feeds `next` back as the relation's rows, one iteration later, in
    /// one operator.
    ///
    /// A row moves on to its time's [`LoopClock::successor`], so no time in
    /// the loop passes its last iteration. A row in the last iteration has
    /// none and is dropped, and its worker reports the relation, once,
    /// before it releases the row's time: every worker sees the report
    /// once that time drains.
    pub fn set(self, next: VecCollection<'scope, T, D, R>) {
        let Self {
            feedback,
            relation_name,
            last_iteration,
            loops,
        } = self;
        let mut reported = false;
        // The feedback edge advances a message's stamp by one iteration too,
        // so a stamp in the last iteration would come back past it: such a
        // message is restamped first.
        next.inner
            .unary(Pipeline, "ResultsIn", move |_, _| {
                move |input, output| {
                    input.for_each(|capability, rows| {
                        let stamp = restamp(&capability, rows, last_iteration);
                        if advance(rows, last_iteration) && !reported {
                            reported = true;
                            loops.reached_limit(relation_name, last_iteration);
                        }
                        match stamp {
                            Some(stamp) => output.session(&stamp).give_container(rows),
                            None => output.session(&capability).give_container(rows),
                        }
                    });
                }
            })
            .connect_loop(feedback);
    }
}

/// The stamp to feed `rows` back under instead of `capability`'s, if that
/// has an element in `last_iteration`: the times of the rows that
/// advance. Such a stamp can still carry rows that move on: those of a
/// later epoch in a lexicographic loop, or those above another element of
/// a product stamp.
#[must_use]
fn restamp<D, T: LoopClock, R>(
    capability: &InputCapability<T>,
    rows: &[(D, T, R)],
    last_iteration: Iteration,
) -> Option<CapabilitySet<T>> {
    let at_last = capability
        .stamp()
        .iter()
        .any(|time| time.successor(last_iteration).is_none());
    at_last.then(|| {
        rows.iter()
            .filter(|(_, time, _)| time.successor(last_iteration).is_some())
            .map(|(_, time, _)| capability.delayed(time, 0))
            .collect()
    })
}

/// Moves each of `rows` on to its time's successor, and drops a row in
/// `last_iteration`. Returns whether it dropped any.
#[must_use]
fn advance<D, T: LoopClock, R>(rows: &mut Vec<(D, T, R)>, last_iteration: Iteration) -> bool {
    let len = rows.len();
    rows.retain_mut(|(_, time, _)| match time.successor(last_iteration) {
        Some(later) => {
            *time = later;
            true
        }
        None => false,
    });
    rows.len() < len
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::num::NonZero;
    use std::rc::Rc;

    use differential_dataflow::input::Input;
    use differential_dataflow::lattice::Lattice;
    use rstest::rstest;
    use timely::dataflow::operators::Inspect;
    use timely::dataflow::operators::core::ToStream;
    use timely::dataflow::operators::probe::Handle as ProbeHandle;
    use timely::progress::timestamp::Refines;

    use super::*;
    use crate::Failure;
    use crate::RecursionLimit;
    use crate::diff;
    use crate::operators::arrange;
    use crate::operators::dedup;
    use crate::operators::join;
    use crate::operators::map;
    use crate::time::Epoch;
    use crate::time::EpochLoop;
    use crate::time::LexLoop;
    use crate::time::OnceLoop;

    /// The last iteration of a loop of one variable.
    const LAST_ITERATION: Iteration = 65_534;

    /// The failure of a loop through `Nat` still changing in the last
    /// iteration a loop can count.
    const NAT_FAILS: &str = "recursion through `Nat` did not reach a fixpoint within the \
                             recursion limit of 65535 iterations";

    fn error_at(iterations: Iteration) -> RecursionLimit {
        RecursionLimit::error_at(NonZero::new(iterations).expect("a positive limit"))
    }

    fn return_at(iterations: Iteration) -> RecursionLimit {
        RecursionLimit::return_at(NonZero::new(iterations).expect("a positive limit"))
    }

    /// The reports of a loop: its failure, then its warnings.
    #[derive(Debug, PartialEq)]
    struct Reports {
        failure: Option<String>,
        warnings: Vec<String>,
    }

    impl Reports {
        fn of(failure: &Failure, loops: &Loops) -> Self {
            Self {
                failure: failure.check().err().map(|error| error.to_string()),
                warnings: loops.warnings(),
            }
        }

        fn none() -> Self {
            Self::warned(&[])
        }

        fn failed(failure: &str) -> Self {
            Self {
                failure: Some(failure.to_owned()),
                warnings: Vec::new(),
            }
        }

        fn warned(warnings: &[&str]) -> Self {
            Self {
                failure: None,
                warnings: warnings.iter().map(|&warning| warning.to_owned()).collect(),
            }
        }
    }

    /// Runs `Nat(n + 1) :- Nat(n), n < 2` from `Nat(0)` at `limit`, seeded
    /// at iteration `first` rather than 0 so that the loop can reach the
    /// last iteration a loop can count in a few. Returns each row of the
    /// loop's result with its iteration, and what the loop reported.
    fn count_to_two(limit: RecursionLimit, first: Iteration) -> (Vec<(u32, Iteration)>, Reports) {
        let failure = Failure::new();
        let loops = Loops::new(limit, &failure);
        let shared = loops.clone();
        let mut fed = timely::execute_directly(move |worker| {
            let fed = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&fed);
            worker.dataflow::<(), _, _>(|scope| {
                let zero: VecCollection<'_, (), u32, diff::Static> =
                    Some((0_u32, (), diff::Static))
                        .into_iter()
                        .to_stream(scope)
                        .as_collection();
                scope.scoped::<OnceLoop, _, _>("Iterative", |inner| {
                    let (variable, nat) =
                        Variable::new(inner, "Nat", shared.last_iteration(1), &shared);
                    let seed = map(zero.enter(inner), "Late", move |n, _, weight| {
                        [(n, OnceLoop::new((), first), weight)]
                    });
                    let succ = map(nat, "Succ", |n: u32, time, weight| {
                        (n < 2).then_some((n + 1, time, weight))
                    });
                    let next = seed.concat(succ);
                    next.clone()
                        .inspect(move |(n, time, _)| sink.borrow_mut().push((*n, time.inner)));
                    variable.set(next);
                });
            });
            while worker.step() {}
            fed.take()
        });
        fed.sort_unstable();
        (fed, Reports::of(&failure, &loops))
    }

    /// A loop whose rows stop changing before its last iteration reports
    /// nothing. One whose rows still change in it, its fixpoint unconfirmed,
    /// keeps the rows derived so far and reports its relation: as a failure,
    /// or as a warning.
    // Cases: limit, first iteration, rows by iteration, reports.
    #[rstest]
    #[case::settling_in_time(
        RecursionLimit::MAX,
        LAST_ITERATION - 3,
        vec![(0, LAST_ITERATION - 3), (1, LAST_ITERATION - 2), (2, LAST_ITERATION - 1)],
        Reports::none(),
    )]
    #[case::changing_in_the_last_iteration(
        RecursionLimit::MAX,
        LAST_ITERATION - 2,
        vec![(0, LAST_ITERATION - 2), (1, LAST_ITERATION - 1), (2, LAST_ITERATION)],
        Reports::failed(NAT_FAILS),
    )]
    #[case::settling_within_the_limit(return_at(4), 0, vec![(0, 0), (1, 1), (2, 2)], Reports::none())]
    #[case::failing_at_the_limit(
        error_at(3),
        0,
        vec![(0, 0), (1, 1), (2, 2)],
        Reports::failed(
            "recursion through `Nat` did not reach a fixpoint within the recursion limit of \
             3 iterations",
        ),
    )]
    #[case::returning_at_the_limit(
        return_at(3),
        0,
        vec![(0, 0), (1, 1), (2, 2)],
        Reports::warned(&[
            "recursion through `Nat` stopped at the recursion limit of 3 iterations, before \
             reaching a fixpoint: results may be incomplete or wrong",
        ]),
    )]
    #[case::returning_the_base_case(
        return_at(1),
        0,
        vec![(0, 0)],
        Reports::warned(&[
            "recursion through `Nat` stopped at the recursion limit of 1 iteration, before \
             reaching a fixpoint: results may be incomplete or wrong",
        ]),
    )]
    fn a_loop_reports_only_if_its_last_iteration_changes(
        #[case] limit: RecursionLimit,
        #[case] first: Iteration,
        #[case] rows: Vec<(u32, Iteration)>,
        #[case] reports: Reports,
    ) {
        assert_eq!(count_to_two(limit, first), (rows, reports));
    }

    /// A loop that reaches its last iteration in one epoch still lets the
    /// next epoch through, so the run drains and reports the failure. Built
    /// as the planner builds `Nat(n + 1) :- Nat(n), Limit(m), n < m` from a
    /// `Nat(0)` seeded at iteration `first`: a time at the counter's top
    /// would hide the next epoch from the arrangement of `Nat`, which would
    /// shut down early and make timely panic once that epoch reached it.
    // Cases: limit, first iteration, failure.
    #[rstest]
    #[case::at_the_last_iteration_a_loop_can_count(
        RecursionLimit::MAX,
        LAST_ITERATION - 2,
        NAT_FAILS
    )]
    #[case::at_a_recursion_limit(
        error_at(3),
        0,
        "recursion through `Nat` did not reach a fixpoint within the recursion limit of 3 \
         iterations"
    )]
    fn a_loop_at_its_last_iteration_still_lets_the_next_epoch_through(
        #[case] limit: RecursionLimit,
        #[case] first: Iteration,
        #[case] failed: &str,
    ) {
        let failure = Failure::new();
        let loops = Loops::new(limit, &failure);
        timely::execute_directly(move |worker| {
            let probe = ProbeHandle::new();
            let mut limits = worker.dataflow::<Epoch, _, _>(|scope| {
                let zero: VecCollection<'_, Epoch, (u32,), diff::Append> =
                    Some(((0_u32,), 0, diff::Append))
                        .into_iter()
                        .to_stream(scope)
                        .as_collection();
                let (limits, limit) = scope.new_collection::<(u32,), diff::Append>();
                let limit = map(limit, "Key: Limit", |m, time, weight| {
                    [(((), m), time, weight)]
                });
                let limit = arrange(limit, "Arrange: Limit");
                scope
                    .scoped::<LexLoop, _, _>("Iterative", |inner| {
                        let limit = limit.enter(inner);
                        let (variable, nat) = Variable::<_, (u32,), diff::Append>::new(
                            inner,
                            "Nat",
                            loops.last_iteration(1),
                            &loops,
                        );
                        let seed = map(
                            zero.enter(inner),
                            "Late",
                            move |n, (epoch, _): LexLoop, weight| [(n, (epoch, first), weight)],
                        );
                        let nat = map(nat, "Key: Nat", |n: (u32,), time, weight| {
                            [(((), n), time, weight)]
                        });
                        let nat = arrange(nat, "Arrange: Nat");
                        let succ = join(nat, limit, "Join", |_, n, m| {
                            (n.0 < m.0).then_some((n.0 + 1,))
                        });
                        let next = dedup(seed.concat(succ));
                        variable.set(next.clone());
                        next.leave(scope)
                    })
                    .probe_with(&probe);
                limits
            });
            limits.update((u32::MAX,), diff::Append);
            for epoch in 1..=2 {
                limits.advance_to(epoch);
                limits.flush();
                worker.step_while(|| probe.less_than(&epoch));
            }
        });
        let error = failure.check().expect_err("the loop ran out of iterations");
        assert_eq!(error.to_string(), failed);
    }

    /// A loop of several variables reserves an iteration for each, so one
    /// that runs out still lets the next epoch through, and every probe
    /// waits for the failure. Here `B` runs out, two feedback edges from
    /// the loop's only output, `A`: a time in the last iteration reaches
    /// `A` through both edges, and with one iteration in reserve it would
    /// reach none, so the arrangement of `C` would shut down early and
    /// make timely panic, as a single variable at the counter's top does.
    #[test]
    fn a_cycle_of_variables_out_of_iterations_still_lets_the_next_epoch_through() {
        let failure = Failure::new();
        let shared = failure.clone();
        let loops = Loops::new(RecursionLimit::MAX, &failure);
        let last = loops.last_iteration(3);
        let failed_by_epoch = timely::execute_directly(move |worker| {
            let probe = ProbeHandle::new();
            let mut limits = worker.dataflow::<Epoch, _, _>(|scope| {
                let zero: VecCollection<'_, Epoch, (u32,), diff::Append> =
                    Some(((0_u32,), 0, diff::Append))
                        .into_iter()
                        .to_stream(scope)
                        .as_collection();
                let (limits, limit) = scope.new_collection::<(u32,), diff::Append>();
                let limit = map(limit, "Key: Limit", |m, time, weight| {
                    [(((), m), time, weight)]
                });
                let limit = arrange(limit, "Arrange: Limit");
                scope
                    .scoped::<LexLoop, _, _>("Iterative", |inner| {
                        let limit = limit.enter(inner);
                        let (a_variable, a) =
                            Variable::<_, (u32,), diff::Append>::new(inner, "A", last, &loops);
                        let (b_variable, b) =
                            Variable::<_, (u32,), diff::Append>::new(inner, "B", last, &loops);
                        let (c_variable, c) =
                            Variable::<_, (u32,), diff::Append>::new(inner, "C", last, &loops);
                        // `A(0)` one iteration before the last, so `B(0)`
                        // falls in the last.
                        let seed = map(
                            zero.enter(inner),
                            "Late",
                            move |n, (epoch, _): LexLoop, weight| [(n, (epoch, last - 1), weight)],
                        );
                        let c = map(c, "Key: C", |n: (u32,), time, weight| {
                            [(((), n), time, weight)]
                        });
                        let c = arrange(c, "Arrange: C");
                        let succ = join(c, limit, "Join", |_, n, m| {
                            (n.0 < m.0).then_some((n.0 + 1,))
                        });
                        let next_a = dedup(seed.concat(succ));
                        a_variable.set(next_a.clone());
                        b_variable.set(dedup(a));
                        c_variable.set(dedup(b));
                        next_a.leave(scope)
                    })
                    .probe_with(&probe);
                limits
            });
            limits.update((u32::MAX,), diff::Append);
            let mut failed_by_epoch = Vec::new();
            for epoch in 1..=2 {
                limits.advance_to(epoch);
                limits.flush();
                worker.step_while(|| probe.less_than(&epoch));
                failed_by_epoch.push(shared.any());
            }
            failed_by_epoch
        });
        assert_eq!(failed_by_epoch, [true, true]);
        let error = failure.check().expect_err("`B` ran out of iterations");
        assert_eq!(
            error.to_string(),
            "recursion through `B` did not reach a fixpoint within 65533 iterations, the most \
             its loop can count"
        );
    }

    /// A message, as its stamp and its rows' times.
    #[derive(Debug, PartialEq, Eq)]
    struct Message<T> {
        stamp: Vec<T>,
        times: Vec<T>,
    }

    /// Sends one message into a variable whose last iteration is `last`,
    /// stamped `stamp` and holding a row at each of `times`. Returns each
    /// message the variable feeds back, and whether it reported the limit.
    fn feed_back<T>(last: Iteration, stamp: Vec<T>, times: Vec<T>) -> (Vec<Message<T>>, bool)
    where
        T: LoopClock + Lattice + Refines<Epoch> + Sync,
    {
        let failure = Failure::new();
        let loops = Loops::new(error_at(last + 1), &failure);
        let seen = timely::execute_directly(move |worker| {
            let seen = Rc::new(RefCell::new(Vec::new()));
            let sink = Rc::clone(&seen);
            worker.dataflow::<Epoch, _, _>(|scope| {
                let zero: VecCollection<'_, Epoch, u32, diff::Append> =
                    Some((0_u32, 0, diff::Append))
                        .into_iter()
                        .to_stream(scope)
                        .as_collection();
                scope.scoped::<T, _, _>("Iterative", |inner| {
                    let (variable, fed) = Variable::<_, u32, diff::Append>::new(
                        inner,
                        "Nat",
                        loops.last_iteration(1),
                        &loops,
                    );
                    let held = zero
                        .enter(inner)
                        .inner
                        .unary(Pipeline, "Hold", move |_, _| {
                            move |input, output| {
                                input.for_each(|capability, _| {
                                    let capabilities: CapabilitySet<T> = stamp
                                        .iter()
                                        .map(|time| capability.delayed(time, 0))
                                        .collect();
                                    let mut rows: Vec<_> = times
                                        .iter()
                                        .map(|time| (0, time.clone(), diff::Append))
                                        .collect();
                                    output.session(&capabilities).give_container(&mut rows);
                                });
                            }
                        })
                        .as_collection();
                    variable.set(held);
                    fed.inner.inspect_core(move |event| {
                        if let Ok((stamp, rows)) = event {
                            let stamp = stamp.iter().cloned().collect();
                            let times = rows.iter().map(|(_, time, _)| time.clone()).collect();
                            sink.borrow_mut().push(Message { stamp, times });
                        }
                    });
                });
            });
            while worker.step() {}
            seen.take()
        });
        (seen, failure.any())
    }

    /// A variable feeds a message back under its stamp, one iteration on,
    /// until the stamp reaches the loop's last iteration: from there the
    /// message goes around under its remaining rows' times, never past it.
    // Cases: last iteration, stamp, row times, messages fed back, reported.
    #[rstest]
    #[case::before_the_last_iteration(
        LAST_ITERATION,
        vec![(0, 3)],
        vec![(0, 3), (1, 0)],
        vec![Message { stamp: vec![(0, 4)], times: vec![(0, 4), (1, 1)] }],
        false,
    )]
    #[case::carrying_a_later_epoch(
        LAST_ITERATION,
        vec![(0, LAST_ITERATION)],
        vec![(1, 0)],
        vec![Message { stamp: vec![(1, 1)], times: vec![(1, 1)] }],
        false,
    )]
    #[case::carrying_the_last_iteration(
        LAST_ITERATION,
        vec![(0, LAST_ITERATION)],
        vec![(0, LAST_ITERATION), (1, 0)],
        vec![Message { stamp: vec![(1, 1)], times: vec![(1, 1)] }],
        true,
    )]
    #[case::before_a_recursion_limit(
        4,
        vec![(0, 3)],
        vec![(0, 3)],
        vec![Message { stamp: vec![(0, 4)], times: vec![(0, 4)] }],
        false,
    )]
    #[case::carrying_the_last_iteration_of_a_recursion_limit(
        4,
        vec![(0, 4)],
        vec![(0, 4), (1, 0)],
        vec![Message { stamp: vec![(1, 1)], times: vec![(1, 1)] }],
        true,
    )]
    fn a_lexicographic_message_never_passes_the_last_iteration(
        #[case] last: Iteration,
        #[case] stamp: Vec<LexLoop>,
        #[case] times: Vec<LexLoop>,
        #[case] fed_back: Vec<Message<LexLoop>>,
        #[case] reported: bool,
    ) {
        assert_eq!(feed_back(last, stamp, times), (fed_back, reported));
    }

    /// A product stamp with one element in the last iteration goes around
    /// under the times of the rows above its other elements.
    #[rstest]
    fn a_product_message_goes_around_under_its_advancing_rows(
        #[values(4, LAST_ITERATION)] last: Iteration,
    ) {
        let at_last = EpochLoop::new(0, last);
        let later = EpochLoop::new(1, 3);
        let after = EpochLoop::new(1, 4);
        let fed_back = Message {
            stamp: vec![after],
            times: vec![after],
        };
        assert_eq!(
            feed_back(last, vec![at_last, later], vec![at_last, later]),
            (vec![fed_back], true)
        );
    }
}
