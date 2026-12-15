//! Loops: [`Scope::scoped`] runs a loop's body over and over, each
//! iteration reading the rows its [`Variable`]s were set to by the one
//! before, until they stop changing.

use std::any::Any;
use std::cell::Cell;
use std::cell::RefCell;
use std::marker::PhantomData;
use std::mem;

use super::collection::Collection;
use crate::recursion::Loops;
use crate::time::Iteration;

// =============================================================================
// Scope
// =============================================================================

/// The scope a batch program's statements run in, whose loops run where
/// they are built.
#[derive(Debug, Clone, Copy, Default)]
pub struct Scope;

impl Scope {
    /// Runs the loop `body`, and returns what its last iteration returned.
    ///
    /// Each iteration reads the rows each [`Variable`] was set to by the
    /// iteration before; the first reads none. The loop ends after an
    /// iteration that changes no variable, or after its last iteration,
    /// which reports each variable it still changes to that variable's
    /// [`Loops`].
    pub fn scoped<R, F>(&self, _name: &str, mut body: F) -> R
    where
        F: FnMut(&LoopScope) -> R,
    {
        let scope = LoopScope::default();
        let running = Running::start();
        let mut iteration: Iteration = 0;
        loop {
            let returned = body(&scope);
            if !scope.advance(iteration) {
                return returned;
            }
            running.next_iteration();
            iteration += 1;
        }
    }
}

// =============================================================================
// LoopScope
// =============================================================================

/// The scope of a running loop, which its variables are declared in.
#[derive(Default)]
pub struct LoopScope {
    variables: RefCell<Vec<VariableState>>,
    /// How many variables the current iteration has declared so far. Each
    /// iteration declares the same variables in the same order, so the
    /// count names the next one.
    declared: Cell<usize>,
}

/// A variable's rows across its loop's iterations.
struct VariableState {
    relation_name: &'static str,
    last_iteration: Iteration,
    loops: Loops,
    /// The rows the current iteration reads: a `Collection<D>`.
    current: Box<dyn Any>,
    /// The rows the current iteration set, if they differ from `current`.
    changed: Option<Box<dyn Any>>,
}

impl LoopScope {
    /// Ends `iteration`: returns `true` if the loop runs another, having
    /// moved each variable on to the rows `iteration` set it to.
    fn advance(&self, iteration: Iteration) -> bool {
        self.declared.set(0);
        let mut variables = self.variables.borrow_mut();
        if variables.iter().all(|variable| variable.changed.is_none()) {
            return false;
        }
        if variables
            .iter()
            .any(|variable| iteration >= variable.last_iteration)
        {
            let changed = variables
                .iter()
                .filter(|variable| variable.changed.is_some());
            for variable in changed {
                variable
                    .loops
                    .reached_limit(variable.relation_name, variable.last_iteration);
            }
            return false;
        }
        for variable in variables.iter_mut() {
            if let Some(next) = variable.changed.take() {
                variable.current = next;
            }
        }
        true
    }
}

// =============================================================================
// Variable
// =============================================================================

/// The recursive collection of a relation in a loop.
pub struct Variable<'scope, D> {
    scope: &'scope LoopScope,
    /// The variable's place in its scope's `variables`.
    index: usize,
    _rows: PhantomData<D>,
}

impl<'scope, D: Ord + Clone + 'static> Variable<'scope, D> {
    /// Declares the recursive collection of the relation named
    /// `relation_name` in the loop of `scope`, and returns it with the rows
    /// the loop's previous iteration set it to: none in the first.
    /// `last_iteration` is the loop's [`Loops::last_iteration`], the same
    /// for each of its variables; a variable still changing in it is
    /// reported to `loops`.
    #[must_use]
    pub fn new(
        scope: &'scope LoopScope,
        relation_name: &'static str,
        last_iteration: Iteration,
        loops: &Loops,
    ) -> (Self, Collection<D>) {
        let index = scope.declared.get();
        scope.declared.set(index + 1);
        let mut variables = scope.variables.borrow_mut();
        if index == variables.len() {
            variables.push(VariableState {
                relation_name,
                last_iteration,
                loops: loops.clone(),
                current: Box::new(Collection::<D>::default()),
                changed: None,
            });
        }
        let current = variables[index]
            .current
            .downcast_ref::<Collection<D>>()
            .expect("a variable keeps its row type")
            .clone();
        let variable = Self {
            scope,
            index,
            _rows: PhantomData,
        };
        (variable, current)
    }

    /// Sets the rows the loop's next iteration reads.
    pub fn set(self, next: Collection<D>) {
        let next = next.into_distinct();
        let mut variables = self.scope.variables.borrow_mut();
        let variable = &mut variables[self.index];
        let current = variable
            .current
            .downcast_ref::<Collection<D>>()
            .expect("a variable keeps its row type");
        // Both are distinct, so equal rows are equal sets.
        if next.rows() != current.rows() {
            variable.changed = Some(Box::new(next));
        }
    }
}

// =============================================================================
// Running loops
// =============================================================================

// The loops running on this thread, innermost last. An arrangement or an
// antijoin needs to know the loop it is built in, but takes no scope, as
// its dataflow namesake takes none; so it finds the loop here.
thread_local! {
    static RUNNING: RefCell<Vec<RunningLoop>> = const { RefCell::new(Vec::new()) };
}

/// The rows a running loop's loop-variant antijoins returned so far.
#[derive(Default)]
struct RunningLoop {
    /// Per antijoin, in the order the loop's body calls them, the union of
    /// the rows it returned: a `Collection<D>`.
    antijoins: Vec<Box<dyn Any>>,
    /// The index in `antijoins` of the current iteration's next call.
    next_antijoin: usize,
}

/// Marks a loop as running on this thread until dropped.
struct Running;

impl Running {
    fn start() -> Self {
        RUNNING.with_borrow_mut(|running| running.push(RunningLoop::default()));
        Self
    }

    /// Starts the innermost running loop's next iteration.
    fn next_iteration(&self) {
        RUNNING.with_borrow_mut(|running| {
            if let Some(innermost) = running.last_mut() {
                innermost.next_antijoin = 0;
            }
        });
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        RUNNING.with_borrow_mut(|running| {
            running.pop();
        });
    }
}

/// Returns `true` if a loop is running on this thread.
pub(super) fn in_loop() -> bool {
    RUNNING.with_borrow(|running| !running.is_empty())
}

/// Returns the union of `rows`, which the innermost running loop's next
/// loop-variant antijoin returns, with those it returned in the loop's
/// earlier iterations, and keeps the union for the later ones.
pub(super) fn union_with_earlier<D>(rows: Collection<D>) -> Collection<D>
where
    D: Ord + Clone + 'static,
{
    RUNNING.with_borrow_mut(|running| {
        let Some(innermost) = running.last_mut() else {
            return rows;
        };
        let index = innermost.next_antijoin;
        innermost.next_antijoin += 1;
        let Some(earlier) = innermost.antijoins.get_mut(index) else {
            let union = rows.into_distinct();
            innermost.antijoins.push(Box::new(union.clone()));
            return union;
        };
        let earlier = earlier
            .downcast_mut::<Collection<D>>()
            .expect("an antijoin keeps its row type");
        let union = mem::take(earlier).concatenate([rows]).into_distinct();
        *earlier = union.clone();
        union
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZero;

    use super::*;
    use crate::Failure;
    use crate::RecursionLimit;
    use crate::lite::New;
    use crate::lite::Outer;
    use crate::lite::antijoin;
    use crate::lite::arrange;
    use crate::lite::arrange_self;
    use crate::lite::dedup;
    use crate::lite::filter;
    use crate::lite::lookup;
    use crate::lite::map;

    fn distinct<D: Ord + Clone>(collection: &Collection<D>) -> Vec<D> {
        let mut rows = Vec::new();
        collection.for_each_distinct(|row| rows.push(row.clone()));
        rows
    }

    /// Runs the transitive closure of `edges` at `limit`, returning its rows
    /// and the run's failures and warnings.
    fn closure(
        edges: &[(u32, u32)],
        limit: RecursionLimit,
    ) -> (Vec<(u32, u32)>, Vec<String>, Vec<String>) {
        let failure = Failure::new();
        let loops = Loops::new(limit, &failure);
        let edges = Collection::from_vec(edges.to_vec());
        let by_source = arrange(edges.clone(), "Edges");
        let scope = Scope;
        let reach = scope.scoped("Iterative", |inner| {
            let base = edges.clone().enter(inner);
            let by_source = by_source.clone().enter(inner);
            let last_iteration = loops.last_iteration(1);
            let (variable, reach) =
                Variable::<(u32, u32)>::new(inner, "Reach", last_iteration, &loops);
            let by_middle = map(reach, "M", |(source, middle), time, weight| {
                Some(((middle, source), time, weight))
            });
            let step = lookup(
                by_middle,
                by_source,
                "L",
                New,
                Outer::Rows,
                |_, source, target| Some((*source, *target)),
            );
            let next = dedup(base.concatenate([step]));
            variable.set(next.clone());
            next.leave(scope)
        });
        (distinct(&reach), failure.messages(), loops.warnings())
    }

    #[test]
    fn a_loop_runs_to_its_fixpoint() {
        let (reach, failures, warnings) = closure(&[(1, 2), (2, 3), (3, 4)], RecursionLimit::MAX);
        assert_eq!(reach, [(1, 2), (1, 3), (1, 4), (2, 3), (2, 4), (3, 4)]);
        assert!(failures.is_empty() && warnings.is_empty());
    }

    /// A loop still changing in its last iteration returns that iteration's
    /// rows and reports the relation: as a failure, or as a warning.
    #[test]
    fn a_loop_at_its_limit_reports_its_relation() {
        let chain = [(1, 2), (2, 3), (3, 4), (4, 5)];
        let two = NonZero::new(2).expect("nonzero");
        let (reach, failures, warnings) = closure(&chain, RecursionLimit::return_at(two));
        // Iteration 0 derives the edges; iteration 1 the paths of two.
        assert_eq!(reach.len(), 4 + 3);
        assert!(failures.is_empty());
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        let (_, failures, _) = closure(&chain, RecursionLimit::error_at(two));
        assert_eq!(failures.len(), 1, "{failures:?}");
    }

    /// An antijoin whose filter grows in a loop keeps every row it returned
    /// in an earlier iteration, as the dataflow's does.
    #[test]
    fn a_loop_variant_antijoin_keeps_earlier_rows() {
        let failure = Failure::new();
        let loops = Loops::new(RecursionLimit::MAX, &failure);
        let source = arrange(Collection::from_vec(vec![(1, 1), (2, 2), (3, 3)]), "S");
        let scope = Scope;
        let kept = scope.scoped("Iterative", |inner| {
            let source = source.clone().enter(inner);
            let last_iteration = loops.last_iteration(1);
            let (variable, blocked) =
                Variable::<u32>::new(inner, "Blocked", last_iteration, &loops);
            // Each iteration blocks one more key, from 1 up to 3.
            let grown = map(blocked.clone(), "G", |key, time, weight| {
                Some((key + 1, time, weight))
            });
            let all = Collection::from_vec(vec![1_u32]).concatenate([blocked, grown]);
            let next = dedup(filter(all, "Small", |key, _, _| *key <= 3));
            let blocked_keys = arrange_self(next.clone(), "F");
            let kept = antijoin(blocked_keys, source, "A", |pair: (u32, u32)| pair);
            variable.set(next);
            kept.leave(scope)
        });
        assert_eq!(distinct(&kept), [(2, 2), (3, 3)]);
    }
}
