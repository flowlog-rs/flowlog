//! The timely-operator count each codegen pattern expands to, per weight,
//! engine, and time order. Address prediction multiplies these counts into
//! the operator ranges [`crate::plan::node::Node::operators`] records.
//!
//! The counts are facts about the pinned dependencies, verified against
//! differential-dataflow 0.26 / timely 0.32. A dependency bump that changes
//! an expansion shifts every later address, so re-verify the primitives
//! below whenever those crates move. On a profiled run, such as one of
//! `example/graph_analysis/reach.dl`, [`crate::metrics::read`] rejects a
//! plan that no longer covers the log exactly; only changes that cancel
//! out within one scope still misattribute metrics silently.
//!
//! The primitives are single DD combinators; every pattern after them is a
//! sum of primitives, spelled out in the order its operators are built.

use std::fmt;

use flowlog_parser::AggregationOperator;
use flowlog_parser::Mutability;

// =============================================================================
// Primitives
// =============================================================================

/// A combinator that builds a single timely operator: a `unary`, Map,
/// Inspect, Concatenate, Join, Probe, a `to_stream` source, or an
/// arrangement's AsCollection.
const ONE: u32 = 1;

/// `.consolidate()`: FlatMap + Consolidate + AsCollection.
const CONSOLIDATE: u32 = 3;

/// `.threshold(...)`: FlatMap + Arrange: Threshold + Threshold + AsCollection.
const THRESHOLD: u32 = 4;

/// `.threshold_semigroup(...)` or `.threshold_total(...)` on keys arranged
/// by `arrange_keys`: Arrange: ThresholdTotal + ThresholdTotal. A dedup's
/// other paths count the same, each an arrangement by self and the
/// operator that reads it: `first_occurrences` (Arrange: Dedup + Dedup),
/// and at the time `()` a presence (Consolidate + AsCollection) and a
/// signed collection (ArrangeBySelf + Dedup).
const THRESHOLD_TOTAL: u32 = 2;

// =============================================================================
// Patterns
// =============================================================================

/// Operators from arranging a collection, by key or by self: the
/// arrangement alone.
pub(crate) const ARRANGE: u32 = ONE;

/// How one join in a static branch handles its matching groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReferenceStep {
    /// Publish a child column, attach its groups and arrange the parent.
    Attach,
    /// Publish the first column and probe it by key.
    Probe,
    /// Publish and probe the second column, route prefixes and merge.
    Expand,
    /// Probe a single column and merge by output prefix.
    Transpose,
}

pub(crate) fn reference(step: ReferenceStep) -> u32 {
    // Binding a column adds one operator. Timely's broadcast adds
    // FlatMap, Exchange and FlatMap to send each worker a handle.
    const PUBLISH: u32 = 4 * ONE;

    match step {
        ReferenceStep::Attach => 2 * ONE + ARRANGE,
        ReferenceStep::Probe => PUBLISH + ONE,
        ReferenceStep::Expand => PUBLISH + 3 * ONE,
        ReferenceStep::Transpose => 2 * ONE,
    }
}

/// The form a step leaves its output in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputForm {
    /// As computed, for the steps that read it as it streams.
    Collection,
    /// Arranged, for the steps that read it by key.
    Arrangement,
}

/// Operators from leaving a step's output in `form`, beyond those that
/// compute it: an arrangement's, or none for a collection.
#[must_use]
pub(crate) fn output(form: OutputForm) -> u32 {
    match form {
        OutputForm::Collection => 0,
        OutputForm::Arrangement => ARRANGE,
    }
}

/// How the times a step runs at are ordered. A runtime operator can pick
/// its implementation by its exact time, as a dedup does at `()` and at an
/// `Epoch`, but how many operators it builds depends on the order alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeOrder {
    /// Any two times are ordered.
    Total,
    /// Two times may be unordered, as in a mutable loop.
    Partial,
}

/// Operators from `operators::dedup` on a collection of weight `mutability`,
/// at times ordered as `order`. Every implementation builds two, except
/// for a signed collection at an `EpochLoop`: its `Product<u32, u16>` is
/// only partially ordered, so it needs the full `.threshold(...)`.
pub(crate) fn dedup(mutability: Mutability, order: TimeOrder) -> u32 {
    match (mutability, order) {
        (Mutability::Static | Mutability::Append, TimeOrder::Total | TimeOrder::Partial)
        | (Mutability::Mutable, TimeOrder::Total) => THRESHOLD_TOTAL,
        (Mutability::Mutable, TimeOrder::Partial) => THRESHOLD,
    }
}

/// Operators from `operators::input_dedup` on an input of weight `mutability`:
/// a presence input dedups at the engine's time; a signed one arranges
/// its rows as keys through the membership latch and reads the
/// arrangement back as a collection.
pub(crate) fn input_dedup(mutability: Mutability) -> u32 {
    match mutability {
        Mutability::Static | Mutability::Append => dedup(mutability, TimeOrder::Total),
        Mutability::Mutable => ARRANGE + ONE,
    }
}

/// Operators from a join on no key run as a range lookup (excluding the
/// output's arrangement): the lookup (a `binary_frontier`), after the
/// AsCollection that copies its rows out of their arrangement when they
/// are `copied`, as rows that are not streamed are.
#[must_use]
pub(crate) fn range_lookup(copied: bool) -> u32 {
    if copied { 2 * ONE } else { ONE }
}

/// Operators in `operators::antijoin` (excluding arrangement) with a filter of
/// weight `filter`, at times ordered as `order`, in build order.
///
/// A static filter is a single lookup (a `binary_frontier`). A filter that
/// grows cancels, whatever the source's weight: the source arm derefs the
/// source (FlatMap) and counts each pair (FlatMap), the matched arm joins
/// and counts each match negated (FlatMap), then their concatenation, a
/// `diff::Mutable` dedup, and the projection.
pub(crate) fn anti_join(filter: Mutability, order: TimeOrder) -> u32 {
    match filter {
        Mutability::Static => return ONE,
        Mutability::Append | Mutability::Mutable => {}
    }
    let positive = 2 * ONE;
    let negative = 2 * ONE;
    let concat = ONE;
    let project = ONE;
    positive + negative + concat + dedup(Mutability::Mutable, order) + project
}

/// Operators from `signed::replace`, answering each key's accumulated
/// weight: Arrange (`arrange_keys`) + Reduce + AsCollection (merge).
const REPLACE: u32 = ARRANGE + 2 * ONE;

/// Operators from a `diff::Mutable` lattice merge, the group-by reduce
/// pipeline through `reduce_abelian`: Map (row chop) + ArrangeByKey +
/// Reduce + AsCollection (merge).
const MUTABLE_LATTICE: u32 = 4 * ONE;

/// Operators from a `diff::Append` lattice merge: the Lift of its rows to
/// weights, then their replace.
const APPEND_LATTICE: u32 = ONE + REPLACE;

/// Operators from a `diff::Static` lattice merge, carrying contributions
/// as weights: Lift + `.threshold_semigroup()` + Lower.
const STATIC_LATTICE: u32 = ONE + THRESHOLD_TOTAL + ONE;

/// Operators from the lattice merge of rows of weight `rows`.
#[must_use]
pub(crate) fn lattice(rows: Mutability) -> u32 {
    match rows {
        Mutability::Static => STATIC_LATTICE,
        Mutability::Append => APPEND_LATTICE,
        Mutability::Mutable => MUTABLE_LATTICE,
    }
}

/// Operators of an aggregate that settles its answers: the Fold of the
/// arrangement's batches into weights, `.threshold_semigroup()` and the
/// Lower.
const SETTLED_AGGREGATE: u32 = ONE + THRESHOLD_TOTAL + ONE;

/// Operators of an aggregate that replaces its answers: the Fold of the
/// arrangement's batches into weights, then their replace.
const REPLACED_AGGREGATE: u32 = ONE + REPLACE;

/// Operators of an aggregate that reduces its matches: Reduce +
/// AsCollection, the arrangement being the planner's.
const REDUCED_AGGREGATE: u32 = 2 * ONE;

/// The path an aggregate takes to answer its groups, which decides the
/// operators it builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answers {
    /// Folds the matches into weights and answers each once, never
    /// retracting.
    Settled,
    /// Folds the matches into one weight per group and replaces a group's
    /// answer as its weight changes.
    Replaced,
    /// Reads all of a changed group's matches again.
    Reduced,
}

/// The groups an aggregate answers for without a match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Groups {
    /// No group: a key without a match has no answer.
    None,
    /// The one group of the empty key.
    Key,
    /// Every key of an arrangement.
    Arranged,
}

/// Which merge keeps a relation's rows. Both run the lattice pipeline;
/// a choice's candidate takes the place of the lattice value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Merge {
    /// The best value of a lattice column per value of the other columns.
    Lattice,
    /// One row per key of a choice domain.
    Choice,
}

impl fmt::Display for Merge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Merge::Lattice => "lattice",
            Merge::Choice => "choice",
        })
    }
}

/// Operators from a `merge` of rows of weight `rows`, at times ordered as
/// `order`: a lattice merge's, after more for a choice at a partial order.
/// There, at an `EpochLoop`, the choice dedups its rows and maps each to
/// carry its round.
#[must_use]
pub(crate) fn merge(merge: Merge, rows: Mutability, order: TimeOrder) -> u32 {
    let carries_rounds = match merge {
        Merge::Lattice => false,
        Merge::Choice => order == TimeOrder::Partial,
    };
    let rounds = if carries_rounds {
        dedup(rows, order) + ONE
    } else {
        0
    };
    rounds + lattice(rows)
}

/// Counts the aggregate's operators, including defaults for `groups` only
/// when `operator` is defined on empty input. Excludes any subsequent
/// filter or output arrangement.
#[must_use]
pub(crate) fn aggregate(operator: AggregationOperator, answers: Answers, groups: Groups) -> u32 {
    let reduce = match answers {
        Answers::Settled => SETTLED_AGGREGATE,
        Answers::Replaced => REPLACED_AGGREGATE,
        Answers::Reduced => REDUCED_AGGREGATE,
    };
    if !operator.defined_on_empty() {
        return reduce;
    }
    // A single key needs a source and Concatenate. Arranged groups need
    // AsCollection + Map for a fold or Reduce + AsCollection for a reduce,
    // followed by Concatenate in either case.
    let seeded = match groups {
        Groups::None => 0,
        Groups::Key => 2 * ONE,
        Groups::Arranged => 3 * ONE,
    };
    reduce + seeded
}

/// Operators from the post-leave `diff::Static` lattice merge, merging
/// accumulator weights collapsed across iterations: the Leave itself, then
/// `.consolidate()`, then a Map back. The fold takes the place of the
/// plain leave, so it counts that operator too.
pub(crate) const POST_LEAVE_STATIC_LATTICE: u32 = ONE + CONSOLIDATE + ONE;

/// Operators in `gen_size_inspector`, in build order: the batch count
/// (`inspect_batch`, a single unary) and an incremental engine's probe.
pub(crate) fn inspect_size(incremental: bool) -> u32 {
    ONE + probe(incremental)
}

/// Operators in content inspectors (terminal/file), in build order: a
/// mutable relation's consolidation, the inspect, and an incremental
/// engine's probe. Not exercised by the reach fixture, so the names are
/// from codegen, not a run.
pub(crate) fn inspect_content(mutability: Mutability, incremental: bool) -> u32 {
    let consolidate = match mutability {
        Mutability::Static | Mutability::Append => 0,
        Mutability::Mutable => CONSOLIDATE,
    };
    consolidate + ONE + probe(incremental)
}

/// The probe an incremental engine attaches to every report.
fn probe(incremental: bool) -> u32 {
    if incremental { ONE } else { 0 }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    // Cases: operator, answers, groups, operators.
    #[rstest]
    #[case(AggregationOperator::Count, Answers::Settled, Groups::None, 4)]
    #[case(AggregationOperator::Count, Answers::Settled, Groups::Key, 6)]
    #[case(AggregationOperator::Sum, Answers::Settled, Groups::Arranged, 7)]
    #[case(AggregationOperator::Min, Answers::Settled, Groups::Arranged, 4)]
    #[case(AggregationOperator::Count, Answers::Replaced, Groups::Key, 6)]
    #[case(AggregationOperator::Sum, Answers::Replaced, Groups::Arranged, 7)]
    #[case(AggregationOperator::Mean, Answers::Replaced, Groups::Key, 4)]
    #[case(AggregationOperator::Count, Answers::Reduced, Groups::None, 2)]
    #[case(AggregationOperator::Count, Answers::Reduced, Groups::Key, 4)]
    #[case(AggregationOperator::Sum, Answers::Reduced, Groups::Arranged, 5)]
    #[case(AggregationOperator::Mean, Answers::Reduced, Groups::Key, 2)]
    fn aggregate_operators_follow_operator_answers_and_groups(
        #[case] operator: AggregationOperator,
        #[case] answers: Answers,
        #[case] groups: Groups,
        #[case] expected: u32,
    ) {
        assert_eq!(aggregate(operator, answers, groups), expected);
    }

    // Cases: rows weight, operators.
    #[rstest]
    #[case(Mutability::Static, 4)]
    #[case(Mutability::Append, 4)]
    #[case(Mutability::Mutable, 4)]
    fn lattice_operators_follow_the_rows_weight(#[case] rows: Mutability, #[case] expected: u32) {
        assert_eq!(lattice(rows), expected);
    }

    // Cases: merge, rows weight, order, operators.
    #[rstest]
    #[case(Merge::Lattice, Mutability::Mutable, TimeOrder::Partial, 4)]
    #[case(Merge::Choice, Mutability::Mutable, TimeOrder::Total, 4)]
    #[case(Merge::Choice, Mutability::Static, TimeOrder::Total, 4)]
    #[case(Merge::Choice, Mutability::Append, TimeOrder::Partial, 7)]
    #[case(Merge::Choice, Mutability::Mutable, TimeOrder::Partial, 9)]
    fn only_a_choice_at_a_partial_order_carries_rounds_before_its_lattice_merge(
        #[case] kind: Merge,
        #[case] rows: Mutability,
        #[case] order: TimeOrder,
        #[case] expected: u32,
    ) {
        assert_eq!(merge(kind, rows, order), expected);
    }

    // Cases: copied, operators.
    #[rstest]
    #[case(false, 1)]
    #[case(true, 2)]
    fn range_lookup_operators_follow_whether_its_rows_are_copied(
        #[case] copied: bool,
        #[case] expected: u32,
    ) {
        assert_eq!(range_lookup(copied), expected);
    }

    // Cases: filter, order, operators.
    #[rstest]
    #[case(Mutability::Static, TimeOrder::Total, 1)]
    #[case(Mutability::Static, TimeOrder::Partial, 1)]
    #[case(Mutability::Append, TimeOrder::Total, 8)]
    #[case(Mutability::Append, TimeOrder::Partial, 10)]
    #[case(Mutability::Mutable, TimeOrder::Total, 8)]
    #[case(Mutability::Mutable, TimeOrder::Partial, 10)]
    fn antijoin_operators_follow_the_filter_weight_and_order(
        #[case] filter: Mutability,
        #[case] order: TimeOrder,
        #[case] expected: u32,
    ) {
        assert_eq!(anti_join(filter, order), expected);
    }

    // Cases: weight, operators.
    #[rstest]
    #[case(Mutability::Static, 2)]
    #[case(Mutability::Append, 2)]
    #[case(Mutability::Mutable, 2)]
    fn input_dedup_operators_follow_the_weight(
        #[case] mutability: Mutability,
        #[case] expected: u32,
    ) {
        assert_eq!(input_dedup(mutability), expected);
    }

    // Cases: weight, order, operators.
    #[rstest]
    #[case(Mutability::Static, TimeOrder::Total, 2)]
    #[case(Mutability::Static, TimeOrder::Partial, 2)]
    #[case(Mutability::Append, TimeOrder::Total, 2)]
    #[case(Mutability::Append, TimeOrder::Partial, 2)]
    #[case(Mutability::Mutable, TimeOrder::Total, 2)]
    #[case(Mutability::Mutable, TimeOrder::Partial, 4)]
    fn dedup_operators_follow_its_weight_and_order(
        #[case] mutability: Mutability,
        #[case] order: TimeOrder,
        #[case] expected: u32,
    ) {
        assert_eq!(dedup(mutability, order), expected);
    }

    // Cases: relation weight, incremental, (size, content) operators.
    #[rstest]
    #[case(Mutability::Static, false, (1, 1))]
    #[case(Mutability::Static, true, (2, 2))]
    #[case(Mutability::Append, true, (2, 2))]
    #[case(Mutability::Mutable, true, (2, 5))]
    fn reports_follow_the_relations_weight_and_engine(
        #[case] mutability: Mutability,
        #[case] incremental: bool,
        #[case] expected: (u32, u32),
    ) {
        assert_eq!(
            (
                inspect_size(incremental),
                inspect_content(mutability, incremental)
            ),
            expected
        );
    }
}
