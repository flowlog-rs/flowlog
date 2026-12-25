//! Moves that change a layout assignment in one place: aligning a layout
//! with what a neighboring cost term asks for, and exchanging the sides of
//! a join.
//!
//! A cost term asks its neighbors for the orders that would leave it
//! nothing to sort ([`Neighbor`]). A [`LayoutTarget`] is the key or the
//! value order at one location; [`LayoutTarget::align`] moves the requested
//! columns to its front. The two inputs of a join, an antijoin or a grouped
//! aggregate are matched on their keys, so their key orders are coupled
//! ([`coupled_targets`]) and change together. Readers of one producer
//! select their layouts at locations of their own, so aligning one leaves
//! the others as they are. A step that step inputs read has no order of
//! its own: it emits the order of the first of them.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use super::Producer;
use super::Source;
use super::conversion::LayoutSlot;
use super::cost::CostTerm;
use super::cost::SortSite;
use crate::planner::PlanError;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::LayoutLocation;
use crate::planner::program_planner::physical_layout::assignment::StepLocation;
use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
use crate::planner::program_planner::physical_layout::column_order::shown_arity;
use crate::planner::program_planner::physical_layout::column_order::shown_columns;

// =============================================================================
// Neighbor
// =============================================================================

/// The side of a layout a cost term sits on, when it asks for that layout
/// to change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Neighbor {
    /// The term reads the layout: it asks its inputs to arrive in the order
    /// its output is sorted by.
    Downstream,
    /// The term emits the layout: it asks its output to be sorted in the
    /// order its rows arrive in.
    Upstream,
}

impl Neighbor {
    /// Returns the slots `term` asks for, first to last, with the layouts
    /// `choice` selects: slots of its inputs for [`Self::Downstream`], which
    /// leaves out the columns it computes, and slots of its output for
    /// [`Self::Upstream`]. The term only says which column is which here;
    /// its score is evaluated apart.
    ///
    /// Returns `None` when `term` cannot be analyzed under `choice`.
    #[must_use]
    pub(super) fn requested_slots(
        self,
        term: &CostTerm<'_>,
        choice: &LayoutAssignment,
    ) -> Option<Vec<LayoutSlot>> {
        let order = term.analyze(choice)?;
        Some(match self {
            Self::Downstream => order.source_slots(),
            Self::Upstream => order.target_slots(),
        })
    }
}

// =============================================================================
// LayoutTarget
// =============================================================================

/// The key columns or the value columns of a layout. A column order never
/// moves a column between the two.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum LayoutPart {
    Key,
    Value,
}

/// The order of the key columns, or of the value columns, of the layout
/// selected at `location`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct LayoutTarget {
    pub(super) location: LayoutLocation,
    pub(super) part: LayoutPart,
}

impl fmt::Display for LayoutTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let part = match self.part {
            LayoutPart::Key => "key",
            LayoutPart::Value => "value",
        };
        write!(f, "the {part} order at {}", self.location)
    }
}

impl LayoutTarget {
    /// Returns the two targets at `location`: its key, then its value.
    #[must_use]
    pub(super) fn at(location: LayoutLocation) -> [Self; 2] {
        [LayoutPart::Key, LayoutPart::Value].map(|part| Self { location, part })
    }

    /// Returns the target whose order this one follows, as `coupled` says:
    /// itself when it follows none.
    #[must_use]
    pub(super) fn owner(self, coupled: &Coupling) -> Self {
        coupled.followed_by(self).unwrap_or(self)
    }

    /// Returns the order `choice` selects for this target, by the slots of
    /// its part as planned. `sources` holds what is at each location.
    ///
    /// # Errors
    ///
    /// Returns an internal error when `sources` holds nothing at the
    /// target's location.
    pub(super) fn order(
        self,
        choice: &LayoutAssignment,
        sources: &BTreeMap<LayoutLocation, Source<'_>>,
    ) -> Result<Vec<usize>, PlanError> {
        let layout = choice.layout(self.location, source_arity(sources, self.location)?);
        Ok(match self.part {
            LayoutPart::Key => layout.key().to_vec(),
            LayoutPart::Value => layout.value().to_vec(),
        })
    }

    /// Selects `order` in `choice` for the owner of this target and for
    /// every target `coupled` makes follow it. The other part of each
    /// layout stays as it is, and a layout that ends up as planned is
    /// dropped from `choice`. Nothing changes on an error.
    ///
    /// # Errors
    ///
    /// Returns an internal error when `sources` holds nothing at one of
    /// the locations, or `order` is no permutation of the part's slots at
    /// one of them.
    pub(super) fn set_order(
        self,
        choice: &mut LayoutAssignment,
        sources: &BTreeMap<LayoutLocation, Source<'_>>,
        coupled: &Coupling,
        order: &[usize],
    ) -> Result<(), PlanError> {
        let owner = self.owner(coupled);
        let followers = coupled.followers_of(owner).iter().copied();
        let dependents = followers.chain(std::iter::once(owner));
        let mut updates = Vec::new();
        for target in dependents {
            let arity = source_arity(sources, target.location)?;
            let current = choice.layout(target.location, arity);
            let layout = match target.part {
                LayoutPart::Key => ColumnOrder::try_new(order.to_vec(), current.value().to_vec())?,
                LayoutPart::Value => ColumnOrder::try_new(current.key().to_vec(), order.to_vec())?,
            };
            if layout.arity() != arity {
                return Err(PlanError::internal(format!(
                    "cannot select the order {} for {target}: the collection there has arity \
                     {}, but the order gives it {}",
                    shown_columns(order),
                    shown_arity(arity),
                    shown_arity(layout.arity()),
                )));
            }
            updates.push((target.location, layout, arity));
        }
        for (location, layout, arity) in updates {
            if layout == ColumnOrder::identity(arity) {
                choice.layouts.remove(&location);
            } else {
                choice.layouts.insert(location, layout);
            }
        }
        Ok(())
    }

    /// Moves the slots `requested` names, in that order, to the front of
    /// the order of this target's owner, and selects the result as
    /// [`Self::set_order`] does. A requested slot counts when its own
    /// target has the same owner; the slots no request names follow in the
    /// order they had.
    ///
    /// # Errors
    ///
    /// Returns an internal error when `sources` holds nothing at a
    /// location `requested` or `coupled` names.
    pub(super) fn align(
        self,
        choice: &mut LayoutAssignment,
        sources: &BTreeMap<LayoutLocation, Source<'_>>,
        coupled: &Coupling,
        requested: &[LayoutSlot],
    ) -> Result<(), PlanError> {
        let owner = self.owner(coupled);
        let mut ranks = BTreeMap::new();
        let requests = requested.iter().enumerate();
        for (rank, request) in requests {
            let (key_width, _) = source_arity(sources, request.location)?;
            let (part, slot) = if request.slot < key_width {
                (LayoutPart::Key, request.slot)
            } else {
                (LayoutPart::Value, request.slot - key_width)
            };
            let target = Self {
                location: request.location,
                part,
            };
            if target.owner(coupled) == owner {
                ranks.entry(slot).or_insert(rank);
            }
        }
        let mut order = owner.order(choice, sources)?;
        order.sort_by_key(|slot| ranks.get(slot).copied().unwrap_or(usize::MAX));
        owner.set_order(choice, sources, coupled, &order)
    }
}

/// Returns what is at each location an end of `costs` selects its layout
/// at. A collapse is read by its contributors at its own location; the
/// collapse itself is what the result holds there.
#[must_use]
pub(super) fn layout_sources<'plan>(
    costs: &[CostTerm<'plan>],
) -> BTreeMap<LayoutLocation, Source<'plan>> {
    let mut sources = BTreeMap::new();
    for cost in costs {
        let ends = cost.inputs.iter().copied().chain([cost.output]);
        for end in ends {
            let Some(location) = end.layout() else {
                continue;
            };
            match end {
                Source::Produced(_) => {
                    sources.insert(location, end);
                }
                Source::Read(_) => {
                    sources.entry(location).or_insert(end);
                }
            }
        }
    }
    sources
}

/// Returns how many key and value columns the collection at `location`
/// holds, as `sources` says.
///
/// # Errors
///
/// Returns an internal error when `sources` holds nothing at `location`.
fn source_arity(
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    location: LayoutLocation,
) -> Result<(usize, usize), PlanError> {
    sources
        .get(&location)
        .map(|source| source.arity())
        .ok_or_else(|| {
            PlanError::internal(format!(
                "layout alignment names {location}, which no cost term reads or emits"
            ))
        })
}

// =============================================================================
// Coupling
// =============================================================================

/// Which orders follow which. An order that follows another always equals
/// it, and an order that is followed follows none itself.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Coupling {
    /// For each order that follows another, the one it follows.
    followed: BTreeMap<LayoutTarget, LayoutTarget>,
    /// For each order that is followed, the ones that follow it. Kept
    /// beside `followed` so that changing an order does not search every
    /// coupling for its followers.
    followers: BTreeMap<LayoutTarget, Vec<LayoutTarget>>,
}

impl Coupling {
    /// Makes `follower` follow `followed`.
    ///
    /// # Panics
    ///
    /// Panics in debug builds if `follower` already follows an order or is
    /// followed by one, or `followed` itself follows one.
    fn follow(&mut self, follower: LayoutTarget, followed: LayoutTarget) {
        debug_assert!(
            !self.followed.contains_key(&follower),
            "{follower} would follow {followed}, but already follows {}",
            self.followed[&follower]
        );
        debug_assert!(
            !self.followers.contains_key(&follower),
            "{follower} would follow {followed}, but is itself followed"
        );
        debug_assert!(
            !self.followed.contains_key(&followed),
            "{follower} would follow {followed}, which follows {}",
            self.followed[&followed]
        );
        self.followed.insert(follower, followed);
        self.followers.entry(followed).or_default().push(follower);
    }

    /// Returns the order `target` follows; `None` when it follows none.
    #[must_use]
    pub(super) fn followed_by(&self, target: LayoutTarget) -> Option<LayoutTarget> {
        self.followed.get(&target).copied()
    }

    /// Returns the orders that follow `target`, in the order they were
    /// coupled; none when nothing follows it.
    #[must_use]
    pub(super) fn followers_of(&self, target: LayoutTarget) -> &[LayoutTarget] {
        self.followers.get(&target).map_or(&[], Vec::as_slice)
    }
}

/// Returns, for each order that has to follow another, the one it follows.
///
/// The key of the right input of a join, an antijoin or a grouped
/// aggregate follows the key of its left input, since the two are matched
/// column by column.
///
/// Both orders of a step's output follow the first step input that reads
/// it. A step input reads through a view with an order of its own, and
/// takes an arrangement when it is keyed. An output in an order none of
/// those inputs selects would reach each of them through an adapter, and
/// the arrangement of the output itself would have no step to take it. So
/// the output has no order of its own: one of its readers reads it as it
/// is, and the others, which can ask for different orders, adapt. Maps and
/// bindings read the output's rows in whatever order it has.
///
/// An order followed by another follows none itself: an output follows
/// what its reader's input follows.
///
/// A binding needs no coupling: its contributors are read at the location
/// of its collapse, and its seed keeps a layout of its own.
///
/// # Panics
///
/// As [`Coupling::follow`].
#[must_use]
pub(super) fn coupled_targets(costs: &[CostTerm<'_>]) -> Coupling {
    let mut coupled = Coupling::default();
    for cost in costs {
        if let Source::Produced(Producer::Transformation { .. }) = cost.output
            && let [left, right] = cost.inputs.as_slice()
            && let (Some(left), Some(right)) = (left.layout(), right.layout())
        {
            coupled.follow(
                LayoutTarget {
                    location: right,
                    part: LayoutPart::Key,
                },
                LayoutTarget {
                    location: left,
                    part: LayoutPart::Key,
                },
            );
        }
    }

    // The first step input that reads each step's output through a view.
    let mut first_views = BTreeMap::<StepLocation, LayoutLocation>::new();
    for cost in costs {
        if let SortSite::InputAdapter(view) = cost.site
            && let [Source::Produced(Producer::Transformation { location, .. })] =
                cost.inputs.as_slice()
        {
            first_views.entry(*location).or_insert(view);
        }
    }
    for (location, view) in first_views {
        let emitted = LayoutTarget::at(LayoutLocation::Transformation(location));
        let parts = emitted.into_iter().zip(LayoutTarget::at(view));
        for (emitted, read) in parts {
            // A right input's key follows the left one's already.
            coupled.follow(emitted, read.owner(&coupled));
        }
    }
    coupled
}

// =============================================================================
// Mapping
// =============================================================================

/// One thing an assignment selects: an order, or which side a join walks
/// first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Target {
    Layout(LayoutTarget),
    Join(StepLocation),
}

/// What the score of one cost term depends on.
#[derive(Debug)]
pub(super) struct Mapping {
    /// What changes the order the term's rows arrive in: the orders of its
    /// inputs and, for a join, the side it walks first.
    pub(super) inputs: BTreeSet<Target>,
    /// What changes the order the term's output is sorted by.
    pub(super) outputs: BTreeSet<Target>,
}

impl Mapping {
    /// Returns what the score of `cost` depends on, each order named by
    /// the one it follows in `coupled`.
    #[must_use]
    pub(super) fn new(cost: &CostTerm<'_>, coupled: &Coupling) -> Self {
        let targets = |source: Source<'_>| {
            source
                .layout()
                .into_iter()
                .flat_map(LayoutTarget::at)
                .map(|target| Target::Layout(target.owner(coupled)))
        };
        let mut mapping = Self {
            inputs: cost.inputs.iter().copied().flat_map(targets).collect(),
            outputs: targets(cost.output).collect(),
        };
        if let Source::Produced(Producer::Transformation { location, step }) = cost.output
            && step.operation().is_join()
        {
            mapping.inputs.insert(Target::Join(location));
        }
        mapping
    }
}

// =============================================================================
// Join direction
// =============================================================================

/// Exchanges, in `choice`, the side the join at `location` walks first.
pub(super) fn flip_join(choice: &mut LayoutAssignment, location: StepLocation) {
    if !choice.swapped_joins.remove(&location) {
        choice.swapped_joins.insert(location);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::*;
    use crate::planner::Operation;
    use crate::planner::program_planner::physical_layout::assignment::StepScope;
    use crate::planner::program_planner::physical_layout::selection::cost::prepare_costs;
    use crate::test_harness::planned;

    const JOINS: &[Operation] = &[Operation::JoinToRow, Operation::JoinToKv];

    const JOIN: &str = "\
        .decl A(k:int32,a:int32)\n.input A\n\
        .decl B(k:int32,b:int32)\n.input B\n\
        .decl Out(a:int32,b:int32)\n.printsize Out\n\
        Out(a,b) :- A(k,a), B(k,b).";

    /// Returns `true` if `cost` is the term of a step with one of
    /// `operations`.
    fn emits(cost: &CostTerm<'_>, operations: &[Operation]) -> bool {
        matches!(
            cost.output,
            Source::Produced(Producer::Transformation { step, .. })
                if operations.contains(&step.operation())
        )
    }

    /// Three-column inputs 1 and 2, and the value order of input 1.
    fn two_inputs() -> (BTreeMap<LayoutLocation, Source<'static>>, LayoutTarget) {
        let sources = [1, 2]
            .map(|relation| {
                (
                    LayoutLocation::Input(relation),
                    Source::Produced(Producer::Input { relation, width: 3 }),
                )
            })
            .into_iter()
            .collect();
        let target = LayoutTarget {
            location: LayoutLocation::Input(1),
            part: LayoutPart::Value,
        };
        (sources, target)
    }

    // --- Neighbor ---

    #[test]
    fn a_join_requests_input_slots_in_output_order_and_output_slots_in_arrival_order() {
        let (program, plan) = planned(
            ".decl L(k:int32,x:int32,y:int32)\n.input L\n\
             .decl R(k:int32,z:int32)\n.input R\n\
             .decl Out(x:int32,y:int32,z:int32,total:int32)\n.printsize Out\n\
             Out(x,y,z,x+z) :- L(k,x,y), R(k,z).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let join = costs.iter().find(|cost| emits(cost, JOINS)).unwrap();
        let left = join.inputs[0].layout().unwrap();
        let right = join.inputs[1].layout().unwrap();
        let output = join.output.layout().unwrap();
        let mut choice = LayoutAssignment::default();
        choice
            .layouts
            .insert(left, ColumnOrder::try_new(vec![0], vec![1, 0]).unwrap());
        choice.layouts.insert(
            output,
            ColumnOrder::try_new(Vec::new(), vec![2, 3, 0, 1]).unwrap(),
        );

        // The output is sorted by `z`, `x + z`, `x`, `y`; `x + z` is
        // computed, so no input is asked for it.
        let input_slots = [(right, 1), (left, 1), (left, 2)]
            .map(|(location, slot)| LayoutSlot { location, slot });
        assert_eq!(
            Neighbor::Downstream.requested_slots(join, &choice).unwrap(),
            input_slots
        );
        let output_slots = [1, 0, 2, 3].map(|slot| LayoutSlot {
            location: output,
            slot,
        });
        assert_eq!(
            Neighbor::Upstream.requested_slots(join, &choice).unwrap(),
            output_slots
        );
    }

    /// The antijoin emits the rows of its right input, `L`, that no row of
    /// its left input, the negated `R`, matches, so it asks only `L` for
    /// columns.
    #[test]
    fn an_antijoin_requests_slots_of_the_input_it_keeps() {
        let (program, plan) = planned(
            ".decl L(k:int32,l:int32,a:int32,b:int32)\n.input L\n\
             .decl R(k:int32,l:int32)\n.input R\n\
             .decl Out(a:int32,b:int32,k:int32,l:int32)\n.printsize Out\n\
             Out(a,b,k,l) :- L(k,l,a,b), !R(k,l).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let antijoin = costs
            .iter()
            .find(|cost| emits(cost, &[Operation::AntiJoinToRow, Operation::AntiJoinToKv]))
            .unwrap();
        let negated = antijoin.inputs[0].layout().unwrap();
        let kept = antijoin.inputs[1].layout().unwrap();
        let output = antijoin.output.layout().unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            negated,
            ColumnOrder::try_new(vec![1, 0], Vec::new()).unwrap(),
        );
        choice
            .layouts
            .insert(kept, ColumnOrder::try_new(vec![1, 0], vec![1, 0]).unwrap());

        // The output is `(a, b, k, l)`; its rows arrive sorted by `l`, `k`,
        // `b`, `a`.
        assert_eq!(
            Neighbor::Downstream
                .requested_slots(antijoin, &choice)
                .unwrap(),
            [2, 3, 0, 1].map(|slot| LayoutSlot {
                location: kept,
                slot
            })
        );
        assert_eq!(
            Neighbor::Upstream
                .requested_slots(antijoin, &choice)
                .unwrap(),
            [3, 2, 1, 0].map(|slot| LayoutSlot {
                location: output,
                slot
            })
        );
    }

    /// The aggregate reads matches `L(k, l, v)` keyed by `(k, l)` and emits
    /// `(k, l, n)`: it copies the two key columns and computes `n`.
    #[test]
    fn a_grouped_aggregate_requests_its_key_from_its_matches_and_its_result_last() {
        let (program, plan) = planned(
            ".decl L(k:int32,l:int32,v:int32)\n.input L\n\
             .decl R(k:int32,l:int32)\n.input R\n\
             .decl Out(k:int32,l:int32,n:int32)\n.printsize Out\n\
             Out(k,l,n) :- R(k,l), n = count : { L(k,l,v) }.",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let aggregate = costs
            .iter()
            .find(|cost| emits(cost, &[Operation::AggregateToRow, Operation::AggregateToKv]))
            .unwrap();
        let matches = aggregate.inputs[0].layout().unwrap();
        let output = aggregate.output.layout().unwrap();
        let mut choice = LayoutAssignment::default();
        choice
            .layouts
            .insert(matches, ColumnOrder::try_new(vec![1, 0], vec![0]).unwrap());

        assert_eq!(
            Neighbor::Downstream
                .requested_slots(aggregate, &choice)
                .unwrap(),
            [0, 1].map(|slot| LayoutSlot {
                location: matches,
                slot
            })
        );
        assert_eq!(
            Neighbor::Upstream
                .requested_slots(aggregate, &choice)
                .unwrap(),
            [1, 0, 2].map(|slot| LayoutSlot {
                location: output,
                slot
            })
        );
    }

    // Cases: side asked.
    #[rstest]
    #[case::downstream(Neighbor::Downstream)]
    #[case::upstream(Neighbor::Upstream)]
    fn a_term_with_a_layout_of_another_arity_requests_nothing(#[case] neighbor: Neighbor) {
        let (program, plan) = planned(JOIN);
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let join = costs.iter().find(|cost| emits(cost, JOINS)).unwrap();
        let mut choice = LayoutAssignment::default();
        choice
            .layouts
            .insert(join.output.layout().unwrap(), ColumnOrder::identity((0, 5)));

        assert_eq!(neighbor.requested_slots(join, &choice), None);
    }

    // --- LayoutTarget ---

    // Cases: part, how an error message names the target.
    #[rstest]
    #[case::key(LayoutPart::Key, "the key order at input relation 0x0000000000000001")]
    #[case::value(
        LayoutPart::Value,
        "the value order at input relation 0x0000000000000001"
    )]
    fn a_target_is_shown_by_its_part_and_location(
        #[case] part: LayoutPart,
        #[case] expected: &str,
    ) {
        let target = LayoutTarget {
            location: LayoutLocation::Input(1),
            part,
        };

        assert_eq!(target.to_string(), expected);
    }

    // Cases: initial order, requested relation, requested slots, aligned
    // order.
    #[rstest]
    #[case::projection(&[0, 1, 2], 1, &[2, 0], &[2, 0, 1])]
    #[case::unrelated_owner(&[2, 0, 1], 2, &[1, 0], &[2, 0, 1])]
    #[case::nonidentity_remainder(&[2, 1, 0], 1, &[2], &[2, 1, 0])]
    #[case::empty_request(&[1, 2, 0], 1, &[], &[1, 2, 0])]
    fn alignment_preserves_columns_missing_from_the_request(
        #[case] initial: &[usize],
        #[case] requested_relation: u64,
        #[case] requested_slots: &[usize],
        #[case] expected: &[usize],
    ) {
        let (sources, target) = two_inputs();
        let requests: Vec<_> = requested_slots
            .iter()
            .map(|&slot| LayoutSlot {
                location: LayoutLocation::Input(requested_relation),
                slot,
            })
            .collect();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            target.location,
            ColumnOrder::try_new(Vec::new(), initial.to_vec()).unwrap(),
        );

        target
            .align(&mut choice, &sources, &Coupling::default(), &requests)
            .unwrap();

        assert_eq!(choice.layout(target.location, (0, 3)).value(), expected);
    }

    /// A request names slots of the whole row, keys before values; a value
    /// order numbers the value columns alone. The left input of the join
    /// holds the key `k`, slot 0, and the values `x` and `y`, slots 1 and 2.
    #[test]
    fn aligning_a_value_order_counts_its_slots_after_the_key_and_ignores_key_slots() {
        let (program, plan) = planned(
            ".decl L(k:int32,x:int32,y:int32)\n.input L\n\
             .decl R(k:int32,z:int32)\n.input R\n\
             .decl Out(x:int32,y:int32,z:int32)\n.printsize Out\n\
             Out(x,y,z) :- L(k,x,y), R(k,z).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let sources = layout_sources(&costs);
        let join = costs.iter().find(|cost| emits(cost, JOINS)).unwrap();
        let location = join.inputs[0].layout().unwrap();
        let target = LayoutTarget {
            location,
            part: LayoutPart::Value,
        };
        let requests = [2, 0, 1].map(|slot| LayoutSlot { location, slot });
        let mut choice = LayoutAssignment::default();

        target
            .align(&mut choice, &sources, &Coupling::default(), &requests)
            .unwrap();

        let mut expected = LayoutAssignment::default();
        expected
            .layouts
            .insert(location, ColumnOrder::try_new(vec![0], vec![1, 0]).unwrap());
        assert_eq!(choice, expected);
    }

    #[test]
    fn an_order_set_back_to_the_planned_one_leaves_the_assignment() {
        let (sources, target) = two_inputs();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            target.location,
            ColumnOrder::try_new(Vec::new(), vec![2, 0, 1]).unwrap(),
        );

        target
            .set_order(&mut choice, &sources, &Coupling::default(), &[0, 1, 2])
            .unwrap();

        assert_eq!(choice, LayoutAssignment::default());
    }

    #[test]
    fn an_order_of_another_width_is_rejected_and_changes_nothing() {
        let (sources, target) = two_inputs();
        let mut choice = LayoutAssignment::default();

        let error = target
            .set_order(&mut choice, &sources, &Coupling::default(), &[1, 0])
            .unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains(
            "cannot select the order [1, 0] for the value order at input relation \
             0x0000000000000001: the collection there has arity (0, 3), but the order gives it \
             (0, 2)"
        ));
        assert_eq!(choice, LayoutAssignment::default());
    }

    /// Two orders follow the key of input 0; the key of input 3 follows
    /// none and nothing follows it.
    #[test]
    fn a_coupling_answers_what_an_order_follows_and_what_follows_it() {
        let key = |input| LayoutTarget {
            location: LayoutLocation::Input(input),
            part: LayoutPart::Key,
        };
        let mut coupled = Coupling::default();
        coupled.follow(key(2), key(0));
        coupled.follow(key(1), key(0));

        assert_eq!(coupled.followers_of(key(0)), [key(2), key(1)]);
        assert_eq!(coupled.followed_by(key(1)), Some(key(0)));
        assert_eq!(coupled.followers_of(key(1)), []);
        assert_eq!(coupled.followed_by(key(0)), None);
        assert_eq!(coupled.followers_of(key(3)), []);
        assert_eq!(coupled.followed_by(key(3)), None);
    }

    /// Reading, setting and aligning an order all need the collection at
    /// the target's location.
    #[test]
    fn a_target_no_cost_term_reads_or_emits_is_an_internal_error() {
        let (sources, _) = two_inputs();
        let target = LayoutTarget {
            location: LayoutLocation::Input(9),
            part: LayoutPart::Value,
        };
        let mut choice = LayoutAssignment::default();
        let coupled = Coupling::default();

        let errors = [
            target.order(&choice, &sources).unwrap_err(),
            target
                .set_order(&mut choice, &sources, &coupled, &[0])
                .unwrap_err(),
            target
                .align(&mut choice, &sources, &coupled, &[])
                .unwrap_err(),
        ];

        for error in errors {
            assert!(matches!(error, PlanError::Internal(_)));
            assert!(error.to_string().contains(
                "layout alignment names input relation 0x0000000000000009, which no cost term \
                 reads or emits"
            ));
        }
    }

    // --- Sources ---

    /// The contributor of `R` is read at the location of its collapse.
    #[test]
    fn a_collapse_location_holds_the_collapse_not_a_contributor_read_there() {
        let (program, plan) = planned(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl R(a:int32,b:int32)\n.printsize R\n\
             R(a,b) :- E(a,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let contributor = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::ContributorAdapter { .. }))
            .unwrap();
        let collapse = contributor.output.layout().unwrap();

        let sources = layout_sources(&costs);

        assert!(matches!(
            sources[&collapse],
            Source::Produced(Producer::BindingCollapse { .. })
        ));
    }

    // --- Coupling ---

    /// The seed of `R` is the loaded `R`, which keeps a layout of its own;
    /// the contributor is read at the collapse, so it has no order apart;
    /// and no step of the program has two inputs.
    #[test]
    fn a_binding_couples_neither_its_seed_nor_its_contributor() {
        let (program, plan) = planned(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl R(a:int32,b:int32)\n.input R\n.printsize R\n\
             R(a,b) :- E(a,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();

        assert_eq!(coupled_targets(&costs), Coupling::default());
    }

    /// Each input is read from a step that nothing else reads, so that
    /// step's key follows too and its values stay as planned.
    // Cases: source, operation family, left value order, right value order,
    // (step, its value columns) for each step whose output follows.
    #[rstest]
    #[case::join(
        ".decl L(k:int32,l:int32,a:int32,b:int32)\n.input L\n\
         .decl R(k:int32,l:int32,c:int32,d:int32)\n.input R\n\
         .decl Out(a:int32,b:int32,c:int32,d:int32)\n.printsize Out\n\
         Out(a,b,c,d) :- L(k,l,a,b), R(k,l,c,d).",
        JOINS, &[1, 0], &[1, 0], &[(0, 2), (1, 2)]
    )]
    #[case::aggregation(
        ".decl L(k:int32,l:int32,v:int32)\n.input L\n\
         .decl R(k:int32,l:int32)\n.input R\n\
         .decl Out(k:int32,l:int32,n:int32)\n.printsize Out\n\
         Out(k,l,n) :- R(k,l), n = count : { L(k,l,v) }.",
        &[Operation::AggregateToRow, Operation::AggregateToKv], &[0], &[], &[(2, 1)]
    )]
    #[case::antijoin(
        ".decl L(k:int32,l:int32,a:int32,b:int32)\n.input L\n\
         .decl R(k:int32,l:int32)\n.input R\n\
         .decl Out(a:int32,b:int32,k:int32,l:int32)\n.printsize Out\n\
         Out(a,b,k,l) :- L(k,l,a,b), !R(k,l).",
        &[Operation::AntiJoinToRow, Operation::AntiJoinToKv], &[], &[1, 0],
        &[(0, 0), (1, 2)]
    )]
    fn aligning_the_right_key_of_a_binary_step_changes_every_key_that_follows_and_no_value(
        #[case] source: &str,
        #[case] operations: &[Operation],
        #[case] left_values: &[usize],
        #[case] right_values: &[usize],
        #[case] followers: &[(usize, usize)],
    ) {
        let (program, plan) = planned(source);
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let sources = layout_sources(&costs);
        let coupled = coupled_targets(&costs);
        let binary = costs
            .iter()
            .find(|cost| cost.inputs.len() == 2 && emits(cost, operations))
            .unwrap();
        let left = binary.inputs[0].layout().unwrap();
        let right = binary.inputs[1].layout().unwrap();
        let target = LayoutTarget {
            location: right,
            part: LayoutPart::Key,
        };
        let requests = [1, 0].map(|slot| LayoutSlot {
            location: right,
            slot,
        });
        let layouts = [(left, left_values), (right, right_values)];
        let mut choice = LayoutAssignment::default();
        for (input, values) in layouts {
            choice.layouts.insert(
                input,
                ColumnOrder::try_new(vec![0, 1], values.to_vec()).unwrap(),
            );
        }

        target
            .align(&mut choice, &sources, &coupled, &requests)
            .unwrap();

        let mut expected = LayoutAssignment::default();
        for (input, values) in layouts {
            expected.layouts.insert(
                input,
                ColumnOrder::try_new(vec![1, 0], values.to_vec()).unwrap(),
            );
        }
        for &(index, values) in followers {
            let step = StepLocation {
                stratum: 0,
                scope: StepScope::Static,
                index,
            };
            expected.layouts.insert(
                LayoutLocation::Transformation(step),
                ColumnOrder::try_new(vec![1, 0], (0..values).collect()).unwrap(),
            );
        }
        assert_eq!(choice, expected);
    }

    /// `A` is keyed for the join of `V`, as its left input. `B` is keyed
    /// once for two joins: the right input of `V`'s, then the left input of
    /// `W`'s.
    #[test]
    fn the_output_of_a_step_follows_the_first_step_input_that_reads_it() {
        let (program, plan) = planned(
            ".decl A(k:int32,l:int32,a:int32)\n.input A\n\
             .decl B(k:int32,l:int32,b:int32)\n.input B\n\
             .decl C(k:int32,l:int32,c:int32)\n.input C\n\
             .decl V(a:int32,b:int32)\n.printsize V\n\
             .decl W(b:int32,c:int32)\n.printsize W\n\
             V(a,b) :- A(k,l,a), B(k,l,b).\nW(b,c) :- B(k,l,b), C(k,l,c).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let keying_of = |name: &str| {
            let loaded = compute_fp(name);
            costs
                .iter()
                .find(|cost| {
                    matches!(
                        cost.inputs.as_slice(),
                        [Source::Produced(Producer::Input { relation, .. })] if *relation == loaded
                    )
                })
                .and_then(|cost| cost.output.layout())
                .unwrap()
        };
        // The step inputs that read the keying of a relation, in plan order.
        let readers_of = |name: &str| -> Vec<LayoutLocation> {
            let keying = keying_of(name);
            costs
                .iter()
                .filter(|cost| cost.inputs[0].layout() == Some(keying))
                .filter_map(|cost| match cost.site {
                    SortSite::InputAdapter(view) => Some(view),
                    SortSite::Transformation(_)
                    | SortSite::ContributorAdapter { .. }
                    | SortSite::SeedAdapter { .. }
                    | SortSite::BindingInput { .. }
                    | SortSite::BindingReduction { .. }
                    | SortSite::BindingExport { .. } => None,
                })
                .collect()
        };
        let [left_of_v] = readers_of("a")[..] else {
            panic!("one join reads the keying of A");
        };
        let [right_of_v, left_of_w] = readers_of("b")[..] else {
            panic!("two joins read the keying of B");
        };

        let coupled = coupled_targets(&costs);

        let followed = |location| {
            LayoutTarget::at(location)
                .map(|target| coupled.followed_by(target).map(|owner| owner.location))
        };
        assert_eq!(followed(keying_of("a")), [Some(left_of_v); 2]);
        // The key of the right input of `V`'s join follows its left one.
        assert_eq!(
            followed(keying_of("b")),
            [Some(left_of_v), Some(right_of_v)]
        );
        assert_eq!(followed(left_of_w), [None, None]);
    }

    /// `V` and `W` are computed by one join, which both bindings read.
    #[test]
    fn the_collapses_of_two_bindings_over_one_producer_keep_separate_orders() {
        let (program, plan) = planned(
            ".decl A(x:int32,z:int32)\n.decl B(z:int32,y:int32)\n\
             .decl V(x:int32,y:int32)\n.decl W(x:int32,y:int32)\n\
             .input A\n.input B\n.printsize V\n.printsize W\n\
             V(x,y) :- A(x,z), B(z,y).\n\
             W(x,y) :- B(z,y), A(x,z).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let sources = layout_sources(&costs);
        let coupled = coupled_targets(&costs);
        let adapters: Vec<_> = costs
            .iter()
            .filter(|cost| matches!(cost.site, SortSite::ContributorAdapter { .. }))
            .collect();
        let [first, second] = adapters.as_slice() else {
            panic!("the program has two bindings, each with one contributor");
        };
        // The setup the test is about: one producer, two collapses.
        assert_eq!(first.inputs[0].layout(), second.inputs[0].layout());
        let collapse = first.output.layout().unwrap();
        assert_ne!(Some(collapse), second.output.layout());
        let target = LayoutTarget {
            location: collapse,
            part: LayoutPart::Value,
        };
        let mut choice = LayoutAssignment::default();

        target
            .set_order(&mut choice, &sources, &coupled, &[1, 0])
            .unwrap();

        let mut expected = LayoutAssignment::default();
        expected.layouts.insert(
            collapse,
            ColumnOrder::try_new(Vec::new(), vec![1, 0]).unwrap(),
        );
        assert_eq!(choice, expected);
    }

    // --- Mapping ---

    #[test]
    fn the_side_a_join_walks_first_changes_how_its_own_rows_arrive() {
        let (program, plan) = planned(JOIN);
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let coupled = coupled_targets(&costs);
        let cost = costs.iter().find(|cost| emits(cost, JOINS)).unwrap();
        let SortSite::Transformation(join) = cost.site else {
            unreachable!()
        };

        let mapping = Mapping::new(cost, &coupled);

        assert!(mapping.inputs.contains(&Target::Join(join)));
    }

    #[test]
    fn a_term_that_reads_a_join_depends_on_its_output_orders_not_its_direction() {
        let (program, plan) = planned(JOIN);
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let coupled = coupled_targets(&costs);
        let join = costs.iter().find(|cost| emits(cost, JOINS)).unwrap();
        let output = join.output.layout().unwrap();
        let reader = costs
            .iter()
            .find(|cost| {
                cost.site != join.site
                    && cost
                        .inputs
                        .iter()
                        .any(|source| source.layout() == Some(output))
            })
            .unwrap();

        let mapping = Mapping::new(reader, &coupled);

        let output_orders = LayoutTarget::at(output).map(Target::Layout);
        assert_eq!(
            mapping.inputs,
            BTreeSet::from(output_orders),
            "the reader has one input, the join"
        );
    }

    /// The right key follows the left, so both inputs name the left key.
    #[test]
    fn a_join_depends_on_the_orders_its_inputs_follow_and_emits_its_own() {
        let (program, plan) = planned(JOIN);
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let coupled = coupled_targets(&costs);
        let cost = costs.iter().find(|cost| emits(cost, JOINS)).unwrap();
        let SortSite::Transformation(join) = cost.site else {
            unreachable!()
        };
        let left = cost.inputs[0].layout().unwrap();
        let right = cost.inputs[1].layout().unwrap();
        let order = |location, part| Target::Layout(LayoutTarget { location, part });

        let mapping = Mapping::new(cost, &coupled);

        assert_eq!(
            mapping.inputs,
            BTreeSet::from([
                order(left, LayoutPart::Key),
                order(left, LayoutPart::Value),
                order(right, LayoutPart::Value),
                Target::Join(join),
            ])
        );
        assert_eq!(
            mapping.outputs,
            BTreeSet::from(LayoutTarget::at(cost.output.layout().unwrap()).map(Target::Layout))
        );
    }

    // --- Join direction ---

    // Cases: joins swapped before, joins swapped after.
    #[rstest]
    #[case::walks_the_other_side(&[], &[7])]
    #[case::walks_the_planned_side_again(&[7], &[])]
    #[case::leaves_other_joins(&[3], &[3, 7])]
    fn flipping_a_join_exchanges_the_side_it_walks_first(
        #[case] before: &[usize],
        #[case] after: &[usize],
    ) {
        let join = |index| StepLocation {
            stratum: 0,
            scope: StepScope::Static,
            index,
        };
        let mut choice = LayoutAssignment {
            swapped_joins: before.iter().copied().map(join).collect(),
            ..LayoutAssignment::default()
        };

        flip_join(&mut choice, join(7));

        assert_eq!(
            choice.swapped_joins,
            after.iter().copied().map(join).collect()
        );
    }
}
