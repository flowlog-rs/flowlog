//! Searches for a layout assignment that scores lower than the plan's own.
//!
//! [`optimize`] runs a fixed number of epochs. Each starts from a random
//! order at every place a layout is selected, then improves it phase by
//! phase. A [`Phase`] is the part of one stratum inside its loop, or the
//! part outside it; the phases are searched from the last stratum back to
//! the first. Within a phase two sweeps visit each layout and align it with
//! what the cost terms next to it request, and turn each join to the side
//! that scores lower ([`PhaseSearch`]). What a phase shares with the
//! phases searched after it is frozen once it is done.
//!
//! Epochs are compared by what they cost inside loops, then by what they
//! cost outside ([`Priority`]). The plan's own layouts stay unless an
//! epoch scores strictly lower.
//!
//! The search is a heuristic over a score that knows no row counts: it
//! promises neither the lowest score nor a faster program.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use tracing::debug;

use super::Producer;
use super::Source;
use super::cost::CostEvaluator;
use super::cost::CostTerm;
use super::cost::SortSite;
use super::direct_mapping::LayoutTarget;
use super::direct_mapping::Mapping;
use super::direct_mapping::Neighbor;
use super::direct_mapping::Target;
use super::direct_mapping::coupled_targets;
use super::direct_mapping::flip_join;
use super::direct_mapping::layout_sources;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::LayoutLocation;
use crate::planner::program_planner::physical_layout::assignment::StepLocation;
use crate::planner::program_planner::physical_layout::assignment::StepScope;

/// How many random starts the search tries. More of them trade planning
/// time for more chances to find a lower score; the number was picked
/// without measuring either.
const EPOCHS: usize = 32;

/// The seed of the random starts. Any value does; it is fixed so that
/// planning a program twice selects the same layouts.
const SEED: u64 = 0;

// =============================================================================
// Shuffler
// =============================================================================

/// The generator behind the random starts: SplitMix64, as in
/// <https://prng.di.unimi.it/splitmix64.c>, with a Fisher-Yates shuffle.
/// Both are written out here so that a program is given the same layouts on
/// every platform and whatever the versions of the crates it is built
/// with, which a general-purpose generator does not promise.
#[derive(Debug)]
struct Shuffler {
    state: u64,
}

impl Shuffler {
    /// Returns the next value of the sequence.
    fn next_value(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut value = self.state;
        value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        value ^ (value >> 31)
    }

    /// Puts `items` in a random order.
    fn shuffle(&mut self, items: &mut [usize]) {
        let lasts = (1..items.len()).rev();
        for last in lasts {
            // Taking the remainder favors the low positions by less than
            // one part in 2^32 for any slice that fits in memory, which a
            // random start does not need corrected.
            let below = u64::try_from(last + 1).unwrap_or(u64::MAX);
            let pick = usize::try_from(self.next_value() % below).unwrap_or(last);
            items.swap(last, pick);
        }
    }
}

// =============================================================================
// Priority
// =============================================================================

/// What an assignment costs, as epochs are compared: the terms inside
/// loops first, since a loop sorts again on every round, then the terms
/// outside. Lower is better.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Priority {
    in_loops: u128,
    outside_loops: u128,
}

impl Priority {
    /// Returns this priority with the score `cost` of one more phase
    /// added, on the side `in_loop` says; `None` when the sum overflows.
    #[must_use]
    fn with_phase(self, in_loop: bool, cost: u128) -> Option<Self> {
        Some(if in_loop {
            Self {
                in_loops: self.in_loops.checked_add(cost)?,
                ..self
            }
        } else {
            Self {
                outside_loops: self.outside_loops.checked_add(cost)?,
                ..self
            }
        })
    }
}

// =============================================================================
// Phase
// =============================================================================

/// One thing a sweep stops at: the layout at a location, whose key and
/// value orders it aligns together, or a join, which it may turn around.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum VisitTarget {
    Layout(LayoutLocation),
    Join(StepLocation),
}

/// One stop of a sweep.
#[derive(Debug)]
struct Visit {
    target: VisitTarget,
    /// The cost terms next to the target, by position in the plan's terms:
    /// the ones whose requests the target is aligned with. For a join, its
    /// own term alone.
    neighbors: Vec<usize>,
}

/// One pass over a phase, asking the terms on one side of each layout.
#[derive(Debug)]
struct Sweep {
    neighbor: Neighbor,
    visits: Vec<Visit>,
}

/// Which part of the plan a phase covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct PhaseScope {
    stratum: usize,
    /// `true` for the part inside the stratum's loop.
    in_loop: bool,
}

/// One part of the plan that is searched as a whole.
#[derive(Debug)]
struct Phase<'plan> {
    /// Its position among the phases, in the order they are searched.
    index: usize,
    scope: PhaseScope,
    /// The cost terms the phase is scored by.
    costs: Vec<CostTerm<'plan>>,
    /// The sweep that asks the terms reading each layout, last layout
    /// first, then the one that asks the terms emitting each, first layout
    /// first.
    sweeps: [Sweep; 2],
}

impl Phase<'_> {
    /// Returns `true` if this phase may not change `target`. `frozen_from`
    /// holds, for each frozen target, the first phase it is frozen in.
    #[must_use]
    fn is_frozen(&self, target: Target, frozen_from: &BTreeMap<Target, usize>) -> bool {
        frozen_from
            .get(&target)
            .is_some_and(|&first_phase| first_phase <= self.index)
    }
}

/// The cost terms of one phase while the phases are prepared, by position
/// in the plan's terms.
#[derive(Debug, Default)]
struct PhaseTerms<'plan> {
    costs: Vec<CostTerm<'plan>>,
    /// For each target, the terms whose rows arrive as it says.
    readers: BTreeMap<Target, Vec<usize>>,
    /// For each target, the terms whose output is sorted as it says.
    emitters: BTreeMap<Target, Vec<usize>>,
}

/// Returns the phase `term` belongs to: its stratum, and whether it runs
/// inside that stratum's loop. A seed and its adapter run outside the loop
/// even when the loop's own relation is the seed. An adapter of a step in
/// the loop runs inside only when what it reads is produced there.
///
/// Returns `None` for an input adapter at a location that is not the
/// input of a step, which no plan has.
#[must_use]
fn term_scope(plan: &[StratumPlanner], term: &CostTerm<'_>) -> Option<PhaseScope> {
    // What a step in the loop of `stratum` reads from inside that loop.
    let produced_in_loop = |producer: Producer<'_>, stratum: usize| match producer {
        Producer::Transformation { location, .. } => {
            location.stratum == stratum && location.scope == StepScope::Recursive
        }
        Producer::BindingCollapse {
            stratum: owner,
            feedback,
            ..
        } => owner == stratum && feedback,
        Producer::Input { .. } | Producer::BindingOutput { .. } | Producer::Unit => false,
    };
    // What a binding of `stratum` unions inside its loop.
    let unioned_in_loop = |producer: Producer<'_>, stratum: usize| match producer {
        Producer::Transformation { location, .. } => {
            location.stratum == stratum && location.scope == StepScope::Recursive
        }
        Producer::BindingCollapse { stratum: owner, .. } => {
            owner == stratum && plan.get(stratum).is_some_and(StratumPlanner::is_recursive)
        }
        Producer::Input { .. } | Producer::BindingOutput { .. } | Producer::Unit => false,
    };
    let producer = term.inputs.first()?.producer();
    let (stratum, in_loop) = match term.site {
        SortSite::Transformation(location) => {
            (location.stratum, location.scope == StepScope::Recursive)
        }
        SortSite::InputAdapter(LayoutLocation::TransformationInput { step, .. }) => (
            step.stratum,
            step.scope == StepScope::Recursive && produced_in_loop(producer, step.stratum),
        ),
        SortSite::InputAdapter(
            LayoutLocation::Input(_)
            | LayoutLocation::Transformation(_)
            | LayoutLocation::BindingCollapse { .. },
        ) => return None,
        SortSite::SeedAdapter { stratum, .. } | SortSite::BindingExport { stratum, .. } => {
            (stratum, false)
        }
        SortSite::BindingReduction { stratum, .. } => (stratum, true),
        SortSite::ContributorAdapter { stratum, .. } | SortSite::BindingInput { stratum, .. } => {
            (stratum, unioned_in_loop(producer, stratum))
        }
    };
    Some(PhaseScope { stratum, in_loop })
}

/// Returns the order sweeps visit the plan in: the loaded inputs, then
/// each stratum's steps in the order they run, each step's inputs before
/// its join direction and its output. The collapses of a loop come before
/// the loop's steps, which read them; those of a stratum without a loop
/// come after its steps. `sources` holds what is at each location.
#[must_use]
fn traversal_order(
    plan: &[StratumPlanner],
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
) -> Vec<VisitTarget> {
    let mut order: Vec<VisitTarget> = sources
        .keys()
        .filter(|location| match location {
            LayoutLocation::Input(_) => true,
            LayoutLocation::Transformation(_)
            | LayoutLocation::TransformationInput { .. }
            | LayoutLocation::BindingCollapse { .. } => false,
        })
        .map(|&location| VisitTarget::Layout(location))
        .collect();
    let strata = plan.iter().enumerate();
    for (stratum, planned) in strata {
        let collapses = planned.relation_bindings().keys().map(|&relation| {
            VisitTarget::Layout(LayoutLocation::BindingCollapse { stratum, relation })
        });
        let scopes = [
            (
                StepScope::Static,
                planned.non_recursive_static_transformations(),
            ),
            (
                StepScope::NonStatic,
                planned.non_recursive_non_static_transformations(),
            ),
            (StepScope::Recursive, planned.recursive_transformations()),
        ];
        for (scope, steps) in scopes {
            if scope == StepScope::Recursive && planned.is_recursive() {
                // A loop no relation leaves is not computed, so it has no
                // cost terms to visit.
                if planned.recursion_leave_bindings().next().is_none() {
                    continue;
                }
                order.extend(collapses.clone());
            }
            let steps = steps.iter().enumerate();
            for (index, step) in steps {
                let location = StepLocation {
                    stratum,
                    scope,
                    index,
                };
                // A map reads its producer as it is; any other step
                // selects a layout for each input.
                if !step.is_map() {
                    let inputs = if step.is_unary() { 1 } else { 2 };
                    order.extend((0..inputs).map(|input| {
                        VisitTarget::Layout(LayoutLocation::TransformationInput {
                            step: location,
                            input,
                        })
                    }));
                }
                if step.operation().is_join() {
                    order.push(VisitTarget::Join(location));
                }
                order.push(VisitTarget::Layout(LayoutLocation::Transformation(
                    location,
                )));
            }
        }
        if !planned.is_recursive() {
            order.extend(collapses);
        }
    }
    order
}

/// Returns, for each target, the positions in `order` of the visits that
/// change it. An order that others follow is changed at the location of
/// each of them, so it has several.
#[must_use]
fn visit_positions(
    order: &[VisitTarget],
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
) -> BTreeMap<Target, Vec<usize>> {
    let mut positions = BTreeMap::<Target, Vec<usize>>::new();
    let visits = order.iter().copied().enumerate();
    for (position, visit) in visits {
        match visit {
            VisitTarget::Layout(location) => {
                for part in LayoutTarget::at(location) {
                    let target = Target::Layout(part.owner(coupled));
                    positions.entry(target).or_default().push(position);
                }
            }
            VisitTarget::Join(location) => {
                positions
                    .entry(Target::Join(location))
                    .or_default()
                    .push(position);
            }
        }
    }
    positions
}

/// Returns `true` if `source` is the collapse of a choice binding, whose
/// columns keep the order the choice is declared to compare them in.
#[must_use]
fn is_choice_collapse(source: Source<'_>) -> bool {
    matches!(
        source,
        Source::Produced(Producer::BindingCollapse {
            binding: RelationBinding::Choice { .. },
            ..
        })
    )
}

/// Returns the phases of `plan` in the order they are searched, the last
/// stratum first and the inside of a loop before its outside, and, for
/// each target that is ever frozen, the first phase it is frozen in.
///
/// Frozen from the start are the orders of a choice collapse and every
/// order of at most one column. Every other target a phase reads or emits
/// is frozen for the phases after it: they build on what it selected.
///
/// `costs` are the plan's terms and `mappings` what each depends on;
/// `sources` holds what is at each location, `coupled` the orders that
/// follow another, and `order` is the [`traversal_order`].
///
/// # Errors
///
/// Returns an internal error when a term of `costs` belongs to no phase.
fn prepare_phases<'plan>(
    plan: &[StratumPlanner],
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
    costs: &[CostTerm<'plan>],
    mappings: &[Mapping],
    order: &[VisitTarget],
) -> Result<(Vec<Phase<'plan>>, BTreeMap<Target, usize>), PlanError> {
    let mut frozen_from = BTreeMap::new();
    for (&location, &source) in sources {
        let (key_width, value_width) = source.arity();
        let parts = LayoutTarget::at(location)
            .into_iter()
            .zip([key_width, value_width]);
        for (target, width) in parts {
            if is_choice_collapse(source) || width <= 1 {
                frozen_from.insert(Target::Layout(target.owner(coupled)), 0);
            }
        }
    }

    let mut terms_of = BTreeMap::<PhaseScope, PhaseTerms<'_>>::new();
    let terms = costs.iter().zip(mappings).enumerate();
    for (position, (term, mapping)) in terms {
        // Leaving the term out would search and compare scores that miss
        // a part of what the plan sorts.
        let scope = term_scope(plan, term).ok_or_else(|| {
            PlanError::internal(format!(
                "the cost term at {:?}, with {} inputs, belongs to no phase of the layout search",
                term.site,
                term.inputs.len()
            ))
        })?;
        let phase = terms_of.entry(scope).or_default();
        phase.costs.push(term.clone());
        for &target in &mapping.inputs {
            phase.readers.entry(target).or_default().push(position);
        }
        for &target in &mapping.outputs {
            phase.emitters.entry(target).or_default().push(position);
        }
    }

    let positions = visit_positions(order, coupled);
    let mut phases = Vec::new();
    let scopes = (0..plan.len())
        .rev()
        .flat_map(|stratum| [true, false].map(|in_loop| PhaseScope { stratum, in_loop }));
    for scope in scopes {
        let Some(terms) = terms_of.remove(&scope) else {
            continue;
        };
        let sweeps = [
            (Neighbor::Downstream, &terms.readers),
            (Neighbor::Upstream, &terms.emitters),
        ]
        .map(|(neighbor, by_target)| {
            let mut by_position = BTreeMap::<usize, Vec<usize>>::new();
            for (target, neighbors) in by_target {
                // Everything frozen so far is frozen for this phase.
                if frozen_from.contains_key(target) {
                    continue;
                }
                let visits = positions.get(target).into_iter().flatten();
                for &position in visits {
                    by_position.entry(position).or_default().extend(neighbors);
                }
            }
            let mut visits: Vec<Visit> = by_position
                .into_iter()
                .map(|(position, mut neighbors)| {
                    // A term next to both parts of a layout is listed for
                    // each of them.
                    neighbors.sort_unstable();
                    neighbors.dedup();
                    Visit {
                        target: order[position],
                        neighbors,
                    }
                })
                .collect();
            match neighbor {
                // A request of a reader travels against the plan's order.
                Neighbor::Downstream => visits.reverse(),
                Neighbor::Upstream => {}
            }
            Sweep { neighbor, visits }
        });
        let index = phases.len();
        phases.push(Phase {
            index,
            scope,
            costs: terms.costs,
            sweeps,
        });
        let interface = terms.readers.into_keys().chain(terms.emitters.into_keys());
        for target in interface {
            // The phase itself may still change what it reads and emits.
            frozen_from.entry(target).or_insert(index + 1);
        }
    }
    Ok((phases, frozen_from))
}

/// Returns the orders a random start shuffles: each order that follows no
/// other, has more than one column, and is not that of a choice collapse.
/// `sources` holds what is at each location and `coupled` the orders that
/// follow another.
#[must_use]
fn random_targets(
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
) -> Vec<LayoutTarget> {
    let mut targets = BTreeSet::new();
    for (&location, &source) in sources {
        if is_choice_collapse(source) {
            continue;
        }
        let (key_width, value_width) = source.arity();
        let parts = LayoutTarget::at(location)
            .into_iter()
            .zip([key_width, value_width]);
        for (target, width) in parts {
            // An order that follows another has the width of the one it
            // follows, so the test holds for both.
            if width > 1 {
                targets.insert(target.owner(coupled));
            }
        }
    }
    targets.into_iter().collect()
}

// =============================================================================
// PhaseSearch
// =============================================================================

/// What the search of a phase ends with.
#[derive(Debug)]
struct Candidate {
    choice: LayoutAssignment,
    /// The score of the phase's terms under `choice`.
    cost: u128,
}

/// The search of one phase.
#[derive(Debug)]
struct PhaseSearch<'search, 'plan> {
    sources: &'search BTreeMap<LayoutLocation, Source<'plan>>,
    coupled: &'search BTreeMap<LayoutTarget, LayoutTarget>,
    /// The plan's terms, which the visits of `phase` name by position.
    costs: &'search [CostTerm<'plan>],
    phase: &'search Phase<'plan>,
    frozen_from: &'search BTreeMap<Target, usize>,
}

impl PhaseSearch<'_, '_> {
    /// Turns `join` in `choice` to the side its `term` scores lower with,
    /// unless it is frozen. On a tie it is turned to the other side than
    /// it had, so that later visits align with an order the search has not
    /// tried.
    ///
    /// Returns `None`, leaving `choice` as it was, when a side has no
    /// score.
    #[must_use]
    fn choose_join_direction(
        &self,
        join: StepLocation,
        term: &CostTerm<'_>,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Option<()> {
        if self.phase.is_frozen(Target::Join(join), self.frozen_from) {
            return Some(());
        }
        let objective = std::slice::from_ref(term);
        let score = evaluator.score(objective, choice)?;
        flip_join(choice, join);
        let flipped = evaluator.score(objective, choice);
        if flipped.is_none_or(|flipped| flipped > score) {
            flip_join(choice, join);
        }
        flipped.map(|_| ())
    }

    /// Makes one visit of a sweep that asks the terms on the `neighbor`
    /// side. A join is turned as [`Self::choose_join_direction`] says. A
    /// layout is aligned with the request of each neighbor in turn, the
    /// neighbor that scores lowest before the visit first: a later request
    /// moves its columns ahead of an earlier one's, so the neighbor that
    /// costs most decides where they disagree. Frozen parts stay.
    ///
    /// Returns `Ok(None)` when a term has no score under `choice`.
    ///
    /// # Errors
    ///
    /// Returns an internal error when a join is visited with another
    /// number of terms than its own one, a visit names a term the plan
    /// does not have, or an alignment fails.
    fn visit(
        &self,
        visit: &Visit,
        neighbor: Neighbor,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Result<Option<()>, PlanError> {
        let mut terms = Vec::with_capacity(visit.neighbors.len());
        for &position in &visit.neighbors {
            let term = self.costs.get(position).ok_or_else(|| {
                PlanError::internal(format!(
                    "a layout search visit names cost term {position}, but the plan has {}",
                    self.costs.len()
                ))
            })?;
            terms.push(term);
        }
        let location = match visit.target {
            VisitTarget::Layout(location) => location,
            VisitTarget::Join(join) => {
                let &[term] = terms.as_slice() else {
                    return Err(PlanError::internal(format!(
                        "the join at {join} is visited with {} cost terms, not its own one",
                        terms.len()
                    )));
                };
                return Ok(self.choose_join_direction(join, term, choice, evaluator));
            }
        };
        let mut ranked = Vec::with_capacity(terms.len());
        for term in terms {
            let Some(score) = evaluator.score(std::slice::from_ref(term), choice) else {
                return Ok(None);
            };
            ranked.push((score, term));
        }
        // The sort is stable, so neighbors that score alike keep the
        // plan's order.
        ranked.sort_by_key(|&(score, _)| score);
        for (_, term) in ranked {
            let Some(requested) = neighbor.requested_slots(term, choice) else {
                continue;
            };
            for part in LayoutTarget::at(location) {
                let owner = Target::Layout(part.owner(self.coupled));
                if !self.phase.is_frozen(owner, self.frozen_from) {
                    part.align(choice, self.sources, self.coupled, &requested)?;
                }
            }
        }
        Ok(Some(()))
    }

    /// Runs the phase's two sweeps from `choice` and returns what they end
    /// with. The phase is scored once, after the last visit.
    ///
    /// Returns `Ok(None)` when a term has no score along the way.
    ///
    /// # Errors
    ///
    /// Returns the internal error of a visit that fails.
    fn run(
        &self,
        mut choice: LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Result<Option<Candidate>, PlanError> {
        for sweep in &self.phase.sweeps {
            for visit in &sweep.visits {
                let visited = self.visit(visit, sweep.neighbor, &mut choice, evaluator)?;
                if visited.is_none() {
                    return Ok(None);
                }
            }
        }
        let Some(cost) = evaluator.score(&self.phase.costs, &choice) else {
            return Ok(None);
        };
        debug!(
            stratum = self.phase.scope.stratum,
            in_loop = self.phase.scope.in_loop,
            cost,
            "searched a layout phase"
        );
        Ok(Some(Candidate { choice, cost }))
    }
}

// =============================================================================
// optimize
// =============================================================================

/// Returns the assignment the search selects for `plan`, whose cost terms
/// are `costs`: the one of the epoch with the lowest [`Priority`], or the
/// empty assignment, which keeps the plan's own layouts, when no epoch is
/// strictly lower than it. The search stops early once nothing is left to
/// sort, and keeps what it has found when a term has no score.
///
/// # Errors
///
/// Returns an internal error when a term of `costs` belongs to no phase,
/// an alignment names a location no term of `costs` reads or emits, or a
/// visit does not fit its terms.
pub(super) fn optimize(
    plan: &[StratumPlanner],
    costs: &[CostTerm<'_>],
) -> Result<LayoutAssignment, PlanError> {
    let sources = layout_sources(costs);
    let coupled = coupled_targets(costs);
    let mappings: Vec<Mapping> = costs
        .iter()
        .map(|cost| Mapping::new(cost, &coupled))
        .collect();
    let order = traversal_order(plan, &sources);
    let (phases, frozen_from) = prepare_phases(plan, &sources, &coupled, costs, &mappings, &order)?;
    let targets = random_targets(&sources, &coupled);

    let mut evaluator = CostEvaluator::default();
    let mut best = LayoutAssignment::default();
    let mut baseline = Some(Priority::default());
    for phase in &phases {
        let cost = evaluator.score(&phase.costs, &best);
        baseline = baseline
            .zip(cost)
            .and_then(|(priority, cost)| priority.with_phase(phase.scope.in_loop, cost));
    }
    let Some(baseline) = baseline else {
        return Ok(best);
    };
    let mut best_priority = baseline;

    let mut shuffler = Shuffler { state: SEED };
    for epoch in 0..EPOCHS {
        if best_priority == Priority::default() {
            break;
        }
        let mut choice = LayoutAssignment::default();
        for &target in &targets {
            let mut order = target.order(&choice, &sources)?;
            shuffler.shuffle(&mut order);
            target.set_order(&mut choice, &sources, &coupled, &order)?;
        }
        let mut priority = Priority::default();
        for phase in &phases {
            let search = PhaseSearch {
                sources: &sources,
                coupled: &coupled,
                costs,
                phase,
                frozen_from: &frozen_from,
            };
            let Some(candidate) = search.run(choice, &mut evaluator)? else {
                return Ok(best);
            };
            let Some(with_phase) = priority.with_phase(phase.scope.in_loop, candidate.cost) else {
                return Ok(best);
            };
            choice = candidate.choice;
            priority = with_phase;
        }
        if priority < best_priority {
            best = choice;
            best_priority = priority;
        }
        debug!(
            epoch,
            ?best_priority,
            evaluations = evaluator.evaluations,
            "finished a layout search epoch"
        );
    }
    debug!(
        ?baseline,
        ?best_priority,
        evaluations = evaluator.evaluations,
        "selected a layout assignment"
    );
    Ok(best)
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::*;
    use crate::planner::Operation;
    use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
    use crate::planner::program_planner::physical_layout::selection::cost::prepare_costs;
    use crate::planner::program_planner::physical_layout::selection::direct_mapping::LayoutPart;
    use crate::test_harness::planned;

    const JOINS: &[Operation] = &[Operation::JoinToRow, Operation::JoinToKv];

    /// Returns `true` if `cost` is the term of a step with one of
    /// `operations`.
    fn emits(cost: &CostTerm<'_>, operations: &[Operation]) -> bool {
        matches!(
            cost.output,
            Source::Produced(Producer::Transformation { step, .. })
                if operations.contains(&step.operation())
        )
    }

    /// Returns `true` if `cost` reads the loaded input `relation` alone and
    /// emits a collection of `arity`.
    fn reads_input(cost: &CostTerm<'_>, relation: u64, arity: (usize, usize)) -> bool {
        matches!(
            cost.inputs.as_slice(),
            [Source::Produced(Producer::Input { relation: read, .. })] if *read == relation
        ) && cost.output.arity() == arity
    }

    /// A phase of stratum 0, outside its loop, that is scored by `costs`
    /// and makes `visits` in its first sweep.
    fn phase_of<'plan>(costs: &[CostTerm<'plan>], visits: Vec<Visit>) -> Phase<'plan> {
        Phase {
            index: 0,
            scope: PhaseScope {
                stratum: 0,
                in_loop: false,
            },
            costs: costs.to_vec(),
            sweeps: [
                Sweep {
                    neighbor: Neighbor::Downstream,
                    visits,
                },
                Sweep {
                    neighbor: Neighbor::Upstream,
                    visits: Vec::new(),
                },
            ],
        }
    }

    // --- Shuffler ---

    /// The first value is the one the reference implementation gives for a
    /// zero seed.
    #[test]
    fn the_generator_follows_splitmix64() {
        let mut shuffler = Shuffler { state: 0 };

        assert_eq!(shuffler.next_value(), 0xE220_A839_7B1D_CDAF);
    }

    /// Selected layouts follow from this order, so it must not change.
    #[test]
    fn a_seed_shuffles_the_same_way_every_time() {
        let mut shuffler = Shuffler { state: SEED };
        let mut items = [0, 1, 2, 3, 4, 5];

        shuffler.shuffle(&mut items);

        assert_eq!(items, [4, 2, 5, 3, 0, 1]);
    }

    // Cases: items.
    #[rstest]
    #[case::none(&[])]
    #[case::one(&[4])]
    fn shuffling_fewer_than_two_items_leaves_them(#[case] items: &[usize]) {
        let mut shuffled = items.to_vec();

        Shuffler { state: SEED }.shuffle(&mut shuffled);

        assert_eq!(shuffled, items);
    }

    // --- Priority ---

    // Cases: lower (in loops, outside loops), higher (in loops, outside
    // loops).
    #[rstest]
    #[case::loops_outrank_the_rest((4, 90), (5, 10))]
    #[case::the_rest_breaks_a_tie((5, 9), (5, 10))]
    fn an_assignment_is_better_for_costing_less_in_loops_first(
        #[case] lower: (u128, u128),
        #[case] higher: (u128, u128),
    ) {
        let priority = |(in_loops, outside_loops)| Priority {
            in_loops,
            outside_loops,
        };

        assert!(priority(lower) < priority(higher));
    }

    #[test]
    fn a_priority_sums_its_phases_by_whether_they_run_in_a_loop() {
        let priority = Priority::default()
            .with_phase(/* in_loop */ true, 3)
            .and_then(|priority| priority.with_phase(/* in_loop */ false, 5))
            .and_then(|priority| priority.with_phase(/* in_loop */ true, 7));

        assert_eq!(
            priority,
            Some(Priority {
                in_loops: 10,
                outside_loops: 5
            })
        );
    }

    // Cases: phase runs in a loop.
    #[rstest]
    #[case::in_loop(true)]
    #[case::outside(false)]
    fn a_priority_that_overflows_is_none(#[case] in_loop: bool) {
        let full = Priority {
            in_loops: u128::MAX,
            outside_loops: u128::MAX,
        };

        assert_eq!(full.with_phase(in_loop, 1), None);
    }

    // --- Phases ---

    #[test]
    fn a_seed_and_its_adapter_run_outside_the_loop_their_contributor_runs_in() {
        let (program, plan) = planned(
            ".decl Arc(a:int32,b:int32)\n.input Arc\n\
             .decl Reach(a:int32,b:int32)\n.printsize Reach\n\
             Reach(a,b) :- Arc(a,b).\n\
             Reach(a,b) :- Reach(a,c), Arc(c,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let stratum = plan
            .strata()
            .iter()
            .position(StratumPlanner::is_recursive)
            .unwrap();
        let relation = compute_fp("reach");
        let scope_of = |site: SortSite| {
            let term = costs.iter().find(|cost| cost.site == site).unwrap();
            term_scope(plan.strata(), term)
        };
        let outside = Some(PhaseScope {
            stratum,
            in_loop: false,
        });
        let inside = Some(PhaseScope {
            stratum,
            in_loop: true,
        });

        let seed = SortSite::BindingInput {
            stratum,
            relation,
            input: 0,
        };
        let contributor = SortSite::BindingInput {
            stratum,
            relation,
            input: 1,
        };
        assert_eq!(scope_of(seed), outside);
        assert_eq!(
            scope_of(SortSite::SeedAdapter { stratum, relation }),
            outside
        );
        assert_eq!(scope_of(contributor), inside);
    }

    /// The join in the loop reads `A`, which the loop feeds back, and `E`,
    /// which is loaded outside it.
    #[test]
    fn an_adapter_of_a_step_in_a_loop_runs_where_what_it_reads_is_produced() {
        let (program, plan) = planned(
            ".decl Seed(k:int32,l:int32) mutable\n.input Seed\n\
             .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
             .decl A(k:int32,l:int32)\n.output A\n\
             A(k,l) :- Seed(k,l).\nA(a,b) :- A(k,l), E(k,l,a,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let scope_of_adapter_reading = |arity: (usize, usize)| {
            let term = costs
                .iter()
                .find(|term| {
                    matches!(
                        term.site,
                        SortSite::InputAdapter(LayoutLocation::TransformationInput { step, .. })
                            if step.scope == StepScope::Recursive
                    ) && term.inputs[0].arity() == arity
                })
                .unwrap();
            term_scope(plan.strata(), term).map(|scope| scope.in_loop)
        };

        assert_eq!(scope_of_adapter_reading((2, 2)), Some(false));
        assert_eq!(scope_of_adapter_reading((2, 0)), Some(true));
    }

    /// `Cand` is read by the choice binding `Pick` and by `Copy`.
    #[test]
    fn a_choice_collapse_is_frozen_from_the_start_and_its_producer_is_not() {
        let (program, plan) = planned(
            ".decl Cand(k:int32,a:int32,b:int32)\n.input Cand\n\
             .decl Pick(k:int32,a:int32,b:int32) choice-domain b\n.printsize Pick\n\
             .decl Copy(k:int32,a:int32,b:int32)\n.printsize Copy\n\
             Pick(k,a,b) :- Cand(k,a,b).\nCopy(k,a,b) :- Cand(k,a,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let sources = layout_sources(&costs);
        let coupled = coupled_targets(&costs);
        let adapter = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::ContributorAdapter { .. })
                    && is_choice_collapse(sources[&cost.output.layout().unwrap()])
            })
            .unwrap();
        let collapse = adapter.output.layout().unwrap();
        let producer = adapter.inputs[0].layout().unwrap();
        let mappings: Vec<_> = costs
            .iter()
            .map(|cost| Mapping::new(cost, &coupled))
            .collect();
        let order = traversal_order(plan.strata(), &sources);

        let (_, frozen_from) =
            prepare_phases(plan.strata(), &sources, &coupled, &costs, &mappings, &order).unwrap();

        let first_phase = |location, part| {
            frozen_from
                .get(&Target::Layout(LayoutTarget { location, part }))
                .copied()
        };
        assert_eq!(first_phase(collapse, LayoutPart::Key), Some(0));
        assert_eq!(first_phase(collapse, LayoutPart::Value), Some(0));
        assert_eq!(first_phase(producer, LayoutPart::Value), Some(1));
    }

    #[test]
    fn a_term_that_belongs_to_no_phase_is_an_internal_error() {
        let (program, plan) = planned(
            ".decl L(k:int32,a:int32)\n.input L\n\
             .decl R(k:int32,b:int32)\n.input R\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- L(k,a), R(k,b).",
        );
        let mut costs = prepare_costs(plan.strata(), &program).unwrap();
        // No plan adapts the input of a step anywhere but at that input.
        costs[0].site = SortSite::InputAdapter(LayoutLocation::Input(7));
        let sources = layout_sources(&costs);
        let coupled = coupled_targets(&costs);
        let mappings: Vec<_> = costs
            .iter()
            .map(|cost| Mapping::new(cost, &coupled))
            .collect();
        let order = traversal_order(plan.strata(), &sources);

        let error = prepare_phases(plan.strata(), &sources, &coupled, &costs, &mappings, &order)
            .unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error.to_string().contains(
                "the cost term at InputAdapter(Input(7)), with 1 inputs, belongs to no phase \
                 of the layout search"
            ),
            "{error}"
        );
    }

    // --- PhaseSearch ---

    // Cases: output columns, projection, output order, frozen, swapped,
    // evaluations.
    #[rstest]
    #[case::cheaper("a:int32,b:int32", "a,b", &[1, 0], false, true, 2)]
    #[case::dearer("a:int32,b:int32", "a,b", &[0, 1], false, false, 2)]
    #[case::tied("a:int32", "a", &[0], false, true, 2)]
    #[case::frozen("a:int32,b:int32", "a,b", &[1, 0], true, false, 0)]
    fn a_join_visit_scores_each_direction_once(
        #[case] columns: &str,
        #[case] projection: &str,
        #[case] order: &[usize],
        #[case] frozen: bool,
        #[case] swapped: bool,
        #[case] evaluations: usize,
    ) {
        let (program, plan) = planned(&format!(
            ".decl L(k:int32,a:int32)\n.input L\n\
             .decl R(k:int32,b:int32)\n.input R\n\
             .decl Out({columns})\n.printsize Out\n\
             Out({projection}) :- L(k,a), R(k,b)."
        ));
        let prepared = prepare_costs(plan.strata(), &program).unwrap();
        let term = prepared
            .into_iter()
            .find(|term| emits(term, JOINS))
            .unwrap();
        let SortSite::Transformation(join) = term.site else {
            unreachable!()
        };
        let output = term.output.layout().unwrap();
        let costs = [term];
        let phase = phase_of(&costs, Vec::new());
        let frozen_from = if frozen {
            BTreeMap::from([(Target::Join(join), 0)])
        } else {
            BTreeMap::new()
        };
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            output,
            ColumnOrder::try_new(Vec::new(), order.to_vec()).unwrap(),
        );
        let mut evaluator = CostEvaluator::default();
        let search = PhaseSearch {
            sources: &BTreeMap::new(),
            coupled: &BTreeMap::new(),
            costs: &costs,
            phase: &phase,
            frozen_from: &frozen_from,
        };
        let visit = Visit {
            target: VisitTarget::Join(join),
            neighbors: vec![0],
        };

        let visited = search
            .visit(&visit, Neighbor::Downstream, &mut choice, &mut evaluator)
            .unwrap();

        assert_eq!(visited, Some(()));
        assert_eq!(choice.is_swapped(join), swapped);
        assert_eq!(evaluator.evaluations, evaluations);
    }

    // Cases: terms the join is visited with, message.
    #[rstest]
    #[case::no_term(&[], "is visited with 0 cost terms, not its own one")]
    #[case::two_terms(&[0, 0], "is visited with 2 cost terms, not its own one")]
    #[case::unknown_term(&[5], "names cost term 5, but the plan has 1")]
    fn a_join_visit_that_does_not_fit_its_term_is_an_internal_error(
        #[case] neighbors: &[usize],
        #[case] message: &str,
    ) {
        let (program, plan) = planned(
            ".decl L(k:int32,a:int32)\n.input L\n\
             .decl R(k:int32,b:int32)\n.input R\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- L(k,a), R(k,b).",
        );
        let prepared = prepare_costs(plan.strata(), &program).unwrap();
        let term = prepared
            .into_iter()
            .find(|term| emits(term, JOINS))
            .unwrap();
        let SortSite::Transformation(join) = term.site else {
            unreachable!()
        };
        let costs = [term];
        let phase = phase_of(&costs, Vec::new());
        let search = PhaseSearch {
            sources: &BTreeMap::new(),
            coupled: &BTreeMap::new(),
            costs: &costs,
            phase: &phase,
            frozen_from: &BTreeMap::new(),
        };
        let visit = Visit {
            target: VisitTarget::Join(join),
            neighbors: neighbors.to_vec(),
        };

        let error = search
            .visit(
                &visit,
                Neighbor::Downstream,
                &mut LayoutAssignment::default(),
                &mut CostEvaluator::default(),
            )
            .unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains(message), "{error}");
    }

    /// Three projections read `R`. Aligning `R` with each in turn passes
    /// through an order that scores 8, but the phase ends on the order the
    /// last request leaves and is scored there.
    #[test]
    fn a_phase_is_scored_where_its_sweeps_end_not_at_the_best_state_on_the_way() {
        let (program, plan) = planned(
            ".decl R(a:int32,b:int32,c:int32)\n.input R\n\
             .decl P(a:int32,c:int32)\n.printsize P\n\
             .decl Q(c:int32,b:int32)\n.printsize Q\n\
             .decl S(a:int32,b:int32)\n.printsize S\n\
             P(a,c) :- R(a,_,c).\nQ(c,b) :- R(_,b,c).\nS(a,b) :- R(a,b,_).",
        );
        let relation = compute_fp("r");
        let input = LayoutLocation::Input(relation);
        let costs: Vec<_> = prepare_costs(plan.strata(), &program)
            .unwrap()
            .into_iter()
            .filter(|cost| reads_input(cost, relation, (0, 2)))
            .collect();
        assert_eq!(costs.len(), 3, "one projection for each of P, Q and S");
        let sources = layout_sources(&costs);
        let coupled = coupled_targets(&costs);
        let phase = phase_of(
            &costs,
            vec![Visit {
                target: VisitTarget::Layout(input),
                neighbors: vec![0, 1, 2],
            }],
        );
        let search = PhaseSearch {
            sources: &sources,
            coupled: &coupled,
            costs: &costs,
            phase: &phase,
            frozen_from: &BTreeMap::new(),
        };
        let mut on_the_way = LayoutAssignment::default();
        on_the_way.layouts.insert(
            input,
            ColumnOrder::try_new(Vec::new(), vec![0, 2, 1]).unwrap(),
        );
        assert_eq!(CostEvaluator::default().score(&costs, &on_the_way), Some(8));

        let mut evaluator = CostEvaluator::default();
        let candidate = search
            .run(LayoutAssignment::default(), &mut evaluator)
            .unwrap()
            .unwrap();

        assert_eq!(candidate.choice.layout(input, (0, 3)).value(), [2, 1, 0]);
        assert_eq!(candidate.cost, 14);
        assert_eq!(evaluator.evaluations, 4);
    }

    /// One visit, so no later sweep can align the key and the value apart.
    // Cases: key frozen, expected key order.
    #[rstest]
    #[case::both_parts(false, &[1, 0])]
    #[case::frozen_key(true, &[0, 1])]
    fn a_layout_visit_aligns_both_unfrozen_parts_with_one_request(
        #[case] freeze_key: bool,
        #[case] expected_key: &[usize],
    ) {
        let (program, plan) = planned(
            ".decl L(k:int32,l:int32,a:int32,b:int32)\n.input L\n\
             .decl R(k:int32,l:int32)\n.input R\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- L(k,l,a,b), R(k,l).",
        );
        let relation = compute_fp("l");
        let input = LayoutLocation::Input(relation);
        let prepared = prepare_costs(plan.strata(), &program).unwrap();
        let cost = prepared
            .into_iter()
            .find(|cost| reads_input(cost, relation, (2, 2)))
            .unwrap();
        let costs = [cost];
        let output = costs[0].output.layout().unwrap();
        let sources = layout_sources(&costs);
        let coupled = coupled_targets(&costs);
        let frozen_from = if freeze_key {
            BTreeMap::from([(
                Target::Layout(LayoutTarget {
                    location: output,
                    part: LayoutPart::Key,
                }),
                0,
            )])
        } else {
            BTreeMap::new()
        };
        let phase = phase_of(&costs, Vec::new());
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            input,
            ColumnOrder::try_new(Vec::new(), vec![1, 0, 3, 2]).unwrap(),
        );
        let search = PhaseSearch {
            sources: &sources,
            coupled: &coupled,
            costs: &costs,
            phase: &phase,
            frozen_from: &frozen_from,
        };
        let visit = Visit {
            target: VisitTarget::Layout(output),
            neighbors: vec![0],
        };

        search
            .visit(
                &visit,
                Neighbor::Upstream,
                &mut choice,
                &mut CostEvaluator::default(),
            )
            .unwrap();

        let mut expected = LayoutAssignment::default();
        expected.layouts.insert(
            input,
            ColumnOrder::try_new(Vec::new(), vec![1, 0, 3, 2]).unwrap(),
        );
        expected.layouts.insert(
            output,
            ColumnOrder::try_new(expected_key.to_vec(), vec![1, 0]).unwrap(),
        );
        assert_eq!(choice, expected);
    }

    // --- optimize ---

    #[test]
    fn a_plan_with_nothing_to_sort_keeps_its_layouts() {
        let (program, plan) = planned(
            ".decl Edge(a:int32,b:int32)\n.input Edge\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- Edge(a,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();

        let choice = optimize(plan.strata(), &costs).unwrap();

        assert_eq!(choice, LayoutAssignment::default());
    }

    #[test]
    fn the_search_keeps_the_declared_order_of_a_choice_collapse() {
        let (program, plan) = planned(
            ".decl Cand(k:int32,a:int32,b:int32)\n.input Cand\n\
             .decl Pick(k:int32,a:int32,b:int32) choice-domain b\n.printsize Pick\n\
             .decl Copy(k:int32,a:int32,b:int32)\n.printsize Copy\n\
             Pick(k,a,b) :- Cand(k,a,b).\nCopy(k,a,b) :- Cand(k,a,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let sources = layout_sources(&costs);
        let collapse = sources
            .iter()
            .find(|&(_, &source)| is_choice_collapse(source))
            .map(|(&location, _)| location)
            .unwrap();

        let choice = optimize(plan.strata(), &costs).unwrap();

        assert_eq!(choice.layouts.get(&collapse), None);
    }

    // Cases: source.
    #[rstest]
    #[case::recursive_feedback(
        ".decl Arc(a:int32,b:int32)\n.input Arc\n\
         .decl Reach(a:int32,b:int32)\n.printsize Reach\n\
         Reach(a,b) :- Arc(a,b).\n\
         Reach(a,b) :- Reach(a,c), Arc(c,b)."
    )]
    #[case::shared_heads_and_composite_keys(
        ".decl A(k:int32,l:int32,a:int32)\n.input A\n\
         .decl B(k:int32,l:int32,b:int32)\n.input B\n\
         .decl V(a:int32,b:int32,k:int32,l:int32)\n.printsize V\n\
         .decl W(a:int32,b:int32,k:int32,l:int32)\n.printsize W\n\
         V(a,b,k,l) :- A(k,l,a), B(k,l,b).\n\
         W(a,b,k,l) :- B(k,l,b), A(k,l,a)."
    )]
    fn the_search_selects_layouts_whose_join_inputs_share_a_key_order(#[case] source: &str) {
        let (program, plan) = planned(source);
        let costs = prepare_costs(plan.strata(), &program).unwrap();

        let choice = optimize(plan.strata(), &costs).unwrap();

        assert!(
            !choice.layouts.is_empty(),
            "the join has an order that scores lower than the planned one"
        );
        let joins = costs.iter().filter(|cost| emits(cost, JOINS));
        for join in joins {
            let [left, right] = [join.inputs[0], join.inputs[1]]
                .map(|input| choice.layout(input.layout().unwrap(), input.arity()));
            assert_eq!(left.key(), right.key());
        }
    }

    #[test]
    fn the_search_selects_an_assignment_that_scores_lower_than_the_plan() {
        let (program, plan) = planned(
            ".decl A(k:int32,l:int32,a:int32)\n.input A\n\
             .decl B(k:int32,l:int32,b:int32)\n.input B\n\
             .decl V(a:int32,b:int32,k:int32,l:int32)\n.printsize V\n\
             V(a,b,k,l) :- A(k,l,a), B(k,l,b).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();

        let choice = optimize(plan.strata(), &costs).unwrap();

        let mut evaluator = CostEvaluator::default();
        let planned_score = evaluator.score(&costs, &LayoutAssignment::default());
        let selected_score = evaluator.score(&costs, &choice);
        assert_eq!((planned_score, selected_score), (Some(36), Some(0)));
    }
}
