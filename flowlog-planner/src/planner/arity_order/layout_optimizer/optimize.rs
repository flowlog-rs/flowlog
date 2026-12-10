//! Random key/value restarts and two alignment sweeps per phase. Each visit
//! applies neighbor requests from lowest to highest cost; recording retains
//! the best whole-phase state rather than only the final alignment.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use rand::SeedableRng;
use rand::rngs::SmallRng;
use rand::seq::SliceRandom;
use tracing::debug;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::layout_plan::StepScope;
use super::Source;
use super::calc_cost::CostEvaluator;
use super::calc_cost::CostTerm;
use super::conversion_cost::SortSite;
use super::direct_mapping::LayoutPart;
use super::direct_mapping::LayoutTarget;
use super::direct_mapping::Mapping;
use super::direct_mapping::Neighbor;
use super::direct_mapping::Target;
use super::direct_mapping::coupled_targets;
use super::direct_mapping::flip_join;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;

// These inherited caps are arbitrary, not tuned to this implementation.
// Increasing them trades planner time for more chances to improve the layout;
// decreasing them may retain the baseline. Work counts each conversion's
// squared field bound, including every local and whole-phase score.
const EPOCHS: usize = 32;
const WORK_BUDGET: usize = 100_000_000;

/// A layout visit changes both unfrozen parts using the same request.
/// Key/value owners remain separate for coupling and phase freezing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum VisitTarget {
    Layout(LayoutLocation),
    Join(StepLocation),
}

#[derive(Debug)]
struct Visit {
    target: VisitTarget,
    neighbors: Vec<usize>,
}

#[derive(Debug)]
struct Phase<'plan> {
    index: usize,
    stratum: usize,
    recursive: bool,
    costs: Vec<CostTerm<'plan>>,
    visits: [Vec<Visit>; 2],
}

impl Phase<'_> {
    #[must_use]
    fn is_frozen(&self, target: Target, frozen_from: &BTreeMap<Target, usize>) -> bool {
        frozen_from
            .get(&target)
            .is_some_and(|&first_phase| first_phase <= self.index)
    }
}

#[derive(Default)]
struct PhaseIndex<'plan> {
    costs: Vec<CostTerm<'plan>>,
    inputs: BTreeMap<Target, Vec<usize>>,
    outputs: BTreeMap<Target, Vec<usize>>,
}

/// Keeps the original plan on ties or when no complete epoch fits the budget.
/// Returns an internal error if a mapped request violates a native layout.
pub(super) fn optimize(
    plan: &[StratumPlanner],
    costs: &[CostTerm<'_>],
) -> Result<LayoutAssignment, PlanError> {
    let sources: BTreeMap<_, _> = costs
        .iter()
        .flat_map(|cost| {
            cost.inputs
                .iter()
                .copied()
                .chain(std::iter::once(cost.output))
        })
        .filter_map(|source| source.layout().map(|location| (location, source)))
        .collect();
    let coupled = coupled_targets(costs);
    let mappings: Vec<_> = costs
        .iter()
        .map(|cost| Mapping::new(cost, &coupled))
        .collect();
    let order = traversal_order(plan, &sources, &coupled);
    let (phases, frozen_from) = prepare_phases(plan, &sources, &coupled, costs, &mappings, &order);
    let targets = random_targets(&sources, &coupled);
    let mut evaluator = CostEvaluator::new(WORK_BUDGET);
    let mut best = LayoutAssignment::default();
    let baseline: Option<Vec<_>> = phases
        .iter()
        .map(|phase| evaluator.score(&phase.costs, &best))
        .collect();
    let Some(mut best_priority) = baseline else {
        return Ok(best);
    };
    let baseline = best_priority.clone();
    let mut random = SmallRng::seed_from_u64(0);
    for epoch in 0..EPOCHS {
        if !evaluator.has_budget() || best_priority.iter().all(|&cost| cost == 0) {
            break;
        }
        let mut choice = LayoutAssignment::default();
        for &target in &targets {
            let mut order = target.order(&choice, &sources)?;
            order.shuffle(&mut random);
            target.set_order(&mut choice, &sources, &coupled, &order)?;
        }
        let mut priority = Vec::with_capacity(phases.len());
        for phase in &phases {
            let Some(cost) = evaluator.score(&phase.costs, &choice) else {
                break;
            };
            let search = PhaseSearch {
                sources: &sources,
                coupled: &coupled,
                costs,
                mappings: &mappings,
                phase,
                frozen_from: &frozen_from,
                best: Candidate {
                    choice: choice.clone(),
                    cost,
                },
            };
            let Some(candidate) = search.run(choice, &mut evaluator)? else {
                return Ok(best);
            };
            choice = candidate.choice;
            priority.push(candidate.cost);
        }
        if priority.len() != phases.len() {
            break;
        }
        if priority < best_priority {
            best = choice;
            best_priority = priority;
        }
        debug!(
            epoch,
            ?best_priority,
            evaluations = evaluator.evaluations,
            "finished randomized layout epoch"
        );
    }
    debug!(
        ?baseline,
        ?best_priority,
        evaluations = evaluator.evaluations,
        "selected randomized layout candidate"
    );
    Ok(best)
}

/// Prepares downstream-first phases and records where each target first
/// becomes frozen. Recursive work precedes non-recursive work in a stratum.
#[must_use]
fn prepare_phases<'plan>(
    plan: &[StratumPlanner],
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
    costs: &[CostTerm<'plan>],
    mappings: &[Mapping],
    order: &[VisitTarget],
) -> (Vec<Phase<'plan>>, BTreeMap<Target, usize>) {
    let mut phases = Vec::new();
    let mut frozen_from = BTreeMap::new();
    for (&output, &source) in sources {
        let arity = source.arity();
        let choice = matches!(
            source,
            Source::BindingCollapse {
                binding: RelationBinding::Choice { .. },
                ..
            }
        );
        let parts = LayoutTarget::for_output(output)
            .into_iter()
            .zip([arity.0, arity.1]);
        for (target, width) in parts {
            if choice || width <= 1 {
                frozen_from.insert(Target::Layout(target.owner(coupled)), 0);
            }
        }
    }
    let mut indexes = BTreeMap::<_, PhaseIndex<'_>>::new();
    let conversions = costs.iter().enumerate();
    for (cost, term) in conversions {
        let Some(phase) = conversion_phase(plan, term) else {
            continue;
        };
        let index = indexes.entry(phase).or_default();
        index.costs.push(term.clone());
        for &target in &mappings[cost].inputs {
            index.inputs.entry(target).or_default().push(cost);
        }
        for &target in &mappings[cost].outputs {
            index.outputs.entry(target).or_default().push(cost);
        }
    }

    let reverse_strata = (0..plan.len()).rev();
    for stratum in reverse_strata {
        for recursive in [true, false] {
            let Some(index) = indexes.remove(&(stratum, recursive)) else {
                continue;
            };
            let mut visits = [Vec::new(), Vec::new()];
            let passes = visits.iter_mut().enumerate();
            for (pass, sweep) in passes {
                let mut traversal = order.to_vec();
                if pass == 0 {
                    traversal.reverse();
                }
                for target in traversal {
                    let targets: Vec<_> = match target {
                        VisitTarget::Layout(output) => LayoutTarget::for_output(output)
                            .map(|part| Target::Layout(part.owner(coupled)))
                            .to_vec(),
                        VisitTarget::Join(location) => vec![Target::Join(location)],
                    };
                    let by_target = if pass == 0 || matches!(target, VisitTarget::Join(_)) {
                        &index.inputs
                    } else {
                        &index.outputs
                    };
                    let mut neighbors: Vec<_> = targets
                        .into_iter()
                        .filter(|part| !frozen_from.contains_key(part))
                        .filter_map(|part| by_target.get(&part))
                        .flatten()
                        .copied()
                        .collect();
                    // A conversion can match both parts of the same layout.
                    neighbors.sort_unstable();
                    neighbors.dedup();
                    if !neighbors.is_empty() {
                        sweep.push(Visit { target, neighbors });
                    }
                }
            }
            let phase_index = phases.len();
            phases.push(Phase {
                index: phase_index,
                stratum,
                recursive,
                costs: index.costs,
                visits,
            });
            let interface = index.inputs.into_keys().chain(index.outputs.into_keys());
            // A phase can still change its own interface.
            for target in interface {
                frozen_from.entry(target).or_insert(phase_index + 1);
            }
        }
    }
    (phases, frozen_from)
}

/// Identifies a conversion's stratum and whether it runs inside that loop.
/// A seed reads outside the loop even when its producer is an earlier collapse.
#[must_use]
fn conversion_phase(plan: &[StratumPlanner], cost: &CostTerm<'_>) -> Option<(usize, bool)> {
    Some(match cost.site {
        SortSite::Transformation(location) => {
            (location.stratum, location.scope == StepScope::Recursive)
        }
        SortSite::InputAdapter(LayoutLocation::TransformationInput { step, .. }) => {
            (step.stratum, step.scope == StepScope::Recursive)
        }
        SortSite::SeedAdapter { stratum, .. } | SortSite::BindingExport { stratum, .. } => {
            (stratum, false)
        }
        SortSite::BindingReduction { stratum, .. } => (stratum, true),
        SortSite::InputAdapter(LayoutLocation::BindingContributor { stratum, .. })
        | SortSite::BindingInput { stratum, .. } => {
            let inside_loop = match cost.inputs[0].producer_layout() {
                Some(LayoutLocation::Transformation(location)) => {
                    location.stratum == stratum && location.scope == StepScope::Recursive
                }
                Some(LayoutLocation::BindingCollapse { stratum: owner, .. }) => {
                    owner == stratum && plan[stratum].is_recursive()
                }
                Some(
                    LayoutLocation::Input(_)
                    | LayoutLocation::TransformationInput { .. }
                    | LayoutLocation::BindingContributor { .. },
                )
                | None => false,
            };
            (stratum, inside_loop)
        }
        SortSite::InputAdapter(
            LayoutLocation::Input(_)
            | LayoutLocation::Transformation(_)
            | LayoutLocation::BindingCollapse { .. },
        ) => return None,
    })
}

#[derive(Debug)]
struct Candidate {
    choice: LayoutAssignment,
    cost: u128,
}

#[derive(Debug)]
struct PhaseSearch<'search, 'plan> {
    sources: &'search BTreeMap<LayoutLocation, Source<'plan>>,
    coupled: &'search BTreeMap<LayoutTarget, LayoutTarget>,
    costs: &'search [CostTerm<'plan>],
    mappings: &'search [Mapping],
    phase: &'search Phase<'plan>,
    frozen_from: &'search BTreeMap<Target, usize>,
    best: Candidate,
}

impl PhaseSearch<'_, '_> {
    /// Normalizes the relevant unfrozen join directions for one contribution.
    /// Reports a retained flip. Join ties retain their current direction.
    #[must_use]
    fn normalize_join(
        &self,
        cost: usize,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Option<bool> {
        if let Some(join) = self.mappings[cost].join
            && !self.phase.is_frozen(Target::Join(join), self.frozen_from)
        {
            let objective = std::slice::from_ref(&self.costs[cost]);
            let score = evaluator.score(objective, choice)?;
            flip_join(choice, join);
            let flipped = evaluator.score(objective, choice);
            let improved = flipped.is_some_and(|flipped| flipped < score);
            if !improved {
                flip_join(choice, join);
            }
            return flipped.map(|_| improved);
        }
        Some(false)
    }

    /// Records full-phase improvements independently of the local walk.
    #[must_use]
    fn observe(&mut self, choice: &LayoutAssignment, evaluator: &mut CostEvaluator) -> Option<()> {
        let cost = evaluator.score(&self.phase.costs, choice)?;
        if cost < self.best.cost {
            self.best = Candidate {
                choice: choice.clone(),
                cost,
            };
        }
        Some(())
    }

    /// Ranks requests at the initial visit state, then applies low-cost ones
    /// first so higher-cost requests take precedence on conflicts. Returns
    /// `None` when a score cannot be completed and the phase must discard its
    /// current assignment.
    fn visit(
        &mut self,
        visit: &Visit,
        neighbor: Neighbor,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Result<Option<()>, PlanError> {
        let mut neighbors = Vec::with_capacity(visit.neighbors.len());
        for &cost in &visit.neighbors {
            let objective = std::slice::from_ref(&self.costs[cost]);
            let Some(score) = evaluator.score(objective, choice) else {
                return Ok(None);
            };
            neighbors.push((score, cost));
        }
        neighbors.sort_by_key(|&(score, _)| score);
        for (_, cost) in neighbors {
            let Some(flipped) = self.normalize_join(cost, choice, evaluator) else {
                return Ok(None);
            };
            if flipped && self.observe(choice, evaluator).is_none() {
                return Ok(None);
            }
            let mut changed = false;
            match visit.target {
                VisitTarget::Join(location) => {
                    flip_join(choice, location);
                    changed = true;
                }
                VisitTarget::Layout(output) => {
                    let Some(requested) = neighbor.requested_columns(&self.costs[cost], choice)
                    else {
                        continue;
                    };
                    for part in LayoutTarget::for_output(output) {
                        if !self
                            .phase
                            .is_frozen(Target::Layout(part.owner(self.coupled)), self.frozen_from)
                        {
                            changed |=
                                part.align(choice, self.sources, self.coupled, &requested)?;
                        }
                    }
                }
            }
            if !changed {
                continue;
            }
            let Some(flipped) = self.normalize_join(cost, choice, evaluator) else {
                return Ok(None);
            };
            let restored = matches!(visit.target, VisitTarget::Join(join)
                if flipped && self.mappings[cost].join == Some(join));
            if !restored && self.observe(choice, evaluator).is_none() {
                return Ok(None);
            }
        }
        Ok(Some(()))
    }

    fn run(
        mut self,
        mut choice: LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Result<Option<Candidate>, PlanError> {
        let sweeps = [Neighbor::Downstream, Neighbor::Upstream]
            .into_iter()
            .zip(&self.phase.visits);
        for (neighbor, visits) in sweeps {
            for visit in visits {
                if !evaluator.has_budget() {
                    return Ok(None);
                }
                if self
                    .visit(visit, neighbor, &mut choice, evaluator)?
                    .is_none()
                {
                    return Ok(None);
                }
            }
        }
        debug!(
            stratum = self.phase.stratum,
            recursive = self.phase.recursive,
            selected_cost = self.best.cost,
            "finished randomized layout sweeps"
        );
        Ok(Some(self.best))
    }
}

/// Uses native execution order, placing feedback collapses before their loop
/// readers. Feedback is cut only for traversal; it still contributes costs.
#[must_use]
fn traversal_order(
    plan: &[StratumPlanner],
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
) -> Vec<VisitTarget> {
    let mut order = Vec::new();
    let mut seen = BTreeSet::new();
    let mut append = |target| {
        let target = match target {
            VisitTarget::Layout(output) => {
                let owners =
                    LayoutTarget::for_output(output).map(|part| part.owner(coupled).output);
                if owners[0] == owners[1] {
                    VisitTarget::Layout(owners[0])
                } else {
                    VisitTarget::Layout(output)
                }
            }
            VisitTarget::Join(location) => VisitTarget::Join(location),
        };
        if seen.insert(target) {
            order.push(target);
        }
    };
    for &output in sources.keys() {
        if matches!(output, LayoutLocation::Input(_)) {
            append(VisitTarget::Layout(output));
        }
    }
    let strata = plan.iter().enumerate();
    for (stratum, plan) in strata {
        for scope in [
            StepScope::Static,
            StepScope::NonStatic,
            StepScope::Recursive,
        ] {
            if scope == StepScope::Recursive && plan.is_recursive() {
                if plan.recursion_leave_bindings().next().is_none() {
                    continue;
                }
                for &relation in plan.relation_bindings().keys() {
                    append(VisitTarget::Layout(LayoutLocation::BindingCollapse {
                        stratum,
                        relation,
                    }));
                }
            }
            let steps = match scope {
                StepScope::Static => plan.non_recursive_static_transformations(),
                StepScope::NonStatic => plan.non_recursive_non_static_transformations(),
                StepScope::Recursive => plan.recursive_transformations(),
            };
            let steps = steps.iter().enumerate();
            for (position, step) in steps {
                let location = StepLocation {
                    stratum,
                    scope,
                    index: position,
                };
                if !step.is_map() {
                    let inputs = 1 + usize::from(!step.is_unary());
                    for input in 0..inputs {
                        append(VisitTarget::Layout(LayoutLocation::TransformationInput {
                            step: location,
                            input,
                        }));
                    }
                }
                if matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv) {
                    append(VisitTarget::Join(location));
                }
                append(VisitTarget::Layout(LayoutLocation::Transformation(
                    location,
                )));
            }
        }
        if !plan.is_recursive() {
            for &relation in plan.relation_bindings().keys() {
                append(VisitTarget::Layout(LayoutLocation::BindingCollapse {
                    stratum,
                    relation,
                }));
            }
        }
    }
    order
}

/// Returns each independent, nontrivial key/value order once. Coupled consumer
/// inputs follow their owner, and choice bindings keep their declared order.
#[must_use]
fn random_targets(
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
) -> Vec<LayoutTarget> {
    let targets: BTreeSet<_> = sources
        .keys()
        .copied()
        .flat_map(LayoutTarget::for_output)
        .map(|target| target.owner(coupled))
        .collect();
    targets
        .into_iter()
        .filter(|target| {
            let source = sources[&target.output];
            let arity = source.arity();
            let width = match target.part {
                LayoutPart::Key => arity.0,
                LayoutPart::Value => arity.1,
            };
            width > 1
                && !matches!(
                    source,
                    Source::BindingCollapse {
                        binding: RelationBinding::Choice { .. },
                        ..
                    }
                )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::super::calc_cost::prepare_costs;
    use super::*;
    use crate::test_harness::program_planner;

    #[test]
    fn a_zero_cost_plan_keeps_its_original_layouts() {
        let plan = program_planner(
            ".decl Edge(a:int32,b:int32)\n.input Edge\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- Edge(a,b).",
        );
        let edge = compute_fp("edge");
        let inputs = BTreeMap::from([(edge, plan.input_layout(edge).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let choice = optimize(plan.strata(), &costs).unwrap();

        assert_eq!(choice, LayoutAssignment::default());
    }

    /// A single visit exposes its final walk state and the intermediate best,
    /// while the full optimizer returns only the retained best.
    #[test]
    fn a_visit_applies_lower_cost_neighbors_first_and_retains_the_intermediate_best() {
        let plan = program_planner(
            ".decl R(a:int32,b:int32,c:int32)\n.input R\n\
             .decl P(a:int32,c:int32)\n.printsize P\n\
             .decl Q(c:int32,b:int32)\n.printsize Q\n\
             P(a,c) :- R(a,_,c).\nQ(c,b) :- R(_,b,c).",
        );
        let relation = compute_fp("r");
        let input = LayoutLocation::Input(relation);
        let inputs = BTreeMap::from([(relation, plan.input_layout(relation).unwrap().to_vec())]);
        let costs: Vec<_> = prepare_costs(plan.strata(), &inputs)
            .unwrap()
            .into_iter()
            .filter(|cost| {
                matches!(cost.inputs.as_slice(), [Source::Input { relation: source, .. }]
                    if *source == relation)
                    && cost.output.arity() == (0, 2)
            })
            .collect();
        assert_eq!(costs.len(), 2);
        let sources: BTreeMap<_, _> = costs
            .iter()
            .flat_map(|cost| {
                cost.inputs
                    .iter()
                    .copied()
                    .chain(std::iter::once(cost.output))
            })
            .filter_map(|source| source.layout().map(|location| (location, source)))
            .collect();
        let coupled = coupled_targets(&costs);
        let mappings: Vec<_> = costs
            .iter()
            .map(|cost| Mapping::new(cost, &coupled))
            .collect();
        let phase = Phase {
            index: 0,
            stratum: 0,
            recursive: false,
            costs: costs.clone(),
            visits: [Vec::new(), Vec::new()],
        };
        let mut choice = LayoutAssignment::default();
        let mut evaluator = CostEvaluator::new(usize::MAX);
        let neighbor_scores: Vec<_> = costs
            .iter()
            .map(|cost| {
                evaluator
                    .score(std::slice::from_ref(cost), &choice)
                    .unwrap()
            })
            .collect();
        let low = neighbor_scores
            .iter()
            .position(|&score| score == 2)
            .unwrap();
        let high = neighbor_scores
            .iter()
            .position(|&score| score == 8)
            .unwrap();
        let initial_cost = evaluator.score(&phase.costs, &choice).unwrap();
        assert_eq!(initial_cost, 10);
        let mut search = PhaseSearch {
            sources: &sources,
            coupled: &coupled,
            costs: &costs,
            mappings: &mappings,
            phase: &phase,
            frozen_from: &BTreeMap::new(),
            best: Candidate {
                choice: choice.clone(),
                cost: initial_cost,
            },
        };
        let visit = Visit {
            target: VisitTarget::Layout(input),
            neighbors: vec![high, low],
        };

        let completed = search
            .visit(&visit, Neighbor::Downstream, &mut choice, &mut evaluator)
            .unwrap();

        assert_eq!(completed, Some(()));
        assert_eq!(search.best.cost, 6);
        assert_eq!(evaluator.score(&phase.costs, &choice), Some(6));
        assert_eq!(search.best.choice.layout(input, (0, 3)).value(), [0, 2, 1]);
        assert_eq!(choice.layout(input, (0, 3)).value(), [2, 1, 0]);
    }

    /// A single visit isolates the shared request from any later sweep that
    /// could independently align the key and value.
    // Cases: key frozen, expected key order.
    #[rstest]
    #[case::both_parts(false, &[1, 0])]
    #[case::frozen_key(true, &[0, 1])]
    fn a_layout_visit_aligns_both_unfrozen_parts_from_one_request(
        #[case] freeze_key: bool,
        #[case] expected_key: &[usize],
    ) {
        use crate::planner::arity_order::rewrite::LayoutPermutation;

        let plan = program_planner(
            ".decl L(k:int32,l:int32,a:int32,b:int32)\n.input L\n\
             .decl R(k:int32,l:int32)\n.input R\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- L(k,l,a,b), R(k,l).",
        );
        let relation = compute_fp("l");
        let input = LayoutLocation::Input(relation);
        let inputs: BTreeMap<_, _> = [relation, compute_fp("r")]
            .map(|relation| (relation, plan.input_layout(relation).unwrap().to_vec()))
            .into_iter()
            .collect();
        let prepared = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = prepared
            .into_iter()
            .find(|cost| {
                matches!(cost.inputs.as_slice(), [Source::Input { relation: source, .. }]
                    if *source == relation)
                    && cost.output.arity() == (2, 2)
            })
            .unwrap();
        let costs = [cost];
        let output = costs[0].output.layout().unwrap();
        let sources: BTreeMap<_, _> = costs[0]
            .inputs
            .iter()
            .copied()
            .chain(std::iter::once(costs[0].output))
            .map(|source| (source.layout().unwrap(), source))
            .collect();
        let coupled = coupled_targets(&costs);
        let mappings = [Mapping::new(&costs[0], &coupled)];
        let frozen_from = if freeze_key {
            BTreeMap::from([(
                Target::Layout(LayoutTarget {
                    output,
                    part: LayoutPart::Key,
                }),
                0,
            )])
        } else {
            BTreeMap::new()
        };
        let phase = Phase {
            index: 0,
            stratum: 0,
            recursive: false,
            costs: costs.to_vec(),
            visits: [Vec::new(), Vec::new()],
        };
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            input,
            LayoutPermutation::try_new(Vec::new(), vec![1, 0, 3, 2]).unwrap(),
        );
        let mut evaluator = CostEvaluator::new(usize::MAX);
        let initial_cost = evaluator.score(&phase.costs, &choice).unwrap();
        let mut search = PhaseSearch {
            sources: &sources,
            coupled: &coupled,
            costs: &costs,
            mappings: &mappings,
            phase: &phase,
            frozen_from: &frozen_from,
            best: Candidate {
                choice: choice.clone(),
                cost: initial_cost,
            },
        };
        let visit = Visit {
            target: VisitTarget::Layout(output),
            neighbors: vec![0],
        };

        let completed = search
            .visit(&visit, Neighbor::Upstream, &mut choice, &mut evaluator)
            .unwrap();

        assert_eq!(completed, Some(()));
        let aligned = choice.layout(output, (2, 2));
        assert_eq!(aligned.key(), expected_key);
        assert_eq!(aligned.value(), [1, 0]);
        assert_eq!(choice.layout(input, (0, 4)).value(), [1, 0, 3, 2]);
        assert_eq!(search.best.choice.layout(output, (2, 2)), aligned);
    }

    /// Exercises the final visit directly because the full search has a
    /// fixed budget rather than a caller-selected one.
    // Cases: alignment required, complete score budget, phase completed.
    #[rstest]
    #[case::before_ordering(false, 0, false)]
    #[case::identity_exact(false, 1, true)]
    #[case::identity_spare(false, 2, true)]
    #[case::before_alignment_observation(true, 1, false)]
    #[case::alignment_exact(true, 2, true)]
    fn a_phase_finishes_only_when_its_final_visit_is_fully_scored(
        #[case] align_required: bool,
        #[case] scores: usize,
        #[case] completed: bool,
    ) {
        use crate::planner::arity_order::rewrite::LayoutPermutation;

        let plan = program_planner(
            ".decl Edge(a:int32,b:int32)\n.input Edge\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- Edge(a,b).",
        );
        let edge = compute_fp("edge");
        let inputs = BTreeMap::from([(edge, plan.input_layout(edge).unwrap().to_vec())]);
        let prepared = prepare_costs(plan.strata(), &inputs).unwrap();
        let costs = &prepared[..1];
        let sources: BTreeMap<_, _> = costs[0]
            .inputs
            .iter()
            .copied()
            .chain(std::iter::once(costs[0].output))
            .map(|source| (source.layout().unwrap(), source))
            .collect();
        let coupled = coupled_targets(costs);
        let mappings = [Mapping::new(&costs[0], &coupled)];
        let phase = Phase {
            index: 0,
            stratum: 0,
            recursive: false,
            costs: costs.to_vec(),
            visits: [
                Vec::new(),
                vec![Visit {
                    target: VisitTarget::Layout(costs[0].output.layout().unwrap()),
                    neighbors: vec![0],
                }],
            ],
        };
        let mut choice = LayoutAssignment::default();
        if align_required {
            choice.layouts.insert(
                costs[0].output.layout().unwrap(),
                LayoutPermutation::try_new(Vec::new(), vec![1, 0]).unwrap(),
            );
        }
        let initial_cost = CostEvaluator::new(usize::MAX)
            .score(costs, &choice)
            .unwrap();
        let search = PhaseSearch {
            sources: &sources,
            coupled: &coupled,
            costs,
            mappings: &mappings,
            phase: &phase,
            frozen_from: &BTreeMap::new(),
            best: Candidate {
                choice: choice.clone(),
                cost: initial_cost,
            },
        };
        let mut evaluator = CostEvaluator::new(costs[0].work * scores);

        let candidate = search.run(choice, &mut evaluator).unwrap();

        assert_eq!(candidate.is_some(), completed);
        if let Some(candidate) = candidate {
            assert_eq!(candidate.cost, 0);
            assert_eq!(candidate.choice, LayoutAssignment::default());
        }
    }

    #[test]
    fn choice_freezes_its_input_requirement_without_freezing_the_shared_producer() {
        let plan = program_planner(
            ".decl Cand(k:int32,a:int32,b:int32)\n.input Cand\n\
             .decl Pick(k:int32,a:int32,b:int32) choice-domain b\n.printsize Pick\n\
             .decl Copy(k:int32,a:int32,b:int32)\n.printsize Copy\n\
             Pick(k,a,b) :- Cand(k,a,b).\nCopy(k,a,b) :- Cand(k,a,b).",
        );
        let cand = compute_fp("cand");
        let inputs = BTreeMap::from([(cand, plan.input_layout(cand).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let sources: BTreeMap<_, _> = costs
            .iter()
            .flat_map(|cost| {
                cost.inputs
                    .iter()
                    .copied()
                    .chain(std::iter::once(cost.output))
            })
            .filter_map(|source| source.layout().map(|location| (location, source)))
            .collect();
        let coupled = coupled_targets(&costs);
        let input = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::BindingInput { .. })
                    && matches!(
                        cost.output,
                        Source::BindingCollapse {
                            binding: RelationBinding::Choice { .. },
                            ..
                        }
                    )
            })
            .unwrap();
        let collapse = input.output.layout().unwrap();
        let required = input.inputs[0].layout().unwrap();
        let adapter = costs
            .iter()
            .find(|cost| cost.site == SortSite::InputAdapter(required))
            .unwrap();
        let producer = LayoutTarget {
            output: adapter.inputs[0].layout().unwrap(),
            part: LayoutPart::Value,
        };
        let mappings: Vec<_> = costs
            .iter()
            .map(|cost| Mapping::new(cost, &coupled))
            .collect();
        let order = traversal_order(plan.strata(), &sources, &coupled);
        let (phases, frozen_from) =
            prepare_phases(plan.strata(), &sources, &coupled, &costs, &mappings, &order);
        let phase = phases
            .iter()
            .find(|phase| phase.costs.iter().any(|cost| cost.site == input.site))
            .unwrap();
        let targets = LayoutTarget::for_output(required)
            .into_iter()
            .zip(LayoutTarget::for_output(collapse));
        for (dependent, owner) in targets {
            assert_eq!(dependent.owner(&coupled), owner);
            assert!(phase.is_frozen(Target::Layout(owner), &frozen_from));
        }
        assert!(!phase.is_frozen(Target::Layout(producer), &frozen_from));

        let choice = optimize(plan.strata(), &costs).unwrap();
        for output in [collapse, required] {
            assert_eq!(choice.layout(output, (0, 3)).value(), [0, 1, 2]);
        }
    }

    #[test]
    fn an_earlier_identity_collapse_seed_stays_outside_the_feedback_phase() {
        let plan = program_planner(
            ".decl Arc(a:int32,b:int32)\n.input Arc\n\
             .decl Reach(a:int32,b:int32)\n.printsize Reach\n\
             Reach(a,b) :- Arc(a,b).\n\
             Reach(a,b) :- Reach(a,c), Arc(c,b).",
        );
        let arc = compute_fp("arc");
        let reach = compute_fp("reach");
        let inputs = BTreeMap::from([(arc, plan.input_layout(arc).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let sources: BTreeMap<_, _> = costs
            .iter()
            .flat_map(|cost| {
                cost.inputs
                    .iter()
                    .copied()
                    .chain(std::iter::once(cost.output))
            })
            .filter_map(|source| source.layout().map(|location| (location, source)))
            .collect();
        let coupled = coupled_targets(&costs);
        let stratum = plan
            .strata()
            .iter()
            .position(StratumPlanner::is_recursive)
            .unwrap();
        let relation = reach;
        let seed_cost = costs
            .iter()
            .find(|cost| {
                matches!(cost.site,
            SortSite::BindingInput { stratum: owner, relation, input: 0 }
            if owner == stratum && relation == reach)
            })
            .unwrap();
        let Source::BindingCollapse { stratum: owner, .. } = seed_cost.inputs[0] else {
            panic!("the seed reads Reach's earlier identity export");
        };
        assert!(owner < stratum);
        let mappings: Vec<_> = costs
            .iter()
            .map(|cost| Mapping::new(cost, &coupled))
            .collect();
        let order = traversal_order(plan.strata(), &sources, &coupled);
        let (phases, _) =
            prepare_phases(plan.strata(), &sources, &coupled, &costs, &mappings, &order);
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
        let adapter = SortSite::SeedAdapter { stratum, relation };
        let recursive = phases
            .iter()
            .find(|phase| phase.stratum == stratum && phase.recursive)
            .unwrap();
        let recursive: BTreeSet<_> = recursive.costs.iter().map(|cost| cost.site).collect();
        assert!(recursive.contains(&contributor));
        assert!(!recursive.contains(&seed));
        assert!(!recursive.contains(&adapter));
        let outside = phases
            .iter()
            .find(|phase| phase.stratum == stratum && !phase.recursive)
            .unwrap();
        let outside: BTreeSet<_> = outside.costs.iter().map(|cost| cost.site).collect();
        assert!(outside.contains(&seed));
        assert!(outside.contains(&adapter));
        assert!(!outside.contains(&contributor));
    }

    // Cases: source, input relation names.
    #[rstest]
    #[case::recursive_feedback(
        ".decl Arc(a:int32,b:int32)\n.input Arc\n\
         .decl Reach(a:int32,b:int32)\n.printsize Reach\n\
         Reach(a,b) :- Arc(a,b).\n\
         Reach(a,b) :- Reach(a,c), Arc(c,b).",
        &["arc"]
    )]
    #[case::shared_heads_and_composite_keys(
        ".decl A(k:int32,l:int32,a:int32)\n.input A\n\
         .decl B(k:int32,l:int32,b:int32)\n.input B\n\
         .decl V(a:int32,b:int32,k:int32,l:int32)\n.printsize V\n\
         .decl W(a:int32,b:int32,k:int32,l:int32)\n.printsize W\n\
         V(a,b,k,l) :- A(k,l,a), B(k,l,b).\n\
         W(a,b,k,l) :- B(k,l,b), A(k,l,a).",
        &["a", "b"]
    )]
    fn mapped_candidates_keep_join_keys_and_binding_contributors_aligned(
        #[case] source: &str,
        #[case] input_names: &[&str],
    ) {
        let plan = program_planner(source);
        let inputs: BTreeMap<_, _> = input_names
            .iter()
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let choice = optimize(plan.strata(), &costs).unwrap();

        assert!(
            !choice.layouts.is_empty(),
            "the join exposes an alignment gain"
        );
        for cost in &costs {
            let Source::Transformation { step, .. } = cost.output else {
                continue;
            };
            if !matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv) {
                continue;
            }
            let left = cost.inputs[0].layout().unwrap();
            let right = cost.inputs[1].layout().unwrap();
            assert_eq!(
                choice.layout(left, cost.inputs[0].arity()).key(),
                choice.layout(right, cost.inputs[1].arity()).key(),
            );
        }
        for cost in &costs {
            let SortSite::BindingInput { input, .. } = cost.site else {
                continue;
            };
            let Source::BindingCollapse { binding, .. } = cost.output else {
                unreachable!()
            };
            if input == 0 && binding.input_seed().is_some() {
                continue;
            }
            let collapse = cost.output.layout().unwrap();
            let expected = choice.layout(collapse, cost.output.arity());
            let output = cost.inputs[0].layout().unwrap();
            assert_eq!(choice.layout(output, cost.inputs[0].arity()), expected);
        }
    }
}
