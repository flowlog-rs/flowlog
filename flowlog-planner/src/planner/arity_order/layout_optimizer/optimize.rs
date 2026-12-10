//! Random key/value restarts and two alignment sweeps per phase. Each visit
//! applies neighbor requests from lowest to highest cost. Epoch selection
//! scores the result of each completed forward sweep.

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

// More restarts trade planner time for more chances to improve the layout.
const EPOCHS: usize = 32;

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
    hoisted_inputs: BTreeSet<Target>,
}

/// A coupled owner can occur at several positions in the traversal.
fn visit_positions(
    order: &[VisitTarget],
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
) -> BTreeMap<Target, Vec<usize>> {
    let mut positions = BTreeMap::<_, Vec<_>>::new();
    let visits = order.iter().copied().enumerate();
    for (position, visit) in visits {
        match visit {
            VisitTarget::Layout(output) => {
                for part in LayoutTarget::for_output(output) {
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

/// Keeps the best fully scored layout, favoring the original plan on ties.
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
    let mut evaluator = CostEvaluator::default();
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
        if best_priority.iter().all(|&cost| cost == 0) {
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
            choice = candidate.choice;
            priority.push(candidate.cost);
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
        if let SortSite::InputAdapter(LayoutLocation::TransformationInput { step, .. }) = term.site
            && step.scope == StepScope::Recursive
            && !phase.1
            && matches!(
                term.output,
                Source::InputView {
                    collapse: Some(
                        RelationBinding::Lattice { .. } | RelationBinding::Choice { .. }
                    ),
                    ..
                }
            )
        {
            // Eliding the adapter can expose the producer's grouping order.
            indexes
                .entry((step.stratum, true))
                .or_default()
                .hoisted_inputs
                .extend(&mappings[cost].inputs);
        }
        let index = indexes.entry(phase).or_default();
        index.costs.push(term.clone());
        for &target in &mappings[cost].inputs {
            index.inputs.entry(target).or_default().push(cost);
        }
        for &target in &mappings[cost].outputs {
            index.outputs.entry(target).or_default().push(cost);
        }
    }

    let positions = visit_positions(order, coupled);
    let reverse_strata = (0..plan.len()).rev();
    for stratum in reverse_strata {
        for recursive in [true, false] {
            let Some(index) = indexes.remove(&(stratum, recursive)) else {
                continue;
            };
            let mut visits = [Vec::new(), Vec::new()];
            let passes = visits.iter_mut().enumerate();
            for (pass, sweep) in passes {
                let backward = pass == 0;
                let by_target = if backward {
                    &index.inputs
                } else {
                    &index.outputs
                };
                let mut by_position = BTreeMap::<_, Vec<usize>>::new();
                for (target, neighbors) in by_target {
                    if frozen_from.contains_key(target) {
                        continue;
                    }
                    if let Some(positions) = positions.get(target) {
                        for &position in positions {
                            by_position.entry(position).or_default().extend(neighbors);
                        }
                    }
                }
                for (position, mut neighbors) in by_position {
                    // A conversion can match both parts of the same layout.
                    neighbors.sort_unstable();
                    neighbors.dedup();
                    sweep.push(Visit {
                        target: order[position],
                        neighbors,
                    });
                }
                if backward {
                    sweep.reverse();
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
            let interface = index
                .inputs
                .into_keys()
                .chain(index.outputs.into_keys())
                .chain(index.hoisted_inputs);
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
            let inside_loop = step.scope == StepScope::Recursive
                && match cost.inputs[0] {
                    Source::Transformation { location, .. } => {
                        location.stratum == step.stratum && location.scope == StepScope::Recursive
                    }
                    Source::BindingCollapse {
                        stratum, feedback, ..
                    } => stratum == step.stratum && feedback,
                    Source::Input { .. }
                    | Source::BindingOutput { .. }
                    | Source::InputView { .. }
                    | Source::Unit => false,
                };
            (step.stratum, inside_loop)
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
    phase: &'search Phase<'plan>,
    frozen_from: &'search BTreeMap<Target, usize>,
}

impl PhaseSearch<'_, '_> {
    /// Chooses the scan order for an unfrozen join after its output layout
    /// has been visited. Ties explore the other order.
    #[must_use]
    fn choose_join_direction(
        &self,
        join: StepLocation,
        cost: usize,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Option<()> {
        if self.phase.is_frozen(Target::Join(join), self.frozen_from) {
            return Some(());
        }
        let objective = std::slice::from_ref(&self.costs[cost]);
        let score = evaluator.score(objective, choice)?;
        flip_join(choice, join);
        let flipped = evaluator.score(objective, choice);
        if flipped.is_none_or(|flipped| flipped > score) {
            flip_join(choice, join);
        }
        flipped.map(|_| ())
    }

    /// Ranks requests at the initial visit state, then applies low-cost ones
    /// first so higher-cost requests take precedence on conflicts. Returns
    /// `None` when a score cannot be completed and the phase must discard its
    /// current assignment.
    fn visit(
        &self,
        visit: &Visit,
        neighbor: Neighbor,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Result<Option<()>, PlanError> {
        let output = match visit.target {
            VisitTarget::Layout(output) => output,
            VisitTarget::Join(join) => {
                return Ok(self.choose_join_direction(join, visit.neighbors[0], choice, evaluator));
            }
        };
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
            let Some(requested) = neighbor.requested_columns(&self.costs[cost], choice) else {
                continue;
            };
            for part in LayoutTarget::for_output(output) {
                if !self
                    .phase
                    .is_frozen(Target::Layout(part.owner(self.coupled)), self.frozen_from)
                {
                    part.align(choice, self.sources, self.coupled, &requested)?;
                }
            }
        }
        Ok(Some(()))
    }

    fn run(
        &self,
        mut choice: LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Result<Option<Candidate>, PlanError> {
        let sweeps = [Neighbor::Downstream, Neighbor::Upstream]
            .into_iter()
            .zip(&self.phase.visits);
        for (neighbor, visits) in sweeps {
            for visit in visits {
                if self
                    .visit(visit, neighbor, &mut choice, evaluator)?
                    .is_none()
                {
                    return Ok(None);
                }
            }
        }
        let Some(cost) = evaluator.score(&self.phase.costs, &choice) else {
            return Ok(None);
        };
        debug!(
            stratum = self.phase.stratum,
            recursive = self.phase.recursive,
            selected_cost = cost,
            "finished forward-final layout sweeps"
        );
        Ok(Some(Candidate { choice, cost }))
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

    // Cases: output columns, projection, output order, frozen, swapped, evaluations.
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
        use crate::planner::arity_order::rewrite::LayoutPermutation;

        let plan = program_planner(&format!(
            ".decl L(k:int32,a:int32)\n.input L\n\
             .decl R(k:int32,b:int32)\n.input R\n\
             .decl Out({columns})\n.printsize Out\n\
             Out({projection}) :- L(k,a), R(k,b)."
        ));
        let inputs = ["l", "r"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let prepared = prepare_costs(plan.strata(), &inputs).unwrap();
        let term = prepared.into_iter().find(|term| {
            matches!(term.output, Source::Transformation { step, .. } if step.operation().is_join())
        }).unwrap();
        let SortSite::Transformation(join) = term.site else {
            unreachable!()
        };
        let output = term.output.layout().unwrap();
        let phase = Phase {
            index: 0,
            stratum: join.stratum,
            recursive: false,
            costs: vec![term],
            visits: [Vec::new(), Vec::new()],
        };
        let frozen_from = if frozen {
            BTreeMap::from([(Target::Join(join), 0)])
        } else {
            BTreeMap::new()
        };
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            output,
            LayoutPermutation::try_new(Vec::new(), order.to_vec()).unwrap(),
        );
        let mut evaluator = CostEvaluator::default();
        let search = PhaseSearch {
            sources: &BTreeMap::new(),
            coupled: &BTreeMap::new(),
            costs: &phase.costs,
            phase: &phase,
            frozen_from: &frozen_from,
        };
        let visit = Visit {
            target: VisitTarget::Join(join),
            neighbors: vec![0],
        };

        assert_eq!(
            search
                .visit(&visit, Neighbor::Downstream, &mut choice, &mut evaluator)
                .unwrap(),
            Some(())
        );
        assert_eq!(choice.is_swapped(join), swapped);
        assert_eq!(evaluator.evaluations, evaluations);
    }

    #[test]
    fn a_phase_scores_only_its_final_layout_even_when_an_intermediate_costs_less() {
        use crate::planner::arity_order::rewrite::LayoutPermutation;

        let plan = program_planner(
            ".decl R(a:int32,b:int32,c:int32)\n.input R\n\
             .decl P(a:int32,c:int32)\n.printsize P\n\
             .decl Q(c:int32,b:int32)\n.printsize Q\n\
             .decl S(a:int32,b:int32)\n.printsize S\n\
             P(a,c) :- R(a,_,c).\nQ(c,b) :- R(_,b,c).\nS(a,b) :- R(a,b,_).",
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
        assert_eq!(costs.len(), 3);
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
        let phase = Phase {
            index: 0,
            stratum: 0,
            recursive: false,
            costs: costs.clone(),
            visits: [
                vec![Visit {
                    target: VisitTarget::Layout(input),
                    neighbors: (0..costs.len()).collect(),
                }],
                Vec::new(),
            ],
        };
        let search = PhaseSearch {
            sources: &sources,
            coupled: &coupled,
            costs: &costs,
            phase: &phase,
            frozen_from: &BTreeMap::new(),
        };
        let mut intermediate = LayoutAssignment::default();
        intermediate.layouts.insert(
            input,
            LayoutPermutation::try_new(Vec::new(), vec![0, 2, 1]).unwrap(),
        );
        assert_eq!(
            CostEvaluator::default().score(&costs, &intermediate),
            Some(8)
        );

        let mut evaluator = CostEvaluator::default();
        let candidate = search
            .run(LayoutAssignment::default(), &mut evaluator)
            .unwrap()
            .unwrap();

        assert_eq!(candidate.choice.layout(input, (0, 3)).value(), [2, 1, 0]);
        assert_eq!(candidate.cost, 14);
        assert_eq!(evaluator.evaluations, 4);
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
        let mut evaluator = CostEvaluator::default();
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

        let completed = search
            .visit(&visit, Neighbor::Upstream, &mut choice, &mut evaluator)
            .unwrap();

        assert_eq!(completed, Some(()));
        let aligned = choice.layout(output, (2, 2));
        assert_eq!(aligned.key(), expected_key);
        assert_eq!(aligned.value(), [1, 0]);
        assert_eq!(choice.layout(input, (0, 4)).value(), [1, 0, 3, 2]);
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

    #[test]
    fn a_recursive_join_charges_its_outer_adapter_to_the_prelude() {
        let plan = program_planner(
            ".decl Seed(k:int32,l:int32) mutable\n.input Seed\n\
             .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
             .decl A(k:int32,l:int32)\n.output A\n\
             A(k,l) :- Seed(k,l).\nA(a,b) :- A(k,l), E(k,l,a,b).",
        );
        let inputs = ["seed", "e"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let adapters: Vec<_> = costs
            .iter()
            .filter_map(|term| {
                let SortSite::InputAdapter(LayoutLocation::TransformationInput { step, .. }) =
                    term.site
                else {
                    return None;
                };
                (step.scope == StepScope::Recursive).then_some((term, step.stratum))
            })
            .collect();
        assert_eq!(adapters.len(), 2);
        let outer = adapters
            .iter()
            .find(|(term, _)| term.inputs[0].arity() == (2, 2))
            .unwrap();
        let feedback = adapters
            .iter()
            .find(|(term, _)| term.inputs[0].arity() == (2, 0))
            .unwrap();
        assert_eq!(
            conversion_phase(plan.strata(), outer.0),
            Some((outer.1, false))
        );
        assert_eq!(
            conversion_phase(plan.strata(), feedback.0),
            Some((feedback.1, true))
        );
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
