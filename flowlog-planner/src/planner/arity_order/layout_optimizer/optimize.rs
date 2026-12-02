//! Random dedup restarts and two single-neighbor alignment sweeps per phase.
//! Local acceptance follows one contribution; recording uses the whole phase.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use rand::Rng;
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

#[derive(Debug)]
struct Visit {
    target: Target,
    neighbors: Vec<usize>,
}

#[derive(Debug)]
struct Phase<'plan> {
    stratum: usize,
    recursive: bool,
    costs: Vec<CostTerm<'plan>>,
    frozen: BTreeSet<Target>,
    visits: [Vec<Visit>; 2],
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
    let phases = prepare_phases(plan, &sources, &coupled, costs, &mappings, &order);
    let seeds = random_seeds(&sources);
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
        for &seed in &seeds {
            let mut order = seed.order(&choice, &sources);
            order.shuffle(&mut random);
            seed.set_order(&mut choice, &sources, &coupled, &order)?;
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
                best: Candidate {
                    choice: choice.clone(),
                    cost,
                },
            };
            let Some(candidate) = search.run(choice, &mut evaluator, &mut random)? else {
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
            "finished direct-mapping layout epoch"
        );
    }
    debug!(
        ?baseline,
        ?best_priority,
        evaluations = evaluator.evaluations,
        "selected direct-mapping layout candidate"
    );
    Ok(best)
}

/// Freezes the complete interface after each downstream-first phase. The
/// recursive objective precedes non-recursive work in the same stratum.
#[must_use]
fn prepare_phases<'plan>(
    plan: &[StratumPlanner],
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    coupled: &BTreeMap<LayoutTarget, LayoutTarget>,
    costs: &[CostTerm<'plan>],
    mappings: &[Mapping],
    order: &[Target],
) -> Vec<Phase<'plan>> {
    let mut phases = Vec::new();
    let mut frozen = BTreeSet::new();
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
                frozen.insert(Target::Layout(target.owner(coupled)));
            }
        }
    }
    let reverse_strata = (0..plan.len()).rev();
    for stratum in reverse_strata {
        for recursive in [true, false] {
            let selected: Vec<_> = costs
                .iter()
                .enumerate()
                .filter_map(|(cost, term)| {
                    belongs_to_phase(plan, term, stratum, recursive).then_some(cost)
                })
                .collect();
            if selected.is_empty() {
                continue;
            }
            let mut interface: BTreeSet<Target> = BTreeSet::new();
            for &cost in &selected {
                interface.extend(&mappings[cost].inputs);
                interface.extend(&mappings[cost].outputs);
            }
            let mut visits = [Vec::new(), Vec::new()];
            let passes = visits.iter_mut().enumerate();
            for (pass, sweep) in passes {
                let mut traversal = order.to_vec();
                if pass == 0 {
                    traversal.reverse();
                }
                for target in traversal {
                    if frozen.contains(&target) {
                        continue;
                    }
                    let neighbors: Vec<_> = selected
                        .iter()
                        .filter_map(|&cost| {
                            let scope = if pass == 0 || matches!(target, Target::Join(_)) {
                                &mappings[cost].inputs
                            } else {
                                &mappings[cost].outputs
                            };
                            scope.contains(&target).then_some(cost)
                        })
                        .collect();
                    if !neighbors.is_empty() {
                        sweep.push(Visit { target, neighbors });
                    }
                }
            }
            phases.push(Phase {
                stratum,
                recursive,
                costs: selected.iter().map(|&cost| costs[cost].clone()).collect(),
                frozen: frozen.clone(),
                visits,
            });
            frozen.extend(interface);
        }
    }
    phases
}

/// Returns `true` when a conversion belongs to this phase. A seed reads
/// outside the current loop even when its producer is an earlier collapse.
#[must_use]
fn belongs_to_phase(
    plan: &[StratumPlanner],
    cost: &CostTerm<'_>,
    stratum: usize,
    recursive: bool,
) -> bool {
    let (owner, inside_loop) = match cost.site {
        SortSite::Transformation(location) => {
            (location.stratum, location.scope == StepScope::Recursive)
        }
        SortSite::SeedAdapter { stratum, .. } | SortSite::BindingExport { stratum, .. } => {
            (stratum, false)
        }
        SortSite::BindingInput { stratum, .. } => {
            let inside_loop = match cost.inputs[0] {
                Source::Transformation { location, .. } => {
                    location.stratum == stratum && location.scope == StepScope::Recursive
                }
                Source::BindingCollapse { stratum: owner, .. } => {
                    owner == stratum && plan[stratum].is_recursive()
                }
                Source::Input { .. } | Source::BindingOutput { .. } | Source::Unit => false,
            };
            (stratum, inside_loop)
        }
    };
    owner == stratum && inside_loop == recursive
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
    best: Candidate,
}

impl PhaseSearch<'_, '_> {
    /// Normalizes the relevant unfrozen join directions for one contribution.
    /// Join ties retain their current direction.
    #[must_use]
    fn evaluate(
        &self,
        cost: usize,
        mut choice: LayoutAssignment,
        evaluator: &mut CostEvaluator,
    ) -> Option<Candidate> {
        let objective = std::slice::from_ref(&self.costs[cost]);
        let mut score = evaluator.score(objective, &choice)?;
        if let Some(join) = self.mappings[cost].join
            && !self.phase.frozen.contains(&Target::Join(join))
        {
            flip_join(&mut choice, join);
            let flipped = evaluator.score(objective, &choice)?;
            if flipped < score {
                score = flipped;
            } else {
                flip_join(&mut choice, join);
            }
        }
        Some(Candidate {
            choice,
            cost: score,
        })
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

    /// Returns `None` when a score cannot be completed.
    fn visit(
        &mut self,
        visit: &Visit,
        neighbor: Neighbor,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
        random: &mut SmallRng,
    ) -> Result<Option<()>, PlanError> {
        let cost = visit.neighbors[random.gen_range(0..visit.neighbors.len())];
        let Some(current) = self.evaluate(cost, choice.clone(), evaluator) else {
            return Ok(None);
        };
        if self.observe(&current.choice, evaluator).is_none() {
            return Ok(None);
        }
        *choice = current.choice;
        let mut aligned = choice.clone();
        match visit.target {
            Target::Join(location) => flip_join(&mut aligned, location),
            Target::Layout(target) => {
                let Some(requested) = neighbor.requested_columns(&self.costs[cost], &aligned)
                else {
                    return Ok(Some(()));
                };
                target.align(&mut aligned, self.sources, self.coupled, &requested)?;
            }
        }
        let Some(candidate) = self.evaluate(cost, aligned, evaluator) else {
            return Ok(None);
        };
        let accept = candidate.cost < current.cost
            || (neighbor == Neighbor::Downstream && candidate.cost == current.cost);
        if accept && candidate.choice != *choice {
            if self.observe(&candidate.choice, evaluator).is_none() {
                return Ok(None);
            }
            *choice = candidate.choice;
        }
        Ok(Some(()))
    }

    fn run(
        mut self,
        mut choice: LayoutAssignment,
        evaluator: &mut CostEvaluator,
        random: &mut SmallRng,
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
                    .visit(visit, neighbor, &mut choice, evaluator, random)?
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
            "finished direct-mapping layout sweeps"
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
) -> Vec<Target> {
    let mut order = Vec::new();
    let mut seen = BTreeSet::new();
    let mut append = |target| {
        let target = match target {
            Target::Layout(target) => Target::Layout(target.owner(coupled)),
            Target::Join(location) => Target::Join(location),
        };
        if seen.insert(target) {
            order.push(target);
        }
    };
    for &output in sources.keys() {
        if matches!(output, LayoutLocation::Input(_)) {
            for target in LayoutTarget::for_output(output) {
                append(Target::Layout(target));
            }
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
                    for target in LayoutTarget::for_output(LayoutLocation::BindingCollapse {
                        stratum,
                        relation,
                    }) {
                        append(Target::Layout(target));
                    }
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
                if matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv) {
                    append(Target::Join(location));
                }
                for target in LayoutTarget::for_output(LayoutLocation::Transformation(location)) {
                    append(Target::Layout(target));
                }
            }
        }
        if !plan.is_recursive() {
            for &relation in plan.relation_bindings().keys() {
                for target in
                    LayoutTarget::for_output(LayoutLocation::BindingCollapse { stratum, relation })
                {
                    append(Target::Layout(target));
                }
            }
        }
    }
    order
}

#[must_use]
fn random_seeds(sources: &BTreeMap<LayoutLocation, Source<'_>>) -> Vec<LayoutTarget> {
    sources
        .iter()
        .filter_map(|(&output, &source)| {
            let dedup = match source {
                Source::Input { .. } => true,
                Source::BindingCollapse { binding, .. } => {
                    matches!(binding, RelationBinding::Dedup { .. })
                }
                Source::Transformation { .. } | Source::BindingOutput { .. } | Source::Unit => {
                    false
                }
            };
            (dedup && source.arity().0 == 0 && source.arity().1 > 1).then_some(LayoutTarget {
                output,
                part: LayoutPart::Value,
            })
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

    /// Exercises the final visit directly because the full search has a
    /// fixed budget rather than a caller-selected one.
    // Cases: number of complete scores the budget permits, phase completed.
    #[rstest]
    #[case::before_visit(0, false)]
    #[case::before_observation(1, false)]
    #[case::before_candidate_score(2, false)]
    #[case::exact_budget(3, true)]
    #[case::spare_budget(4, true)]
    fn a_phase_finishes_only_when_its_final_visit_is_fully_scored(
        #[case] scores: usize,
        #[case] completed: bool,
    ) {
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
            stratum: 0,
            recursive: false,
            costs: costs.to_vec(),
            frozen: BTreeSet::new(),
            visits: [
                Vec::new(),
                vec![Visit {
                    target: Target::Layout(LayoutTarget {
                        output: costs[0].output.layout().unwrap(),
                        part: LayoutPart::Value,
                    }),
                    neighbors: vec![0],
                }],
            ],
        };
        let search = PhaseSearch {
            sources: &sources,
            coupled: &coupled,
            costs,
            mappings: &mappings,
            phase: &phase,
            best: Candidate {
                choice: LayoutAssignment::default(),
                cost: 0,
            },
        };
        let mut evaluator = CostEvaluator::new(costs[0].work * scores);

        let candidate = search
            .run(
                LayoutAssignment::default(),
                &mut evaluator,
                &mut SmallRng::seed_from_u64(0),
            )
            .unwrap();

        assert_eq!(candidate.is_some(), completed);
    }

    #[test]
    fn choice_freezes_its_private_input_without_freezing_the_shared_producer() {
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
        let private = input.inputs[0].layout().unwrap();
        let adapter = costs
            .iter()
            .find(|cost| cost.output.layout() == Some(private))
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
        let phases = prepare_phases(plan.strata(), &sources, &coupled, &costs, &mappings, &order);
        let phase = phases
            .iter()
            .find(|phase| phase.costs.iter().any(|cost| cost.site == input.site))
            .unwrap();
        let targets = LayoutTarget::for_output(private)
            .into_iter()
            .zip(LayoutTarget::for_output(collapse));
        for (dependent, owner) in targets {
            assert_eq!(dependent.owner(&coupled), owner);
            assert!(phase.frozen.contains(&Target::Layout(owner)));
        }
        assert!(!phase.frozen.contains(&Target::Layout(producer)));

        let choice = optimize(plan.strata(), &costs).unwrap();
        for output in [collapse, private] {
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
        let phases = prepare_phases(plan.strata(), &sources, &coupled, &costs, &mappings, &order);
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
