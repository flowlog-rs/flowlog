//! Random dedup restarts and two single-neighbor alignment sweeps per phase.
//! Local acceptance follows one contribution; recording uses the whole phase.

use std::collections::BTreeSet;

use rand::Rng;
use rand::SeedableRng;
use rand::rngs::SmallRng;
use rand::seq::SliceRandom;
use tracing::debug;

use super::super::plan::LayoutAssignment;
use super::super::plan::LayoutLocation;
use super::super::plan::StepLocation;
use super::super::plan::StepScope;
use super::calc_cost::CostEvaluator;
use super::direct_mapping::Mapping;
use super::direct_mapping::Neighbor;
use super::direct_mapping::flip_join;
use super::feed_cost::FeedCost;
use super::plan_index::PlanIndex;
use super::variables::Variable;
use super::variables::Variables;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::RelationBinding;

// These inherited caps are arbitrary, not tuned to this implementation.
// Increasing them trades planner time for more chances to improve the layout;
// decreasing them may retain the baseline. Work counts squared traversed field
// slots via feed_work, including every local and whole-phase score.
const EPOCHS: usize = 32;
const WORK_BUDGET: usize = 100_000_000;

#[derive(Debug)]
struct Visit {
    variable: Variable,
    neighbors: Vec<usize>,
}

#[derive(Debug)]
struct Phase {
    stratum: usize,
    recursive: bool,
    costs: Vec<FeedCost>,
    frozen: BTreeSet<Variable>,
    visits: [Vec<Visit>; 2],
}

/// Keeps the original plan on ties or when no complete epoch fits the budget.
/// Returns an internal error if a mapped request violates a layout region.
pub(super) fn optimize(
    index: &PlanIndex<'_>,
    variables: &Variables,
    costs: &[FeedCost],
) -> Result<LayoutAssignment, PlanError> {
    let mappings: Vec<_> = costs
        .iter()
        .map(|cost| Mapping::new(index, variables, cost))
        .collect();
    let order = traversal_order(index, variables);
    let phases = prepare_phases(index, variables, costs, &mappings, &order);
    let seeds = random_seeds(index, variables);
    let mut evaluator = CostEvaluator::new(WORK_BUDGET);
    let mut best = LayoutAssignment::default();
    let baseline: Option<Vec<_>> = phases
        .iter()
        .map(|phase| evaluator.score(index, &phase.costs, &best))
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
            let mut order = variables.order(index, &choice, seed);
            order.shuffle(&mut random);
            variables.set_order(index, &mut choice, seed, &order)?;
        }
        let mut priority = Vec::with_capacity(phases.len());
        for phase in &phases {
            let Some(cost) = evaluator.score(index, &phase.costs, &choice) else {
                break;
            };
            let search = PhaseSearch {
                index,
                variables,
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
fn prepare_phases(
    index: &PlanIndex<'_>,
    variables: &Variables,
    costs: &[FeedCost],
    mappings: &[Mapping],
    order: &[Variable],
) -> Vec<Phase> {
    let mut phases = Vec::new();
    let mut frozen = variables.fixed();
    let reverse_strata = (0..index.plan().len()).rev();
    for stratum in reverse_strata {
        for recursive in [true, false] {
            let selected: Vec<_> = costs
                .iter()
                .enumerate()
                .filter_map(|(cost, term)| {
                    (term.stratum == stratum && term.recursive == recursive).then_some(cost)
                })
                .collect();
            if selected.is_empty() {
                continue;
            }
            let outputs: Vec<BTreeSet<_>> = selected
                .iter()
                .map(|&cost| variables.output(costs[cost].output).into_iter().collect())
                .collect();
            let mut interface: BTreeSet<Variable> = BTreeSet::new();
            let contributions = selected.iter().zip(&outputs);
            for (&cost, output) in contributions {
                interface.extend(&mappings[cost].inputs);
                interface.extend(output);
            }
            let mut visits = [Vec::new(), Vec::new()];
            let passes = visits.iter_mut().enumerate();
            for (pass, sweep) in passes {
                let mut traversal = order.to_vec();
                if pass == 0 {
                    traversal.reverse();
                }
                for variable in traversal {
                    if frozen.contains(&variable) {
                        continue;
                    }
                    let neighbors: Vec<_> = selected
                        .iter()
                        .zip(&outputs)
                        .filter_map(|(&cost, output)| {
                            let scope = if pass == 0 || matches!(variable, Variable::Join(_)) {
                                &mappings[cost].inputs
                            } else {
                                output
                            };
                            scope.contains(&variable).then_some(cost)
                        })
                        .collect();
                    if !neighbors.is_empty() {
                        sweep.push(Visit {
                            variable,
                            neighbors,
                        });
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

#[derive(Debug)]
struct Candidate {
    choice: LayoutAssignment,
    cost: u128,
}

#[derive(Debug)]
struct PhaseSearch<'search, 'plan> {
    index: &'search PlanIndex<'plan>,
    variables: &'search Variables,
    costs: &'search [FeedCost],
    mappings: &'search [Mapping],
    phase: &'search Phase,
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
        let mut score = evaluator.score(self.index, objective, &choice)?;
        for &join in &self.mappings[cost].joins {
            if self.phase.frozen.contains(&Variable::Join(join)) {
                continue;
            }
            flip_join(&mut choice, join);
            let flipped = evaluator.score(self.index, objective, &choice)?;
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
        let cost = evaluator.score(self.index, &self.phase.costs, choice)?;
        if cost < self.best.cost {
            self.best = Candidate {
                choice: choice.clone(),
                cost,
            };
        }
        Some(())
    }

    fn visit(
        &mut self,
        visit: &Visit,
        neighbor: Neighbor,
        choice: &mut LayoutAssignment,
        evaluator: &mut CostEvaluator,
        random: &mut SmallRng,
    ) -> Result<(), PlanError> {
        let cost = visit.neighbors[random.gen_range(0..visit.neighbors.len())];
        let Some(current) = self.evaluate(cost, choice.clone(), evaluator) else {
            return Ok(());
        };
        if self.observe(&current.choice, evaluator).is_none() {
            return Ok(());
        }
        *choice = current.choice;
        let mut aligned = choice.clone();
        match visit.variable {
            Variable::Join(location) => flip_join(&mut aligned, location),
            Variable::Layout(region) => {
                let Some(requested) =
                    neighbor.requested_columns(self.index, &self.costs[cost], &aligned)
                else {
                    return Ok(());
                };
                self.variables
                    .align(self.index, &mut aligned, region, &requested)?;
            }
        }
        let Some(candidate) = self.evaluate(cost, aligned, evaluator) else {
            return Ok(());
        };
        let accept = candidate.cost < current.cost
            || (neighbor == Neighbor::Downstream && candidate.cost == current.cost);
        if accept && candidate.choice != *choice {
            if self.observe(&candidate.choice, evaluator).is_none() {
                return Ok(());
            }
            *choice = candidate.choice;
        }
        Ok(())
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
                self.visit(visit, neighbor, &mut choice, evaluator, random)?;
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
fn traversal_order(index: &PlanIndex<'_>, variables: &Variables) -> Vec<Variable> {
    let mut order = Vec::new();
    let mut seen = BTreeSet::new();
    let mut append = |variable| {
        if seen.insert(variable) {
            order.push(variable);
        }
    };
    for output in index.boundaries() {
        if matches!(output, LayoutLocation::Input(_)) {
            for variable in variables.output(output) {
                append(variable);
            }
        }
    }
    let strata = index.plan().iter().enumerate();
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
                let bindings = index.bindings().filter(|((owner, _), _)| *owner == stratum);
                for ((_, relation), _) in bindings {
                    for variable in
                        variables.output(LayoutLocation::BindingCollapse { stratum, relation })
                    {
                        append(variable);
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
                    append(Variable::Join(location));
                }
                for variable in variables.output(LayoutLocation::Transformation(location)) {
                    append(variable);
                }
            }
        }
        if !plan.is_recursive() {
            let bindings = index.bindings().filter(|((owner, _), _)| *owner == stratum);
            for ((_, relation), _) in bindings {
                for variable in
                    variables.output(LayoutLocation::BindingCollapse { stratum, relation })
                {
                    append(variable);
                }
            }
        }
    }
    order
}

#[must_use]
fn random_seeds(index: &PlanIndex<'_>, variables: &Variables) -> BTreeSet<usize> {
    let fixed = variables.fixed();
    index
        .boundaries()
        .into_iter()
        .filter_map(|output| {
            let dedup = match output {
                LayoutLocation::Input(_) => true,
                LayoutLocation::BindingCollapse { stratum, relation } => {
                    matches!(
                        index.binding(stratum, relation),
                        RelationBinding::Dedup { .. }
                    )
                }
                LayoutLocation::Transformation(_) => false,
            };
            if !dedup {
                return None;
            }
            let region = variables.row(index, output)?;
            (!fixed.contains(&Variable::Layout(region))).then_some(region)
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
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let variables = Variables::try_new(&index).unwrap();

        let choice = optimize(&index, &variables, &prepare_costs(&index)).unwrap();

        assert_eq!(choice, LayoutAssignment::default());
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
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let variables = Variables::try_new(&index).unwrap();

        let choice = optimize(&index, &variables, &prepare_costs(&index)).unwrap();

        assert!(
            !choice.layouts.is_empty(),
            "the join exposes an alignment gain"
        );
        for (location, step) in index.transformations() {
            if !matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv) {
                continue;
            }
            let sources = index.inputs(location);
            let left = sources[0].layout().unwrap();
            let right = sources[1].layout().unwrap();
            assert_eq!(
                choice.layout(left, index.arity(left)).key(),
                choice.layout(right, index.arity(right)).key(),
            );
        }
        for ((stratum, relation), binding) in index.bindings() {
            let collapse = LayoutLocation::BindingCollapse { stratum, relation };
            let expected = choice.layout(collapse, index.arity(collapse));
            let contributors = index
                .binding_inputs(stratum, relation)
                .iter()
                .skip(usize::from(binding.input_seed().is_some()));
            for source in contributors {
                let output = source.layout().unwrap();
                assert_eq!(choice.layout(output, index.arity(output)), expected);
            }
        }
    }
}
