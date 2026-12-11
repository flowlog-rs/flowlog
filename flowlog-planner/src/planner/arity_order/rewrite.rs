//! Forward application of selected layouts to the existing stratum plans.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use flowlog_parser::Program;
use flowlog_profiler::PlanGraph;
use upstream_rewrite::RewrittenOutput;
use upstream_rewrite::adapt_input;
use upstream_rewrite::resolve_upstream_output;

use crate::planner::Collection;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::arity_order::layout_plan::LayoutAssignment;
use crate::planner::arity_order::layout_plan::LayoutLocation;
use crate::planner::arity_order::layout_plan::StepLocation;
use crate::planner::arity_order::layout_plan::StepScope;

mod binding_rewrite;
mod expression_rewrite;
mod permutation;
mod transformation_rewrite;
mod upstream_rewrite;

pub(super) use permutation::LayoutPermutation;
pub(super) use transformation_rewrite::InputRewrite;
pub(super) use transformation_rewrite::JoinOrientation;

/// The upstream producer for each adapter fingerprint and static/epoch placement.
type AdapterSources = HashMap<(u64, bool), Arc<Collection>>;

/// Records a producer's join inputs, or `None` when it has another use.
pub(super) type JoinReaders = HashMap<u64, Option<Vec<LayoutLocation>>>;

#[derive(Default)]
struct RewriteState {
    /// Inputs, rewritten preludes, and relation bindings visible outside loops.
    outer_producers: HashMap<u64, RewrittenOutput>,
    emitted_adapters: AdapterSources,
    join_readers: JoinReaders,
}

struct RewriteLayouts<'a> {
    assignment: &'a LayoutAssignment,
    join_readers: &'a JoinReaders,
}

impl RewriteLayouts<'_> {
    fn output(&self, location: StepLocation, producer: &Transformation) -> LayoutPermutation {
        let arity = producer.output().arity();
        let Some([first, rest @ ..]) =
            adoptable_join_readers(location, producer, self.join_readers)
        else {
            return self
                .assignment
                .layout(LayoutLocation::Transformation(location), arity);
        };
        let first_layout = self.assignment.layout(*first, arity);
        if rest.is_empty() {
            return first_layout;
        }

        // When every join would use an adapter, let the native arrangement
        // satisfy one of those requests so the plan still has a direct reader.
        let native = self
            .assignment
            .layout(LayoutLocation::Transformation(location), arity);
        if native == first_layout
            || rest
                .iter()
                .any(|&reader| self.assignment.layout(reader, arity) == native)
        {
            native
        } else {
            first_layout
        }
    }
}

/// Gives a private keyed producer and its reader the same layout target.
/// Shared producers keep their own target during layout selection.
pub(super) fn output_layout_location(
    location: StepLocation,
    producer: &Transformation,
    join_readers: &JoinReaders,
) -> LayoutLocation {
    if let Some([reader]) = adoptable_join_readers(location, producer, join_readers) {
        return *reader;
    }
    LayoutLocation::Transformation(location)
}

fn adoptable_join_readers<'a>(
    location: StepLocation,
    producer: &Transformation,
    join_readers: &'a JoinReaders,
) -> Option<&'a [LayoutLocation]> {
    let operation = producer.operation();
    if !matches!(
        operation,
        Operation::RowToKv | Operation::JoinToKv | Operation::AntiJoinToKv
    ) {
        return None;
    }
    let readers = join_readers
        .get(&producer.output().fingerprint())?
        .as_deref()?;
    let can_enter_loop = readers.len() == 1
        && operation == Operation::RowToKv
        && location.scope == StepScope::Static;
    let visible = readers.iter().all(|reader| {
        let LayoutLocation::TransformationInput { step, .. } = reader else {
            return false;
        };
        step.stratum == location.stratum
            && (step.scope == location.scope
                || (can_enter_loop && step.scope == StepScope::Recursive))
    });
    visible.then_some(readers)
}

/// Applies choices in evaluation order without rebuilding stratification,
/// sharing or mutability. An error aborts planning; the partially rewritten
/// plan must not be reused.
///
/// This rewrite can share maps and input adapters that were charged as
/// separate conversions before rewriting.
pub(in crate::planner::arity_order) fn apply(
    plan: &mut [StratumPlanner],
    program: &Program,
    input_layouts: &mut BTreeMap<u64, Vec<TransformationArgument>>,
    assignment: &LayoutAssignment,
    plan_graph: &mut Option<PlanGraph>,
) -> Result<(), PlanError> {
    let mut state = RewriteState {
        join_readers: join_readers(plan),
        ..RewriteState::default()
    };
    for relation in program.edbs() {
        let original = Collection::from_relation(relation, relation.input_mutability());
        let location = LayoutLocation::Input(relation.fingerprint());
        let permutation = assignment.layout(location, original.arity());
        let collection = Arc::new(original.permuted(permutation.key(), permutation.value())?);
        let slots = collection
            .relation_layout(relation.arity())
            .ok_or_else(|| {
                PlanError::internal(format!("input {collection} lost a declared column"))
            })?;
        input_layouts.insert(relation.fingerprint(), slots);
        state.outer_producers.insert(
            relation.fingerprint(),
            RewrittenOutput {
                collection,
                permutation,
            },
        );
    }
    // Shared contributors may acquire a different final adapter in each
    // binding, so one global fingerprint rename cannot describe rule heads.
    let rule_contributors = if plan_graph.is_some() {
        plan.iter()
            .map(rule_contributors)
            .collect::<Result<Vec<_>, _>>()?
    } else {
        Vec::new()
    };
    let strata = plan.iter_mut().enumerate();
    for (stratum, planned) in strata {
        rewrite_stratum(planned, stratum, assignment, &mut state)?;
    }
    if let Some(graph) = plan_graph {
        replace_rule_plans(plan, &rule_contributors, graph)?;
    }
    Ok(())
}

fn scoped_transformations(planned: &StratumPlanner) -> [(StepScope, &[Transformation]); 3] {
    [
        (
            StepScope::Static,
            planned.non_recursive_static_transformations(),
        ),
        (
            StepScope::NonStatic,
            planned.non_recursive_non_static_transformations(),
        ),
        (StepScope::Recursive, planned.recursive_transformations()),
    ]
}

pub(super) fn join_readers(plan: &[StratumPlanner]) -> JoinReaders {
    let mut readers = JoinReaders::new();
    for (stratum, planned) in plan.iter().enumerate() {
        for (scope, steps) in scoped_transformations(planned) {
            for (index, step) in steps.iter().enumerate() {
                let location = StepLocation {
                    stratum,
                    scope,
                    index,
                };
                let operation = step.operation();
                let is_join_reader = operation.is_join()
                    || matches!(
                        operation,
                        Operation::AntiJoinToRow | Operation::AntiJoinToKv
                    );
                let (left, right) = step.inputs();
                let inputs = std::iter::once(left).chain(right).enumerate();
                for (input, collection) in inputs {
                    let fingerprint = collection.fingerprint();
                    if is_join_reader {
                        if let Some(inputs) = readers
                            .entry(fingerprint)
                            .or_insert_with(|| Some(Vec::new()))
                        {
                            inputs.push(LayoutLocation::TransformationInput {
                                step: location,
                                input,
                            });
                        }
                    } else {
                        readers.insert(fingerprint, None);
                    }
                }
            }
        }
        for binding in planned.relation_bindings().values() {
            let seed = binding.input_seed().map(Collection::fingerprint);
            for fingerprint in binding.input_contributor_fingerprints().chain(seed) {
                readers.insert(fingerprint, None);
            }
        }
    }
    readers
}

/// A rule head's position among its relation's shared contributors. Rewriting
/// preserves this position even when a consumer requires its own adapter.
#[derive(Debug)]
struct RuleContributor {
    relation: u64,
    contributor: usize,
}

fn rule_contributors(planned: &StratumPlanner) -> Result<Vec<RuleContributor>, PlanError> {
    planned
        .rule_planners()
        .iter()
        .map(|planner| {
            let relation = planner.rule().head().head_fingerprint();
            let head = planner.transformations().last().ok_or_else(|| {
                PlanError::internal(format!(
                    "rule {} has no head transformation",
                    planner.rule()
                ))
            })?;
            let binding = planned.relation_bindings().get(&relation).ok_or_else(|| {
                PlanError::internal(format!("rule {} has no binding", planner.rule()))
            })?;
            let contributor = binding
                .input_contributors()
                .iter()
                .position(|input| input.canonical() == head.output().canonical())
                .ok_or_else(|| {
                    PlanError::internal(format!(
                        "rule {} has no shared binding contributor",
                        planner.rule()
                    ))
                })?;
            Ok(RuleContributor {
                relation,
                contributor,
            })
        })
        .collect()
}

/// Rebuilds rule DAGs from their final heads, including inserted adapters.
/// Earlier recursive internals are unavailable outside their own stratum.
fn replace_rule_plans(
    plan: &[StratumPlanner],
    contributors: &[Vec<RuleContributor>],
    graph: &mut PlanGraph,
) -> Result<(), PlanError> {
    let mut preludes = Vec::new();
    let mut rule_index = 0;
    for (planned, heads) in plan.iter().zip(contributors) {
        let pipeline: Vec<_> = preludes
            .iter()
            .copied()
            .chain(planned.non_recursive_transformations())
            .chain(planned.recursive_transformations())
            .collect();
        let producers: HashMap<_, _> = pipeline
            .iter()
            .enumerate()
            .map(|(index, step)| (step.output().fingerprint(), index))
            .collect();
        for head in heads {
            let contributor =
                &planned.relation_bindings()[&head.relation].input_contributors()[head.contributor];
            let mut pending = vec![contributor.fingerprint()];
            let mut reached = BTreeSet::new();
            while let Some(fingerprint) = pending.pop() {
                if let Some(&index) = producers.get(&fingerprint)
                    && reached.insert(index)
                {
                    pending.extend(pipeline[index].input_fingerprints());
                }
            }
            let tree = reached
                .into_iter()
                .map(|index| {
                    let step = pipeline[index];
                    let (left, right) = step.inputs();
                    (
                        (left.fingerprint(), right.map(|input| input.fingerprint())),
                        step.output().fingerprint(),
                    )
                })
                .collect();
            graph
                .replace_rule_plan(rule_index, tree)
                .map_err(|error| PlanError::internal(error.to_string()))?;
            rule_index += 1;
        }
        preludes.extend(planned.non_recursive_transformations());
    }
    Ok(())
}

fn rewrite_stratum(
    planned: &mut StratumPlanner,
    stratum: usize,
    assignment: &LayoutAssignment,
    state: &mut RewriteState,
) -> Result<(), PlanError> {
    let outer_producers = &mut state.outer_producers;
    let layouts = RewriteLayouts {
        assignment,
        join_readers: &state.join_readers,
    };
    let mut adapter_sources = AdapterSources::new();
    let producer_scopes: HashMap<_, _> = scoped_transformations(planned)
        .into_iter()
        .flat_map(|(scope, steps)| {
            steps
                .iter()
                .map(move |step| (step.output().fingerprint(), scope))
        })
        .collect();
    rewrite_steps(
        planned.non_recursive_static_transformations_mut(),
        stratum,
        StepScope::Static,
        &layouts,
        outer_producers,
        None,
        &mut adapter_sources,
    )?;
    let static_adapters = rewrite_steps(
        planned.non_recursive_non_static_transformations_mut(),
        stratum,
        StepScope::NonStatic,
        &layouts,
        outer_producers,
        None,
        &mut adapter_sources,
    )?;
    for adapter in static_adapters {
        push_prelude_adapter(planned, adapter);
    }
    let recursive = planned.is_recursive();
    let leaving: BTreeSet<_> = planned
        .recursion_leave_bindings()
        .map(|binding| binding.output().fingerprint())
        .collect();
    let mut loop_producers = HashMap::new();
    let original_bindings = std::mem::take(planned.relation_bindings_mut());
    let mut bindings = BTreeMap::new();

    // Reserve final collapse views before reading the recursive body. The
    // retained input references still name the original seed and contributors.
    for (relation, binding) in original_bindings {
        let original_collapse = binding.collapse().fingerprint();
        let permutation = assignment.layout(
            LayoutLocation::BindingCollapse { stratum, relation },
            binding.collapse().arity(),
        );
        let rewritten = binding_rewrite::rewrite(binding, &permutation, stratum, relation)?;
        if recursive {
            loop_producers.insert(
                original_collapse,
                RewrittenOutput {
                    collection: Arc::clone(rewritten.collapse()),
                    permutation,
                },
            );
        }
        bindings.insert(relation, rewritten);
    }
    let prelude_adapters = rewrite_steps(
        planned.recursive_transformations_mut(),
        stratum,
        StepScope::Recursive,
        &layouts,
        &mut loop_producers,
        Some(outer_producers),
        &mut adapter_sources,
    )?;

    let visible_producer = |fingerprint| {
        loop_producers
            .get(&fingerprint)
            .or_else(|| outer_producers.get(&fingerprint))
    };
    let mut seed_entries = Vec::new();
    for (&relation, binding) in &mut bindings {
        let permutation = assignment.layout(
            LayoutLocation::BindingCollapse { stratum, relation },
            binding.collapse().arity(),
        );
        let mut contributors = Vec::with_capacity(binding.input_contributors().len());
        let inputs = binding.input_contributors().iter().enumerate();
        for (index, contributor) in inputs {
            let desired = assignment.layout(
                LayoutLocation::BindingContributor {
                    stratum,
                    relation,
                    contributor: index,
                },
                contributor.arity(),
            );
            if desired != permutation {
                return Err(PlanError::internal(format!(
                    "binding {relation:#018x} requires {permutation:?}, but contributor \
                     {contributor} selects {desired:?}",
                )));
            }
            let upstream =
                resolve_upstream_output(contributor, visible_producer(contributor.fingerprint()))?;
            let (input, adapter) =
                adapt_input(contributor, upstream, &desired, /* keyed */ false)?;
            if let Some(adapter) = adapter {
                let scope = producer_scopes
                    .get(&contributor.fingerprint())
                    .copied()
                    .unwrap_or_else(|| {
                        if adapter.unary_input().mutability().is_static() {
                            StepScope::Static
                        } else {
                            StepScope::NonStatic
                        }
                    });
                let steps = match scope {
                    StepScope::Static => planned.non_recursive_static_transformations_mut(),
                    StepScope::NonStatic => planned.non_recursive_non_static_transformations_mut(),
                    StepScope::Recursive => planned.recursive_transformations_mut(),
                };
                if scope != StepScope::Recursive
                    && let Some(source) = visible_producer(contributor.fingerprint())
                {
                    let key = (adapter.output().fingerprint(), scope == StepScope::Static);
                    adapter_sources
                        .entry(key)
                        .or_insert_with(|| Arc::clone(&source.collection));
                }
                if !steps
                    .iter()
                    .any(|step| step.output().fingerprint() == adapter.output().fingerprint())
                {
                    steps.push(adapter);
                }
            }
            contributors.push(Arc::clone(input.collection()));
        }
        // Do not publish this stratum's outputs until every seed has read the
        // preceding binding, even when feedback uses the same fingerprint.
        let seed = if let Some(seed) = binding.input_seed() {
            let upstream = resolve_upstream_output(seed, outer_producers.get(&seed.fingerprint()))?;
            if let Some(adapter) =
                binding_rewrite::adapt_seed(Arc::clone(upstream.collection()), binding.collapse())?
            {
                let adapted = Arc::clone(adapter.output());
                push_prelude_adapter(planned, adapter);
                Some(adapted)
            } else {
                Some(Arc::clone(upstream.collection()))
            }
        } else {
            None
        };
        if recursive && let Some(seed) = &seed {
            seed_entries.push(Arc::clone(seed));
        }
        binding.set_inputs(seed, contributors);
    }
    let feedback: Vec<_> = planned
        .recursion_feedback_collections()
        .iter()
        .map(|collection| {
            visible_producer(collection.fingerprint())
                .map(|source| Arc::clone(&source.collection))
                .ok_or_else(|| {
                    PlanError::internal(format!("feedback {collection} has no producer"))
                })
        })
        .collect::<Result<_, _>>()?;
    let feedback_fps: BTreeSet<_> = feedback.iter().map(|input| input.fingerprint()).collect();
    let body_outputs: BTreeSet<_> = planned
        .recursive_transformations()
        .iter()
        .map(|step| step.output().fingerprint())
        .collect();
    let mut needed: BTreeSet<_> = planned
        .recursive_transformations()
        .iter()
        .flat_map(Transformation::input_fingerprints)
        .filter(|fp| !feedback_fps.contains(fp) && !body_outputs.contains(fp))
        .collect();
    let contributor_entries: Vec<_> = bindings
        .values()
        .flat_map(|binding| binding.input_contributors())
        .filter(|input| {
            !feedback_fps.contains(&input.fingerprint())
                && !body_outputs.contains(&input.fingerprint())
        })
        .cloned()
        .collect();
    needed.extend(contributor_entries.iter().map(|input| input.fingerprint()));
    needed.extend(seed_entries.iter().map(|seed| seed.fingerprint()));
    let mut entered = BTreeMap::new();
    for collection in planned.recursion_enter_collections() {
        let upstream =
            resolve_upstream_output(collection, outer_producers.get(&collection.fingerprint()))?;
        let collection = upstream.collection();
        if needed.contains(&collection.fingerprint()) {
            entered.insert(collection.fingerprint(), Arc::clone(collection));
        }
    }
    for adapter in prelude_adapters {
        let output = adapter.output();
        if needed.contains(&output.fingerprint()) {
            entered.insert(output.fingerprint(), Arc::clone(output));
        }
        push_prelude_adapter(planned, adapter);
    }
    for seed in seed_entries {
        entered.insert(seed.fingerprint(), seed);
    }
    if recursive {
        for contributor in contributor_entries {
            entered.insert(contributor.fingerprint(), contributor);
        }
    }
    *planned.recursion_enter_collections_mut() = entered.into_values().collect();
    *planned.recursion_feedback_collections_mut() = feedback;
    for (&relation, binding) in &bindings {
        if !recursive || leaving.contains(&relation) {
            let permutation = if binding.collapse() == binding.output() {
                assignment.layout(
                    LayoutLocation::BindingCollapse { stratum, relation },
                    binding.collapse().arity(),
                )
            } else {
                LayoutPermutation::identity(binding.output().arity())
            };
            outer_producers.insert(
                relation,
                RewrittenOutput {
                    collection: Arc::clone(binding.output()),
                    permutation,
                },
            );
        }
    }
    *planned.relation_bindings_mut() = bindings;
    share_prelude_adapters(planned, &adapter_sources, &mut state.emitted_adapters);
    planned.build_non_static_enter_collections();
    Ok(())
}

fn push_prelude_adapter(planned: &mut StratumPlanner, adapter: Transformation) {
    let steps = prelude_steps_mut(planned, adapter.output().mutability().is_static());
    let output = adapter.output().fingerprint();
    if !steps
        .iter()
        .any(|step| step.output().fingerprint() == output)
    {
        steps.push(adapter);
    }
}

fn prelude_steps_mut(planned: &mut StratumPlanner, is_static: bool) -> &mut Vec<Transformation> {
    if is_static {
        planned.non_recursive_static_transformations_mut()
    } else {
        planned.non_recursive_non_static_transformations_mut()
    }
}

/// Retains the first outer producer of each adapter over the same binding.
/// Recursive readers already name the output in their enter lists.
fn share_prelude_adapters(
    planned: &mut StratumPlanner,
    sources: &AdapterSources,
    emitted: &mut AdapterSources,
) {
    if sources.is_empty() {
        return;
    }
    for is_static in [true, false] {
        let steps = prelude_steps_mut(planned, is_static);
        steps.retain(|step| {
            let key = (step.output().fingerprint(), is_static);
            let Some(source) = sources.get(&key) else {
                return true;
            };
            // A relation can keep its fingerprint across bindings.
            if emitted
                .get(&key)
                .is_some_and(|old| Arc::ptr_eq(old, source))
            {
                return false;
            }
            emitted.insert(key, Arc::clone(source));
            true
        });
    }
}

/// Rewrites steps in this scope and returns adapters that must be emitted in
/// an enclosing scope so they can read the producer's original collection.
///
/// # Errors
/// Returns an internal error if an input cannot be resolved or a selected
/// layout is incompatible with its transformation.
fn rewrite_steps(
    steps: &mut Vec<Transformation>,
    stratum: usize,
    scope: StepScope,
    layouts: &RewriteLayouts<'_>,
    scope_producers: &mut HashMap<u64, RewrittenOutput>,
    outer_producers: Option<&HashMap<u64, RewrittenOutput>>,
    adapter_sources: &mut AdapterSources,
) -> Result<Vec<Transformation>, PlanError> {
    let assignment = layouts.assignment;
    let mut prelude_adapters = Vec::new();
    let originals = std::mem::take(steps).into_iter().enumerate();
    for (index, original) in originals {
        let location = StepLocation {
            stratum,
            scope,
            index,
        };
        let mut inputs = Vec::with_capacity(2);
        let (left, right) = original.inputs();
        let readers = std::iter::once(left).chain(right).enumerate();
        for (input, reader) in readers {
            let fingerprint = reader.fingerprint();
            let outer_producer = outer_producers.and_then(|producers| producers.get(&fingerprint));
            let producer = scope_producers.get(&fingerprint).or(outer_producer);
            let upstream = resolve_upstream_output(reader, producer)?;
            let rewritten = if original.is_map() {
                upstream
            } else {
                let desired = assignment.layout(
                    LayoutLocation::TransformationInput {
                        step: location,
                        input,
                    },
                    reader.arity(),
                );
                let (rewritten, adapter) =
                    adapt_input(reader, upstream, &desired, /* keyed */ true)?;
                if let Some(adapter) = adapter {
                    let enters_scope = match scope {
                        StepScope::Static => false,
                        StepScope::NonStatic => adapter.unary_input().mutability().is_static(),
                        StepScope::Recursive => {
                            outer_producer
                                .zip(producer)
                                .is_some_and(|(external, selected)| {
                                    Arc::ptr_eq(&external.collection, &selected.collection)
                                })
                        }
                    };
                    if (scope != StepScope::Recursive || enters_scope)
                        && let Some(producer) = producer
                    {
                        let output = adapter.output();
                        let key = (output.fingerprint(), output.mutability().is_static());
                        adapter_sources
                            .entry(key)
                            .or_insert_with(|| Arc::clone(&producer.collection));
                    }
                    if enters_scope {
                        prelude_adapters.push(adapter);
                    } else {
                        steps.push(adapter);
                    }
                }
                rewritten
            };
            inputs.push(rewritten);
        }
        let permutation = layouts.output(location, &original);
        let orientation = if assignment.is_swapped(location) {
            JoinOrientation::Swapped
        } else {
            JoinOrientation::Original
        };
        let step = transformation_rewrite::rewrite(
            &original,
            &inputs[0],
            inputs.get(1),
            &permutation,
            orientation,
        )?;
        scope_producers.insert(
            original.output().fingerprint(),
            RewrittenOutput {
                collection: Arc::clone(step.output()),
                permutation,
            },
        );
        steps.push(step);
    }
    // Distinct original layouts can become the same physical step. Keep every
    // old reference above, but emit the step once within this execution scope.
    let mut emitted = BTreeSet::new();
    steps.retain(|step| emitted.insert(step.output().fingerprint()));
    Ok(prelude_adapters)
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::program_planner;

    const TC: &str = "\
        .decl Edge(x: int32, y: int32)\n.input Edge\n\
        .decl Reach(x: int32, y: int32)\n.output Reach\n\
        Reach(x, y) :- Edge(x, y).\n\
        Reach(x, y) :- Reach(x, z), Edge(z, y).\n";

    fn select_binding(assignment: &mut LayoutAssignment, plan: &[StratumPlanner], stratum: usize) {
        let relation = compute_fp("reach");
        let permutation = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        assignment.layouts.insert(
            LayoutLocation::BindingCollapse { stratum, relation },
            permutation.clone(),
        );
        let binding = &plan[stratum].relation_bindings()[&relation];
        for contributor in 0..binding.input_contributors().len() {
            assignment.layouts.insert(
                LayoutLocation::BindingContributor {
                    stratum,
                    relation,
                    contributor,
                },
                permutation.clone(),
            );
        }
        for (scope, steps) in scoped_transformations(&plan[stratum]) {
            let steps = steps.iter().enumerate();
            for (index, step) in steps {
                if binding
                    .input_contributor_fingerprints()
                    .any(|fp| fp == step.output().fingerprint())
                {
                    assignment.layouts.insert(
                        LayoutLocation::Transformation(StepLocation {
                            stratum,
                            scope,
                            index,
                        }),
                        permutation.clone(),
                    );
                }
            }
        }
    }

    fn initial_inputs(source: &str) -> RewriteState {
        let program = flowlog_parser::test_harness::program(source);
        let outer_producers = program
            .edbs()
            .into_iter()
            .map(|relation| {
                let collection = Arc::new(Collection::from_relation(
                    relation,
                    relation.input_mutability(),
                ));
                (
                    relation.fingerprint(),
                    RewrittenOutput {
                        permutation: LayoutPermutation::identity(collection.arity()),
                        collection,
                    },
                )
            })
            .collect();
        RewriteState {
            outer_producers,
            ..RewriteState::default()
        }
    }

    const PROJECTION: &str = "\
        .decl E(a:int32,b:int32)\n.input E\n\
        .decl Out(a:int32,b:int32)\n.output Out\n\
        Out(a+1,b) :- E(a,b).";

    #[test]
    fn a_reordered_collapse_rejects_an_unselected_contributor_layout() {
        let program = flowlog_parser::test_harness::program(PROJECTION);
        let mut plan = program_planner(PROJECTION).into_strata();
        let relation = compute_fp("out");
        let contributor =
            Arc::clone(&plan[0].relation_bindings()[&relation].input_contributors()[0]);
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::BindingCollapse {
                stratum: 0,
                relation,
            },
            LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap(),
        );

        let error = apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert_eq!(
            error.to_string(),
            format!(
                "internal compiler error at stage `planner`: binding {relation:#018x} requires \
                 LayoutPermutation {{ key: [], value: [1, 0] }}, but contributor {contributor} \
                 selects LayoutPermutation {{ key: [], value: [0, 1] }}"
            )
        );
    }

    /// Supplies maps directly to isolate emission from native plan sharing.
    #[test]
    fn converged_maps_emit_once_and_keep_both_original_references() {
        let plan = program_planner(PROJECTION);
        let original = plan.strata()[0]
            .non_recursive_transformations()
            .find(|step| step.operation() == Operation::RowToRow)
            .unwrap();
        let source = original.unary_input();
        let input = InputRewrite::try_new(
            Arc::clone(source),
            LayoutPermutation::identity(source.arity()),
        )
        .unwrap();
        let reverse = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        let reversed = transformation_rewrite::rewrite(
            original,
            &input,
            None,
            &reverse,
            JoinOrientation::Original,
        )
        .unwrap();
        let expected = original.output().fingerprint();
        assert_ne!(expected, reversed.output().fingerprint());
        let originals = [Arc::clone(original.output()), Arc::clone(reversed.output())];
        let mut steps = vec![original.clone(), reversed];
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Transformation(StepLocation {
                stratum: 0,
                scope: StepScope::Static,
                index: 1,
            }),
            reverse,
        );
        let mut producers = initial_inputs(PROJECTION).outer_producers;
        rewrite_steps(
            &mut steps,
            0,
            StepScope::Static,
            &RewriteLayouts {
                assignment: &assignment,
                join_readers: &JoinReaders::new(),
            },
            &mut producers,
            None,
            &mut AdapterSources::new(),
        )
        .unwrap();

        let [emitted] = steps.as_slice() else {
            panic!("the scope must emit the map once");
        };
        assert_eq!(emitted.output().fingerprint(), expected);
        for old in originals {
            let reader = resolve_upstream_output(&old, producers.get(&old.fingerprint())).unwrap();
            assert_eq!(reader.collection().fingerprint(), expected);
        }
    }

    #[test]
    fn equal_producers_are_emitted_in_both_recursive_scopes() {
        let source = "\
            .decl E(x:int32,y:int32)\n.input E\n\
            .decl A(x:int32,y:int32)\n.decl B(x:int32,y:int32)\n.output B\n\
            A(x,y) :- E(x,y).\nA(x,z) :- A(x,y), E(y,z).\n\
            B(x,y) :- A(x,y).\nB(x,z) :- B(x,y), E(y,z).";
        let program = flowlog_parser::test_harness::program(source);
        let mut plan = program_planner(source).into_strata();
        let keying = plan
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations)
            .find(|step| {
                step.operation() == Operation::RowToKv
                    && step.unary_input().fingerprint() == compute_fp("e")
            })
            .expect("the loops join against a keying of E")
            .clone();
        let fingerprint = keying.output().fingerprint();
        let scopes: Vec<_> = plan
            .iter_mut()
            .filter(|stratum| stratum.is_recursive())
            .collect();
        assert_eq!(scopes.len(), 2);
        // Place a copy in each loop to exercise local producer emission.
        for stratum in scopes {
            stratum
                .recursion_enter_collections_mut()
                .push(Arc::clone(keying.unary_input()));
            stratum
                .recursive_transformations_mut()
                .insert(0, keying.clone());
        }
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &LayoutAssignment::default(),
            &mut None,
        )
        .unwrap();

        for stratum in plan.iter().filter(|stratum| stratum.is_recursive()) {
            let emissions = stratum
                .recursive_transformations()
                .iter()
                .filter(|step| step.output().fingerprint() == fingerprint)
                .count();
            assert_eq!(emissions, 1);
        }
    }

    #[test]
    fn only_a_seed_with_a_different_physical_layout_gets_an_adapter() {
        let mut plan = program_planner(TC).into_strata();
        assert_eq!(plan.len(), 2);
        let mut assignment = LayoutAssignment::default();
        select_binding(&mut assignment, &plan, 1);
        let original_static_steps = plan[1].non_recursive_static_transformations().len();
        let mut state = initial_inputs(TC);
        rewrite_stratum(&mut plan[0], 0, &assignment, &mut state).unwrap();
        rewrite_stratum(&mut plan[1], 1, &assignment, &mut state).unwrap();
        let rewritten = &plan[1];
        let binding = &rewritten.relation_bindings()[&compute_fp("reach")];
        let seed = binding.input_seed().unwrap();
        assert_ne!(seed.fingerprint(), compute_fp("reach"));
        assert_eq!(
            rewritten.non_recursive_static_transformations().len(),
            original_static_steps + 1
        );
        assert!(
            rewritten
                .recursion_enter_collections()
                .iter()
                .any(|input| input.fingerprint() == seed.fingerprint())
        );
        assert!(
            !rewritten
                .recursion_enter_collections()
                .iter()
                .any(|input| input.fingerprint() == compute_fp("reach"))
        );
        assert_eq!(
            binding.collapse().relation_layout(2).unwrap(),
            vec![
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0)),
            ]
        );
        assert!(Arc::ptr_eq(
            &rewritten.recursion_feedback_collections()[0],
            binding.collapse()
        ));
    }

    #[test]
    fn matching_nondefault_seed_and_collapse_layouts_need_no_adapter() {
        let mut plan = program_planner(TC).into_strata();
        let mut assignment = LayoutAssignment::default();
        select_binding(&mut assignment, &plan, 0);
        select_binding(&mut assignment, &plan, 1);
        let original_static_steps = plan[1].non_recursive_static_transformations().len();
        let mut state = initial_inputs(TC);
        rewrite_stratum(&mut plan[0], 0, &assignment, &mut state).unwrap();
        rewrite_stratum(&mut plan[1], 1, &assignment, &mut state).unwrap();
        let rewritten = &plan[1];
        let binding = &rewritten.relation_bindings()[&compute_fp("reach")];
        assert_eq!(
            binding.input_seed().unwrap().fingerprint(),
            compute_fp("reach")
        );
        assert_eq!(
            rewritten.non_recursive_static_transformations().len(),
            original_static_steps
        );
    }

    #[test]
    fn shared_producers_keep_independent_binding_input_layouts() {
        let source = "\
            .decl E(a: int32, b: int32)\n.input E\n\
            .decl A(a: int32, b: int32)\n.output A\n\
            .decl B(a: int32, b: int32)\n.output B\n\
            A(x, y) :- E(x, y).\nB(x, y) :- E(x, y).\n";
        let mut plan = program_planner(source).into_strata();
        let [stratum] = plan.as_mut_slice() else {
            panic!("independent nonrecursive rules share a stratum");
        };
        let relation = compute_fp("b");
        let original_steps = stratum.non_recursive_static_transformations().len();
        let original = stratum.relation_bindings()[&relation].input_contributors()[0].fingerprint();
        assert_eq!(
            stratum.relation_bindings()[&compute_fp("a")].input_contributors()[0].fingerprint(),
            original,
        );
        let mut assignment = LayoutAssignment::default();
        let permutation = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        assignment.layouts.insert(
            LayoutLocation::BindingCollapse {
                stratum: 0,
                relation,
            },
            permutation.clone(),
        );
        assignment.layouts.insert(
            LayoutLocation::BindingContributor {
                stratum: 0,
                relation,
                contributor: 0,
            },
            permutation,
        );
        rewrite_stratum(stratum, 0, &assignment, &mut initial_inputs(source)).unwrap();
        let steps = stratum.non_recursive_static_transformations();
        assert_eq!(steps.len(), original_steps + 1);
        let a = &stratum.relation_bindings()[&compute_fp("a")];
        let b = &stratum.relation_bindings()[&relation];
        let [a_input] = a.input_contributors() else {
            panic!("A has one rule result");
        };
        let [b_input] = b.input_contributors() else {
            panic!("B has one rule result");
        };
        assert_ne!(a_input.fingerprint(), b_input.fingerprint());
        assert_eq!(a_input.fingerprint(), original);
        let adapter = steps
            .iter()
            .find(|step| step.output().fingerprint() == b_input.fingerprint())
            .unwrap();
        assert_eq!(adapter.unary_input().fingerprint(), a_input.fingerprint(),);
        assert_eq!(
            adapter
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["V1", "V0"]
        );
        assert_eq!(
            a.collapse().relation_layout(2).unwrap(),
            [
                TransformationArgument::KV((false, 0)),
                TransformationArgument::KV((false, 1))
            ]
        );
        assert_eq!(
            b.collapse().relation_layout(2).unwrap(),
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0))
            ]
        );
    }

    #[test]
    fn rule_profiles_include_only_their_own_shared_contributor_adapter() {
        let source = "\
            .decl E(a: int32, b: int32)\n.input E\n\
            .decl A(a: int32, b: int32)\n.output A\n\
            .decl B(a: int32, b: int32)\n.output B\n\
            A(x, y) :- E(x, y).\nB(x, y) :- E(x, y).\n";
        let program = flowlog_parser::test_harness::program(source);
        let mut graph = Some(PlanGraph::new(/* incremental */ false));
        let mut plan = crate::planner::ProgramPlanner::from_program_with_original_layouts(
            &program, &mut graph,
        )
        .unwrap()
        .into_strata();
        let relation = compute_fp("b");
        let mut assignment = LayoutAssignment::default();
        let permutation = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        for location in [
            LayoutLocation::BindingCollapse {
                stratum: 0,
                relation,
            },
            LayoutLocation::BindingContributor {
                stratum: 0,
                relation,
                contributor: 0,
            },
        ] {
            assignment.layouts.insert(location, permutation.clone());
        }
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut graph,
        )
        .unwrap();
        let a = &plan[0].relation_bindings()[&compute_fp("a")].input_contributors()[0];
        let b = &plan[0].relation_bindings()[&relation].input_contributors()[0];
        let graph = graph.unwrap();
        let rules = graph.rules();
        assert_eq!(rules.len(), 2);
        assert_eq!(rules[0].plan_tree.len(), 1);
        assert_eq!(rules[1].plan_tree.len(), 2);
        assert_eq!(
            rules[0].plan_tree[0].fingerprint,
            format!("{:#018x}", a.fingerprint())
        );
        assert_eq!(
            rules[1].plan_tree[1].fingerprint,
            format!("{:#018x}", b.fingerprint())
        );
        assert_eq!(
            rules[1].plan_tree[1].parents,
            [format!("{:#018x}", a.fingerprint())]
        );
    }

    #[test]
    fn later_stratum_layout_rewrites_preserve_earlier_rule_profiles() {
        let program = flowlog_parser::test_harness::program(TC);
        let mut graph = Some(PlanGraph::new(/* incremental */ false));
        let mut plan = crate::planner::ProgramPlanner::from_program_with_original_layouts(
            &program, &mut graph,
        )
        .unwrap()
        .into_strata();
        assert_eq!(plan.len(), 2);

        let earlier_tree = |graph: &PlanGraph| -> Vec<(String, Vec<String>)> {
            graph.rules()[0]
                .plan_tree
                .iter()
                .map(|node| (node.fingerprint.clone(), node.parents.clone()))
                .collect()
        };
        let original_earlier_tree = earlier_tree(graph.as_ref().unwrap());
        let relation = compute_fp("reach");
        let original_later_head =
            plan[1].relation_bindings()[&relation].input_contributors()[0].fingerprint();

        let mut assignment = LayoutAssignment::default();
        select_binding(&mut assignment, &plan, 1);
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut graph,
        )
        .unwrap();

        let graph = graph.unwrap();
        assert_eq!(earlier_tree(&graph), original_earlier_tree);
        let later_head =
            plan[1].relation_bindings()[&relation].input_contributors()[0].fingerprint();
        assert_ne!(later_head, original_later_head);
        assert_eq!(
            graph.rules()[1].plan_tree.last().unwrap().fingerprint,
            format!("{later_head:#018x}")
        );
    }

    #[test]
    fn a_recursive_contributor_adapter_stays_inside_the_loop() {
        let mut plan = program_planner(TC).into_strata();
        let relation = compute_fp("reach");
        let mut assignment = LayoutAssignment::default();
        let permutation = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        for location in [
            LayoutLocation::BindingCollapse {
                stratum: 1,
                relation,
            },
            LayoutLocation::BindingContributor {
                stratum: 1,
                relation,
                contributor: 0,
            },
        ] {
            assignment.layouts.insert(location, permutation.clone());
        }
        let original_body_steps = plan[1].recursive_transformations().len();
        let mut state = initial_inputs(TC);
        rewrite_stratum(&mut plan[0], 0, &assignment, &mut state).unwrap();
        rewrite_stratum(&mut plan[1], 1, &assignment, &mut state).unwrap();
        let stratum = &plan[1];
        let contributor = &stratum.relation_bindings()[&relation].input_contributors()[0];
        assert_eq!(
            stratum.recursive_transformations().len(),
            original_body_steps + 1
        );
        let adapter = stratum.recursive_transformations().last().unwrap();
        assert_eq!(adapter.output().fingerprint(), contributor.fingerprint());
        assert_eq!(
            adapter
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["V1", "V0"]
        );
        assert!(
            !stratum
                .recursion_enter_collections()
                .iter()
                .any(|input| input.fingerprint() == contributor.fingerprint())
        );
    }

    // Cases: same reader layout, producer keys, direct reader count.
    #[rstest]
    #[case::same_layout(true, ["V1", "V0"], 2)]
    #[case::different_layouts(false, ["V0", "V1"], 1)]
    fn a_shared_keying_absorbs_a_reader_layout_when_needed(
        #[case] same_layout: bool,
        #[case] producer_keys: [&str; 2],
        #[case] direct_readers: usize,
    ) {
        let source = "\
            .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
            .decl F(k:int32,l:int32,x:int32)\n.input F\n\
            .decl G(k:int32,l:int32,y:int32)\n.input G\n\
            .decl A(k:int32,l:int32,a:int32,b:int32,x:int32)\n.output A\n\
            .decl B(k:int32,l:int32,a:int32,b:int32,y:int32)\n.output B\n\
            A(k,l,a,b,x) :- E(k,l,a,b), F(k,l,x).\n\
            B(k,l,a,b,y) :- E(k,l,a,b), G(k,l,y).\n";
        let mut plan = program_planner(source).into_strata();
        let [stratum] = plan.as_slice() else {
            panic!("independent joins share a stratum");
        };
        let steps = stratum.non_recursive_static_transformations();
        let e = compute_fp("e");
        let keys_e = |step: &Transformation| {
            step.operation() == Operation::RowToKv && step.unary_input().fingerprint() == e
        };
        let shared = steps.iter().find(|step| keys_e(step)).unwrap().output();
        let joins: Vec<_> = steps
            .iter()
            .enumerate()
            .filter(|(_, step)| {
                step.operation().is_join()
                    && step.input_fingerprints().contains(&shared.fingerprint())
            })
            .collect();
        assert_eq!(joins.len(), 2);
        let mut assignment = LayoutAssignment::default();
        for (index, join) in joins.into_iter().skip(usize::from(!same_layout)) {
            let (left, right) = join.binary_input();
            for (input, reader) in [left, right].into_iter().enumerate() {
                let value = (0..reader.arity().1).rev().collect();
                assignment.layouts.insert(
                    LayoutLocation::TransformationInput {
                        step: StepLocation {
                            stratum: 0,
                            scope: StepScope::Static,
                            index,
                        },
                        input,
                    },
                    LayoutPermutation::try_new(vec![1, 0], value).unwrap(),
                );
            }
        }
        let program = flowlog_parser::test_harness::program(source);
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap();

        let steps = plan[0].non_recursive_static_transformations();
        let producer = steps.iter().find(|step| keys_e(step)).unwrap();
        assert_eq!(
            producer
                .flow()
                .key()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            producer_keys
        );
        let output = producer.output().fingerprint();
        let reader_count = |fingerprint| {
            steps
                .iter()
                .filter(|step| {
                    step.operation().is_join() && step.input_fingerprints().contains(&fingerprint)
                })
                .count()
        };
        assert_eq!(reader_count(output), direct_readers);
        let adapters: Vec<_> = steps
            .iter()
            .filter(|step| {
                step.operation() == Operation::KvToKv && step.unary_input().fingerprint() == output
            })
            .collect();
        if same_layout {
            assert!(adapters.is_empty());
        } else {
            let [adapter] = adapters.as_slice() else {
                panic!("only the reader with a different layout needs an adapter");
            };
            assert_eq!(adapter.flow().to_string(), "K:(K1, K0), V:(V1, V0)");
            assert_eq!(reader_count(adapter.output().fingerprint()), 1);
        }
    }

    // Cases: seed mutability, consumer scope.
    #[rstest]
    #[case::static_loop("", StepScope::Recursive)]
    #[case::mutable_loop(" mutable", StepScope::Recursive)]
    #[case::epoch(" mutable", StepScope::NonStatic)]
    fn an_adapter_of_a_static_input_is_emitted_before_its_nested_reader(
        #[case] seed_mutability: &str,
        #[case] scope: StepScope,
    ) {
        fn body(planned: &StratumPlanner, scope: StepScope) -> &[Transformation] {
            match scope {
                StepScope::Static => planned.non_recursive_static_transformations(),
                StepScope::NonStatic => planned.non_recursive_non_static_transformations(),
                StepScope::Recursive => planned.recursive_transformations(),
            }
        }

        let rules = if scope == StepScope::Recursive {
            "A(k,l) :- Seed(k,l).\n\
             A(a,b) :- B(k,l), E(k,l,a,b).\n\
             B(a,b) :- A(k,l), E(k,l,a,b).\n"
        } else {
            "A(a,b) :- Seed(k,l), E(k,l,a,b).\n\
             B(a,b) :- Other(k,l), E(k,l,a,b).\n"
        };
        let source = format!(
            ".decl Seed(k:int32,l:int32){seed_mutability}\n.input Seed\n\
             .decl Other(k:int32,l:int32){seed_mutability}\n.input Other\n\
             .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
             .decl A(k:int32,l:int32)\n.output A\n\
             .decl B(k:int32,l:int32)\n.output B\n{rules}"
        );
        let mut plan = program_planner(&source).into_strata();
        let (stratum, index, reader) = plan
            .iter()
            .enumerate()
            .flat_map(|(stratum, planned)| {
                body(planned, scope)
                    .iter()
                    .enumerate()
                    .filter(|(_, tx)| !tx.is_unary())
                    .map(move |(index, reader)| (stratum, index, reader))
            })
            .last()
            .expect("a nested join reads the static input");
        let mut assignment = LayoutAssignment::default();
        let (left, right) = reader.binary_input();
        let inputs = [left, right];
        let static_input = inputs
            .iter()
            .find(|input| input.arity() == (2, 2))
            .unwrap()
            .fingerprint();
        for (input, collection) in inputs.into_iter().enumerate() {
            let (_, values) = collection.arity();
            assignment.layouts.insert(
                LayoutLocation::TransformationInput {
                    step: StepLocation {
                        stratum,
                        scope,
                        index,
                    },
                    input,
                },
                LayoutPermutation::try_new(vec![1, 0], (0..values).collect()).unwrap(),
            );
        }

        let program = flowlog_parser::test_harness::program(&source);
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap();

        let rewritten = &plan[stratum];
        let adapter = rewritten
            .non_recursive_static_transformations()
            .iter()
            .find(|tx| tx.is_map() && tx.input_fingerprints() == [static_input])
            .expect("the external input is adapted before entering");
        let adapted_fp = adapter.output().fingerprint();
        let entering = match scope {
            StepScope::Static => &[][..],
            StepScope::NonStatic => rewritten.non_static_enter_collections(),
            StepScope::Recursive => rewritten.recursion_enter_collections(),
        };
        assert!(
            entering
                .iter()
                .any(|input| input.fingerprint() == adapted_fp)
        );
        assert!(
            body(rewritten, scope)
                .iter()
                .any(|tx| !tx.is_map() && tx.input_fingerprints().contains(&adapted_fp))
        );
    }

    // Cases: shared input mutability, whether its adapter enters the epoch.
    #[rstest]
    #[case::static_input("", true)]
    #[case::mutable_input(" mutable", false)]
    fn recursive_strata_share_an_outer_layout_adapter(
        #[case] input_mutability: &str,
        #[case] enters_epoch: bool,
    ) {
        let source = format!(
            ".decl Seed(k:int32,l:int32) mutable\n.input Seed\n\
             .decl E(k:int32,l:int32,a:int32,b:int32){input_mutability}\n.input E\n\
             .decl A(k:int32,l:int32)\n.output A\n\
             .decl B(k:int32,l:int32)\n.output B\n\
             A(k,l) :- Seed(k,l).\n\
             A(a,b) :- A(k,l), E(k,l,a,b).\n\
             B(k,l) :- A(k,l).\n\
             B(a,b) :- B(k,l), E(k,l,a,b)."
        );
        let program = flowlog_parser::test_harness::program(&source);
        let mut plan = crate::planner::ProgramPlanner::from_program(&program, &mut None)
            .unwrap()
            .into_strata();
        let mut assignment = LayoutAssignment::default();
        let mut readers = Vec::new();
        for (stratum, planned) in plan.iter().enumerate() {
            for (index, join) in planned.recursive_transformations().iter().enumerate() {
                if !join.operation().is_join() {
                    continue;
                }
                let (left, right) = join.binary_input();
                let inputs = [left, right];
                let shared = inputs
                    .iter()
                    .find(|input| input.arity() == (2, 2))
                    .expect("the join reads E keyed by k and l");
                readers.push((stratum, shared.fingerprint()));
                for (input, collection) in inputs.into_iter().enumerate() {
                    assignment.layouts.insert(
                        LayoutLocation::TransformationInput {
                            step: StepLocation {
                                stratum,
                                scope: StepScope::Recursive,
                                index,
                            },
                            input,
                        },
                        LayoutPermutation::try_new(vec![1, 0], (0..collection.arity().1).collect())
                            .unwrap(),
                    );
                }
            }
        }
        let [(first, shared), (second, second_input)] = readers.as_slice() else {
            panic!("expected two recursive joins, found {}", readers.len());
        };
        assert_ne!(first, second);
        assert_eq!(shared, second_input);

        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap();

        let mut adapters = plan
            .iter()
            .enumerate()
            .flat_map(|(stratum, planned)| {
                planned
                    .non_recursive_transformations()
                    .map(move |step| (stratum, step))
            })
            .filter(|(_, step)| step.is_map() && step.input_fingerprints() == [*shared]);
        let (owner, adapter) = adapters.next().expect("one shared layout adapter");
        assert!(adapters.next().is_none(), "the adapter is emitted once");
        assert_eq!(owner, *first);
        let adapted = adapter.output().fingerprint();
        for stratum in [*first, *second] {
            let planned = &plan[stratum];
            assert!(planned.recursive_transformations().iter().any(|step| {
                step.operation().is_join() && step.input_fingerprints().contains(&adapted)
            }));
            assert!(
                planned
                    .recursion_enter_collections()
                    .iter()
                    .any(|input| input.fingerprint() == adapted)
            );
            assert_eq!(
                planned
                    .non_static_enter_collections()
                    .iter()
                    .any(|input| input.fingerprint() == adapted),
                enters_epoch
            );
        }
    }

    // Cases: later consumer, expected adapter.
    #[rstest]
    #[case::single_reader("", false)]
    #[case::later_reader(
        ".decl B(k:int32,l:int32,a:int32,b:int32)\n.output B\n\
         B(k,l,a,b) :- A(k,l,_,_), E(k,l,a,b).",
        true
    )]
    fn a_row_to_kv_absorbs_its_only_join_readers_layout(
        #[case] later_rule: &str,
        #[case] expect_adapter: bool,
    ) {
        let source = format!(
            ".decl Seed(k:int32,l:int32)\n.input Seed\n\
             .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
             .decl A(k:int32,l:int32,a:int32,b:int32)\n.output A\n\
             A(k,l,a,b) :- Seed(k,l), E(k,l,a,b).\n{later_rule}"
        );
        let program = flowlog_parser::test_harness::program(&source);
        let mut plan = crate::planner::ProgramPlanner::from_program(&program, &mut None)
            .unwrap()
            .into_strata();
        let e = compute_fp("e");
        let keys_e = |step: &Transformation| {
            step.operation() == Operation::RowToKv && step.unary_input().fingerprint() == e
        };
        let (index, producer) = plan[0]
            .non_recursive_static_transformations()
            .iter()
            .enumerate()
            .find(|(_, step)| keys_e(step))
            .expect("the first stratum keys E");
        let original = producer.output().fingerprint();
        for stratum in &plan {
            assert!(stratum.non_recursive_transformations().any(|step| {
                step.operation().is_join() && step.input_fingerprints().contains(&original)
            }));
        }
        assert_eq!(plan.len(), if expect_adapter { 2 } else { 1 });
        let mut expected_keys = producer.flow().key().to_vec();
        if expect_adapter {
            expected_keys.reverse();
        }
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Transformation(StepLocation {
                stratum: 0,
                scope: StepScope::Static,
                index,
            }),
            LayoutPermutation::try_new(vec![1, 0], vec![0, 1]).unwrap(),
        );
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap();

        let steps = plan[0].non_recursive_static_transformations();
        let producer = steps.iter().find(|step| keys_e(step)).unwrap();
        assert_eq!(producer.flow().key().as_slice(), expected_keys.as_slice());
        let output = producer.output().fingerprint();
        let adapter = steps.iter().find(|step| {
            step.operation() == Operation::KvToKv && step.unary_input().fingerprint() == output
        });
        assert_eq!(adapter.is_some(), expect_adapter);
        let join_input = adapter.map_or(output, |step| step.output().fingerprint());
        assert!(steps.iter().any(|step| {
            step.operation().is_join() && step.input_fingerprints().contains(&join_input)
        }));
        if let Some(later) = plan.get(1) {
            assert!(later.non_recursive_transformations().any(|step| {
                step.operation().is_join() && step.input_fingerprints().contains(&join_input)
            }));
        }
    }

    // Cases: negation, producer operation, reader operation, rewritten keys.
    #[rstest]
    #[case::join("", Operation::JoinToKv, Operation::JoinToRow, ["RV0", "LK0"])]
    #[case::antijoin("!", Operation::AntiJoinToKv, Operation::AntiJoinToRow, ["RV0", "RK0"])]
    fn a_binary_producer_absorbs_its_only_readers_layout(
        #[case] negation: &str,
        #[case] producer_operation: Operation,
        #[case] reader_operation: Operation,
        #[case] expected_keys: [&str; 2],
    ) {
        let source = format!(
            "\
            .decl Source(a:int32,b:int32,c:int32)\n.input Source\n\
            .decl BlockAB(a:int32,b:int32)\n.input BlockAB\n\
            .decl BlockAC(a:int32,c:int32)\n.input BlockAC\n\
            .decl Out(a:int32,b:int32,c:int32)\n.output Out\n\
            Out(a,b,c) :- Source(a,b,c), {negation}BlockAB(a,b), {negation}BlockAC(a,c)."
        );
        let program = flowlog_parser::test_harness::program(&source);
        let mut plan = program_planner(&source).into_strata();
        let steps = plan[0].non_recursive_static_transformations();
        let producer = steps
            .iter()
            .find(|step| step.operation() == producer_operation)
            .unwrap();
        let index = steps
            .iter()
            .position(|step| {
                step.operation() == reader_operation
                    && step.binary_input().1.fingerprint() == producer.output().fingerprint()
            })
            .unwrap();
        let reader = StepLocation {
            stratum: 0,
            scope: StepScope::Static,
            index,
        };
        let mut assignment = LayoutAssignment::default();
        for (input, value) in [vec![], vec![0]].into_iter().enumerate() {
            assignment.layouts.insert(
                LayoutLocation::TransformationInput {
                    step: reader,
                    input,
                },
                LayoutPermutation::try_new(vec![1, 0], value).unwrap(),
            );
        }
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap();

        let steps = plan[0].non_recursive_static_transformations();
        let producer = steps
            .iter()
            .find(|step| step.operation() == producer_operation)
            .unwrap();
        let keys: Vec<_> = producer
            .flow()
            .key()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(keys, expected_keys);
        let output = producer.output().fingerprint();
        assert!(steps.iter().any(|step| {
            step.operation() == reader_operation && step.binary_input().1.fingerprint() == output
        }));
    }

    #[test]
    fn private_keyings_absorb_their_only_recursive_join_readers_layout() {
        let source = "\
            .decl Reach(a:int32,b:int32,v:int32)\n.input Reach\n.output Reach\n\
            .decl Step(a:int32,b:int32,next_a:int32,next_b:int32)\n.input Step\n\
            Reach(next_a,next_b,v) :- Reach(a,b,v), Step(a,b,next_a,next_b).";
        let program = flowlog_parser::test_harness::program(source);
        let mut plan =
            crate::planner::ProgramPlanner::from_program_with_original_layouts(&program, &mut None)
                .unwrap()
                .into_strata();
        let stratum = plan.iter().position(StratumPlanner::is_recursive).unwrap();
        let recursive = plan[stratum].recursive_transformations();
        let index = recursive
            .iter()
            .position(|step| step.operation().is_join())
            .unwrap();
        let step = StepLocation {
            stratum,
            scope: StepScope::Recursive,
            index,
        };
        let (left, right) = recursive[index].inputs();
        let mut assignment = LayoutAssignment::default();
        for (input, collection) in [left, right.unwrap()].into_iter().enumerate() {
            let value = (0..collection.arity().1).rev().collect();
            let permutation = LayoutPermutation::try_new(vec![1, 0], value).unwrap();
            assignment.layouts.insert(
                LayoutLocation::TransformationInput { step, input },
                permutation,
            );
        }
        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap();

        let planned = &plan[stratum];
        let feedback = planned.relation_bindings()[&compute_fp("reach")]
            .collapse()
            .fingerprint();
        let steps = planned.recursive_transformations();
        let keying = steps
            .iter()
            .find(|step| {
                step.operation() == Operation::RowToKv
                    && step.unary_input().fingerprint() == feedback
            })
            .unwrap();
        let keys: Vec<_> = keying
            .flow()
            .key()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(keys, ["V1", "V0"]);
        let output = keying.output().fingerprint();
        assert!(steps.iter().any(|step| {
            step.operation().is_join() && step.input_fingerprints().contains(&output)
        }));
        assert!(!steps.iter().any(|step| {
            step.operation() == Operation::KvToKv && step.unary_input().fingerprint() == output
        }));

        let step_relation = compute_fp("step");
        let prelude = planned.non_recursive_static_transformations();
        let keying = prelude
            .iter()
            .find(|step| {
                step.operation() == Operation::RowToKv
                    && step.unary_input().fingerprint() == step_relation
            })
            .unwrap();
        let values: Vec<_> = keying
            .flow()
            .value()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(values, ["V3", "V2"]);
        let output = keying.output().fingerprint();
        assert!(
            planned
                .recursion_enter_collections()
                .iter()
                .any(|collection| collection.fingerprint() == output)
        );
        assert!(steps.iter().any(|step| {
            step.operation().is_join() && step.input_fingerprints().contains(&output)
        }));
        assert!(!prelude.iter().any(|step| {
            step.operation() == Operation::KvToKv && step.unary_input().fingerprint() == output
        }));
    }

    #[test]
    fn a_rule_graph_uses_the_visible_instance_of_a_repeated_producer() {
        let program = flowlog_parser::test_harness::program(
            ".decl Seed(k:int32,l:int32)\n.input Seed\n\
             .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
             .decl A(k:int32,l:int32,a:int32,b:int32)\n.output A\n\
             .decl B(k:int32,l:int32,a:int32,b:int32)\n.output B\n\
             A(k,l,a,b) :- Seed(k,l), E(k,l,a,b).\n\
             B(k,l,a,b) :- A(k,l,_,_), E(k,l,a,b).",
        );
        let mut graph = Some(PlanGraph::new(/* incremental */ false));
        let mut plan = crate::planner::ProgramPlanner::from_program(&program, &mut graph)
            .unwrap()
            .into_strata();
        let [first, second] = plan.as_mut_slice() else {
            panic!("B reads A in a later stratum");
        };
        let keyed_e = first
            .non_recursive_static_transformations()
            .iter()
            .find(|step| {
                step.operation() == Operation::RowToKv
                    && step.unary_input().fingerprint() == compute_fp("e")
            })
            .unwrap()
            .clone();
        let shared = keyed_e.output().fingerprint();
        let (index, join) = second
            .non_recursive_static_transformations()
            .iter()
            .enumerate()
            .find(|(_, step)| {
                step.operation().is_join() && step.input_fingerprints().contains(&shared)
            })
            .expect("B joins the shared arrangement for E");
        let join_output = join.output().fingerprint();
        let parents = join.input_fingerprints();
        let local = parents.iter().copied().find(|&fp| fp != shared).unwrap();

        // Insert the second occurrence after normal sharing to exercise graph
        // rebuilding with equal fingerprints in different preludes.
        second
            .non_recursive_static_transformations_mut()
            .insert(index, keyed_e);
        let contributors = plan
            .iter()
            .map(rule_contributors)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let mut graph = graph.unwrap();
        replace_rule_plans(&plan, &contributors, &mut graph).unwrap();

        let graph_id = |fp| format!("{fp:#018x}");
        let tree = &graph.rules()[1].plan_tree;
        let fingerprints: Vec<_> = tree.iter().map(|node| node.fingerprint.clone()).collect();
        assert_eq!(fingerprints, [local, shared, join_output].map(graph_id));
        assert_eq!(
            tree[2].parents,
            parents.into_iter().map(graph_id).collect::<Vec<_>>()
        );
    }

    #[test]
    fn input_slots_and_reader_expressions_follow_the_same_layout() {
        let program = flowlog_parser::test_harness::program(
            ".decl E(a:int32,b:symbol)\n.input E\n\
             .decl Out(a:int32,b:symbol)\n.output Out\n\
             Out(a,b) :- E(a,b).",
        );
        let mut plan = crate::planner::ProgramPlanner::from_program(&program, &mut None)
            .unwrap()
            .into_strata();
        let input = compute_fp("e");
        let mut input_layouts = BTreeMap::new();
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Input(input),
            LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap(),
        );
        apply(
            &mut plan,
            &program,
            &mut input_layouts,
            &assignment,
            &mut None,
        )
        .unwrap();

        assert_eq!(
            input_layouts[&input],
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0)),
            ]
        );
        let reader = plan[0]
            .non_recursive_transformations()
            .find(|step| step.input_fingerprints() == [input])
            .expect("the projection reads E directly");
        let expressions: Vec<_> = reader
            .flow()
            .value()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(expressions, ["V1", "V0"]);
    }
}
