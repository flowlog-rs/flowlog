//! Forward application of selected layouts to the existing stratum plans.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use flowlog_parser::Program;
use flowlog_profiler::PlanGraph;
use upstream_rewrite::RewrittenOutput;
use upstream_rewrite::adapt_input;
use upstream_rewrite::resolve_upstream_output;

use crate::planner::Collection;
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

/// Applies choices in evaluation order without rebuilding stratification,
/// sharing or mutability. An error aborts planning; the partially rewritten
/// plan must not be reused.
pub(in crate::planner::arity_order) fn apply(
    plan: &mut [StratumPlanner],
    program: &Program,
    input_layouts: &mut BTreeMap<u64, Vec<TransformationArgument>>,
    assignment: &LayoutAssignment,
    plan_graph: &mut Option<PlanGraph>,
) -> Result<(), PlanError> {
    let mut assignment = assignment.clone();
    prefer_direct_readers(plan, &mut assignment);
    let mut outputs = HashMap::new();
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
        outputs.insert(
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
        rewrite_stratum(planned, stratum, &assignment, &mut outputs)?;
    }
    if let Some(graph) = plan_graph {
        replace_rule_plans(plan, &rule_contributors, graph)?;
    }
    Ok(())
}

/// Keeps a keyed producer's assigned order if some reader can use it
/// directly. Otherwise adopts the first requested order, so at least one
/// reader can reuse the arrangement without an adapter.
fn prefer_direct_readers(plan: &[StratumPlanner], assignment: &mut LayoutAssignment) {
    let mut producers: HashMap<_, _> = located_steps(plan)
        .filter(|(_, step)| step.need_arrange())
        .map(|(step, transformation)| {
            let output = transformation.output();
            let location = LayoutLocation::Transformation(step);
            let assigned = assignment.layout(location, output.arity());
            let recursive_scope = (step.scope == StepScope::Recursive).then_some(step.stratum);
            (
                (recursive_scope, output.fingerprint()),
                (location, assigned, None),
            )
        })
        .collect();
    for (step, transformation) in located_steps(plan).filter(|(_, step)| !step.is_map()) {
        let (left, right) = transformation.inputs();
        let inputs = std::iter::once(left).chain(right).enumerate();
        for (input, reader) in inputs {
            let fingerprint = reader.fingerprint();
            let local_scope = (step.scope == StepScope::Recursive).then_some(step.stratum);
            let local = (local_scope, fingerprint);
            let producer = if producers.contains_key(&local) {
                local
            } else {
                (None, fingerprint)
            };
            let Some((_, assigned, preferred)) = producers.get_mut(&producer) else {
                continue;
            };
            let location = LayoutLocation::TransformationInput { step, input };
            let requested = assignment.layout(location, reader.arity());
            if preferred.is_none() || requested == *assigned {
                *preferred = Some(requested);
            }
        }
    }
    for (location, assigned, preferred) in producers.into_values() {
        if let Some(layout) = preferred
            && layout != assigned
        {
            assignment.layouts.insert(location, layout);
        }
    }
}

fn located_steps(plan: &[StratumPlanner]) -> impl Iterator<Item = (StepLocation, &Transformation)> {
    plan.iter().enumerate().flat_map(|(stratum, planned)| {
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
        .into_iter()
        .flat_map(move |(scope, steps)| {
            steps.iter().enumerate().map(move |(index, step)| {
                (
                    StepLocation {
                        stratum,
                        scope,
                        index,
                    },
                    step,
                )
            })
        })
    })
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
            .map(|step| (step.output().fingerprint(), *step))
            .collect();
        for head in heads {
            let contributor =
                &planned.relation_bindings()[&head.relation].input_contributors()[head.contributor];
            let mut pending = vec![contributor.fingerprint()];
            let mut reached = HashSet::new();
            while let Some(fingerprint) = pending.pop() {
                if let Some(step) = producers.get(&fingerprint)
                    && reached.insert(fingerprint)
                {
                    pending.extend(step.input_fingerprints());
                }
            }
            let tree = pipeline
                .iter()
                .filter(|step| reached.contains(&step.output().fingerprint()))
                .map(|step| {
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
    outer: &mut HashMap<u64, RewrittenOutput>,
) -> Result<(), PlanError> {
    let producer_scopes: HashMap<_, _> = [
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
        assignment,
        outer,
    )?;
    rewrite_steps(
        planned.non_recursive_non_static_transformations_mut(),
        stratum,
        StepScope::NonStatic,
        assignment,
        outer,
    )?;
    let recursive = planned.is_recursive();
    let leaving: BTreeSet<_> = planned
        .recursion_leave_bindings()
        .map(|binding| binding.output().fingerprint())
        .collect();
    let mut inner = outer.clone();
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
            inner.insert(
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
        assignment,
        &mut inner,
    )?;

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
            let upstream = resolve_upstream_output(contributor, &inner)?;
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
            let upstream = resolve_upstream_output(seed, outer)?;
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
            inner
                .get(&collection.fingerprint())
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
        let upstream = resolve_upstream_output(collection, outer)?;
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
            outer.insert(
                relation,
                RewrittenOutput {
                    collection: Arc::clone(binding.output()),
                    permutation,
                },
            );
        }
    }
    *planned.relation_bindings_mut() = bindings;
    planned.build_non_static_enter_collections();
    Ok(())
}

fn push_prelude_adapter(planned: &mut StratumPlanner, adapter: Transformation) {
    let steps = if adapter.output().mutability().is_static() {
        planned.non_recursive_static_transformations_mut()
    } else {
        planned.non_recursive_non_static_transformations_mut()
    };
    if !steps
        .iter()
        .any(|step| step.output().fingerprint() == adapter.output().fingerprint())
    {
        steps.push(adapter);
    }
}

fn rewrite_steps(
    steps: &mut Vec<Transformation>,
    stratum: usize,
    scope: StepScope,
    assignment: &LayoutAssignment,
    outputs: &mut HashMap<u64, RewrittenOutput>,
) -> Result<Vec<Transformation>, PlanError> {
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
            let upstream = resolve_upstream_output(reader, outputs)?;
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
                    // A map preserves its weight, so adapting an outer input
                    // with a different weight must happen before the loop.
                    if scope == StepScope::Recursive
                        && adapter.output().mutability() != original.output().mutability()
                    {
                        prelude_adapters.push(adapter);
                    } else {
                        steps.push(adapter);
                    }
                }
                rewritten
            };
            inputs.push(rewritten);
        }
        let permutation = assignment.layout(
            LayoutLocation::Transformation(location),
            original.output().arity(),
        );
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
        outputs.insert(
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
        let steps = [
            (
                StepScope::Static,
                plan[stratum].non_recursive_static_transformations(),
            ),
            (
                StepScope::NonStatic,
                plan[stratum].non_recursive_non_static_transformations(),
            ),
            (
                StepScope::Recursive,
                plan[stratum].recursive_transformations(),
            ),
        ];
        for (scope, steps) in steps {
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

    fn initial_inputs(source: &str) -> HashMap<u64, RewrittenOutput> {
        let program = flowlog_parser::test_harness::program(source);
        program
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
            .collect()
    }

    #[test]
    fn only_a_seed_with_a_different_physical_layout_gets_an_adapter() {
        let mut plan = program_planner(TC).into_strata();
        assert_eq!(plan.len(), 2);
        let mut assignment = LayoutAssignment::default();
        select_binding(&mut assignment, &plan, 1);
        let original_static_steps = plan[1].non_recursive_static_transformations().len();
        let mut outer = initial_inputs(TC);
        rewrite_stratum(&mut plan[0], 0, &assignment, &mut outer).unwrap();
        rewrite_stratum(&mut plan[1], 1, &assignment, &mut outer).unwrap();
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
        let mut outer = initial_inputs(TC);
        rewrite_stratum(&mut plan[0], 0, &assignment, &mut outer).unwrap();
        rewrite_stratum(&mut plan[1], 1, &assignment, &mut outer).unwrap();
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
        let mut plan = crate::planner::ProgramPlanner::from_program(&program, &mut graph)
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
        let mut outer = initial_inputs(TC);
        rewrite_stratum(&mut plan[0], 0, &assignment, &mut outer).unwrap();
        rewrite_stratum(&mut plan[1], 1, &assignment, &mut outer).unwrap();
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

    // Cases: both readers request the same new layout.
    #[rstest]
    #[case::one_reader_keeps_the_original(false)]
    #[case::both_readers_choose_the_same_order(true)]
    fn shared_join_arrangements_only_adapt_readers_with_a_different_order(
        #[case] same_order: bool,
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
        let joins: Vec<_> = steps
            .iter()
            .enumerate()
            .filter(|(_, step)| !step.is_unary())
            .collect();
        let [(_, first), (_, second)] = joins.as_slice() else {
            panic!("each rule has one join");
        };
        let shared_input = |join: &Transformation| {
            let (left, right) = join.binary_input();
            [left, right]
                .into_iter()
                .find(|input| input.arity() == (2, 2))
                .unwrap()
                .fingerprint()
        };
        let shared = shared_input(first);
        assert_eq!(shared_input(second), shared);
        let original_count = steps.len();
        let mut assignment = LayoutAssignment::default();
        let selected = joins.iter().skip(usize::from(!same_order));
        for &(index, join) in selected {
            let (left, right) = join.binary_input();
            for (input, reader) in [left, right].into_iter().enumerate() {
                let value = if reader.arity().1 == 2 {
                    vec![1, 0]
                } else {
                    vec![0]
                };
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
        prefer_direct_readers(&plan, &mut assignment);
        let stratum = &mut plan[0];
        rewrite_stratum(stratum, 0, &assignment, &mut initial_inputs(source)).unwrap();
        let steps = stratum.non_recursive_static_transformations();
        assert_eq!(steps.len(), original_count + usize::from(!same_order));
        if same_order {
            let joins: Vec<_> = steps.iter().filter(|step| !step.is_unary()).collect();
            assert_eq!(shared_input(joins[0]), shared_input(joins[1]));
            assert_ne!(shared_input(joins[0]), shared);
            return;
        }
        let adapter = steps
            .iter()
            .find(|step| {
                step.is_map()
                    && step.unary_input().fingerprint() == shared
                    && step.output().arity() == (2, 2)
            })
            .unwrap();
        assert_eq!(
            adapter
                .flow()
                .key()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["K1", "K0"]
        );
        assert_eq!(
            adapter
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["V1", "V0"]
        );
        let consumers: Vec<_> = steps.iter().filter(|step| !step.is_unary()).collect();
        assert!(
            consumers
                .iter()
                .any(|step| step.input_fingerprints().contains(&shared))
        );
        assert!(consumers.iter().any(|step| {
            step.input_fingerprints()
                .contains(&adapter.output().fingerprint())
        }));
    }

    // Cases: seed mutability modifier, adapter stays inside the loop.
    #[rstest]
    #[case::same_weight("", true)]
    #[case::static_adapter_in_the_prelude(" mutable", false)]
    fn recursive_layout_adapters_respect_the_loop_weight(
        #[case] seed_mutability: &str,
        #[case] inside: bool,
    ) {
        let source = format!(
            "\
            .decl Seed(k:int32,l:int32){seed_mutability}\n.input Seed\n\
            .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
            .decl A(k:int32,l:int32)\n.output A\n\
            .decl B(k:int32,l:int32)\n.output B\n\
            A(k,l) :- Seed(k,l).\n\
            A(a,b) :- B(k,l), E(k,l,a,b).\n\
            B(a,b) :- A(k,l), E(k,l,a,b).\n"
        );
        let mut plan = program_planner(&source).into_strata();
        let (stratum, recursive) = plan
            .iter()
            .enumerate()
            .find(|(_, planned)| planned.is_recursive())
            .unwrap();
        let joins: Vec<_> = recursive
            .recursive_transformations()
            .iter()
            .enumerate()
            .filter(|(_, step)| !step.is_unary())
            .collect();
        let [(_, first), (index, second)] = joins.as_slice() else {
            panic!("each recursive rule has one join");
        };
        let shared = first
            .inputs()
            .1
            .into_iter()
            .chain([first.inputs().0])
            .find(|input| input.arity() == (2, 2))
            .unwrap()
            .fingerprint();
        let mut assignment = LayoutAssignment::default();
        let (left, right) = second.binary_input();
        for (input, reader) in [left, right].into_iter().enumerate() {
            let (_, value_count) = reader.arity();
            assignment.layouts.insert(
                LayoutLocation::TransformationInput {
                    step: StepLocation {
                        stratum,
                        scope: StepScope::Recursive,
                        index: *index,
                    },
                    input,
                },
                LayoutPermutation::try_new(vec![1, 0], (0..value_count).collect()).unwrap(),
            );
        }
        prefer_direct_readers(&plan, &mut assignment);
        let mut outer = initial_inputs(&source);
        for (index, planned) in plan.iter_mut().enumerate() {
            rewrite_stratum(planned, index, &assignment, &mut outer).unwrap();
        }
        let recursive = &plan[stratum];
        assert!(
            recursive
                .recursion_enter_collections()
                .iter()
                .any(|c| c.fingerprint() == shared)
        );
        let steps = recursive.recursive_transformations();
        let layouts = if inside {
            steps
        } else {
            recursive.non_recursive_static_transformations()
        };
        let adapter = layouts
            .iter()
            .find(|step| {
                step.operation() == crate::planner::Operation::KvToKv
                    && step.input_fingerprints().contains(&shared)
            })
            .unwrap();
        assert_eq!(
            recursive
                .recursion_enter_collections()
                .iter()
                .any(|input| input.fingerprint() == adapter.output().fingerprint()),
            !inside,
        );
        assert!(
            steps
                .iter()
                .any(|step| !step.is_map() && step.input_fingerprints().contains(&shared))
        );
    }
}
