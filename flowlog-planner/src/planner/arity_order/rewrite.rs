//! Forward application of selected layouts to the existing stratum plans.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use flowlog_parser::Program;
use flowlog_profiler::PlanGraph;
use upstream_rewrite::RewrittenOutput;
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
    let mut first_rule = 0;
    let strata = plan.iter_mut().enumerate();
    for (stratum, planned) in strata {
        let renames = rewrite_stratum(planned, stratum, assignment, &mut outputs)?;
        let end = first_rule + planned.rule_count();
        if let Some(graph) = plan_graph {
            graph
                .rename_rule_fingerprints(first_rule..end, &renames)
                .map_err(|error| PlanError::internal(error.to_string()))?;
        }
        first_rule = end;
    }
    Ok(())
}

fn rewrite_stratum(
    planned: &mut StratumPlanner,
    stratum: usize,
    assignment: &LayoutAssignment,
    outer: &mut HashMap<u64, RewrittenOutput>,
) -> Result<HashMap<u64, u64>, PlanError> {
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
    rewrite_steps(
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
        for contributor in binding.input_contributors() {
            let output = inner.get(&contributor.fingerprint()).ok_or_else(|| {
                PlanError::internal(format!("binding contributor {contributor} has no producer"))
            })?;
            if output.permutation != permutation {
                return Err(PlanError::internal(format!(
                    "binding {relation:#018x} requires {permutation:?}, but contributor \
                     {contributor} emits {:?}",
                    output.permutation,
                )));
            }
            contributors.push(Arc::clone(&output.collection));
        }
        // Do not publish this stratum's outputs until every seed has read the
        // preceding binding, even when feedback uses the same fingerprint.
        let seed = if let Some(seed) = binding.input_seed() {
            let upstream = resolve_upstream_output(seed, outer)?;
            if let Some(adapter) =
                binding_rewrite::adapt_seed(Arc::clone(upstream.collection()), binding.collapse())?
            {
                let adapted = Arc::clone(adapter.output());
                let steps = if adapted.mutability().is_static() {
                    planned.non_recursive_static_transformations_mut()
                } else {
                    planned.non_recursive_non_static_transformations_mut()
                };
                if !steps
                    .iter()
                    .any(|step| step.output().fingerprint() == adapted.fingerprint())
                {
                    steps.push(adapter);
                }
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
    needed.extend(seed_entries.iter().map(|seed| seed.fingerprint()));
    let mut entered = BTreeMap::new();
    for collection in planned.recursion_enter_collections() {
        let upstream = resolve_upstream_output(collection, outer)?;
        let collection = upstream.collection();
        if needed.contains(&collection.fingerprint()) {
            entered.insert(collection.fingerprint(), Arc::clone(collection));
        }
    }
    for seed in seed_entries {
        entered.insert(seed.fingerprint(), seed);
    }
    *planned.recursion_enter_collections_mut() = entered.into_values().collect();
    *planned.recursion_feedback_collections_mut() = feedback;
    let renames = inner
        .iter()
        .map(|(&before, output)| (before, output.collection.fingerprint()))
        .collect();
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
    Ok(renames)
}

fn rewrite_steps(
    steps: &mut Vec<Transformation>,
    stratum: usize,
    scope: StepScope,
    assignment: &LayoutAssignment,
    outputs: &mut HashMap<u64, RewrittenOutput>,
) -> Result<(), PlanError> {
    let originals = steps.iter_mut().enumerate();
    for (index, original) in originals {
        let location = StepLocation {
            stratum,
            scope,
            index,
        };
        let (left, right) = original.inputs();
        let left = resolve_upstream_output(left, outputs)?;
        let right = right
            .map(|input| resolve_upstream_output(input, outputs))
            .transpose()?;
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
            original,
            &left,
            right.as_ref(),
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
        *original = step;
    }
    // Distinct original layouts can become the same physical step. Keep every
    // old reference above, but emit the step once within this execution scope.
    let mut emitted = BTreeSet::new();
    steps.retain(|step| emitted.insert(step.output().fingerprint()));
    Ok(())
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;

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
        let binding = &stratum.relation_bindings()[&relation];
        let mut assignment = LayoutAssignment::default();
        let permutation = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        assignment.layouts.insert(
            LayoutLocation::BindingCollapse {
                stratum: 0,
                relation,
            },
            permutation.clone(),
        );
        let steps = stratum
            .non_recursive_static_transformations()
            .iter()
            .enumerate();
        for (index, step) in steps {
            if binding
                .input_contributor_fingerprints()
                .any(|fp| fp == step.output().fingerprint())
            {
                assignment.layouts.insert(
                    LayoutLocation::Transformation(StepLocation {
                        stratum: 0,
                        scope: StepScope::Static,
                        index,
                    }),
                    permutation.clone(),
                );
            }
        }
        rewrite_stratum(stratum, 0, &assignment, &mut initial_inputs(source)).unwrap();
        let steps = stratum.non_recursive_static_transformations();
        assert_eq!(steps.len(), 3);
        let a = &stratum.relation_bindings()[&compute_fp("a")];
        let b = &stratum.relation_bindings()[&relation];
        let [a_input] = a.input_contributors() else {
            panic!("A has one rule result");
        };
        let [b_input] = b.input_contributors() else {
            panic!("B has one rule result");
        };
        assert_ne!(a_input.fingerprint(), b_input.fingerprint());
        let adapters = [a_input, b_input].map(|input| {
            steps
                .iter()
                .find(|step| step.output().fingerprint() == input.fingerprint())
                .unwrap()
        });
        assert_eq!(
            adapters[0].unary_input().fingerprint(),
            adapters[1].unary_input().fingerprint(),
        );
        let expectations = [
            (adapters[0], a, ["V0", "V1"], [0, 1]),
            (adapters[1], b, ["V1", "V0"], [1, 0]),
        ];
        for (adapter, binding, expressions, slots) in expectations {
            assert!(adapter.is_binding_input());
            assert_eq!(
                adapter
                    .flow()
                    .value()
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>(),
                expressions,
            );
            assert_eq!(
                binding.collapse().relation_layout(2).unwrap(),
                slots.map(|index| TransformationArgument::KV((false, index))),
            );
        }
    }
}
