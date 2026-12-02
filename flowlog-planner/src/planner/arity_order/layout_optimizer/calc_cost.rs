//! Binary inversion scores and bounded evaluation of local layout conversions.

use std::collections::BTreeMap;
use std::collections::HashMap;

use flowlog_parser::Atom;
use flowlog_parser::Mutability;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::layout_plan::StepScope;
use super::Source;
use super::conversion_cost::SortColumns;
use super::conversion_cost::SortSite;
use super::utils::lookup_source;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;

/// Direct native inputs, output, and scoring work for one conversion.
#[derive(Debug, Clone)]
pub(super) struct CostTerm<'plan> {
    pub(super) site: SortSite,
    pub(super) inputs: Vec<Source<'plan>>,
    pub(super) output: Source<'plan>,
    pub(super) sort_columns: SortColumns,
    pub(super) work: usize,
}

impl<'plan> CostTerm<'plan> {
    #[must_use]
    fn new(
        site: SortSite,
        inputs: Vec<Source<'plan>>,
        output: Source<'plan>,
        sort_columns: SortColumns,
    ) -> Self {
        let mut fields = 0_usize;
        let sources = inputs.iter().chain(std::iter::once(&output));
        for source in sources {
            let (key, value) = source.arity();
            fields = fields
                .saturating_add(key)
                .saturating_add(value)
                .saturating_add(1);
        }
        Self {
            site,
            inputs,
            output,
            sort_columns,
            work: fields.saturating_mul(fields),
        }
    }
}

/// Connects existing input references to direct producers in execution scope.
/// Returns an internal error for an unavailable input or unbound feedback.
pub(super) fn prepare_costs<'plan>(
    plan: &'plan [StratumPlanner],
    input_layouts: &BTreeMap<u64, Vec<TransformationArgument>>,
) -> Result<Vec<CostTerm<'plan>>, PlanError> {
    let mut costs = Vec::new();
    let mut available: BTreeMap<_, _> = input_layouts
        .iter()
        .map(|(&relation, layout)| {
            (
                relation,
                Source::Input {
                    relation,
                    width: layout.len(),
                },
            )
        })
        .collect();
    available.insert(Atom::unit_fingerprint(), Source::Unit);
    let strata = plan.iter().enumerate();
    for (stratum, planned) in strata {
        let prelude = [
            (
                StepScope::Static,
                planned.non_recursive_static_transformations(),
            ),
            (
                StepScope::NonStatic,
                planned.non_recursive_non_static_transformations(),
            ),
        ];
        for (scope, steps) in prelude {
            prepare_transformations(steps, stratum, scope, &mut available, &mut costs)?;
        }
        if planned.is_recursive() && planned.recursion_leave_bindings().next().is_none() {
            continue;
        }
        let mut recursive = available.clone();
        for collection in planned.recursion_feedback_collections() {
            let (&relation, binding) = planned
                .relation_bindings()
                .iter()
                .find(|(_, binding)| binding.collapse().fingerprint() == collection.fingerprint())
                .ok_or_else(|| {
                    PlanError::internal(format!(
                        "feedback collection {:#018x} in stratum {stratum} has no relation binding",
                        collection.fingerprint(),
                    ))
                })?;
            recursive.insert(
                collection.fingerprint(),
                Source::BindingCollapse {
                    stratum,
                    relation,
                    binding,
                },
            );
        }
        prepare_transformations(
            planned.recursive_transformations(),
            stratum,
            StepScope::Recursive,
            &mut recursive,
            &mut costs,
        )?;
        for (&relation, binding) in planned.relation_bindings() {
            let sort_columns = match binding {
                RelationBinding::Dedup { .. } => SortColumns::All,
                RelationBinding::Lattice { .. } | RelationBinding::Choice { .. } => {
                    let inputs = binding.input_seed().into_iter().chain(
                        binding
                            .input_contributors()
                            .iter()
                            .map(|input| input.as_ref()),
                    );
                    // This property is shared by all union inputs and does
                    // not change with a candidate layout.
                    if inputs
                        .into_iter()
                        .any(|input| input.mutability() == Mutability::Mutable)
                    {
                        SortColumns::All
                    } else {
                        SortColumns::GroupKey
                    }
                }
            };
            let output = Source::BindingCollapse {
                stratum,
                relation,
                binding,
            };
            if let Some(seed) = binding.input_seed() {
                let source = lookup_source(&available, seed.fingerprint())?;
                costs.push(CostTerm::new(
                    SortSite::SeedAdapter { stratum, relation },
                    vec![source],
                    output,
                    SortColumns::All,
                ));
                costs.push(CostTerm::new(
                    SortSite::BindingInput {
                        stratum,
                        relation,
                        input: 0,
                    },
                    vec![source],
                    output,
                    sort_columns,
                ));
            }
            let offset = usize::from(binding.input_seed().is_some());
            let contributors = binding.input_contributors().iter().enumerate();
            for (input, contributor) in contributors {
                let source = lookup_source(&recursive, contributor.fingerprint())?;
                let location = LayoutLocation::BindingContributor {
                    stratum,
                    relation,
                    contributor: input,
                };
                let view = source.input_view(location, contributor);
                costs.push(CostTerm::new(
                    SortSite::InputAdapter(location),
                    vec![source],
                    view,
                    SortColumns::All,
                ));
                costs.push(CostTerm::new(
                    SortSite::BindingInput {
                        stratum,
                        relation,
                        input: input + offset,
                    },
                    vec![view],
                    output,
                    sort_columns,
                ));
            }
        }
        // Seeds above must resolve before any current binding is published.
        for (&relation, binding) in planned.relation_bindings() {
            let visible = !planned.is_recursive()
                || planned
                    .recursion_leave_bindings()
                    .any(|export| export.output().fingerprint() == binding.output().fingerprint());
            if !visible {
                continue;
            }
            let collapse = Source::BindingCollapse {
                stratum,
                relation,
                binding,
            };
            let output = if binding.collapse() == binding.output() {
                collapse
            } else {
                let output = Source::BindingOutput { binding };
                costs.push(CostTerm::new(
                    SortSite::BindingExport { stratum, relation },
                    vec![collapse],
                    output,
                    SortColumns::All,
                ));
                output
            };
            available.insert(binding.output().fingerprint(), output);
        }
    }
    Ok(costs)
}

/// Resolves each input before publishing the step's output in this scope.
fn prepare_transformations<'plan>(
    steps: &'plan [Transformation],
    stratum: usize,
    scope: StepScope,
    available: &mut BTreeMap<u64, Source<'plan>>,
    costs: &mut Vec<CostTerm<'plan>>,
) -> Result<(), PlanError> {
    let steps = steps.iter().enumerate();
    for (index, step) in steps {
        let location = StepLocation {
            stratum,
            scope,
            index,
        };
        let (left, right) = step.inputs();
        let mut inputs = vec![lookup_source(available, left.fingerprint())?];
        if let Some(right) = right {
            inputs.push(lookup_source(available, right.fingerprint())?);
        }
        if !step.is_map() {
            let readers = std::iter::once(left.as_ref()).chain(right.map(|reader| reader.as_ref()));
            let sources = inputs.iter_mut().zip(readers).enumerate();
            for (input, (source, reader)) in sources {
                let location = LayoutLocation::TransformationInput {
                    step: location,
                    input,
                };
                let view = source.input_view(location, reader);
                costs.push(CostTerm::new(
                    SortSite::InputAdapter(location),
                    vec![*source],
                    view,
                    SortColumns::All,
                ));
                *source = view;
            }
        }
        let output = Source::Transformation { location, step };
        costs.push(CostTerm::new(
            SortSite::Transformation(location),
            inputs,
            output,
            SortColumns::All,
        ));
        available.insert(step.output().fingerprint(), output);
    }
    Ok(())
}

/// Caps the estimate at `limit + 1` so exhaustion cannot overflow a budget.
#[must_use]
pub(super) fn cost_work(costs: &[CostTerm<'_>], limit: usize) -> usize {
    let mut work = 0_usize;
    for cost in costs {
        work = work.saturating_add(cost.work);
        if work > limit {
            return limit.saturating_add(1);
        }
    }
    work.max(1)
}

/// Every score consumes work, including an observation or normalization.
#[derive(Debug)]
pub(super) struct CostEvaluator {
    remaining_work: usize,
    cache: HashMap<Vec<usize>, u128>,
    pub(super) evaluations: usize,
}

impl CostEvaluator {
    #[must_use]
    pub(super) fn new(work_budget: usize) -> Self {
        Self {
            remaining_work: work_budget,
            cache: HashMap::new(),
            evaluations: 0,
        }
    }

    #[must_use]
    pub(super) fn has_budget(&self) -> bool {
        self.remaining_work > 0
    }

    /// Returns `None` on exhausted budget, arithmetic overflow, or a scan
    /// exceeding the binary model's 64-coordinate domain.
    #[must_use]
    pub(super) fn score(
        &mut self,
        costs: &[CostTerm<'_>],
        choice: &LayoutAssignment,
    ) -> Option<u128> {
        let work = cost_work(costs, self.remaining_work);
        if work > self.remaining_work {
            self.remaining_work = 0;
            return None;
        }
        self.remaining_work -= work;
        self.evaluations += 1;
        let mut total = 0_u128;
        for cost in costs {
            let permutation = cost.analyze(choice)?.permutation()?;
            let value = if let Some(&value) = self.cache.get(&permutation) {
                value
            } else {
                let value = binary_inversions(&permutation)?;
                self.cache.insert(permutation, value);
                value
            };
            total = total.checked_add(value)?;
        }
        Some(total)
    }
}

/// Counts strict inversions among complete binary records under `permutation`.
/// Returns `None` for an invalid permutation or more than 64 coordinates.
#[must_use]
fn binary_inversions(permutation: &[usize]) -> Option<u128> {
    let width = permutation.len();
    if width > 64 {
        return None;
    }
    let mut remaining = (1_u128 << width) - 1;
    let mut cost = 0_u128;
    let targets = permutation.iter().enumerate();
    for (depth, &position) in targets {
        let bit = 1_u128.checked_shl(position.try_into().ok()?)?;
        if remaining & bit == 0 {
            return None;
        }
        let remaining_before = (remaining & (bit - 1)).count_ones() as usize;
        if remaining_before > 0 {
            // The first differing target bit points forward while the first
            // differing source bit points backward. Earlier matching target
            // bits constrain the other pair coordinates.
            let shift = 2 * width - 3 - depth - remaining_before;
            let prefixes = (1_u128 << remaining_before) - 1;
            cost = cost.checked_add(prefixes.checked_shl(shift.try_into().ok()?)?)?;
        }
        remaining &= !bit;
    }
    Some(cost)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::super::super::layout_plan::LayoutLocation;
    use super::super::super::rewrite::LayoutPermutation;
    use super::*;
    use crate::planner::Operation;
    use crate::planner::TransformationArgument;
    use crate::test_harness::program_planner;

    // Cases: available scoring work, conversion score.
    #[rstest]
    #[case::zero_work(0, None)]
    #[case::insufficient_work(1, None)]
    #[case::sufficient_work(usize::MAX, Some(0))]
    fn scoring_requires_enough_work_for_the_entire_conversion(
        #[case] budget: usize,
        #[case] expected: Option<u128>,
    ) {
        let plan = program_planner(
            ".decl R(x:int32)\n.input R\n.decl Out(x:int32)\n.printsize Out\n\
             Out(x) :- R(x).",
        );
        let relation = compute_fp("r");
        let inputs = BTreeMap::from([(relation, plan.input_layout(relation).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let mut evaluator = CostEvaluator::new(budget);
        assert_eq!(
            evaluator.score(&costs, &LayoutAssignment::default()),
            expected,
        );
    }

    #[test]
    fn existing_seed_references_keep_their_outer_producer_separate_from_feedback() {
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
        let seed = costs
            .iter()
            .find(|cost| {
                matches!(cost.site,
                    SortSite::BindingInput { stratum, relation, input: 0 }
                    if relation == reach && plan.strata()[stratum].is_recursive())
            })
            .unwrap();
        let SortSite::BindingInput { stratum, .. } = seed.site else {
            unreachable!()
        };
        assert!(matches!(seed.inputs[0],
            Source::BindingCollapse { stratum: owner, relation, .. }
            if owner < stratum && relation == reach));
        let feedback = LayoutLocation::BindingCollapse {
            stratum,
            relation: reach,
        };
        assert_eq!(seed.output.layout(), Some(feedback));
        assert!(costs.iter().any(|cost| {
            matches!(cost.site, SortSite::Transformation(location)
                if location.stratum == stratum && location.scope == StepScope::Recursive)
                && cost
                    .inputs
                    .iter()
                    .any(|source| source.producer_layout() == Some(feedback))
        }));
    }

    #[test]
    fn shared_join_buffer_is_charged_once_before_projected_binding_inputs() {
        let plan = program_planner(
            ".decl A(x:int32,z:int32)\n.decl B(z:int32,y:int32)\n\
             .decl P(x:int32,y:int32)\n.decl Q(y:int32)\n\
             .input A\n.input B\n.printsize P\n.printsize Q\n\
             P(x,y) :- A(x,z), B(z,y).\n\
             Q(y) :- A(x,z), B(z,y).",
        );
        let inputs: BTreeMap<_, _> = ["a", "b"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let join_buffers: Vec<_> = costs
            .iter()
            .filter(|cost| {
                matches!(cost.output, Source::Transformation { step, .. }
                    if step.operation() == Operation::JoinToRow)
            })
            .collect();
        assert_eq!(join_buffers.len(), 1);
        let bindings: Vec<_> = costs
            .iter()
            .filter(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .collect();
        assert_eq!(bindings.len(), 2);
        let p = bindings
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::BindingInput { relation, .. }
                if relation == compute_fp("p"))
            })
            .copied()
            .unwrap();
        let output = p.output.layout().unwrap();
        let Source::BindingCollapse { binding, .. } = p.output else {
            panic!("P has a relation binding collapse");
        };
        let declaration_slots = binding.collapse().relation_layout(2).unwrap();
        let order: Vec<_> = declaration_slots
            .iter()
            .map(|argument| match argument {
                TransformationArgument::KV((false, slot)) => *slot,
                TransformationArgument::KV((true, _)) | TransformationArgument::Jn(_) => {
                    unreachable!()
                }
            })
            .collect();
        let mut choice = LayoutAssignment::default();
        let permutation = LayoutPermutation::try_new(vec![], order).unwrap();
        choice.layouts.insert(output, permutation.clone());
        choice.layouts.insert(
            join_buffers[0].output.layout().unwrap(),
            permutation.clone(),
        );
        choice
            .layouts
            .insert(p.inputs[0].layout().unwrap(), permutation);
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(evaluator.score(std::slice::from_ref(p), &choice), Some(0));
        let q = bindings
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::BindingInput { relation, .. }
                if relation == compute_fp("q"))
            })
            .copied()
            .unwrap();
        assert_eq!(evaluator.score(std::slice::from_ref(q), &choice), Some(0));
        let adapter = q.inputs[0].layout().unwrap();
        let adapter = costs
            .iter()
            .find(|cost| cost.site == SortSite::InputAdapter(adapter))
            .unwrap();
        assert_eq!(
            evaluator.score(std::slice::from_ref(adapter), &choice),
            Some(0)
        );
        let Source::Transformation {
            location: projection,
            ..
        } = adapter.inputs[0]
        else {
            panic!("Q projects the shared join output");
        };
        let projection = costs
            .iter()
            .find(|cost| cost.site == SortSite::Transformation(projection))
            .unwrap();
        assert_eq!(
            evaluator.score(std::slice::from_ref(projection), &choice),
            Some(1)
        );
    }

    #[test]
    fn a_shared_projection_is_charged_once_before_aligned_binding_inputs() {
        let plan = program_planner(
            ".decl R(a:int32,b:int32,c:int32)\n.input R\n\
             .decl P(b:int32,c:int32)\n.printsize P\n\
             .decl Q(b:int32,c:int32)\n.printsize Q\n\
             P(b,c) :- R(_,b,c).\nQ(b,c) :- R(_,b,c).",
        );
        let relation = compute_fp("r");
        let inputs = BTreeMap::from([(relation, plan.input_layout(relation).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let projections = costs
            .iter()
            .filter(|cost| matches!(cost.output, Source::Transformation { .. }));
        assert_eq!(projections.count(), 1);
        let binding_inputs: Vec<_> = costs
            .iter()
            .filter(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .cloned()
            .collect();
        let mut evaluator = CostEvaluator::new(usize::MAX);
        let choice = LayoutAssignment::default();
        assert_eq!(evaluator.score(&costs, &choice), Some(6));
        assert_eq!(evaluator.score(&binding_inputs, &choice), Some(0));
    }

    #[test]
    fn an_identity_binding_exports_its_selected_collapse_without_another_map() {
        let plan = program_planner(
            ".decl R(x:int32,y:int32)\n.input R\n\
             .decl Out(x:int32,y:int32)\n.printsize Out\nOut(x,y) :- R(x,y).",
        );
        let input = compute_fp("r");
        let inputs = BTreeMap::from([(input, plan.input_layout(input).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        assert!(
            !costs
                .iter()
                .any(|cost| matches!(cost.site, SortSite::BindingExport { .. }))
        );
        let binding = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let Source::BindingCollapse {
            stratum, relation, ..
        } = binding.output
        else {
            panic!("Out has a relation binding collapse");
        };
        let Some(LayoutLocation::Transformation(contributor)) = binding.inputs[0].producer_layout()
        else {
            panic!("Out reads its sole map contributor");
        };
        let output = LayoutLocation::BindingCollapse { stratum, relation };
        let mut choice = LayoutAssignment::default();
        for location in [
            output,
            binding.inputs[0].layout().unwrap(),
            LayoutLocation::Transformation(contributor),
        ] {
            choice.layouts.insert(
                location,
                LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap(),
            );
        }
        let cases = [
            (SortSite::Transformation(contributor), 1),
            (
                SortSite::BindingInput {
                    stratum,
                    relation,
                    input: 0,
                },
                0,
            ),
        ];
        let mut evaluator = CostEvaluator::new(usize::MAX);
        for (site, expected) in cases {
            let cost = costs.iter().find(|cost| cost.site == site).unwrap();
            assert_eq!(
                evaluator.score(std::slice::from_ref(cost), &choice),
                Some(expected),
                "{site:?}",
            );
        }
        assert_eq!(evaluator.score(&costs, &choice), Some(1));
    }

    #[test]
    fn a_lattice_seed_adapter_and_grouping_have_separate_conversion_costs() {
        let plan = program_planner(
            ".decl Dist(a:int32,v:min<int32>,b:int32)\n.input Dist\n\
             .decl Cand(a:int32,v:int32,b:int32)\n.input Cand\n\
             Dist(a,v,b) :- Cand(a,v,b).\n.printsize Dist\n",
        );
        let dist = compute_fp("dist");
        let inputs: BTreeMap<_, _> = [dist, compute_fp("cand")]
            .map(|relation| (relation, plan.input_layout(relation).unwrap().to_vec()))
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let cost = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::SeedAdapter { relation, .. } if relation == dist)
            })
            .unwrap();
        let Source::BindingCollapse {
            stratum, relation, ..
        } = cost.output
        else {
            panic!("Dist has a relation binding collapse");
        };
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(dist),
            LayoutPermutation::try_new(Vec::new(), vec![0, 2, 1]).unwrap(),
        );
        let sites = [
            SortSite::SeedAdapter { stratum, relation },
            SortSite::BindingInput {
                stratum,
                relation,
                input: 0,
            },
        ];
        let mut evaluator = CostEvaluator::new(usize::MAX);
        let mut selected = Vec::new();
        for site in sites {
            let cost = costs.iter().find(|cost| cost.site == site).unwrap();
            assert_eq!(
                evaluator.score(std::slice::from_ref(cost), &choice),
                Some(2),
                "{site:?}",
            );
            selected.push(cost.clone());
        }
        assert_eq!(evaluator.score(&selected, &choice), Some(4));
    }

    /// The formula depends only on coordinate order, not planner construction.
    // Cases: completed target permutation, binary-record inversions.
    #[rstest]
    #[case::identity(&[0, 1, 2], 0)]
    #[case::late_swap(&[0, 2, 1], 2)]
    #[case::early_swap(&[1, 0, 2], 4)]
    #[case::projection_completion(&[2, 0, 1], 6)]
    #[case::wide_projection_completion(&[2, 3, 4, 0, 1], 168)]
    fn binary_cost_counts_inversions(#[case] permutation: &[usize], #[case] expected: u128) {
        assert_eq!(binary_inversions(permutation), Some(expected));
    }

    // Cases: invalid coordinate order.
    #[rstest]
    #[case::duplicate(&[0, 0])]
    #[case::out_of_range(&[0, 2])]
    fn binary_cost_rejects_invalid_permutations(#[case] permutation: &[usize]) {
        assert_eq!(binary_inversions(permutation), None);
    }

    #[test]
    fn binary_cost_rejects_more_than_64_scan_dimensions() {
        let permutation: Vec<_> = (0..65).collect();
        assert_eq!(binary_inversions(&permutation), None);
    }
}
