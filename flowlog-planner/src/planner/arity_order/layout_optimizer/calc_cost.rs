//! Binary inversion scores and bounded evaluation of local layout conversions.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::compute_fp;
use flowlog_parser::Atom;
use flowlog_parser::Mutability;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::layout_plan::StepScope;
use super::super::rewrite::JoinReaders;
use super::super::rewrite::LayoutPermutation;
use super::super::rewrite::join_readers;
use super::super::rewrite::output_layout_location;
use super::Source;
use super::conversion_cost::SortColumns;
use super::conversion_cost::SortSite;
use super::utils::lookup_source;
use crate::planner::FactorArgument;
use crate::planner::KeyValueLayout;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;

/// Direct native inputs, output, and scoring work for a sort site.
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
    let join_readers = join_readers(plan);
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
            prepare_transformations(
                steps,
                stratum,
                scope,
                &join_readers,
                &mut available,
                None,
                &mut costs,
            )?;
        }
        if planned.is_recursive() && planned.recursion_leave_bindings().next().is_none() {
            continue;
        }
        let mut recursive = BTreeMap::new();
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
                    feedback: true,
                },
            );
        }
        let recursive_steps = planned.recursive_transformations();
        prepare_transformations(
            recursive_steps,
            stratum,
            StepScope::Recursive,
            &join_readers,
            &mut recursive,
            Some(&available),
            &mut costs,
        )?;
        // Codegen selects the recursive clock from the loop body's mutability.
        let epoch_loop = recursive_steps
            .first()
            .is_some_and(|step| step.output().mutability() == Mutability::Mutable);
        for (&relation, binding) in planned.relation_bindings() {
            let dedup_before_reduction =
                epoch_loop && matches!(binding, RelationBinding::Choice { .. });
            let sort_columns = match binding {
                RelationBinding::Dedup { .. } => SortColumns::All,
                RelationBinding::Choice { .. } if dedup_before_reduction => SortColumns::Physical,
                RelationBinding::Lattice { .. } | RelationBinding::Choice { .. } => {
                    let mut inputs = binding.input_seed().into_iter().chain(
                        binding
                            .input_contributors()
                            .iter()
                            .map(|input| input.as_ref()),
                    );
                    // This property is shared by all union inputs and does
                    // not change with a candidate layout.
                    if inputs.any(|input| input.mutability() == Mutability::Mutable) {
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
                feedback: false,
            };
            if let Some(seed) = binding.input_seed() {
                let source = lookup_source(&available, None, seed.fingerprint())?;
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
                let source =
                    lookup_source(&recursive, Some(&available), contributor.fingerprint())?;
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
            if dedup_before_reduction {
                // The domain groups rows from the single deduplicated union.
                // The completed permutation preserves the payload order.
                costs.push(CostTerm::new(
                    SortSite::BindingReduction { stratum, relation },
                    vec![output],
                    output,
                    SortColumns::GroupKey,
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
                feedback: false,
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
    join_readers: &JoinReaders,
    available: &mut BTreeMap<u64, Source<'plan>>,
    outer_producers: Option<&BTreeMap<u64, Source<'plan>>>,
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
        let mut inputs = vec![lookup_source(
            available,
            outer_producers,
            left.fingerprint(),
        )?];
        if let Some(right) = right {
            inputs.push(lookup_source(
                available,
                outer_producers,
                right.fingerprint(),
            )?);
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
        let output = Source::Transformation {
            location,
            layout: output_layout_location(location, step, join_readers),
            step,
        };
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

#[derive(Debug, PartialEq, Eq, Hash)]
enum AdapterProducer {
    Native(LayoutLocation),
    Feedback(LayoutLocation),
    BindingOutput(*const RelationBinding),
}

impl AdapterProducer {
    fn of(source: Source<'_>) -> Option<Self> {
        Some(match source {
            Source::Input { relation, .. } => Self::Native(LayoutLocation::Input(relation)),
            Source::Transformation { location, .. } => {
                Self::Native(LayoutLocation::Transformation(location))
            }
            Source::BindingCollapse {
                stratum,
                relation,
                feedback,
                ..
            } => {
                let collapse = LayoutLocation::BindingCollapse { stratum, relation };
                if feedback {
                    Self::Feedback(collapse)
                } else {
                    Self::Native(collapse)
                }
            }
            Source::BindingOutput { binding } => Self::BindingOutput(std::ptr::from_ref(binding)),
            Source::Unit | Source::InputView { .. } => return None,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct AdapterKey<'plan> {
    producer: AdapterProducer,
    keyed: bool,
    reader_layout: &'plan KeyValueLayout,
    desired: LayoutPermutation,
}

impl<'plan> CostTerm<'plan> {
    /// Identifies a materialized input adapter that can be shared in this plan.
    fn adapter_key(&self, choice: &LayoutAssignment) -> Option<(usize, AdapterKey<'plan>)> {
        let (SortSite::InputAdapter(location), Source::InputView { reader, .. }) =
            (self.site, self.output)
        else {
            return None;
        };
        let producer = AdapterProducer::of(self.inputs[0])?;
        let (stratum, keyed) = match location {
            LayoutLocation::TransformationInput { step, .. } => (step.stratum, true),
            LayoutLocation::BindingContributor { stratum, .. } => (stratum, false),
            LayoutLocation::Input(_)
            | LayoutLocation::Transformation(_)
            | LayoutLocation::BindingCollapse { .. } => return None,
        };
        // The producer permutation is fixed for this candidate. The reader
        // layout and requested slots therefore determine both physical
        // layouts and the map's slot references.
        Some((
            stratum,
            AdapterKey {
                producer,
                keyed,
                reader_layout: reader.kv_layout(),
                desired: choice.layout(location, reader.arity()),
            },
        ))
    }

    /// Identifies an adapter over a map that can coalesce with another map
    /// in the same rewrite scope.
    fn coalesced_adapter_key(
        &self,
        choice: &LayoutAssignment,
        stratum: usize,
        adapter: &AdapterKey<'plan>,
        permutation: &[usize],
    ) -> Option<u64> {
        // Reuse across strata follows the original producer.
        let source = self.inputs[0];
        if !matches!(source, Source::Transformation { location, .. } if location.stratum == stratum)
        {
            return None;
        }
        let (producer, produced) = selected_map_key(source, choice)?;
        Some(compute_fp((
            producer,
            adapter.keyed,
            selected_columns(adapter.reader_layout.key(), produced.key()),
            selected_columns(adapter.reader_layout.value(), produced.value()),
            permutation,
        )))
    }

    /// Identifies a native row permutation in the same terms as an input adapter.
    fn row_projection_key(&self, location: StepLocation, order: &LayoutPermutation) -> Option<u64> {
        let Source::Transformation { step, .. } = self.output else {
            return None;
        };
        let input = step.unary_input();
        if step.operation() != Operation::RowToRow
            || input.arity().0 != 0
            || input.arity() != step.output().arity()
        {
            return None;
        }
        let TransformationFlow::KVToKV {
            key,
            value,
            constraints,
            compares,
        } = step.flow()
        else {
            return None;
        };
        if !key.is_empty() || !constraints.is_empty() || !compares.is_empty() {
            return None;
        }
        let reader_layout = input.kv_layout();
        let output = step.output().kv_layout();
        let slots = order
            .value()
            .iter()
            .map(|&column| {
                let expr = value.get(column)?;
                let FactorArgument::Var(TransformationArgument::KV((false, slot))) = expr.init
                else {
                    return None;
                };
                (expr.rest.is_empty()
                    && reader_layout.value().get(slot)? == &output.value()[column])
                    .then_some(slot)
            })
            .collect::<Option<Vec<_>>>()?;
        let key = AdapterKey {
            producer: AdapterProducer::of(self.inputs[0])?,
            keyed: false,
            reader_layout,
            desired: LayoutPermutation::try_new(Vec::new(), slots).ok()?,
        };
        Some(compute_fp((location.stratum, location.scope, key)))
    }

    /// Identifies a contributor adapter in the scope where it is emitted.
    fn contributor_projection_key(&self, stratum: usize, key: &AdapterKey<'_>) -> Option<u64> {
        let (
            SortSite::InputAdapter(LayoutLocation::BindingContributor { .. }),
            Source::InputView { reader, .. },
        ) = (self.site, self.output)
        else {
            return None;
        };
        let scope = if let Source::Transformation { location, .. } = self.inputs[0]
            && location.stratum == stratum
        {
            location.scope
        } else if reader.mutability().is_static() {
            StepScope::Static
        } else {
            StepScope::NonStatic
        };
        Some(compute_fp((stratum, scope, key)))
    }
}

/// Identifies map outputs eligible to coalesce in the same rewrite scope.
fn selected_map_key(
    source: Source<'_>,
    choice: &LayoutAssignment,
) -> Option<(u64, LayoutPermutation)> {
    let Source::Transformation {
        location,
        layout,
        step,
    } = source
    else {
        return None;
    };
    let TransformationFlow::KVToKV {
        key,
        value,
        constraints,
        compares,
    } = step.flow()
    else {
        return None;
    };
    let produced = choice.layout(layout, step.output().arity());
    let input = step.unary_input();
    let output = step.output().kv_layout();
    // Maps of the same original input in this scope share the input slot
    // remap. Their selected expressions can be compared before that remap.
    let fingerprint = compute_fp((
        location.stratum,
        location.scope,
        step.operation(),
        (input.fingerprint(), input.kv_layout()),
        (
            selected_columns(key, produced.key()),
            selected_columns(value, produced.value()),
            constraints,
            compares,
        ),
        (
            selected_columns(output.key(), produced.key()),
            selected_columns(output.value(), produced.value()),
        ),
    ));
    Some((fingerprint, produced))
}

fn selected_columns<'a, T>(columns: &'a [T], order: &[usize]) -> Vec<&'a T> {
    order.iter().map(|&slot| &columns[slot]).collect()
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
        // Keep map and input adapter reuse in sync with rewrite::apply.
        let mut maps = HashSet::new();
        let mut row_projections = HashSet::new();
        let mut adapters = HashSet::new();
        let mut coalesced_adapters = HashSet::new();
        for cost in costs {
            let permutation = cost.analyze(choice)?.permutation()?;
            let value = self.score_permutation(&permutation)?;
            if value == 0 {
                continue;
            }
            let projection = if let SortSite::Transformation(location) = cost.site
                && let Some((key, order)) = selected_map_key(cost.output, choice)
            {
                if !maps.insert(key) {
                    continue;
                }
                cost.row_projection_key(location, &order)
            } else if let Some((stratum, key)) = cost.adapter_key(choice) {
                if adapters.contains(&key)
                    || cost
                        .coalesced_adapter_key(choice, stratum, &key, &permutation)
                        .is_some_and(|key| !coalesced_adapters.insert(key))
                {
                    continue;
                }
                let projection = cost.contributor_projection_key(stratum, &key);
                adapters.insert(key);
                projection
            } else {
                None
            };
            if projection.is_some_and(|key| !row_projections.insert(key)) {
                continue;
            }
            total = total.checked_add(value)?;
        }
        Some(total)
    }

    fn score_permutation(&mut self, permutation: &[usize]) -> Option<u128> {
        if let Some(&value) = self.cache.get(permutation) {
            return Some(value);
        }
        let value = binary_inversions(permutation)?;
        self.cache.insert(permutation.to_vec(), value);
        Some(value)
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
    use std::collections::BTreeSet;

    use flowlog_common::compute_fp;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::super::super::rewrite::apply;
    use super::*;
    use crate::planner::Operation;
    use crate::planner::ProgramPlanner;
    use crate::planner::TransformationArgument;
    use crate::test_harness::program_planner;

    const JOIN_WITH_PRIVATE_KEYING: &str = "\
        .decl Seed(k:int32,l:int32)\n.input Seed\n\
        .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
        .decl A(k:int32,l:int32,a:int32,b:int32)\n.output A\n\
        A(k,l,a,b) :- Seed(k,l), E(k,l,a,b).\n";

    fn keys_e(step: &Transformation) -> bool {
        step.operation() == Operation::RowToKv
            && step.unary_input().fingerprint() == compute_fp("e")
    }

    #[test]
    fn a_private_keying_uses_its_join_input_layout_without_an_adapter_charge() {
        let plan = program_planner(JOIN_WITH_PRIVATE_KEYING);
        let inputs = ["e", "seed"].map(|relation| {
            let relation = compute_fp(relation);
            (relation, plan.input_layout(relation).unwrap().to_vec())
        });
        let costs = prepare_costs(plan.strata(), &BTreeMap::from(inputs)).unwrap();
        let adapter = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::InputAdapter(_))
                    && matches!(cost.inputs[0], Source::Transformation { step, .. } if keys_e(step))
            })
            .unwrap();
        let location = adapter.output.layout().unwrap();
        assert_eq!(adapter.inputs[0].layout(), Some(location));
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            location,
            LayoutPermutation::try_new(vec![1, 0], vec![0, 1]).unwrap(),
        );
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(
            evaluator.score(std::slice::from_ref(adapter), &choice),
            Some(0)
        );
    }

    // Cases: second value order, repeated producer, emitted adapters, score.
    #[rstest]
    #[case::shared(vec![0, 1], false, 1, 16)]
    #[case::different_layout(vec![1, 0], false, 2, 36)]
    #[case::different_producer(vec![0, 1], true, 2, 32)]
    fn adapter_charges_follow_the_emitted_producer_and_layout(
        #[case] second_value: Vec<usize>,
        #[case] repeated_producer: bool,
        #[case] emitted: usize,
        #[case] expected: u128,
    ) {
        let program = program(&format!(
            "{JOIN_WITH_PRIVATE_KEYING}\
             .decl B(k:int32,l:int32,a:int32,b:int32)\n.output B\n\
             B(k,l,a,b) :- A(k,l,_,_), E(k,l,a,b)."
        ));
        let plan = ProgramPlanner::from_program(&program, &mut None).unwrap();
        let inputs = ["e", "seed"].map(|relation| {
            let relation = compute_fp(relation);
            (relation, plan.input_layout(relation).unwrap().to_vec())
        });
        let mut strata = plan.into_strata();
        if repeated_producer {
            let producer = strata[0]
                .non_recursive_static_transformations()
                .iter()
                .find(|step| keys_e(step))
                .unwrap()
                .clone();
            let fingerprint = producer.output().fingerprint();
            let prelude = strata[1].non_recursive_static_transformations_mut();
            let join = prelude
                .iter()
                .position(|step| {
                    step.operation().is_join() && step.input_fingerprints().contains(&fingerprint)
                })
                .unwrap();
            prelude.insert(join, producer);
        }
        let costs = prepare_costs(&strata, &BTreeMap::from(inputs)).unwrap();
        let adapters: Vec<_> = costs
            .into_iter()
            .filter(|cost| {
                matches!(cost.site, SortSite::InputAdapter(_))
                    && matches!(cost.inputs[0], Source::Transformation { step, .. } if keys_e(step))
            })
            .collect();
        let [first, second] = adapters.as_slice() else {
            panic!("each stratum joins the keyed E arrangement");
        };
        let mut choice = LayoutAssignment::default();
        let targets = [(first, vec![0, 1]), (second, second_value)];
        for (adapter, values) in targets {
            let SortSite::InputAdapter(
                location @ LayoutLocation::TransformationInput { step, input },
            ) = adapter.site
            else {
                panic!("E is a join input");
            };
            let join = &strata[step.stratum].non_recursive_static_transformations()[step.index];
            let (left, right) = join.inputs();
            let other = if input == 0 { right.unwrap() } else { left };
            choice.layouts.insert(
                location,
                LayoutPermutation::try_new(vec![1, 0], values).unwrap(),
            );
            choice.layouts.insert(
                LayoutLocation::TransformationInput {
                    step,
                    input: 1 - input,
                },
                LayoutPermutation::try_new(vec![1, 0], (0..other.arity().1).collect()).unwrap(),
            );
        }
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(evaluator.score(&adapters, &choice), Some(expected));

        apply(
            &mut strata,
            &program,
            &mut BTreeMap::new(),
            &choice,
            &mut None,
        )
        .unwrap();
        let steps = strata
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations);
        let keyed_e: BTreeSet<_> = steps
            .clone()
            .filter(|step| keys_e(step))
            .map(|step| step.output().fingerprint())
            .collect();
        let emitted_adapters = steps.filter(|step| {
            step.operation() == Operation::KvToKv
                && keyed_e.contains(&step.unary_input().fingerprint())
        });
        assert_eq!(emitted_adapters.count(), emitted);
    }

    // Cases: B's producer order, emitted maps per kind, projection score, adapter score.
    #[rstest]
    #[case::coalesced(vec![2, 1, 0], 1, 40, 6)]
    #[case::distinct(vec![1, 0, 2], 2, 80, 12)]
    fn conversion_charges_follow_coalesced_map_outputs(
        #[case] b_order: Vec<usize>,
        #[case] emitted: usize,
        #[case] projection_score: u128,
        #[case] adapter_score: u128,
    ) {
        let program = program(
            ".decl R(k:int32,a:int32,b:int32)\n.input R\n\
             .decl S(k:int32,c:int32)\n.input S\n\
             .decl Wide(k:int32,a:int32,b:int32,c:int32)\n.printsize Wide\n\
             .decl A(a:int32,b:int32,c:int32)\n.printsize A\n\
             .decl B(a:int32,b:int32,c:int32)\n.printsize B\n\
             Wide(k,a,b,c) :- R(k,a,b), S(k,c).\n\
             A(b,a,c) :- R(k,a,b), S(k,c).\n\
             B(a,c,b) :- R(k,a,b), S(k,c).",
        );
        let plan = ProgramPlanner::from_program(&program, &mut None).unwrap();
        let inputs = ["r", "s"].map(|relation| {
            let relation = compute_fp(relation);
            (relation, plan.input_layout(relation).unwrap().to_vec())
        });
        let mut inputs = BTreeMap::from(inputs);
        let mut strata = plan.into_strata();
        let mut choice = LayoutAssignment::default();
        let [a, b] = ["a", "b"].map(compute_fp);
        let costs = prepare_costs(&strata, &inputs).unwrap();
        let projections: Vec<_> = costs.iter().filter(|cost| {
            matches!(cost.output, Source::Transformation { step, .. } if step.operation() == Operation::RowToRow)
        }).cloned().collect();
        assert_eq!(projections.len(), 2);
        let adapters: Vec<_> = costs.into_iter().filter(|cost| {
            matches!(cost.site, SortSite::InputAdapter(LayoutLocation::BindingContributor { relation, .. })
                if [a, b].contains(&relation))
        }).collect();
        assert_eq!(adapters.len(), 2);
        let orders = [
            (a, vec![0, 2, 1], vec![1, 0, 2]),
            (b, b_order, vec![0, 2, 1]),
        ];
        for (relation, producer_order, target_order) in orders {
            let contributor = LayoutLocation::BindingContributor {
                stratum: 0,
                relation,
                contributor: 0,
            };
            let adapter = adapters
                .iter()
                .find(|cost| cost.site == SortSite::InputAdapter(contributor))
                .unwrap();
            choice.layouts.insert(
                adapter.inputs[0].layout().unwrap(),
                LayoutPermutation::try_new(vec![], producer_order).unwrap(),
            );
            let target = LayoutPermutation::try_new(vec![], target_order).unwrap();
            choice.layouts.insert(
                LayoutLocation::BindingCollapse {
                    stratum: 0,
                    relation,
                },
                target.clone(),
            );
            choice.layouts.insert(contributor, target);
        }
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(
            evaluator.score(&projections, &choice),
            Some(projection_score)
        );
        assert_eq!(evaluator.score(&adapters, &choice), Some(adapter_score));

        apply(&mut strata, &program, &mut inputs, &choice, &mut None).unwrap();
        let maps = strata[0]
            .non_recursive_static_transformations()
            .iter()
            .filter(|step| step.operation() == Operation::RowToRow);
        assert_eq!(
            maps.clone()
                .filter(|step| step.unary_input().arity() == (0, 4))
                .count(),
            emitted
        );
        assert_eq!(
            maps.filter(|step| step.unary_input().arity() == (0, 3))
                .count(),
            emitted
        );
    }

    // Cases: B's output order, physically emitted maps, map and adapter score.
    #[rstest]
    #[case::same_projection(vec![0, 1, 2], 1, 8)]
    #[case::different_projection(vec![1, 0, 2], 2, 14)]
    fn a_local_native_projection_and_adapter_share_a_charge(
        #[case] b_order: Vec<usize>,
        #[case] emitted: usize,
        #[case] score: u128,
    ) {
        let program = program(
            ".decl R(x:int32,y:int32)\n.input R\n\
             .decl S(y:int32,z:int32)\n.input S\n\
             .decl A(x:int32,y:int32,z:int32)\n.printsize A\n\
             .decl B(z:int32,y:int32,x:int32)\n.printsize B\n\
             A(x,y,z) :- R(x,y), S(y,z).\n\
             B(z,y,x) :- R(x,y), S(y,z).",
        );
        let plan = ProgramPlanner::from_program(&program, &mut None).unwrap();
        let mut inputs = BTreeMap::from(["r", "s"].map(|name| {
            let relation = compute_fp(name);
            (relation, plan.input_layout(relation).unwrap().to_vec())
        }));
        let mut strata = plan.into_strata();
        let [a, b] = ["a", "b"].map(compute_fp);
        let contributor = |relation| LayoutLocation::BindingContributor {
            stratum: 0,
            relation,
            contributor: 0,
        };
        let costs = prepare_costs(&strata, &inputs).unwrap();
        let maps: Vec<_> = costs
            .into_iter()
            .filter(|cost| {
                cost.site == SortSite::InputAdapter(contributor(a))
                    || matches!(cost.output, Source::Transformation { step, .. }
                        if step.operation() == Operation::RowToRow)
            })
            .collect();
        let [native, adapter] = maps.as_slice() else {
            panic!("expected a native map and A's input adapter");
        };
        assert!(matches!(native.site, SortSite::Transformation(_)));
        assert_eq!(adapter.site, SortSite::InputAdapter(contributor(a)));
        let mut choice = LayoutAssignment::default();
        let b_layout = LayoutPermutation::try_new(vec![], b_order).unwrap();
        choice
            .layouts
            .insert(native.output.layout().unwrap(), b_layout.clone());
        for (relation, layout) in [
            (
                a,
                LayoutPermutation::try_new(vec![], vec![2, 1, 0]).unwrap(),
            ),
            (b, b_layout),
        ] {
            choice.layouts.insert(contributor(relation), layout.clone());
            choice.layouts.insert(
                LayoutLocation::BindingCollapse {
                    stratum: 0,
                    relation,
                },
                layout,
            );
        }
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(evaluator.score(&maps, &choice), Some(score));

        apply(&mut strata, &program, &mut inputs, &choice, &mut None).unwrap();
        let rewritten_maps = strata[0]
            .non_recursive_static_transformations()
            .iter()
            .filter(|step| step.operation() == Operation::RowToRow);
        assert_eq!(rewritten_maps.count(), emitted);
    }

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
    fn a_feedback_adapter_is_charged_separately_from_the_exported_collapse() {
        let plan = program_planner(
            ".decl Arc(a:int32,b:int32)\n.input Arc\n\
             .decl Reach(a:int32,b:int32)\n.decl Out(a:int32,b:int32)\n.printsize Out\n\
             Reach(a,b) :- Arc(a,b).\nReach(a,b) :- Reach(a,c), Arc(c,b).\n\
             Out(a,b) :- Reach(a,b).",
        );
        let arc = compute_fp("arc");
        let reach = compute_fp("reach");
        let inputs = BTreeMap::from([(arc, plan.input_layout(arc).unwrap().to_vec())]);
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let owner = plan
            .strata()
            .iter()
            .position(StratumPlanner::is_recursive)
            .unwrap();
        let collapse = LayoutLocation::BindingCollapse {
            stratum: owner,
            relation: reach,
        };
        let cases = [
            (true, owner, StepScope::Recursive),
            (false, owner + 1, StepScope::Static),
        ];
        let permutation = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        let mut choice = LayoutAssignment::default();
        let adapters = cases.map(|(feedback, stratum, scope)| {
            let source = costs
                .iter()
                .flat_map(|cost| &cost.inputs)
                .copied()
                .find(|source| {
                    matches!(source, Source::BindingCollapse { feedback: inner, .. }
                    if *inner == feedback && source.layout() == Some(collapse))
                })
                .unwrap();
            let Source::BindingCollapse { binding, .. } = source else {
                unreachable!()
            };
            let location = LayoutLocation::TransformationInput {
                step: StepLocation {
                    stratum,
                    scope,
                    index: 0,
                },
                input: 0,
            };
            choice.layouts.insert(location, permutation.clone());
            CostTerm::new(
                SortSite::InputAdapter(location),
                vec![source],
                source.input_view(location, binding.collapse()),
                SortColumns::All,
            )
        });
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(evaluator.score(&adapters, &choice), Some(2));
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

    // Cases: seed weight, edge weight, seed sort, reduction sort, phase costs.
    #[rstest]
    #[case::static_loop("static", "static", [0, 1], None, [0, 1])]
    #[case::append_edges("static", "append", [1, 0], Some([1, 0]), [1, 1])]
    #[case::mutable_seed_and_edges("mutable", "mutable", [1, 0], Some([1, 0]), [1, 1])]
    fn a_recursive_choice_charges_its_post_dedup_reduction_once_across_input_phases(
        #[case] seed_mutability: &str,
        #[case] edge_mutability: &str,
        #[case] seed_sort: [usize; 2],
        #[case] reduction_sort: Option<[usize; 2]>,
        #[case] phase_costs: [u128; 2],
    ) {
        let plan = program_planner(&format!(
            ".decl Seed(parent:int32,node:int32) {seed_mutability}\n.input Seed\n\
             .decl Arc(parent:int32,node:int32) {edge_mutability}\n.input Arc\n\
             .decl Tree(parent:int32,node:int32) choice-domain node\n.printsize Tree\n\
             Tree(p,n) :- Seed(p,n).\nTree(p,n) :- Tree(_,p), Arc(p,n).",
        ));
        let inputs: BTreeMap<_, _> = ["seed", "arc"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let relation = compute_fp("tree");
        let stratum = plan
            .strata()
            .iter()
            .position(StratumPlanner::is_recursive)
            .unwrap();
        let binding_input = |input| {
            let site = SortSite::BindingInput {
                stratum,
                relation,
                input,
            };
            costs.iter().find(|cost| cost.site == site).unwrap()
        };
        let choice = LayoutAssignment::default();
        let [seed, contributor] = [0, 1].map(binding_input);
        assert_eq!(
            seed.analyze(&choice).unwrap().permutation().unwrap(),
            seed_sort
        );
        let mut reductions = costs
            .iter()
            .filter(|cost| matches!(cost.site, SortSite::BindingReduction { .. }));
        let reduction = reductions.next();
        assert!(reductions.next().is_none());
        assert_eq!(
            reduction.map(|cost| cost.site),
            reduction_sort.map(|_| SortSite::BindingReduction { stratum, relation })
        );
        assert_eq!(
            reduction.map(|cost| cost.analyze(&choice).unwrap().permutation().unwrap()),
            reduction_sort.map(Vec::from)
        );

        let recursive: Vec<_> = std::iter::once(contributor)
            .chain(reduction)
            .cloned()
            .collect();
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(
            [
                evaluator.score(std::slice::from_ref(seed), &choice),
                evaluator.score(&recursive, &choice),
            ],
            phase_costs.map(Some)
        );
        if let Some(reduction) = reduction {
            let mut domain_first = choice;
            domain_first.layouts.insert(
                LayoutLocation::BindingCollapse { stratum, relation },
                LayoutPermutation::try_new(Vec::new(), vec![1, 0]).unwrap(),
            );
            assert_eq!(
                evaluator.score(std::slice::from_ref(reduction), &domain_first),
                Some(0)
            );
        }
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
