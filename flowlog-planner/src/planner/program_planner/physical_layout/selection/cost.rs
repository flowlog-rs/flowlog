//! The cost terms of a plan and their score under an assignment.
//!
//! [`prepare_costs`] walks a plan once and lists its [`CostTerm`]s.
//! [`CostEvaluator`] then scores them for one assignment after another,
//! within a work budget: each term's reordering (see `conversion`) is
//! scored by [`binary_inversions`].

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use flowlog_parser::Atom;
use flowlog_parser::Mutability;
use flowlog_parser::Program;

use super::InputView;
use super::Producer;
use super::Source;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::program_planner::loaded_inputs;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::LayoutLocation;
use crate::planner::program_planner::physical_layout::assignment::StepLocation;
use crate::planner::program_planner::physical_layout::assignment::StepScope;

/// A place of the plan that emits rows in a layout, modeled as a sort of
/// what it reads into that layout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum SortSite {
    /// A step, emitting its output.
    Transformation(StepLocation),
    /// The adapter between a producer and the input of a step at this
    /// location.
    InputAdapter(LayoutLocation),
    /// The adapter between a binding's contributor and its collapse.
    ContributorAdapter {
        stratum: usize,
        relation: u64,
        contributor: usize,
    },
    /// The adapter between a binding's seed and its collapse.
    SeedAdapter { stratum: usize, relation: u64 },
    /// One input of a binding's union, sorted for its collapse: the seed
    /// first when there is one, then the contributors.
    BindingInput {
        stratum: usize,
        relation: u64,
        input: usize,
    },
    /// Groups a binding's union after whole-row deduplication.
    BindingReduction { stratum: usize, relation: u64 },
    /// The map from a binding's collapse to an output that is a collection
    /// of its own.
    BindingExport { stratum: usize, relation: u64 },
}

/// Which columns of its output a term sorts by. A reduction over mutable
/// rows arranges the other columns after its grouping key; one over static
/// or append rows carries them in weights, so only the key is sorted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SortColumns {
    /// Every column, in the selected order of the whole row.
    Physical,
    /// Every column: the grouping key first, then the others.
    All,
    /// The grouping key alone.
    GroupKey,
}

/// One sort the plan performs: where, from what, into what.
#[derive(Debug, Clone)]
pub(super) struct CostTerm<'plan> {
    pub(super) site: SortSite,
    pub(super) inputs: Vec<Source<'plan>>,
    pub(super) output: Source<'plan>,
    pub(super) sort_columns: SortColumns,
    /// An estimate of what scoring this term once costs, charged against
    /// the budget of a [`CostEvaluator`]: the square of its column count,
    /// one added for each end.
    pub(super) work: usize,
}

impl<'plan> CostTerm<'plan> {
    /// Returns the term at `site` that sorts `inputs` into `output` by
    /// `sort_columns`, with its work estimated from the columns of its ends.
    #[must_use]
    fn new(
        site: SortSite,
        inputs: Vec<Source<'plan>>,
        output: Source<'plan>,
        sort_columns: SortColumns,
    ) -> Self {
        let mut columns = 0_usize;
        let ends = inputs.iter().chain(std::iter::once(&output));
        for end in ends {
            let (key, value) = end.arity();
            columns = columns
                .saturating_add(key)
                .saturating_add(value)
                .saturating_add(1);
        }
        Self {
            site,
            inputs,
            output,
            sort_columns,
            work: columns.saturating_mul(columns),
        }
    }
}

/// Returns the cost terms of `plan`, in evaluation order. Each term reads
/// the producers its place of the plan reads directly. `program` is the one
/// `plan` was planned from; its loaded inputs are the first producers, each
/// under the fingerprint it is loaded as.
///
/// # Errors
///
/// Returns an internal error when a step, a seed, or a contributor reads
/// what nothing in its scope produces, or a collection a loop feeds back
/// is the collapse of none of its bindings.
pub(super) fn prepare_costs<'plan>(
    plan: &'plan [StratumPlanner],
    program: &Program,
) -> Result<Vec<CostTerm<'plan>>, PlanError> {
    let mut costs = Vec::new();
    let mut available: BTreeMap<_, _> = loaded_inputs(program)
        .into_iter()
        .map(|(relation, loaded)| {
            (
                loaded.fingerprint(),
                Producer::Input {
                    relation: relation.fingerprint(),
                    width: relation.arity(),
                },
            )
        })
        .collect();
    available.insert(Atom::unit_fingerprint(), Producer::Unit);

    let strata = plan.iter().enumerate();
    for (stratum, planned) in strata {
        // The steps outside the loop, which the strata after this one can
        // read too.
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
            prepare_transformations(steps, stratum, scope, &mut available, None, &mut costs)?;
        }

        // A loop no relation leaves is not computed, so it costs nothing.
        if planned.is_recursive() && planned.recursion_leave_bindings().next().is_none() {
            continue;
        }

        // The loop: its steps read what it feeds back before what is
        // outside it.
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
                Producer::BindingCollapse {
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
            &mut recursive,
            Some(&available),
            &mut costs,
        )?;

        // The bindings: an adapter and a sort for each input, then the
        // reduction. Codegen selects the recursive clock from the loop
        // body's mutability.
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
            let output = Source::Produced(Producer::BindingCollapse {
                stratum,
                relation,
                binding,
                feedback: false,
            });
            if let Some(seed) = binding.input_seed() {
                let source =
                    Source::Produced(lookup_producer(&available, None, seed.fingerprint())?);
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
                let producer =
                    lookup_producer(&recursive, Some(&available), contributor.fingerprint())?;
                // A contributor is read in the layout of its collapse.
                let view = Source::Read(InputView {
                    location: LayoutLocation::BindingCollapse { stratum, relation },
                    producer,
                    reader: contributor,
                });
                costs.push(CostTerm::new(
                    SortSite::ContributorAdapter {
                        stratum,
                        relation,
                        contributor: input,
                    },
                    vec![Source::Produced(producer)],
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

        // What the stratum leaves for the ones after it. Seeds above must
        // resolve before any current binding is published.
        for (&relation, binding) in planned.relation_bindings() {
            let visible = !planned.is_recursive()
                || planned
                    .recursion_leave_bindings()
                    .any(|export| export.output().fingerprint() == binding.output().fingerprint());
            if !visible {
                continue;
            }
            let collapse = Producer::BindingCollapse {
                stratum,
                relation,
                binding,
                feedback: false,
            };
            let output = if Arc::ptr_eq(binding.collapse(), binding.output()) {
                collapse
            } else {
                let output = Producer::BindingOutput { binding };
                costs.push(CostTerm::new(
                    SortSite::BindingExport { stratum, relation },
                    vec![Source::Produced(collapse)],
                    Source::Produced(output),
                    SortColumns::All,
                ));
                output
            };
            available.insert(binding.output().fingerprint(), output);
        }
    }
    Ok(costs)
}

/// Adds to `costs` the terms of `steps`, which run in `scope` of the
/// stratum at position `stratum`: one for each step and one for the adapter
/// of each input that selects a layout. Each step's output joins
/// `available`, which the steps after it read before `outer_producers`.
///
/// # Errors
///
/// Returns an internal error when a step reads what neither holds.
fn prepare_transformations<'plan>(
    steps: &'plan [Transformation],
    stratum: usize,
    scope: StepScope,
    available: &mut BTreeMap<u64, Producer<'plan>>,
    outer_producers: Option<&BTreeMap<u64, Producer<'plan>>>,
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
        let readers = std::iter::once(left).chain(right).enumerate();
        let mut inputs = Vec::with_capacity(2);
        for (input, reader) in readers {
            let producer = lookup_producer(available, outer_producers, reader.fingerprint())?;
            // A map reads its producer as it is. Any other step reads the
            // layout selected for its input, through an adapter when the
            // two differ.
            if step.is_map() {
                inputs.push(Source::Produced(producer));
                continue;
            }
            let location = LayoutLocation::TransformationInput {
                step: location,
                input,
            };
            let view = Source::Read(InputView {
                location,
                producer,
                reader,
            });
            costs.push(CostTerm::new(
                SortSite::InputAdapter(location),
                vec![Source::Produced(producer)],
                view,
                SortColumns::All,
            ));
            inputs.push(view);
        }
        let output = Producer::Transformation { location, step };
        costs.push(CostTerm::new(
            SortSite::Transformation(location),
            inputs,
            Source::Produced(output),
            SortColumns::All,
        ));
        available.insert(step.output().fingerprint(), output);
    }
    Ok(())
}

/// Returns the producer of the collection named `fingerprint`: the one in
/// `available`, and otherwise the one in `outer_producers`.
///
/// # Errors
///
/// Returns an internal error when neither holds it.
fn lookup_producer<'plan>(
    available: &BTreeMap<u64, Producer<'plan>>,
    outer_producers: Option<&BTreeMap<u64, Producer<'plan>>>,
    fingerprint: u64,
) -> Result<Producer<'plan>, PlanError> {
    available
        .get(&fingerprint)
        .or_else(|| outer_producers.and_then(|outer| outer.get(&fingerprint)))
        .copied()
        .ok_or_else(|| {
            PlanError::internal(format!(
                "layout input 0x{fingerprint:016x} has no producer in this scope"
            ))
        })
}

/// Returns the work one scoring of `costs` takes: the sum of each term's,
/// at least one, and `limit + 1` once the sum passes `limit`, so a sum past
/// a budget cannot overflow.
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

/// Scores assignments within a work budget. Every call of
/// [`Self::score`] spends from the budget, whatever it is scored for.
#[derive(Debug)]
pub(super) struct CostEvaluator {
    remaining_work: usize,
    /// The score of each reordering scored so far.
    cache: HashMap<Vec<usize>, u128>,
    /// How many times [`Self::score`] had the budget to run.
    pub(super) evaluations: usize,
}

impl CostEvaluator {
    /// Returns an evaluator that can spend `work_budget` on scoring.
    #[must_use]
    pub(super) fn new(work_budget: usize) -> Self {
        Self {
            remaining_work: work_budget,
            cache: HashMap::new(),
            evaluations: 0,
        }
    }

    /// Returns `true` if any of the work budget remains.
    #[must_use]
    pub(super) fn has_budget(&self) -> bool {
        self.remaining_work > 0
    }

    /// Returns the sum of the scores of `costs` with the layouts `choice`
    /// selects; lower is better.
    ///
    /// Returns `None` when the budget does not cover the work of `costs`,
    /// which also spends what remained of it. Returns `None` as well when
    /// a layout has another arity than its collection, a term has no
    /// reordering of at most 64 columns, or the sum overflows; the work is
    /// spent all the same.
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
            total = total.checked_add(self.score_permutation(&permutation)?)?;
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

/// Returns how far `permutation` is from the order its rows arrive in.
/// `permutation` lists, in the order the output is sorted by, the position
/// of each column in the order the rows arrive sorted by. Take every row
/// of that many columns that each hold zero or one: the score is the
/// number of pairs of rows that arrive in order and are out of order once
/// sorted for the output. It is zero for the identity.
///
/// Returns `None` when `permutation` is not a permutation or has more
/// than 64 columns.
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
    use flowlog_parser::Mutability;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::planner::ArithmeticArgument;
    use crate::planner::Collection;
    use crate::planner::Constraints;
    use crate::planner::FactorArgument;
    use crate::planner::Operation;
    use crate::planner::ProgramPlanner;
    use crate::planner::TransformationArgument;
    use crate::planner::TransformationFlow;
    use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
    use crate::planner::program_planner::physical_layout::rewrite::rewrite_program;
    use crate::planner::program_planner::physical_layout::selection::conversion::LayoutSlot;
    use crate::test_harness::planned;

    const JOIN_WITH_PRIVATE_KEYING: &str = "\
        .decl Seed(k:int32,l:int32)\n.input Seed\n\
        .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
        .decl A(k:int32,l:int32,a:int32,b:int32)\n.output A\n\
        A(k,l,a,b) :- Seed(k,l), E(k,l,a,b).\n";

    fn keys_e(step: &Transformation) -> bool {
        step.operation() == Operation::RowToKv
            && step.unary_input().fingerprint() == compute_fp("e")
    }

    /// The rewrite applies an assignment as given, so a keying emits the
    /// layout selected for it and not the one its join reads.
    #[test]
    fn a_keying_is_charged_no_adapter_only_when_it_emits_its_join_input_layout() {
        let (program, plan) = planned(JOIN_WITH_PRIVATE_KEYING);
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let adapter = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::InputAdapter(_))
                    && matches!(cost.inputs[0], Source::Produced(Producer::Transformation { step, .. }) if keys_e(step))
            })
            .unwrap();
        let reader = adapter.output.layout().unwrap();
        let keying = adapter.inputs[0].layout().unwrap();
        assert_ne!(keying, reader);
        let order = ColumnOrder::try_new(vec![1, 0], vec![0, 1]).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(reader, order.clone());
        let mut evaluator = CostEvaluator::new(usize::MAX);
        let unaligned = evaluator.score(std::slice::from_ref(adapter), &choice);
        assert_eq!(unaligned, Some(16));

        choice.layouts.insert(keying, order);
        assert_eq!(
            evaluator.score(std::slice::from_ref(adapter), &choice),
            Some(0)
        );
    }

    // Cases: second value order, emitted adapters, score.
    #[rstest]
    #[case::shared(vec![0, 1], 1, 16)]
    #[case::different_layout(vec![1, 0], 2, 36)]
    fn adapter_charges_follow_the_emitted_layout(
        #[case] second_value: Vec<usize>,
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
        let mut inputs = BTreeMap::from(inputs);
        let mut strata = plan.into_strata();
        let costs = prepare_costs(&strata, &program).unwrap();
        let adapters: Vec<_> = costs
            .into_iter()
            .filter(|cost| {
                matches!(cost.site, SortSite::InputAdapter(_))
                    && matches!(cost.inputs[0], Source::Produced(Producer::Transformation { step, .. }) if keys_e(step))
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
            choice
                .layouts
                .insert(location, ColumnOrder::try_new(vec![1, 0], values).unwrap());
            choice.layouts.insert(
                LayoutLocation::TransformationInput {
                    step,
                    input: 1 - input,
                },
                ColumnOrder::try_new(vec![1, 0], (0..other.arity().1).collect()).unwrap(),
            );
        }
        rewrite_program(&mut strata, &program, &mut inputs, &choice, &mut None).unwrap();
        let steps = strata
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations);
        let keyed_e: BTreeSet<_> = steps
            .filter(|step| keys_e(step))
            .map(|step| step.output().fingerprint())
            .collect();
        let emitted_adapters: Vec<_> = prepare_costs(&strata, &program)
            .unwrap()
            .into_iter()
            .filter(|cost| {
                matches!(cost.output, Source::Produced(Producer::Transformation { step, .. })
                    if step.operation() == Operation::KvToKv
                        && keyed_e.contains(&step.unary_input().fingerprint()))
            })
            .collect();
        assert_eq!(emitted_adapters.len(), emitted);
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(
            evaluator.score(&emitted_adapters, &LayoutAssignment::default()),
            Some(expected)
        );
    }

    // Cases: B's order, maps per kind, projection score, adapter score.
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
        let costs = prepare_costs(&strata, &program).unwrap();
        let adapters: Vec<_> = costs
            .into_iter()
            .filter(|cost| {
                matches!(cost.site, SortSite::ContributorAdapter { relation, .. }
                if [a, b].contains(&relation))
            })
            .collect();
        assert_eq!(adapters.len(), 2);
        let orders = [
            (a, vec![0, 2, 1], vec![1, 0, 2]),
            (b, b_order, vec![0, 2, 1]),
        ];
        for (relation, producer_order, target_order) in orders {
            let contributor = SortSite::ContributorAdapter {
                stratum: 0,
                relation,
                contributor: 0,
            };
            let adapter = adapters
                .iter()
                .find(|cost| cost.site == contributor)
                .unwrap();
            choice.layouts.insert(
                adapter.inputs[0].layout().unwrap(),
                ColumnOrder::try_new(vec![], producer_order).unwrap(),
            );
            // The contributor is read in the layout of its collapse.
            choice.layouts.insert(
                LayoutLocation::BindingCollapse {
                    stratum: 0,
                    relation,
                },
                ColumnOrder::try_new(vec![], target_order).unwrap(),
            );
        }
        rewrite_program(&mut strata, &program, &mut inputs, &choice, &mut None).unwrap();
        let costs = prepare_costs(&strata, &program).unwrap();
        let mut evaluator = CostEvaluator::new(usize::MAX);
        let emitted_scores = [((0, 4), projection_score), ((0, 3), adapter_score)];
        for (arity, expected) in emitted_scores {
            let emitted_maps: Vec<_> = costs
                .iter()
                .filter(|cost| {
                    matches!(cost.output, Source::Produced(Producer::Transformation { step, .. })
                        if step.operation() == Operation::RowToRow && step.unary_input().arity() == arity)
                })
                .cloned()
                .collect();
            assert_eq!(emitted_maps.len(), emitted);
            assert_eq!(
                evaluator.score(&emitted_maps, &LayoutAssignment::default()),
                Some(expected)
            );
        }
    }

    #[test]
    fn rewritten_plan_scores_one_map_for_a_shared_native_map_and_adapter() {
        let program = program(
            ".decl R(x:int32,y:int32)\n.input R\n\
             .decl S(y:int32,z:int32)\n.input S\n\
             .decl Out(x:int32,z:int32)\n.printsize Out\n\
             .decl Swapped(z:int32,x:int32)\n.printsize Swapped\n\
             Out(x,z) :- R(x,y), S(y,z).\n\
             Swapped(z,x) :- R(x,y), S(y,z).",
        );
        let plan = ProgramPlanner::from_program(&program, &mut None).unwrap();
        let mut inputs = BTreeMap::from(["r", "s"].map(|name| {
            let relation = compute_fp(name);
            (relation, plan.input_layout(relation).unwrap().to_vec())
        }));
        let mut strata = plan.into_strata();
        let out = compute_fp("out");
        let reverse = ColumnOrder::try_new(vec![], vec![1, 0]).unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::BindingCollapse {
                stratum: 0,
                relation: out,
            },
            reverse,
        );
        let mut evaluator = CostEvaluator::new(usize::MAX);
        let costs = prepare_costs(&strata, &program).unwrap();
        assert_eq!(evaluator.score(&costs, &choice), Some(9));

        rewrite_program(&mut strata, &program, &mut inputs, &choice, &mut None).unwrap();
        let maps = strata[0]
            .non_recursive_static_transformations()
            .iter()
            .filter(|step| step.operation() == Operation::RowToRow);
        assert_eq!(maps.count(), 1);

        let mut costs = prepare_costs(&strata, &program).unwrap();
        // Materialized adapters already appear as transformations.
        costs.retain(|cost| {
            !matches!(
                cost.site,
                SortSite::InputAdapter(_)
                    | SortSite::ContributorAdapter { .. }
                    | SortSite::SeedAdapter { .. }
            )
        });
        assert_eq!(
            evaluator.score(&costs, &LayoutAssignment::default()),
            Some(8)
        );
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
        let (program, plan) = planned(
            ".decl R(x:int32)\n.input R\n.decl Out(x:int32)\n.printsize Out\n\
             Out(x) :- R(x).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let mut evaluator = CostEvaluator::new(budget);
        assert_eq!(
            evaluator.score(&costs, &LayoutAssignment::default()),
            expected,
        );
    }

    #[test]
    fn a_score_past_the_budget_spends_what_remained() {
        let (program, plan) = planned(
            ".decl R(x:int32)\n.input R\n.decl Out(x:int32)\n.printsize Out\n\
             Out(x) :- R(x).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let mut evaluator = CostEvaluator::new(1);

        assert_eq!(evaluator.score(&costs, &LayoutAssignment::default()), None);
        assert!(!evaluator.has_budget());
        assert_eq!(evaluator.evaluations, 0);
        // Scoring no term still takes one unit of work.
        assert_eq!(evaluator.score(&[], &LayoutAssignment::default()), None);
    }

    #[test]
    fn a_score_that_fails_within_the_budget_still_spends_its_work() {
        let (program, plan) = planned(
            ".decl R(x:int32)\n.input R\n.decl Out(x:int32)\n.printsize Out\n\
             Out(x) :- R(x).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let work = cost_work(&costs, usize::MAX);
        let mut wrong_arity = LayoutAssignment::default();
        wrong_arity.layouts.insert(
            costs[0].output.layout().unwrap(),
            ColumnOrder::identity((0, 2)),
        );
        let mut evaluator = CostEvaluator::new(work);

        assert_eq!(evaluator.score(&costs, &wrong_arity), None);
        assert_eq!(evaluator.evaluations, 1);
        assert!(!evaluator.has_budget());
    }

    #[test]
    fn existing_seed_references_keep_their_outer_producer_separate_from_feedback() {
        let (program, plan) = planned(
            ".decl Arc(a:int32,b:int32)\n.input Arc\n\
             .decl Reach(a:int32,b:int32)\n.printsize Reach\n\
             Reach(a,b) :- Arc(a,b).\n\
             Reach(a,b) :- Reach(a,c), Arc(c,b).",
        );
        let reach = compute_fp("reach");
        let costs = prepare_costs(plan.strata(), &program).unwrap();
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
            Source::Produced(Producer::BindingCollapse { stratum: owner, relation, .. })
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
                    .any(|source| source.producer().layout() == Some(feedback))
        }));
    }

    #[test]
    fn a_feedback_adapter_is_charged_separately_from_the_exported_collapse() {
        let (program, plan) = planned(
            ".decl Arc(a:int32,b:int32)\n.input Arc\n\
             .decl Reach(a:int32,b:int32)\n.decl Out(a:int32,b:int32)\n.printsize Out\n\
             Reach(a,b) :- Arc(a,b).\nReach(a,b) :- Reach(a,c), Arc(c,b).\n\
             Out(a,b) :- Reach(a,b).",
        );
        let reach = compute_fp("reach");
        let costs = prepare_costs(plan.strata(), &program).unwrap();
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
        let permutation = ColumnOrder::try_new(vec![], vec![1, 0]).unwrap();
        let mut choice = LayoutAssignment::default();
        let adapters = cases.map(|(feedback, stratum, scope)| {
            let source = costs
                .iter()
                .flat_map(|cost| &cost.inputs)
                .copied()
                .find(|source| {
                    matches!(source, Source::Produced(Producer::BindingCollapse { feedback: inner, .. })
                    if *inner == feedback && source.layout() == Some(collapse))
                })
                .unwrap();
            let Source::Produced(Producer::BindingCollapse { binding, .. }) = source else {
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
                Source::Read(InputView {
                    location,
                    producer: source.producer(),
                    reader: binding.collapse(),
                }),
                SortColumns::All,
            )
        });
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(evaluator.score(&adapters, &choice), Some(2));
    }

    #[test]
    fn shared_join_buffer_is_charged_once_before_projected_binding_inputs() {
        let (program, plan) = planned(
            ".decl A(x:int32,z:int32)\n.decl B(z:int32,y:int32)\n\
             .decl P(x:int32,y:int32)\n.decl Q(y:int32)\n\
             .input A\n.input B\n.printsize P\n.printsize Q\n\
             P(x,y) :- A(x,z), B(z,y).\n\
             Q(y) :- A(x,z), B(z,y).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let join_buffers: Vec<_> = costs
            .iter()
            .filter(|cost| {
                matches!(cost.output, Source::Produced(Producer::Transformation { step, .. })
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
        let Source::Produced(Producer::BindingCollapse { binding, .. }) = p.output else {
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
        let permutation = ColumnOrder::try_new(vec![], order).unwrap();
        // The contributor of `P` is read in the layout of its collapse.
        choice.layouts.insert(output, permutation.clone());
        choice
            .layouts
            .insert(join_buffers[0].output.layout().unwrap(), permutation);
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
        let adapter = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::ContributorAdapter { relation, .. }
                    if relation == compute_fp("q"))
            })
            .unwrap();
        assert_eq!(
            evaluator.score(std::slice::from_ref(adapter), &choice),
            Some(0)
        );
        let Source::Produced(Producer::Transformation {
            location: projection,
            ..
        }) = adapter.inputs[0]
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
        let (program, plan) = planned(
            ".decl R(a:int32,b:int32,c:int32)\n.input R\n\
             .decl P(b:int32,c:int32)\n.printsize P\n\
             .decl Q(b:int32,c:int32)\n.printsize Q\n\
             P(b,c) :- R(_,b,c).\nQ(b,c) :- R(_,b,c).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let projections = costs.iter().filter(|cost| {
            matches!(
                cost.output,
                Source::Produced(Producer::Transformation { .. })
            )
        });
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
        let (program, plan) = planned(
            ".decl R(x:int32,y:int32)\n.input R\n\
             .decl Out(x:int32,y:int32)\n.printsize Out\nOut(x,y) :- R(x,y).",
        );
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        assert!(
            !costs
                .iter()
                .any(|cost| matches!(cost.site, SortSite::BindingExport { .. }))
        );
        let binding = costs
            .iter()
            .find(|cost| matches!(cost.site, SortSite::BindingInput { .. }))
            .unwrap();
        let Source::Produced(Producer::BindingCollapse {
            stratum, relation, ..
        }) = binding.output
        else {
            panic!("Out has a relation binding collapse");
        };
        let Some(LayoutLocation::Transformation(contributor)) =
            binding.inputs[0].producer().layout()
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
            choice
                .layouts
                .insert(location, ColumnOrder::try_new(vec![], vec![1, 0]).unwrap());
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
        let (program, plan) = planned(
            ".decl Dist(a:int32,v:min<int32>,b:int32)\n.input Dist\n\
             .decl Cand(a:int32,v:int32,b:int32)\n.input Cand\n\
             Dist(a,v,b) :- Cand(a,v,b).\n.printsize Dist\n",
        );
        let dist = compute_fp("dist");
        let costs = prepare_costs(plan.strata(), &program).unwrap();
        let cost = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::SeedAdapter { relation, .. } if relation == dist)
            })
            .unwrap();
        let Source::Produced(Producer::BindingCollapse {
            stratum, relation, ..
        }) = cost.output
        else {
            panic!("Dist has a relation binding collapse");
        };
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::Input(dist),
            ColumnOrder::try_new(Vec::new(), vec![0, 2, 1]).unwrap(),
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

    // Cases: seed mutability, edge mutability, seed sort, reduction sort,
    // phase costs.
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
        let (program, plan) = planned(&format!(
            ".decl Seed(parent:int32,node:int32) {seed_mutability}\n.input Seed\n\
             .decl Arc(parent:int32,node:int32) {edge_mutability}\n.input Arc\n\
             .decl Tree(parent:int32,node:int32) choice-domain node\n.printsize Tree\n\
             Tree(p,n) :- Seed(p,n).\nTree(p,n) :- Tree(_,p), Arc(p,n).",
        ));
        let costs = prepare_costs(plan.strata(), &program).unwrap();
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
                ColumnOrder::try_new(Vec::new(), vec![1, 0]).unwrap(),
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

    /// [`ScanOrder::permutation`] yields only permutations, so nothing but a
    /// direct call reaches this.
    // Cases: order that is not a permutation.
    #[rstest]
    #[case::duplicate(&[0, 0])]
    #[case::out_of_range(&[0, 2])]
    fn binary_cost_rejects_invalid_permutations(#[case] permutation: &[usize]) {
        assert_eq!(binary_inversions(permutation), None);
    }

    /// No plan in the tests is this wide, so the bound is pinned directly.
    // Cases: column count, score.
    #[rstest]
    #[case::widest(64, Some(0))]
    #[case::too_wide(65, None)]
    fn binary_cost_scores_at_most_64_columns(#[case] width: usize, #[case] expected: Option<u128>) {
        let permutation: Vec<usize> = (0..width).collect();
        assert_eq!(binary_inversions(&permutation), expected);
    }

    /// The collapse holds `(c, a, b)` and the output, a collection of its
    /// own, maps it back to `(a, b, c)`.
    // Cases: collapse order, the export's reordering, score.
    #[rstest]
    #[case::as_planned(&[0, 1, 2], &[1, 2, 0], 6)]
    #[case::output_order(&[1, 2, 0], &[0, 1, 2], 0)]
    #[case::reversed(&[2, 1, 0], &[1, 0, 2], 4)]
    fn an_export_into_its_own_collection_is_scored_from_the_selected_collapse(
        #[case] collapse_order: &[usize],
        #[case] permutation: &[usize],
        #[case] expected: u128,
    ) {
        let program = program(".decl R(a: int32, b: int32, c: int32)\n.input R\n.output R\n");
        let output = Arc::new(Collection::from_relation(
            &program.relations()[0],
            Mutability::Static,
        ));
        let relation = output.fingerprint();
        let collapse = ColumnOrder::try_new(Vec::new(), vec![2, 0, 1])
            .unwrap()
            .apply(&output)
            .unwrap()
            .renamed(compute_fp("R collapse"));
        let read = |slot| ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((false, slot))),
            rest: Vec::new(),
        };
        let binding = RelationBinding::Dedup {
            input_seed: None,
            input_contributors: Vec::new(),
            collapse: Arc::new(collapse),
            flow: TransformationFlow::KVToKV {
                key: Arc::new(Vec::new()),
                value: Arc::new(vec![read(1), read(2), read(0)]),
                constraints: Constraints::new(Vec::new(), Vec::new()),
                compares: Vec::new(),
            },
            output,
        };
        let stratum = 0;
        let cost = CostTerm::new(
            SortSite::BindingExport { stratum, relation },
            vec![Source::Produced(Producer::BindingCollapse {
                stratum,
                relation,
                binding: &binding,
                feedback: false,
            })],
            Source::Produced(Producer::BindingOutput { binding: &binding }),
            SortColumns::All,
        );
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            LayoutLocation::BindingCollapse { stratum, relation },
            ColumnOrder::try_new(Vec::new(), collapse_order.to_vec()).unwrap(),
        );

        let order = cost.analyze(&choice).unwrap();

        assert_eq!(order.permutation().unwrap(), permutation);
        let mut evaluator = CostEvaluator::new(usize::MAX);
        assert_eq!(
            evaluator.score(std::slice::from_ref(&cost), &choice),
            Some(expected)
        );
    }

    /// The seed holds `(a, b, c)` and the collapse `(c, a, b)`, so a column
    /// sits at another slot in each. Requests name each end by its own
    /// slots.
    #[test]
    fn a_seed_adapter_requests_slots_as_each_of_its_ends_numbers_them() {
        let program = program(".decl R(a: int32, b: int32, c: int32)\n.input R\n.output R\n");
        let seed = Arc::new(Collection::from_relation(
            &program.relations()[0],
            Mutability::Static,
        ));
        let relation = seed.fingerprint();
        let collapse = ColumnOrder::try_new(Vec::new(), vec![2, 0, 1])
            .unwrap()
            .apply(&seed)
            .unwrap()
            .renamed(compute_fp("R collapse"));
        let read = |slot| ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((false, slot))),
            rest: Vec::new(),
        };
        let binding = RelationBinding::Dedup {
            input_seed: Some(Arc::clone(&seed)),
            input_contributors: Vec::new(),
            collapse: Arc::new(collapse),
            flow: TransformationFlow::KVToKV {
                key: Arc::new(Vec::new()),
                value: Arc::new(vec![read(1), read(2), read(0)]),
                constraints: Constraints::new(Vec::new(), Vec::new()),
                compares: Vec::new(),
            },
            output: seed,
        };
        let stratum = 0;
        let input = Producer::Input { relation, width: 3 };
        let output = Producer::BindingCollapse {
            stratum,
            relation,
            binding: &binding,
            feedback: false,
        };
        let cost = CostTerm::new(
            SortSite::SeedAdapter { stratum, relation },
            vec![Source::Produced(input)],
            Source::Produced(output),
            SortColumns::All,
        );

        let order = cost.analyze(&LayoutAssignment::default()).unwrap();

        // The collapse is sorted by `c`, `a`, `b`, which the seed holds at
        // slots 2, 0, 1; the seed arrives by `a`, `b`, `c`, which the
        // collapse holds at slots 1, 2, 0.
        let named = |location, slots: [usize; 3]| slots.map(|slot| LayoutSlot { location, slot });
        assert_eq!(
            order.source_slots(),
            named(input.layout().unwrap(), [2, 0, 1])
        );
        assert_eq!(
            order.target_slots(),
            named(output.layout().unwrap(), [1, 2, 0])
        );
    }
}
