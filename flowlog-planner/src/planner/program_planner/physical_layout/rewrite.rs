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
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::program_planner::loaded_inputs;
use crate::planner::program_planner::physical_layout::layout_plan::LayoutAssignment;
use crate::planner::program_planner::physical_layout::layout_plan::LayoutLocation;
use crate::planner::program_planner::physical_layout::layout_plan::StepLocation;
use crate::planner::program_planner::physical_layout::layout_plan::StepScope;

mod binding_rewrite;
mod expression_rewrite;
mod permutation;
mod transformation_rewrite;
mod upstream_rewrite;

pub(super) use permutation::LayoutPermutation;
pub(super) use transformation_rewrite::InputRewrite;
pub(super) use transformation_rewrite::JoinOrientation;

/// The output fingerprints of the layout adapters that preludes hold. An
/// adapter is named by what it reads and how it lays it out, and outside a
/// loop a fingerprint names one collection, so two of one fingerprint are
/// one step.
type PreludeAdapters = HashSet<u64>;

/// The rewritten producer of each collection, by the fingerprint its
/// readers name it by in the original plan.
type Producers = HashMap<u64, RewrittenOutput>;

/// Where the only reader of each collection reads it when that reader is a
/// join, and `None` for a collection with more readers or a reader of
/// another kind.
type JoinReaders = HashMap<u64, Option<LayoutLocation>>;

/// What a rewrite carries from one stratum to the next.
#[derive(Default)]
struct RewriteState {
    /// The loaded inputs, and the prelude steps and relation bindings of
    /// the strata rewritten so far: what a later stratum can read.
    outer_producers: Producers,
    /// The prelude adapters emitted so far, each by the first stratum that
    /// reads it.
    emitted_adapters: PreludeAdapters,
    /// Read from the original plan, before any stratum is rewritten.
    join_readers: JoinReaders,
}

/// The selected layouts, with what choosing a step's output layout needs
/// besides them.
struct RewriteLayouts<'a> {
    assignment: &'a LayoutAssignment,
    join_readers: &'a JoinReaders,
}

impl RewriteLayouts<'_> {
    /// Returns the layout that `producer`, the step at `location`, emits.
    /// A keying of rows whose only reader is a join of the same stratum
    /// and scope, outside a loop, emits the layout selected for that
    /// join's input, so the join reads it without an adapter. Any other
    /// step emits the layout selected for itself.
    ///
    /// # Errors
    ///
    /// Returns an internal error when a layout is selected for a step that
    /// emits its reader's: the two could disagree, and only an adapter
    /// back to the reader's would come of it.
    fn output(
        &self,
        location: StepLocation,
        producer: &Transformation,
    ) -> Result<LayoutPermutation, PlanError> {
        let output = producer.output();
        let own = LayoutLocation::Transformation(location);
        let choice = if producer.operation() == Operation::RowToKv
            && location.scope != StepScope::Recursive
            && let Some(Some(reader @ LayoutLocation::TransformationInput { step, .. })) =
                self.join_readers.get(&output.fingerprint())
            && step.stratum == location.stratum
            && step.scope == location.scope
        {
            if let Some(selected) = self.assignment.layouts.get(&own) {
                return Err(PlanError::internal(format!(
                    "layout rewrite selects {selected:?} for {producer}, which emits the layout \
                     of the join that alone reads it",
                )));
            }
            *reader
        } else {
            own
        };
        Ok(self.assignment.layout(choice, output.arity()))
    }
}

/// Rewrites `plan` to the layouts of `assignment`, stratum by stratum in
/// evaluation order, and records in `input_layouts` where each loaded input
/// holds its declared columns. Stratification, sharing, and mutability stay
/// as planned. Each rule's plan in `plan_graph` is replaced by its
/// rewritten steps.
///
/// # Errors
///
/// Returns an internal error when a selected layout does not fit the plan.
/// The plan is then rewritten in part and must not be used.
pub(in crate::planner::program_planner::physical_layout) fn apply(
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
    for (relation, original) in loaded_inputs(program) {
        let location = LayoutLocation::Input(relation.fingerprint());
        let permutation = assignment.layout(location, original.arity());
        let collection = Arc::new(permutation.apply(&original)?);
        let slots = collection
            .relation_layout(relation.arity())
            .ok_or_else(|| {
                PlanError::internal(format!("input {collection} lost a declared column"))
            })?;
        input_layouts.insert(relation.fingerprint(), slots);
        state.outer_producers.insert(
            original.fingerprint(),
            RewrittenOutput {
                collection,
                permutation,
            },
        );
    }
    // Shared contributors may acquire a different final adapter in each
    // binding, so one global fingerprint rename cannot describe rule heads.
    // Each head is found by its position instead, read before the rewrite.
    let heads: Vec<Vec<RuleContributor>> = if plan_graph.is_some() {
        plan.iter()
            .map(rule_contributors)
            .collect::<Result<_, _>>()?
    } else {
        Vec::new()
    };
    let strata = plan.iter_mut().enumerate();
    for (stratum, planned) in strata {
        rewrite_stratum(planned, stratum, assignment, &mut state)?;
    }
    if let Some(graph) = plan_graph {
        replace_rule_plans(plan, &heads, graph)?;
    }
    Ok(())
}

/// Returns the steps of `planned` beside the scope each list runs in. A
/// step's position in its list is its [`StepLocation::index`].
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

/// Returns the steps of `planned` that run in `scope`.
fn steps_mut(planned: &mut StratumPlanner, scope: StepScope) -> &mut Vec<Transformation> {
    match scope {
        StepScope::Static => planned.non_recursive_static_transformations_mut(),
        StepScope::NonStatic => planned.non_recursive_non_static_transformations_mut(),
        StepScope::Recursive => planned.recursive_transformations_mut(),
    }
}

/// Returns the scope a prelude step over `collection` runs in.
fn prelude_scope(collection: &Collection) -> StepScope {
    if collection.mutability().is_static() {
        StepScope::Static
    } else {
        StepScope::NonStatic
    }
}

/// Returns the [`JoinReaders`] of `plan`. A binding reads its seed and its
/// contributors, and is not a join.
fn join_readers(plan: &[StratumPlanner]) -> JoinReaders {
    let mut readers = JoinReaders::new();
    let strata = plan.iter().enumerate();
    for (stratum, planned) in strata {
        for (scope, steps) in scoped_transformations(planned) {
            let indexed_steps = steps.iter().enumerate();
            for (index, step) in indexed_steps {
                let location = StepLocation {
                    stratum,
                    scope,
                    index,
                };
                let (left, right) = step.inputs();
                let inputs = std::iter::once(left).chain(right).enumerate();
                for (input, collection) in inputs {
                    let reader =
                        step.operation()
                            .is_join()
                            .then_some(LayoutLocation::TransformationInput {
                                step: location,
                                input,
                            });
                    readers
                        .entry(collection.fingerprint())
                        .and_modify(|sole| *sole = None)
                        .or_insert(reader);
                }
            }
        }
        for binding in planned.relation_bindings().values() {
            let seed = binding.input_seed().map(Collection::fingerprint);
            let binding_inputs = binding.input_contributor_fingerprints().chain(seed);
            for fingerprint in binding_inputs {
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

/// Returns the [`RuleContributor`] of each rule of `planned`, in rule order.
///
/// # Errors
///
/// Returns an internal error for a rule without a head step, a binding, or
/// a contributor computing what its head does.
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

/// Replaces each rule's plan in `graph` with the steps that lead to its
/// head in the rewritten `plan`, inserted adapters included. `heads` holds
/// the head of each rule, by stratum. A rule's steps come from its own
/// stratum and the preludes of the strata before it: the inside of an
/// earlier loop cannot be read from outside.
///
/// # Errors
///
/// Returns an internal error when a head is no longer where `heads` has it,
/// or `graph` does not hold the rule.
fn replace_rule_plans(
    plan: &[StratumPlanner],
    heads: &[Vec<RuleContributor>],
    graph: &mut PlanGraph,
) -> Result<(), PlanError> {
    let mut preludes: Vec<&Transformation> = Vec::new();
    let mut rule_index = 0;
    let strata_with_heads = plan.iter().zip(heads);
    for (planned, heads) in strata_with_heads {
        let pipeline: Vec<&Transformation> = preludes
            .iter()
            .copied()
            .chain(planned.non_recursive_transformations())
            .chain(planned.recursive_transformations())
            .collect();
        let producers: HashMap<u64, usize> = pipeline
            .iter()
            .enumerate()
            .map(|(index, step)| (step.output().fingerprint(), index))
            .collect();
        for head in heads {
            let contributor = planned
                .relation_bindings()
                .get(&head.relation)
                .and_then(|binding| binding.input_contributors().get(head.contributor))
                .ok_or_else(|| {
                    PlanError::internal(format!(
                        "relation {:#018x} lost contributor {} in the layout rewrite",
                        head.relation, head.contributor,
                    ))
                })?;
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

/// The producers a binding or a loop of one stratum can read: the loop's
/// own, then the ones outside it.
#[derive(Clone, Copy)]
struct VisibleProducers<'a> {
    in_loop: &'a Producers,
    outer: &'a Producers,
}

impl VisibleProducers<'_> {
    /// Returns the rewritten producer of the collection its readers name
    /// `fingerprint`; `None` when nothing visible produces it.
    #[must_use]
    fn get(&self, fingerprint: u64) -> Option<&RewrittenOutput> {
        self.in_loop
            .get(&fingerprint)
            .or_else(|| self.outer.get(&fingerprint))
    }
}

/// Rewrites the stratum at position `stratum` of the plan and adds what it
/// leaves to `state`.
///
/// # Errors
///
/// Returns an internal error when a step, a binding, or what its loop
/// feeds back has no producer, or a selected layout does not fit it.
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
    let mut prelude_adapters = PreludeAdapters::new();
    // Read before any step is rewritten: the bindings' contributors keep
    // the fingerprints of the original plan until they are reconnected.
    let producer_scopes: HashMap<u64, StepScope> = scoped_transformations(planned)
        .into_iter()
        .flat_map(|(scope, steps)| {
            steps
                .iter()
                .map(move |step| (step.output().fingerprint(), scope))
        })
        .collect();

    // Phase 1: the prelude, static steps first, as the others read them.
    rewrite_steps(
        planned.non_recursive_static_transformations_mut(),
        stratum,
        StepScope::Static,
        &layouts,
        outer_producers,
        None,
        &mut prelude_adapters,
    )?;
    let static_adapters = rewrite_steps(
        planned.non_recursive_non_static_transformations_mut(),
        stratum,
        StepScope::NonStatic,
        &layouts,
        outer_producers,
        None,
        &mut prelude_adapters,
    )?;
    for adapter in static_adapters {
        push_prelude_adapter(planned, adapter);
    }

    // Phase 2: the collapses, before the loop's steps, which read the ones
    // the loop feeds back. Each binding keeps its original seed and
    // contributors until phase 4.
    let recursive = planned.is_recursive();
    let mut loop_producers = Producers::new();
    let mut collapse_layouts: BTreeMap<u64, LayoutPermutation> = BTreeMap::new();
    let mut bindings = BTreeMap::new();
    for (relation, binding) in std::mem::take(planned.relation_bindings_mut()) {
        let permutation = assignment.layout(
            LayoutLocation::BindingCollapse { stratum, relation },
            binding.collapse().arity(),
        );
        check_contributor_layouts(&binding, &permutation, stratum, relation, assignment)?;
        let original_collapse = binding.collapse().fingerprint();
        let rewritten = binding_rewrite::rewrite(binding, &permutation, stratum, relation)?;
        if recursive {
            loop_producers.insert(
                original_collapse,
                RewrittenOutput {
                    collection: Arc::clone(rewritten.collapse()),
                    permutation: permutation.clone(),
                },
            );
        }
        collapse_layouts.insert(relation, permutation);
        bindings.insert(relation, rewritten);
    }

    // Phase 3: the loop's steps.
    let hoisted_adapters = rewrite_steps(
        planned.recursive_transformations_mut(),
        stratum,
        StepScope::Recursive,
        &layouts,
        &mut loop_producers,
        Some(outer_producers),
        &mut prelude_adapters,
    )?;

    // Phase 4: every producer is rewritten, so the bindings are reconnected
    // to theirs.
    let producers = VisibleProducers {
        in_loop: &loop_producers,
        outer: outer_producers,
    };
    let mut seeds = Vec::new();
    for (relation, binding) in &mut bindings {
        let contributors = rewrite_contributors(
            planned,
            binding,
            &collapse_layouts[relation],
            producers,
            &producer_scopes,
            &mut prelude_adapters,
        )?;
        let seed = rewrite_seed(planned, binding, producers.outer)?;
        seeds.extend(seed.iter().cloned());
        binding.set_inputs(seed, contributors);
    }

    // Phase 5: what enters the loop and what it feeds back.
    if recursive {
        rebuild_loop_boundary(planned, &bindings, producers, hoisted_adapters, seeds)?;
    }

    // Phase 6: what the stratum leaves for the ones after it.
    *planned.relation_bindings_mut() = bindings;
    let leaving: BTreeSet<u64> = planned
        .recursion_leave_bindings()
        .map(|binding| binding.output().fingerprint())
        .collect();
    for (relation, binding) in planned.relation_bindings() {
        // A rewrite keeps the fingerprint a binding leaves its relation
        // under, which is how its readers name it: the relation's own, or
        // an incomplete binding's for the next binding's seed.
        let output = binding.output().fingerprint();
        if recursive && !leaving.contains(&output) {
            continue;
        }
        // An output apart from its collapse is in declared order whatever
        // the collapse's layout.
        let permutation = if Arc::ptr_eq(binding.collapse(), binding.output()) {
            collapse_layouts[relation].clone()
        } else {
            LayoutPermutation::identity(binding.output().arity())
        };
        outer_producers.insert(
            output,
            RewrittenOutput {
                collection: Arc::clone(binding.output()),
                permutation,
            },
        );
    }
    share_prelude_adapters(planned, &prelude_adapters, &mut state.emitted_adapters);
    planned.build_non_static_enter_collections();
    for (_, steps) in scoped_transformations(planned) {
        Transformation::debug_assert_named_by_content(steps, "layout rewrite");
    }
    Ok(())
}

/// Checks that each contributor of `binding`, which binds `relation` in the
/// stratum at position `stratum`, is assigned `collapse`, the layout of the
/// collapse that unions them.
///
/// # Errors
///
/// Returns an internal error naming the first contributor that is assigned
/// another layout.
fn check_contributor_layouts(
    binding: &RelationBinding,
    collapse: &LayoutPermutation,
    stratum: usize,
    relation: u64,
    assignment: &LayoutAssignment,
) -> Result<(), PlanError> {
    let contributors = binding.input_contributors().iter().enumerate();
    for (index, contributor) in contributors {
        let desired = assignment.layout(
            LayoutLocation::BindingContributor {
                stratum,
                relation,
                contributor: index,
            },
            contributor.arity(),
        );
        if &desired != collapse {
            return Err(PlanError::internal(format!(
                "binding {relation:#018x} requires {collapse:?}, but contributor {contributor} \
                 selects {desired:?}",
            )));
        }
    }
    Ok(())
}

/// Returns the contributors `binding` reads once rewritten, in `collapse`,
/// the layout of its collapse: each one's rewritten producer when it emits
/// that layout, and an adapter of the producer otherwise. An adapter is
/// added to `planned` in the scope that produces the contributor, and to
/// `prelude_adapters` when that scope is outside the loop.
///
/// # Errors
///
/// Returns an internal error when a contributor has no producer in
/// `producers` or cannot be laid out as `collapse`.
fn rewrite_contributors(
    planned: &mut StratumPlanner,
    binding: &RelationBinding,
    collapse: &LayoutPermutation,
    producers: VisibleProducers<'_>,
    producer_scopes: &HashMap<u64, StepScope>,
    prelude_adapters: &mut PreludeAdapters,
) -> Result<Vec<Arc<Collection>>, PlanError> {
    let mut contributors = Vec::with_capacity(binding.input_contributors().len());
    for contributor in binding.input_contributors() {
        let upstream =
            resolve_upstream_output(contributor, producers.get(contributor.fingerprint()))?;
        let (input, adapter) =
            adapt_input(contributor, upstream, collapse, /* keyed */ false)?;
        if let Some(adapter) = adapter {
            // A contributor that no step of this stratum produces comes
            // from an earlier one, so its adapter runs in the prelude.
            let scope = producer_scopes
                .get(&contributor.fingerprint())
                .copied()
                .unwrap_or_else(|| prelude_scope(adapter.unary_input()));
            if scope != StepScope::Recursive {
                prelude_adapters.insert(adapter.output().fingerprint());
            }
            push_adapter(planned, scope, adapter);
        }
        contributors.push(Arc::clone(input.collection()));
    }
    Ok(contributors)
}

/// Returns the seed `binding` reads once rewritten, `None` when it has no
/// seed: what the binding before it left, or an adapter of that, added to
/// `planned`'s prelude, when the collapse holds its columns in other
/// positions.
///
/// # Errors
///
/// Returns an internal error when the seed has no producer in
/// `outer_producers` or cannot be adapted to the collapse.
fn rewrite_seed(
    planned: &mut StratumPlanner,
    binding: &RelationBinding,
    outer_producers: &Producers,
) -> Result<Option<Arc<Collection>>, PlanError> {
    let Some(seed) = binding.input_seed() else {
        return Ok(None);
    };
    // A seed is what an earlier stratum or the input left of the relation,
    // so only an outer producer holds it.
    let upstream = resolve_upstream_output(seed, outer_producers.get(&seed.fingerprint()))?;
    let Some(adapter) =
        binding_rewrite::adapt_seed(Arc::clone(upstream.collection()), binding.collapse())?
    else {
        return Ok(Some(Arc::clone(upstream.collection())));
    };
    let adapted = Arc::clone(adapter.output());
    push_prelude_adapter(planned, adapter);
    Ok(Some(adapted))
}

/// Replaces what the loop of `planned` feeds back and what enters it with
/// their rewritten collections. Of what entered before and of
/// `hoisted_adapters`, the adapters its steps read from outside, the loop
/// keeps what a step still reads; `seeds` and the contributors of
/// `bindings` computed outside the loop enter for the bindings. Every
/// hoisted adapter joins the prelude.
///
/// # Errors
///
/// Returns an internal error when a collection the loop feeds back or one
/// that entered it has no producer in `producers`.
fn rebuild_loop_boundary(
    planned: &mut StratumPlanner,
    bindings: &BTreeMap<u64, RelationBinding>,
    producers: VisibleProducers<'_>,
    hoisted_adapters: Vec<Transformation>,
    seeds: Vec<Arc<Collection>>,
) -> Result<(), PlanError> {
    let feedback: Vec<Arc<Collection>> = planned
        .recursion_feedback_collections()
        .iter()
        .map(|collection| {
            producers
                .get(collection.fingerprint())
                .map(|source| Arc::clone(&source.collection))
                .ok_or_else(|| {
                    PlanError::internal(format!("feedback {collection} has no producer"))
                })
        })
        .collect::<Result<_, _>>()?;
    let feedback_fps: BTreeSet<u64> = feedback.iter().map(|input| input.fingerprint()).collect();
    let body_outputs: BTreeSet<u64> = planned
        .recursive_transformations()
        .iter()
        .map(|step| step.output().fingerprint())
        .collect();
    let from_outside = |fingerprint: &u64| {
        !feedback_fps.contains(fingerprint) && !body_outputs.contains(fingerprint)
    };
    let read: BTreeSet<u64> = planned
        .recursive_transformations()
        .iter()
        .flat_map(Transformation::input_fingerprints)
        .filter(from_outside)
        .collect();

    let mut entered: BTreeMap<u64, Arc<Collection>> = BTreeMap::new();
    for collection in planned.recursion_enter_collections() {
        let upstream =
            resolve_upstream_output(collection, producers.outer.get(&collection.fingerprint()))?;
        let collection = upstream.collection();
        if read.contains(&collection.fingerprint()) {
            entered.insert(collection.fingerprint(), Arc::clone(collection));
        }
    }
    for adapter in hoisted_adapters {
        let output = adapter.output();
        if read.contains(&output.fingerprint()) {
            entered.insert(output.fingerprint(), Arc::clone(output));
        }
        push_prelude_adapter(planned, adapter);
    }
    for seed in seeds {
        entered.insert(seed.fingerprint(), seed);
    }
    let outer_contributors = bindings
        .values()
        .flat_map(RelationBinding::input_contributors)
        .filter(|input| from_outside(&input.fingerprint()));
    for contributor in outer_contributors {
        entered.insert(contributor.fingerprint(), Arc::clone(contributor));
    }
    *planned.recursion_enter_collections_mut() = entered.into_values().collect();
    *planned.recursion_feedback_collections_mut() = feedback;
    Ok(())
}

/// Appends `adapter` to the steps of `planned` that run in `scope`, unless
/// one of them already produces its output.
fn push_adapter(planned: &mut StratumPlanner, scope: StepScope, adapter: Transformation) {
    let steps = steps_mut(planned, scope);
    let output = adapter.output().fingerprint();
    if !steps
        .iter()
        .any(|step| step.output().fingerprint() == output)
    {
        steps.push(adapter);
    }
}

/// Appends `adapter` to the prelude of `planned`, in the scope of the rows
/// it produces, as [`push_adapter`] does.
fn push_prelude_adapter(planned: &mut StratumPlanner, adapter: Transformation) {
    let scope = prelude_scope(adapter.output());
    push_adapter(planned, scope, adapter);
}

/// Drops each of `adapters`, this stratum's prelude adapters, that an
/// earlier stratum `emitted`, and records the others as emitted. Recursive
/// readers already name the output in their enter lists.
fn share_prelude_adapters(
    planned: &mut StratumPlanner,
    adapters: &PreludeAdapters,
    emitted: &mut PreludeAdapters,
) {
    for scope in [StepScope::Static, StepScope::NonStatic] {
        steps_mut(planned, scope).retain(|step| {
            let fingerprint = step.output().fingerprint();
            !adapters.contains(&fingerprint) || emitted.insert(fingerprint)
        });
    }
}

/// Rewrites `steps`, the steps of the stratum at position `stratum` that
/// run in `scope`, and records each one's rewritten output in
/// `scope_producers`. A step reads a producer of its own scope before one
/// of `outer_producers`, which a loop gives and a prelude scope does not.
/// A join input whose producer emits another layout than the one selected
/// reads an adapter of it, recorded in `prelude_adapters` when it runs
/// outside the loop.
///
/// Returns the adapters that run in an enclosing scope, where what they
/// read is computed once: a static collection's for the steps that run
/// each epoch, an outer collection's for a loop. The others are among
/// `steps`.
///
/// # Errors
///
/// Returns an internal error if an input cannot be resolved or a selected
/// layout is incompatible with its transformation.
fn rewrite_steps(
    steps: &mut Vec<Transformation>,
    stratum: usize,
    scope: StepScope,
    layouts: &RewriteLayouts<'_>,
    scope_producers: &mut Producers,
    outer_producers: Option<&Producers>,
    prelude_adapters: &mut PreludeAdapters,
) -> Result<Vec<Transformation>, PlanError> {
    let assignment = layouts.assignment;
    let mut entering_adapters = Vec::new();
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
            let scope_producer = scope_producers.get(&fingerprint);
            let outer_producer = outer_producers.and_then(|producers| producers.get(&fingerprint));
            let upstream = resolve_upstream_output(reader, scope_producer.or(outer_producer))?;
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
                        // What the loop does not produce it reads from
                        // outside, where an adapter of it runs once.
                        StepScope::Recursive => scope_producer.is_none(),
                    };
                    if scope != StepScope::Recursive || enters_scope {
                        prelude_adapters.insert(adapter.output().fingerprint());
                    }
                    if enters_scope {
                        entering_adapters.push(adapter);
                    } else {
                        steps.push(adapter);
                    }
                }
                rewritten
            };
            inputs.push(rewritten);
        }
        let permutation = layouts.output(location, &original)?;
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
    Ok(entering_adapters)
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::*;
    use crate::planner::ArithmeticArgument;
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

    /// The expressions as a plan dump shows them.
    fn shown(expressions: &[ArithmeticArgument]) -> Vec<String> {
        expressions.iter().map(ToString::to_string).collect()
    }

    /// `TC` rewritten with a swapped collapse selected for `Reach` in each
    /// of `strata`.
    fn rewritten_tc(strata: &[usize]) -> Vec<StratumPlanner> {
        let mut plan = program_planner(TC).into_strata();
        let mut assignment = LayoutAssignment::default();
        for &stratum in strata {
            select_binding(&mut assignment, &plan, stratum);
        }
        let mut state = initial_inputs(TC);
        let planned = plan.iter_mut().enumerate();
        for (stratum, planned) in planned {
            rewrite_stratum(planned, stratum, &assignment, &mut state).unwrap();
        }
        plan
    }

    /// Selects, for both inputs of `join`, the step at `step`, their two
    /// key columns swapped and their values where they are.
    fn swap_join_keys(
        assignment: &mut LayoutAssignment,
        step: StepLocation,
        join: &Transformation,
    ) {
        let (left, right) = join.binary_input();
        let inputs = [left, right].into_iter().enumerate();
        for (input, collection) in inputs {
            let (_, values) = collection.arity();
            assignment.layouts.insert(
                LayoutLocation::TransformationInput { step, input },
                LayoutPermutation::try_new(vec![1, 0], (0..values).collect()).unwrap(),
            );
        }
    }

    fn initial_inputs(source: &str) -> RewriteState {
        let program = flowlog_parser::test_harness::program(source);
        let outer_producers = loaded_inputs(&program)
            .into_iter()
            .map(|(_, collection)| {
                (
                    collection.fingerprint(),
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
            &mut PreludeAdapters::new(),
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

        let loops = plan.iter().filter(|stratum| stratum.is_recursive());
        for stratum in loops {
            let emissions = stratum
                .recursive_transformations()
                .iter()
                .filter(|step| step.output().fingerprint() == fingerprint)
                .count();
            assert_eq!(emissions, 1);
        }
    }

    /// Only the loop collapses `Reach` to another layout, so its seed is a
    /// prelude adapter of what the stratum before it left, and the adapter
    /// enters the loop in that binding's place.
    #[test]
    fn only_a_seed_with_a_different_physical_layout_gets_an_adapter() {
        let original_static_steps = program_planner(TC).strata()[1]
            .non_recursive_static_transformations()
            .len();
        let plan = rewritten_tc(&[1]);
        let [base, rewritten] = plan.as_slice() else {
            panic!("Reach has a base stratum and a recursive stratum");
        };
        let earlier = base.relation_bindings()[&compute_fp("reach")].output();
        let binding = &rewritten.relation_bindings()[&compute_fp("reach")];
        let seed = binding.input_seed().unwrap();
        assert_ne!(seed.fingerprint(), earlier.fingerprint());
        assert_eq!(
            rewritten.non_recursive_static_transformations().len(),
            original_static_steps + 1
        );
        let entered: Vec<u64> = rewritten
            .recursion_enter_collections()
            .iter()
            .map(|input| input.fingerprint())
            .collect();
        assert!(entered.contains(&seed.fingerprint()));
        assert!(!entered.contains(&earlier.fingerprint()));
    }

    #[test]
    fn a_loop_feeds_back_its_collapse_in_the_selected_layout() {
        let plan = rewritten_tc(&[1]);
        let binding = &plan[1].relation_bindings()[&compute_fp("reach")];
        assert_eq!(
            binding.collapse().relation_layout(2).unwrap(),
            vec![
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0)),
            ]
        );
        assert!(Arc::ptr_eq(
            &plan[1].recursion_feedback_collections()[0],
            binding.collapse()
        ));
    }

    #[test]
    fn matching_nondefault_seed_and_collapse_layouts_need_no_adapter() {
        let original_static_steps = program_planner(TC).strata()[1]
            .non_recursive_static_transformations()
            .len();
        let plan = rewritten_tc(&[0, 1]);
        let [base, rewritten] = plan.as_slice() else {
            panic!("Reach has a base stratum and a recursive stratum");
        };
        let earlier = base.relation_bindings()[&compute_fp("reach")].output();
        let binding = &rewritten.relation_bindings()[&compute_fp("reach")];
        assert_eq!(
            binding.input_seed().unwrap().fingerprint(),
            earlier.fingerprint()
        );
        assert_eq!(
            rewritten.non_recursive_static_transformations().len(),
            original_static_steps
        );
    }

    /// `Reach` is derived from the edges, then from `Hop`, which waits for
    /// the first stratum, then by its loop: three strata bind it.
    const BOUND_BY_THREE_STRATA: &str = "\
        .decl Edge(x: int32, y: int32)\n.input Edge\n\
        .decl Hop(x: int32, y: int32)\n\
        .decl Reach(x: int32, y: int32)\n.output Reach\n\
        Reach(x, y) :- Edge(x, y).\n\
        Hop(x, y) :- Edge(y, x).\n\
        Reach(x, y) :- Hop(x, y).\n\
        Reach(x, y) :- Reach(x, z), Edge(z, y).\n";

    /// Only the middle binding collapses to another layout, so it and the
    /// loop after it each adapt their seed. Both adapters swap the same two
    /// columns, yet each is a step of its own stratum's prelude, reading
    /// what the binding before it left.
    #[test]
    fn each_binding_adapts_the_seed_that_the_binding_before_it_left() {
        let mut plan = program_planner(BOUND_BY_THREE_STRATA).into_strata();
        assert_eq!(plan.len(), 3);
        let mut assignment = LayoutAssignment::default();
        select_binding(&mut assignment, &plan, 1);
        let mut state = initial_inputs(BOUND_BY_THREE_STRATA);
        let strata = plan.iter_mut().enumerate();
        for (stratum, planned) in strata {
            rewrite_stratum(planned, stratum, &assignment, &mut state).unwrap();
        }

        let relation = compute_fp("reach");
        let left = |stratum: usize| plan[stratum].relation_bindings()[&relation].output();
        let adapted = [1, 2].map(|stratum| {
            let seed = plan[stratum].relation_bindings()[&relation]
                .input_seed()
                .expect("an earlier stratum binds Reach");
            let reads: Vec<u64> = plan[stratum]
                .non_recursive_transformations()
                .filter(|step| step.output().fingerprint() == seed.fingerprint())
                .flat_map(Transformation::input_fingerprints)
                .collect();
            reads
        });
        assert_eq!(
            adapted,
            [vec![left(0).fingerprint()], vec![left(1).fingerprint()]]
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
        assert_eq!(adapter.unary_input().fingerprint(), a_input.fingerprint());
        assert_eq!(shown(adapter.flow().value()), ["V1", "V0"]);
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
    fn later_stratum_layout_rewrites_preserve_earlier_rule_profiles() {
        let program = flowlog_parser::test_harness::program(TC);
        let mut graph = Some(PlanGraph::new(/* incremental */ false));
        let mut plan = crate::planner::ProgramPlanner::from_program(&program, &mut graph)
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
        assert_eq!(shown(adapter.flow().value()), ["V1", "V0"]);
        assert!(
            !stratum
                .recursion_enter_collections()
                .iter()
                .any(|input| input.fingerprint() == contributor.fingerprint())
        );
    }

    /// The loop's join reads its own keying of `A` and a keying of `E` from
    /// outside, both with their key columns swapped. The loop produces the
    /// first anew each round, so its adapter runs inside the loop, and
    /// neither is a prelude step nor enters.
    #[test]
    fn an_adapter_of_what_its_loop_produces_stays_inside_the_loop() {
        let source = ".decl Seed(k:int32,l:int32)\n.input Seed\n\
                      .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
                      .decl A(k:int32,l:int32)\n.output A\n\
                      A(k,l) :- Seed(k,l).\n\
                      A(a,b) :- A(k,l), E(k,l,a,b).\n";
        let program = flowlog_parser::test_harness::program(source);
        let mut plan = program_planner(source).into_strata();
        let (index, join) = plan[1]
            .recursive_transformations()
            .iter()
            .enumerate()
            .find(|(_, step)| !step.is_unary())
            .expect("the loop joins A with E");
        let (left, right) = join.binary_input();
        let inputs = [left, right];
        let keyed = inputs
            .iter()
            .find(|input| input.arity() == (2, 0))
            .expect("the loop keys A by both of its columns")
            .fingerprint();
        let mut assignment = LayoutAssignment::default();
        let step = StepLocation {
            stratum: 1,
            scope: StepScope::Recursive,
            index,
        };
        swap_join_keys(&mut assignment, step, join);

        apply(
            &mut plan,
            &program,
            &mut BTreeMap::new(),
            &assignment,
            &mut None,
        )
        .unwrap();

        let rewritten = &plan[1];
        let adapts_keyed =
            |step: &Transformation| step.is_map() && step.input_fingerprints() == [keyed];
        let adapter = rewritten
            .recursive_transformations()
            .iter()
            .find(|step| adapts_keyed(step))
            .expect("the loop adapts its own keying");
        assert!(!rewritten.non_recursive_transformations().any(adapts_keyed));
        assert!(
            !rewritten
                .recursion_enter_collections()
                .iter()
                .any(|input| input.fingerprint() == adapter.output().fingerprint())
        );
    }

    #[test]
    fn shared_join_arrangements_support_independent_consumer_layouts() {
        let source = "\
            .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
            .decl F(k:int32,l:int32,x:int32)\n.input F\n\
            .decl G(k:int32,l:int32,y:int32)\n.input G\n\
            .decl A(k:int32,l:int32,a:int32,b:int32,x:int32)\n.output A\n\
            .decl B(k:int32,l:int32,a:int32,b:int32,y:int32)\n.output B\n\
            A(k,l,a,b,x) :- E(k,l,a,b), F(k,l,x).\n\
            B(k,l,a,b,y) :- E(k,l,a,b), G(k,l,y).\n";
        let mut plan = program_planner(source).into_strata();
        let [stratum] = plan.as_mut_slice() else {
            panic!("independent joins share a stratum");
        };
        let steps = stratum.non_recursive_static_transformations();
        let joins: Vec<_> = steps
            .iter()
            .enumerate()
            .filter(|(_, step)| !step.is_unary())
            .collect();
        let [(.., first), (index, second)] = joins.as_slice() else {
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
        let (left, right) = second.binary_input();
        let inputs = [left, right].into_iter().enumerate();
        for (input, reader) in inputs {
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
                        index: *index,
                    },
                    input,
                },
                LayoutPermutation::try_new(vec![1, 0], value).unwrap(),
            );
        }
        rewrite_stratum(stratum, 0, &assignment, &mut initial_inputs(source)).unwrap();
        let steps = stratum.non_recursive_static_transformations();
        assert_eq!(steps.len(), original_count + 2);
        let adapter = steps
            .iter()
            .find(|step| {
                step.is_map()
                    && step.unary_input().fingerprint() == shared
                    && step.output().arity() == (2, 2)
            })
            .unwrap();
        assert_eq!(shown(adapter.flow().key()), ["K1", "K0"]);
        assert_eq!(shown(adapter.flow().value()), ["V1", "V0"]);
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
        let step = StepLocation {
            stratum,
            scope,
            index,
        };
        swap_join_keys(&mut assignment, step, reader);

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
        let strata = plan.iter().enumerate();
        for (stratum, planned) in strata {
            let steps = planned.recursive_transformations().iter().enumerate();
            for (index, join) in steps {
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
                let step = StepLocation {
                    stratum,
                    scope: StepScope::Recursive,
                    index,
                };
                swap_join_keys(&mut assignment, step, join);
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

    /// `A` joins `Seed` with a keying of `E`, and `later_rule` may read
    /// that keying again.
    fn keying_of_e(later_rule: &str) -> String {
        format!(
            ".decl Seed(k:int32,l:int32)\n.input Seed\n\
             .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
             .decl A(k:int32,l:int32,a:int32,b:int32)\n.output A\n\
             A(k,l,a,b) :- Seed(k,l), E(k,l,a,b).\n{later_rule}"
        )
    }

    /// Returns `true` for the step that keys the rows of `E`.
    fn keys_e(step: &Transformation) -> bool {
        step.operation() == Operation::RowToKv
            && step.unary_input().fingerprint() == compute_fp("e")
    }

    /// The join is the only reader of the keying of `E`, so the keying
    /// emits the key order selected for the join's input and no adapter
    /// stands between them.
    #[test]
    fn a_row_to_kv_emits_the_layout_of_its_only_join_reader() {
        let source = keying_of_e("");
        let program = flowlog_parser::test_harness::program(&source);
        let mut plan = program_planner(&source).into_strata();
        let steps = plan[0].non_recursive_static_transformations();
        let (index, join) = steps
            .iter()
            .enumerate()
            .find(|(_, step)| step.operation().is_join())
            .expect("A joins Seed with E");
        let mut assignment = LayoutAssignment::default();
        let step = StepLocation {
            stratum: 0,
            scope: StepScope::Static,
            index,
        };
        swap_join_keys(&mut assignment, step, join);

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
        assert_eq!(shown(producer.flow().key()), ["V1", "V0"]);
        let output = producer.output().fingerprint();
        assert!(!steps.iter().any(|step| {
            step.operation() == Operation::KvToKv && step.unary_input().fingerprint() == output
        }));
        assert!(steps.iter().any(|step| {
            step.operation().is_join() && step.input_fingerprints().contains(&output)
        }));
    }

    #[test]
    fn a_layout_selected_for_a_row_to_kv_with_one_join_reader_is_rejected() {
        let source = keying_of_e("");
        let program = flowlog_parser::test_harness::program(&source);
        let mut plan = program_planner(&source).into_strata();
        let steps = plan[0].non_recursive_static_transformations();
        let (index, producer) = steps
            .iter()
            .enumerate()
            .find(|(_, step)| keys_e(step))
            .expect("the stratum keys E");
        let producer = producer.to_string();
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Transformation(StepLocation {
                stratum: 0,
                scope: StepScope::Static,
                index,
            }),
            LayoutPermutation::try_new(vec![1, 0], vec![0, 1]).unwrap(),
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
                "internal compiler error at stage `planner`: layout rewrite selects \
                 LayoutPermutation {{ key: [1, 0], value: [0, 1] }} for {producer}, which emits \
                 the layout of the join that alone reads it"
            )
        );
    }

    /// Two strata join the keying of `E`, so it emits the layout selected
    /// for itself, and both joins, which select none, read one adapter
    /// that restores the order they expect.
    #[test]
    fn a_row_to_kv_with_several_readers_emits_its_own_layout() {
        let source = keying_of_e(
            ".decl B(k:int32,l:int32,a:int32,b:int32)\n.output B\n\
             B(k,l,a,b) :- A(k,l,_,_), E(k,l,a,b).",
        );
        let program = flowlog_parser::test_harness::program(&source);
        let mut plan = program_planner(&source).into_strata();
        assert_eq!(plan.len(), 2);
        let (index, _) = plan[0]
            .non_recursive_static_transformations()
            .iter()
            .enumerate()
            .find(|(_, step)| keys_e(step))
            .expect("the first stratum keys E");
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
        assert_eq!(shown(producer.flow().key()), ["V1", "V0"]);
        let output = producer.output().fingerprint();
        let adapter = steps
            .iter()
            .find(|step| {
                step.operation() == Operation::KvToKv && step.unary_input().fingerprint() == output
            })
            .expect("the joins read the keying through an adapter");
        let adapted = adapter.output().fingerprint();
        for stratum in &plan {
            assert!(stratum.non_recursive_transformations().any(|step| {
                step.operation().is_join() && step.input_fingerprints().contains(&adapted)
            }));
        }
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
        assert_eq!(shown(reader.flow().value()), ["V1", "V0"]);
    }

    /// Rules add to the input `R`, so it is loaded as an incomplete binding,
    /// under a fingerprint of its own. The layout chosen for the input is
    /// still the one its rows are loaded in, and the seed of its first
    /// binding, which reads them, restores the declared order from it.
    #[test]
    fn the_seed_of_an_input_that_rules_add_to_follows_its_loaded_layout() {
        let program = flowlog_parser::test_harness::program(
            ".decl E(a:int32,b:symbol)\n.input E\n\
             .decl R(a:int32,b:symbol)\n.input R\n.output R\n\
             R(a,b) :- E(a,b).",
        );
        let mut plan = crate::planner::ProgramPlanner::from_program(&program, &mut None)
            .unwrap()
            .into_strata();
        let relation = compute_fp("r");
        let seed_of_r = |plan: &[StratumPlanner]| {
            let seed = plan[0].relation_bindings()[&relation].input_seed();
            seed.expect("what is loaded seeds the binding")
                .fingerprint()
        };
        let loaded = seed_of_r(&plan);
        let mut input_layouts = BTreeMap::new();
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Input(relation),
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
            input_layouts[&relation],
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0)),
            ]
        );
        let seed = seed_of_r(&plan);
        let adapter = plan[0]
            .non_recursive_transformations()
            .find(|step| step.output().fingerprint() == seed)
            .expect("the seed is adapted to the collapse's layout");
        assert_eq!(adapter.input_fingerprints(), [loaded]);
        assert_eq!(shown(adapter.flow().value()), ["V1", "V0"]);
    }
}
