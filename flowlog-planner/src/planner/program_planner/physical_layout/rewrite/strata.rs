//! Rewrites the stratum plans of a program to a layout assignment.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use flowlog_parser::Atom;
use flowlog_parser::Program;
use upstream::adapt_input;
use upstream::resolve_upstream_output;

use crate::planner::Collection;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::program_planner::loaded_inputs;
use crate::planner::program_planner::physical_layout::assignment::LayoutAssignment;
use crate::planner::program_planner::physical_layout::assignment::LayoutLocation;
use crate::planner::program_planner::physical_layout::assignment::StepLocation;
use crate::planner::program_planner::physical_layout::assignment::StepScope;
use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
use crate::planner::program_planner::physical_layout::column_order::shown_arity;
use crate::planner::program_planner::physical_layout::column_order::shown_columns;

mod binding;
mod expression;
mod transformation;
mod upstream;

use transformation::JoinOrientation;

/// Rewrites `plan` to the layouts of `assignment`, stratum by stratum in
/// evaluation order, and records in `input_layouts` where each loaded input
/// holds its declared columns. Stratification, sharing, and mutability stay
/// as planned. `program` is the one `plan` was planned from; its loaded
/// inputs are the first producers.
///
/// # Errors
///
/// Returns an internal error when a selected layout does not fit the plan.
/// The plan is then rewritten in part and must not be used.
///
/// # Panics
///
/// As [`rewrite_stratum`].
pub(super) fn rewrite_strata(
    plan: &mut [StratumPlanner],
    program: &Program,
    input_layouts: &mut BTreeMap<u64, Vec<TransformationArgument>>,
    assignment: &LayoutAssignment,
) -> Result<(), PlanError> {
    let mut state = RewriteState::default();

    // The loaded inputs come first: every stratum can read them.
    for (relation, original) in loaded_inputs(program) {
        let location = LayoutLocation::Input(relation.fingerprint());
        let order = assignment.layout(location, original.arity());
        let collection = Arc::new(order.apply(&original)?);
        let slots = collection
            .relation_layout(relation.arity())
            .ok_or_else(|| {
                PlanError::internal(format!("input {collection} lost a declared column"))
            })?;
        input_layouts.insert(relation.fingerprint(), slots);
        state.outer_producers.insert(
            original.fingerprint(),
            Reordered::try_new(collection, order)?,
        );
    }

    let strata = plan.iter_mut().enumerate();
    for (stratum, planned) in strata {
        rewrite_stratum(planned, stratum, assignment, &mut state)?;
    }
    Ok(())
}

/// A collection in a new column order: the collection, and the order that
/// reorders the original into it.
#[derive(Debug)]
struct Reordered {
    collection: Arc<Collection>,
    order: ColumnOrder,
}

impl Reordered {
    /// Pairs `collection` with the column order that produced it.
    ///
    /// # Errors
    ///
    /// Returns an internal error when their arities differ.
    fn try_new(collection: Arc<Collection>, order: ColumnOrder) -> Result<Self, PlanError> {
        if collection.arity() != order.arity() {
            return Err(PlanError::internal(format!(
                "{collection} has arity {}, but its column order has arity {}",
                shown_arity(collection.arity()),
                shown_arity(order.arity()),
            )));
        }
        Ok(Self { collection, order })
    }

    #[must_use]
    fn collection(&self) -> &Arc<Collection> {
        &self.collection
    }

    #[must_use]
    fn order(&self) -> &ColumnOrder {
        &self.order
    }
}

/// The rewritten producer of each collection, by the fingerprint its
/// readers name it by in the original plan.
type Producers = BTreeMap<u64, Reordered>;

/// What a rewrite carries from one stratum to the next.
#[derive(Debug, Default)]
struct RewriteState {
    /// The loaded inputs, and the prelude steps and relation bindings of
    /// the strata rewritten so far: what a later stratum can read.
    outer_producers: Producers,
    /// The output fingerprints of the prelude steps of the strata rewritten
    /// so far. Outside a loop a fingerprint names one collection, so a
    /// step whose output is among them is already in the plan.
    outer_steps: BTreeSet<u64>,
}

/// Rewrites the stratum at position `stratum` of the plan and adds what it
/// leaves to `state`.
///
/// # Errors
///
/// Returns an internal error when a step, a binding, or what its loop
/// feeds back has no producer, or a selected layout does not fit it.
///
/// # Panics
///
/// As [`StratumRewrite::publish`].
fn rewrite_stratum(
    planned: &mut StratumPlanner,
    stratum: usize,
    assignment: &LayoutAssignment,
    state: &mut RewriteState,
) -> Result<(), PlanError> {
    let recursive = planned.is_recursive();
    let mut rewrite = StratumRewrite::new(planned, stratum, assignment, state);

    // Outside the loop, static steps first: the others read them.
    rewrite.rewrite_steps(StepScope::Static)?;
    rewrite.rewrite_steps(StepScope::NonStatic)?;

    // The collapses come before the loop's steps, which read the ones the
    // loop feeds back.
    let mut bindings = rewrite.rewrite_collapses()?;
    rewrite.rewrite_steps(StepScope::Recursive)?;

    // Every producer is rewritten, so the bindings are reconnected to
    // theirs.
    rewrite.reconnect_bindings(&mut bindings)?;
    if recursive {
        rewrite.rebuild_loop_boundary(&bindings)?;
    }

    rewrite.publish(bindings)
}

/// The rewrite of one stratum: what its phases share.
#[derive(Debug)]
struct StratumRewrite<'plan> {
    planned: &'plan mut StratumPlanner,
    /// The position of `planned` in the plan.
    stratum: usize,
    assignment: &'plan LayoutAssignment,
    /// The producers outside the loop: those of the strata before this one
    /// and of this one's prelude.
    outer: &'plan mut Producers,
    /// The producers inside the loop: its steps and the collapses it feeds
    /// back.
    in_loop: Producers,
    /// The output fingerprints of the prelude steps in the plan so far,
    /// those of this stratum included.
    outer_steps: &'plan mut BTreeSet<u64>,
    /// The output fingerprints of the loop's steps so far.
    loop_steps: BTreeSet<u64>,
}

impl<'plan> StratumRewrite<'plan> {
    fn new(
        planned: &'plan mut StratumPlanner,
        stratum: usize,
        assignment: &'plan LayoutAssignment,
        state: &'plan mut RewriteState,
    ) -> Self {
        Self {
            planned,
            stratum,
            assignment,
            outer: &mut state.outer_producers,
            in_loop: Producers::new(),
            outer_steps: &mut state.outer_steps,
            loop_steps: BTreeSet::new(),
        }
    }

    /// Returns the rewritten producer of the collection its readers name
    /// `fingerprint`, one inside the loop before one outside it; `None`
    /// when nothing produces it.
    #[must_use]
    fn producer(&self, fingerprint: u64) -> Option<&Reordered> {
        self.in_loop
            .get(&fingerprint)
            .or_else(|| self.outer.get(&fingerprint))
    }

    /// Returns the layout selected for the collapse of `binding`, which
    /// binds `relation`.
    #[must_use]
    fn collapse_order(&self, relation: u64, binding: &RelationBinding) -> ColumnOrder {
        let location = LayoutLocation::BindingCollapse {
            stratum: self.stratum,
            relation,
        };
        self.assignment.layout(location, binding.collapse().arity())
    }

    /// Rewrites the steps that run in `scope` and records each one's
    /// rewritten output as a producer.
    ///
    /// # Errors
    ///
    /// Returns an internal error if an input cannot be resolved or a
    /// selected layout is incompatible with its transformation.
    fn rewrite_steps(&mut self, scope: StepScope) -> Result<(), PlanError> {
        let originals = std::mem::take(steps_mut(self.planned, scope));
        let originals = originals.into_iter().enumerate();
        for (index, original) in originals {
            let location = StepLocation {
                stratum: self.stratum,
                scope,
                index,
            };
            let inputs = self.rewrite_inputs(&original, location)?;

            let order = self.assignment.layout(
                LayoutLocation::Transformation(location),
                original.output().arity(),
            );
            let orientation = if self.assignment.is_swapped(location) {
                JoinOrientation::Swapped
            } else {
                JoinOrientation::Original
            };
            let step =
                transformation::rewrite(&original, &inputs[0], inputs.get(1), &order, orientation)?;

            let producers = if scope == StepScope::Recursive {
                &mut self.in_loop
            } else {
                &mut *self.outer
            };
            producers.insert(
                original.output().fingerprint(),
                Reordered::try_new(Arc::clone(step.output()), order)?,
            );
            self.push_step(scope, step);
        }
        Ok(())
    }

    /// Returns what the step `original`, at `location`, reads once
    /// rewritten, input by input. A map reads its producer in whatever
    /// layout it emits; any other step reads the layout selected for the
    /// input, as [`Self::read_as`] provides it.
    ///
    /// # Errors
    ///
    /// As [`Self::read_as`]. Returns an internal error as well when a
    /// layout is selected for the input of a map, which has none to
    /// select.
    fn rewrite_inputs(
        &mut self,
        original: &Transformation,
        location: StepLocation,
    ) -> Result<Vec<Reordered>, PlanError> {
        let (left, right) = original.inputs();
        let readers = std::iter::once(left).chain(right).enumerate();
        let mut inputs = Vec::with_capacity(2);
        for (input, reader) in readers {
            let selected = LayoutLocation::TransformationInput {
                step: location,
                input,
            };
            let rewritten = if original.is_map() {
                if let Some(order) = self.assignment.layouts.get(&selected) {
                    return Err(PlanError::internal(format!(
                        "the map {original} reads its producer as it is, but the key order {} \
                         and the value order {} are selected for its input",
                        shown_columns(order.key()),
                        shown_columns(order.value()),
                    )));
                }
                resolve_upstream_output(reader, self.producer(reader.fingerprint()))?
            } else {
                let desired = self.assignment.layout(selected, reader.arity());
                self.read_as(reader, &desired, /* keyed */ true)?
            };
            inputs.push(rewritten);
        }
        Ok(inputs)
    }

    /// Returns what `reader` reads in the layout `desired`: its rewritten
    /// producer when that emits the layout, and otherwise an adapter of the
    /// producer, which is added to the plan. `keyed` says the reader takes
    /// an arrangement.
    ///
    /// # Errors
    ///
    /// Returns an internal error when `reader` has no producer or cannot
    /// be laid out as `desired`.
    fn read_as(
        &mut self,
        reader: &Collection,
        desired: &ColumnOrder,
        keyed: bool,
    ) -> Result<Reordered, PlanError> {
        let fingerprint = reader.fingerprint();
        let source = self.producer(fingerprint);
        let upstream = resolve_upstream_output(reader, source)?;
        // The unit input has no producer and is its own copy.
        let owned = source.map_or_else(|| upstream.collection(), Reordered::collection);
        let owned = Arc::clone(owned);
        let (input, adapter) = adapt_input(reader, upstream, &owned, desired, keyed)?;
        if let Some(adapter) = adapter {
            self.push_adapter(adapter, self.in_loop.contains_key(&fingerprint));
        }
        Ok(input)
    }

    /// Adds `adapter` to the plan where what it reads is computed, so it
    /// runs once for each change of its input: among the loop's steps when
    /// the loop produces its input, as `reads_loop` says, and otherwise in
    /// the prelude, among the static steps when its rows are static.
    fn push_adapter(&mut self, adapter: Transformation, reads_loop: bool) {
        let scope = if reads_loop {
            StepScope::Recursive
        } else if adapter.output().mutability().is_static() {
            StepScope::Static
        } else {
            StepScope::NonStatic
        };
        self.push_step(scope, adapter);
    }

    /// Appends `step` to the steps that run in `scope`, unless the plan
    /// already holds a step with its output: in this loop for a step of the
    /// loop, in the prelude of any stratum so far otherwise.
    fn push_step(&mut self, scope: StepScope, step: Transformation) {
        let emitted = if scope == StepScope::Recursive {
            &mut self.loop_steps
        } else {
            &mut *self.outer_steps
        };
        if emitted.insert(step.output().fingerprint()) {
            steps_mut(self.planned, scope).push(step);
        }
    }

    /// Takes the bindings out of the stratum and returns them with each
    /// collapse in its selected layout, by relation. Each still reads its
    /// original seed and contributors. A loop's collapses become producers
    /// inside it.
    ///
    /// # Errors
    ///
    /// Returns an internal error when a selected layout does not fit a
    /// collapse.
    fn rewrite_collapses(&mut self) -> Result<BTreeMap<u64, RelationBinding>, PlanError> {
        let recursive = self.planned.is_recursive();
        let mut bindings = BTreeMap::new();
        for (relation, binding) in std::mem::take(self.planned.relation_bindings_mut()) {
            let order = self.collapse_order(relation, &binding);
            let original_collapse = binding.collapse().fingerprint();
            let rewritten = binding::rewrite(binding, &order, self.stratum, relation)?;
            if recursive {
                self.in_loop.insert(
                    original_collapse,
                    Reordered::try_new(Arc::clone(rewritten.collapse()), order)?,
                );
            }
            bindings.insert(relation, rewritten);
        }
        Ok(bindings)
    }

    /// Gives each of `bindings` its rewritten seed and contributors.
    ///
    /// # Errors
    ///
    /// Returns an internal error when a seed or a contributor has no
    /// producer or cannot be laid out as its collapse.
    fn reconnect_bindings(
        &mut self,
        bindings: &mut BTreeMap<u64, RelationBinding>,
    ) -> Result<(), PlanError> {
        for (&relation, binding) in bindings {
            // Each contributor is read in the layout of the collapse.
            let collapse = self.collapse_order(relation, binding);
            let mut contributors = Vec::with_capacity(binding.input_contributors().len());
            for contributor in binding.input_contributors() {
                let input = self.read_as(contributor, &collapse, /* keyed */ false)?;
                contributors.push(Arc::clone(input.collection()));
            }

            let seed = self.rewrite_seed(binding)?;
            binding.set_inputs(seed, contributors);
        }
        Ok(())
    }

    /// Returns the seed `binding` reads once rewritten, `None` when it has
    /// no seed: what the binding before it left, or an adapter of that,
    /// added to the prelude, when the collapse holds its columns in other
    /// positions.
    ///
    /// # Errors
    ///
    /// Returns an internal error when the seed has no producer or cannot
    /// be adapted to the collapse.
    fn rewrite_seed(
        &mut self,
        binding: &RelationBinding,
    ) -> Result<Option<Arc<Collection>>, PlanError> {
        let Some(seed) = binding.input_seed() else {
            return Ok(None);
        };

        // A seed is what an earlier stratum or the input left of the
        // relation, so only a producer outside the loop holds it.
        let upstream = resolve_upstream_output(seed, self.outer.get(&seed.fingerprint()))?;
        let Some(adapter) =
            binding::adapt_seed(Arc::clone(upstream.collection()), binding.collapse())?
        else {
            return Ok(Some(Arc::clone(upstream.collection())));
        };

        let adapted = Arc::clone(adapter.output());
        self.push_adapter(adapter, /* reads_loop */ false);
        Ok(Some(adapted))
    }

    /// Replaces what the loop feeds back with its rewritten collections,
    /// and lists what enters the loop anew: each collection that a step of
    /// the loop or one of `bindings` reads and the loop does not produce.
    ///
    /// # Errors
    ///
    /// Returns an internal error when a collection the loop feeds back has
    /// no producer.
    fn rebuild_loop_boundary(
        &mut self,
        bindings: &BTreeMap<u64, RelationBinding>,
    ) -> Result<(), PlanError> {
        let feedback: Vec<Arc<Collection>> = self
            .planned
            .recursion_feedback_collections()
            .iter()
            .map(|collection| {
                self.producer(collection.fingerprint())
                    .map(|source| Arc::clone(source.collection()))
                    .ok_or_else(|| {
                        PlanError::internal(format!("feedback {collection} has no producer"))
                    })
            })
            .collect::<Result<_, _>>()?;

        // What the loop produces: what it feeds back and what its steps
        // emit. The unit input is not produced at all.
        let body = self.planned.recursive_transformations();
        let mut produced: BTreeSet<u64> =
            feedback.iter().map(|input| input.fingerprint()).collect();
        produced.extend(body.iter().map(|step| step.output().fingerprint()));
        produced.insert(Atom::unit_fingerprint());

        // What the loop reads: the inputs of its steps, and the seeds and
        // contributors of its bindings.
        let step_inputs = body.iter().flat_map(|step| {
            let (left, right) = step.inputs();
            std::iter::once(left).chain(right).cloned()
        });
        let binding_inputs = bindings.values().flat_map(|binding| {
            let seed = binding.input_seed().cloned().map(Arc::new);
            seed.into_iter()
                .chain(binding.input_contributors().iter().cloned())
        });
        let entered: BTreeMap<u64, Arc<Collection>> = step_inputs
            .chain(binding_inputs)
            .filter(|input| !produced.contains(&input.fingerprint()))
            .map(|input| (input.fingerprint(), input))
            .collect();

        *self.planned.recursion_enter_collections_mut() = entered.into_values().collect();
        *self.planned.recursion_feedback_collections_mut() = feedback;
        Ok(())
    }

    /// Puts `bindings` back into the stratum and records what it leaves
    /// for the strata after it, its bindings as producers. Rebuilds the
    /// collections that enter the non-static steps.
    ///
    /// # Errors
    ///
    /// Returns an internal error when a binding's output and the column
    /// order selected for it differ in arity.
    ///
    /// # Panics
    ///
    /// Panics in a debug build if a rewritten step's output is not named by
    /// its content (see [`Transformation::debug_assert_named_by_content`]).
    fn publish(self, bindings: BTreeMap<u64, RelationBinding>) -> Result<(), PlanError> {
        let recursive = self.planned.is_recursive();
        *self.planned.relation_bindings_mut() = bindings;
        let leaving: BTreeSet<u64> = self
            .planned
            .recursion_leave_bindings()
            .map(|binding| binding.output().fingerprint())
            .collect();
        for (&relation, binding) in self.planned.relation_bindings() {
            // Later strata read only the bindings that leave a loop.
            let output = binding.output().fingerprint();
            if recursive && !leaving.contains(&output) {
                continue;
            }

            // An output that is the collapse itself has the collapse's
            // layout. Any other is a collection of its own, in declared
            // order.
            let order = if Arc::ptr_eq(binding.collapse(), binding.output()) {
                self.collapse_order(relation, binding)
            } else {
                ColumnOrder::identity(binding.output().arity())
            };
            self.outer.insert(
                output,
                Reordered::try_new(Arc::clone(binding.output()), order)?,
            );
        }

        self.planned.build_non_static_enter_collections();

        for (_, steps) in scoped_transformations(self.planned) {
            Transformation::debug_assert_named_by_content(steps, "layout rewrite");
        }
        Ok(())
    }
}

fn steps_mut(planned: &mut StratumPlanner, scope: StepScope) -> &mut Vec<Transformation> {
    match scope {
        StepScope::Static => planned.non_recursive_static_transformations_mut(),
        StepScope::NonStatic => planned.non_recursive_non_static_transformations_mut(),
        StepScope::Recursive => planned.recursive_transformations_mut(),
    }
}

/// Returns the steps of `planned` beside the scope each list runs in. A
/// step's position in its list is its [`StepLocation::index`].
#[must_use]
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

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::*;
    use crate::planner::Operation;
    use crate::test_harness::program_planner;
    use crate::test_harness::shown;

    const TC: &str = "\
        .decl Edge(x: int32, y: int32)\n.input Edge\n\
        .decl Reach(x: int32, y: int32)\n.output Reach\n\
        Reach(x, y) :- Edge(x, y).\n\
        Reach(x, y) :- Reach(x, z), Edge(z, y).\n";

    /// Selects, for the binding of `relation` in `stratum`, its two columns
    /// swapped.
    fn swap_collapse(assignment: &mut LayoutAssignment, stratum: usize, relation: u64) {
        assignment.layouts.insert(
            LayoutLocation::BindingCollapse { stratum, relation },
            ColumnOrder::try_new(vec![], vec![1, 0]).unwrap(),
        );
    }

    /// Selects the two columns of `Reach` swapped in the collapse of its
    /// binding in `stratum` and in each step that produces one of its
    /// contributors, so no adapter stands between them.
    fn swap_reach(assignment: &mut LayoutAssignment, plan: &[StratumPlanner], stratum: usize) {
        let relation = compute_fp("reach");
        let order = ColumnOrder::try_new(vec![], vec![1, 0]).unwrap();
        swap_collapse(assignment, stratum, relation);
        let binding = &plan[stratum].relation_bindings()[&relation];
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
                        order.clone(),
                    );
                }
            }
        }
    }

    /// `TC` rewritten with the columns of `Reach` swapped in each of
    /// `strata`, as `swap_reach` selects them.
    fn rewritten_tc(strata: &[usize]) -> Vec<StratumPlanner> {
        let mut plan = program_planner(TC).into_strata();
        let mut assignment = LayoutAssignment::default();
        for &stratum in strata {
            swap_reach(&mut assignment, &plan, stratum);
        }
        rewrite(&mut plan, TC, &assignment);
        plan
    }

    /// Rewrites `plan`, planned from `source`, to `assignment`.
    fn rewrite(plan: &mut [StratumPlanner], source: &str, assignment: &LayoutAssignment) {
        let program = flowlog_parser::test_harness::program(source);
        rewrite_strata(plan, &program, &mut BTreeMap::new(), assignment).unwrap();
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
                ColumnOrder::try_new(vec![1, 0], (0..values).collect()).unwrap(),
            );
        }
    }

    /// The inputs of `source` as loaded, each its own producer.
    fn input_producers(source: &str) -> Producers {
        let program = flowlog_parser::test_harness::program(source);
        loaded_inputs(&program)
            .into_iter()
            .map(|(_, collection)| {
                let order = ColumnOrder::identity(collection.arity());
                (
                    collection.fingerprint(),
                    Reordered::try_new(collection, order).unwrap(),
                )
            })
            .collect()
    }

    /// Returns the steps of `planned` that run in `scope`.
    fn steps_in(planned: &StratumPlanner, scope: StepScope) -> &[Transformation] {
        let [of_static, of_non_static, of_loop] = scoped_transformations(planned);
        match scope {
            StepScope::Static => of_static.1,
            StepScope::NonStatic => of_non_static.1,
            StepScope::Recursive => of_loop.1,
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

    const PROJECTION: &str = "\
        .decl E(a:int32,b:int32)\n.input E\n\
        .decl Out(a:int32,b:int32)\n.output Out\n\
        Out(a+1,b) :- E(a,b).";

    /// Supplies maps directly to isolate emission from native plan sharing.
    #[test]
    fn converged_maps_emit_once_and_keep_both_original_references() {
        let plan = program_planner(PROJECTION);
        let original = plan.strata()[0]
            .non_recursive_transformations()
            .find(|step| step.operation() == Operation::RowToRow)
            .unwrap()
            .clone();
        let source = original.unary_input();
        let input =
            Reordered::try_new(Arc::clone(source), ColumnOrder::identity(source.arity())).unwrap();
        let reverse = ColumnOrder::try_new(vec![], vec![1, 0]).unwrap();
        let reversed =
            transformation::rewrite(&original, &input, None, &reverse, JoinOrientation::Original)
                .unwrap();
        let expected = original.output().fingerprint();
        assert_ne!(expected, reversed.output().fingerprint());
        let originals = [Arc::clone(original.output()), Arc::clone(reversed.output())];
        let steps = vec![original.clone(), reversed];
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Transformation(StepLocation {
                stratum: 0,
                scope: StepScope::Static,
                index: 1,
            }),
            reverse,
        );
        let mut plan = plan.into_strata();
        *plan[0].non_recursive_static_transformations_mut() = steps;
        let mut state = RewriteState {
            outer_producers: input_producers(PROJECTION),
            ..RewriteState::default()
        };
        StratumRewrite::new(&mut plan[0], 0, &assignment, &mut state)
            .rewrite_steps(StepScope::Static)
            .unwrap();

        let [emitted] = plan[0].non_recursive_static_transformations() else {
            panic!("the scope must emit the map once");
        };
        assert_eq!(emitted.output().fingerprint(), expected);
        for old in originals {
            let source = state.outer_producers.get(&old.fingerprint());
            let reader = resolve_upstream_output(&old, source).unwrap();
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
        let mut plan = program_planner(source).into_strata();
        let keying = plan
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations)
            .find(|step| keys_e(step))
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
        rewrite(&mut plan, source, &LayoutAssignment::default());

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
    fn a_seed_in_another_layout_than_its_collapse_enters_the_loop_through_a_prelude_adapter() {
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

    /// With nothing selected every producer already emits what its readers
    /// expect, so no step is added and each loop is entered by what the
    /// planner listed.
    // Cases: program.
    #[rstest]
    #[case::one_loop(TC)]
    #[case::three_bindings(BOUND_BY_THREE_STRATA)]
    fn an_empty_assignment_leaves_the_plan_as_planned(#[case] source: &str) {
        let shown_plan = |plan: &[StratumPlanner]| -> Vec<String> {
            plan.iter()
                .map(|planned| {
                    let entering = shown(planned.recursion_enter_collections());
                    format!("{planned}\nentering: {entering:?}")
                })
                .collect()
        };
        let mut plan = program_planner(source).into_strata();
        let planned = shown_plan(&plan);

        rewrite(&mut plan, source, &LayoutAssignment::default());

        assert_eq!(shown_plan(&plan), planned);
    }

    /// Only the middle binding collapses to another layout, so it and the
    /// loop after it each adapt their seed. Both adapters swap the same two
    /// columns, yet each is a step of its own stratum's prelude, reading
    /// what the binding before it left.
    #[test]
    fn each_binding_adapts_the_seed_that_the_binding_before_it_left() {
        let mut plan = program_planner(BOUND_BY_THREE_STRATA).into_strata();
        assert_eq!(plan.len(), 3);
        let mut assignment = LayoutAssignment::default();
        swap_reach(&mut assignment, &plan, 1);
        rewrite(&mut plan, BOUND_BY_THREE_STRATA, &assignment);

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
        swap_collapse(&mut assignment, 0, relation);
        rewrite(std::slice::from_mut(stratum), source, &assignment);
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
    fn a_recursive_contributor_adapter_stays_inside_the_loop() {
        let mut plan = program_planner(TC).into_strata();
        let relation = compute_fp("reach");
        let mut assignment = LayoutAssignment::default();
        swap_collapse(&mut assignment, 1, relation);
        let original_body_steps = plan[1].recursive_transformations().len();
        rewrite(&mut plan, TC, &assignment);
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
    /// first anew each round, so its adapter runs inside the loop: it is
    /// not a prelude step and does not enter.
    #[test]
    fn an_adapter_of_what_its_loop_produces_stays_inside_the_loop() {
        let source = ".decl Seed(k:int32,l:int32)\n.input Seed\n\
                      .decl E(k:int32,l:int32,a:int32,b:int32)\n.input E\n\
                      .decl A(k:int32,l:int32)\n.output A\n\
                      A(k,l) :- Seed(k,l).\n\
                      A(a,b) :- A(k,l), E(k,l,a,b).\n";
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

        rewrite(&mut plan, source, &assignment);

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
                ColumnOrder::try_new(vec![1, 0], value).unwrap(),
            );
        }
        rewrite(std::slice::from_mut(stratum), source, &assignment);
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

    /// `A` and `B` join `E` inside one loop.
    const JOINS_IN_A_LOOP: &str = "\
        A(k,l) :- Seed(k,l).\n\
        A(a,b) :- B(k,l), E(k,l,a,b).\n\
        B(a,b) :- A(k,l), E(k,l,a,b).\n";

    /// `A` and `B` join `E` outside any loop.
    const JOINS_OUTSIDE_A_LOOP: &str = "\
        A(a,b) :- Seed(k,l), E(k,l,a,b).\n\
        B(a,b) :- Other(k,l), E(k,l,a,b).\n";

    // Cases: seed mutability, consumer scope, rules.
    #[rstest]
    #[case::static_loop("", StepScope::Recursive, JOINS_IN_A_LOOP)]
    #[case::mutable_loop(" mutable", StepScope::Recursive, JOINS_IN_A_LOOP)]
    #[case::epoch(" mutable", StepScope::NonStatic, JOINS_OUTSIDE_A_LOOP)]
    fn an_adapter_of_a_static_input_is_emitted_before_its_nested_reader(
        #[case] seed_mutability: &str,
        #[case] scope: StepScope,
        #[case] rules: &str,
    ) {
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
                steps_in(planned, scope)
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

        rewrite(&mut plan, &source, &assignment);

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
            steps_in(rewritten, scope)
                .iter()
                .any(|tx| !tx.is_map() && tx.input_fingerprints().contains(&adapted_fp))
        );
    }

    /// Two loops, of `A` and then of `B`, each join `E`, with the key
    /// columns of both join inputs swapped. Returns the rewritten plan, the
    /// positions of the two strata, and the fingerprint of the keying of
    /// `E` that both joins read before the rewrite.
    fn two_loops_swapping_the_keys_of_e(
        input_mutability: &str,
    ) -> (Vec<StratumPlanner>, [usize; 2], u64) {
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
        let mut plan = program_planner(&source).into_strata();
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

        rewrite(&mut plan, &source, &assignment);
        (plan, [*first, *second], *shared)
    }

    // Cases: shared input mutability.
    #[rstest]
    #[case::static_input("")]
    #[case::mutable_input(" mutable")]
    fn recursive_strata_share_an_outer_layout_adapter(#[case] input_mutability: &str) {
        let (plan, [first, second], shared) = two_loops_swapping_the_keys_of_e(input_mutability);

        let mut adapters = plan
            .iter()
            .enumerate()
            .flat_map(|(stratum, planned)| {
                planned
                    .non_recursive_transformations()
                    .map(move |step| (stratum, step))
            })
            .filter(|(_, step)| step.is_map() && step.input_fingerprints() == [shared]);
        let (owner, adapter) = adapters.next().expect("one shared layout adapter");
        assert!(adapters.next().is_none(), "the adapter is emitted once");
        assert_eq!(owner, first);
        let adapted = adapter.output().fingerprint();
        for stratum in [first, second] {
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
        }
    }

    // Cases: shared input mutability, whether its adapter enters the epoch.
    #[rstest]
    #[case::static_input("", true)]
    #[case::mutable_input(" mutable", false)]
    fn a_shared_adapter_enters_the_epoch_only_when_its_input_is_static(
        #[case] input_mutability: &str,
        #[case] enters_epoch: bool,
    ) {
        let (plan, loops, shared) = two_loops_swapping_the_keys_of_e(input_mutability);

        let adapted = plan
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations)
            .find(|step| step.is_map() && step.input_fingerprints() == [shared])
            .expect("one shared layout adapter")
            .output()
            .fingerprint();
        for stratum in loops {
            assert_eq!(
                plan[stratum]
                    .non_static_enter_collections()
                    .iter()
                    .any(|input| input.fingerprint() == adapted),
                enters_epoch
            );
        }
    }

    /// The keying of `E` and the join's input select the same key order,
    /// so no adapter stands between them.
    #[test]
    fn a_join_reads_a_row_to_kv_of_its_selected_layout_without_an_adapter() {
        let source = keying_of_e("");
        let mut plan = program_planner(&source).into_strata();
        let steps = plan[0].non_recursive_static_transformations();
        let (index, join) = steps
            .iter()
            .enumerate()
            .find(|(_, step)| step.operation().is_join())
            .expect("A joins Seed with E");
        let keying = steps.iter().position(keys_e).expect("the stratum keys E");
        let mut assignment = LayoutAssignment::default();
        let step = StepLocation {
            stratum: 0,
            scope: StepScope::Static,
            index,
        };
        swap_join_keys(&mut assignment, step, join);
        assignment.layouts.insert(
            LayoutLocation::Transformation(StepLocation {
                stratum: 0,
                scope: StepScope::Static,
                index: keying,
            }),
            ColumnOrder::try_new(vec![1, 0], vec![0, 1]).unwrap(),
        );

        rewrite(&mut plan, &source, &assignment);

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

    /// Two strata join the keying of `E`. It emits the layout selected for
    /// it, and both joins, which select none, read one adapter that
    /// restores the order they expect.
    #[test]
    fn joins_read_a_row_to_kv_of_another_layout_through_one_adapter() {
        let source = keying_of_e(
            ".decl B(k:int32,l:int32,a:int32,b:int32)\n.output B\n\
             B(k,l,a,b) :- A(k,l,_,_), E(k,l,a,b).",
        );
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
            ColumnOrder::try_new(vec![1, 0], vec![0, 1]).unwrap(),
        );

        rewrite(&mut plan, &source, &assignment);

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
    fn a_layout_selected_for_the_input_of_a_map_is_rejected() {
        let source = keying_of_e("");
        let program = flowlog_parser::test_harness::program(&source);
        let mut plan = program_planner(&source).into_strata();
        let (index, _) = plan[0]
            .non_recursive_static_transformations()
            .iter()
            .enumerate()
            .find(|(_, step)| keys_e(step))
            .expect("the stratum keys E");
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::TransformationInput {
                step: StepLocation {
                    stratum: 0,
                    scope: StepScope::Static,
                    index,
                },
                input: 0,
            },
            ColumnOrder::try_new(vec![], vec![1, 0, 2, 3]).unwrap(),
        );

        let error =
            rewrite_strata(&mut plan, &program, &mut BTreeMap::new(), &assignment).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains(
            "reads its producer as it is, but the key order [] and the value order [1, 0, 2, 3] \
             are selected for its input"
        ));
    }

    #[test]
    fn input_slots_and_reader_expressions_follow_the_same_layout() {
        let source = "\
            .decl E(a:int32,b:symbol)\n.input E\n\
            .decl Out(a:int32,b:symbol)\n.output Out\n\
            Out(a,b) :- E(a,b).";
        let program = flowlog_parser::test_harness::program(source);
        let mut plan = program_planner(source).into_strata();
        let input = compute_fp("e");
        let mut input_layouts = BTreeMap::new();
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Input(input),
            ColumnOrder::try_new(vec![], vec![1, 0]).unwrap(),
        );
        rewrite_strata(&mut plan, &program, &mut input_layouts, &assignment).unwrap();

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
        let source = "\
            .decl E(a:int32,b:symbol)\n.input E\n\
            .decl R(a:int32,b:symbol)\n.input R\n.output R\n\
            R(a,b) :- E(a,b).";
        let program = flowlog_parser::test_harness::program(source);
        let mut plan = program_planner(source).into_strata();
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
            ColumnOrder::try_new(vec![], vec![1, 0]).unwrap(),
        );
        rewrite_strata(&mut plan, &program, &mut input_layouts, &assignment).unwrap();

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

    #[test]
    fn a_layout_of_another_arity_selected_for_an_input_is_rejected() {
        let program = flowlog_parser::test_harness::program(PROJECTION);
        let mut plan = program_planner(PROJECTION).into_strata();
        let mut assignment = LayoutAssignment::default();
        assignment.layouts.insert(
            LayoutLocation::Input(compute_fp("e")),
            ColumnOrder::identity((0, 3)),
        );

        let error =
            rewrite_strata(&mut plan, &program, &mut BTreeMap::new(), &assignment).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains("column order of arity (0, 3) cannot reorder")
        );
    }

    #[test]
    fn a_swap_selected_for_a_step_that_is_not_a_join_is_rejected() {
        let program = flowlog_parser::test_harness::program(PROJECTION);
        let mut plan = program_planner(PROJECTION).into_strata();
        let mut assignment = LayoutAssignment::default();
        assignment.swapped_joins.insert(StepLocation {
            stratum: 0,
            scope: StepScope::Static,
            index: 0,
        });

        let error =
            rewrite_strata(&mut plan, &program, &mut BTreeMap::new(), &assignment).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("cannot exchange its inputs"));
    }
}
