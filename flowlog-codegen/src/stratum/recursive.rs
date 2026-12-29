//! A recursive stratum, its static part and its non-static part apart: a
//! part's prelude, then, in the part of the loop's mutability, the loop
//! the planner's recursive steps run in, emitted in six phases that read
//! in the order of the code they produce, then the export of what leaves
//! it. Each phase leaves bindings in a [`Recursion`] for the next: the
//! collections that enter, the feedback variables, the bodies, each
//! relation's binding, the feedback, and the leave.
//!
//! Inside the loop a relation is held as its binding's collapse, which
//! its variable feeds back and the loop's readers read; it leaves as that
//! collapse, and the export maps it into the relation once, outside.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use flowlog_parser::Mutability;
use flowlog_planner::planner::Collection;
use flowlog_planner::planner::FactorArgument;
use flowlog_planner::planner::Operation;
use flowlog_planner::planner::RelationBinding;
use flowlog_planner::planner::Side;
use flowlog_planner::planner::StratumPlanner;
use flowlog_planner::planner::Transformation;
use flowlog_planner::planner::TransformationArgument;
use flowlog_profiler::PlanGraph;
use flowlog_profiler::try_with_plan_graph;
use flowlog_profiler::with_plan_graph;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;
use crate::ident::find_local_ident;
use crate::ident::index_ident;
use crate::operator::Loop;
use crate::operator::Streamed;
use crate::ty::data::internal_kv_tokens;
use crate::ty::diff::weight_tokens;
use crate::ty::time::LoopTime;

// =============================================================================
// Recursion
// =============================================================================

/// A recursive stratum's loop as its phases build it: the bindings each
/// phase leaves for the next, by the fingerprint of the relation or
/// collection they hold.
struct Recursion {
    /// The weight every relation binding shares, which picks the loop's time.
    mutability: Mutability,
    /// `in_X` for each relation or arrangement `X` that enters the loop.
    entered: HashMap<u64, Ident>,
    /// The arrangement cache inside the loop: each entering arrangement as
    /// it entered, then what the bodies arrange.
    arranged: HashMap<u64, Ident>,
    /// `recursive_X` for each feedback relation `X`, by the fingerprint of
    /// its binding's collapse: the variable holding it, which its rules
    /// read.
    variables: HashMap<u64, Ident>,
    /// Every binding a body reads: the entered ones and the variables.
    local_fp_to_ident: HashMap<u64, Ident>,
    /// `next_X` for each relation once its binding has been built, by the
    /// fingerprint of the binding's collapse: the union of its rule results
    /// with the entered seed, after the binding operation. The recursion
    /// feeds back and leaves this binding.
    bindings: HashMap<u64, Ident>,
}

impl Recursion {
    /// A recursion at `mutability` with nothing bound yet.
    fn new(mutability: Mutability) -> Self {
        Self {
            mutability,
            entered: HashMap::new(),
            arranged: HashMap::new(),
            variables: HashMap::new(),
            local_fp_to_ident: HashMap::new(),
            bindings: HashMap::new(),
        }
    }

    /// Returns the completed binding collapsing into collection `fp`, or
    /// an internal error when it has none. Every collection the recursion
    /// feeds back or leaves must have a completed binding.
    fn binding(&self, fp: u64) -> Result<&Ident, CodegenError> {
        self.bindings.get(&fp).ok_or_else(|| {
            CodegenError::internal(format!(
                "collection fingerprint 0x{fp:016x} has no completed binding in its loop"
            ))
        })
    }
}

// =============================================================================
// Phases
// =============================================================================

impl Codegen {
    /// Returns the static part of the recursive `stratum`: its static
    /// prelude, then its loop when the loop is static.
    pub(super) fn gen_static_recursive(
        &mut self,
        stratum: &StratumPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let steps = stratum.non_recursive_static_transformations();
        let prelude = self.gen_prelude(stratum, steps, plan_graph)?;
        // A loop's bindings share one mutability, so it is static exactly
        // when it has a static binding.
        let recursion = if stratum.static_relation_bindings().is_empty() {
            TokenStream::new()
        } else {
            self.gen_recursion(stratum, plan_graph)?
        };
        Ok(quote! { #(#prelude)* #recursion })
    }

    /// Returns the non-static part of the recursive `stratum`: its
    /// non-static prelude, then its loop when the loop is non-static.
    pub(super) fn gen_non_static_recursive(
        &mut self,
        stratum: &StratumPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let steps = stratum.non_recursive_non_static_transformations();
        let prelude = self.gen_prelude(stratum, steps, plan_graph)?;
        // As in the static part: one mutability for every binding.
        let recursion = if stratum.non_static_relation_bindings().is_empty() {
            TokenStream::new()
        } else {
            self.gen_recursion(stratum, plan_graph)?
        };
        Ok(quote! { #(#prelude)* #recursion })
    }

    /// Returns the loop of the recursive `stratum`, `let <collapses> =
    /// scope.scoped(|inner| { ... });`, then each leaving relation mapped
    /// from its collapse where that differs; nothing when no relation
    /// leaves it. Also records the weight of every relation that leaves.
    fn gen_recursion(
        &mut self,
        stratum: &StratumPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        // Nothing leaves this recursion: legal but unobservable, so no loop
        // scope is emitted, and none is recorded below, which keeps the
        // predicted addresses aligned with the dataflow.
        let leaving: Vec<&RelationBinding> = stratum.recursion_leave_bindings().collect();
        if leaving.is_empty() {
            return Ok(TokenStream::new());
        }

        // Every relation binding in a recursive stratum has the same weight,
        // which with the engine picks the loop's time.
        let mutability = self.recursive_mutability(stratum)?;
        let time = self.loop_time(mutability)?;
        let mut recursion = Recursion::new(mutability);

        // The plan graph mirrors the dataflow: the scope opens here and
        // closes in the leave, after the operators inside it.
        with_plan_graph(plan_graph, |plan_graph| {
            plan_graph.enter_scope();
        });

        // Phase 1: enter. An arranged input enters as the arrangement the
        // prelude left in the outer cache, so the loop never rebuilds it.
        let enter_stmts = self.gen_enter(stratum, &mut recursion, plan_graph);

        // Phase 2: feedback variables. Their physical types must be known
        // before the bodies can record the types of the contributors that
        // will fill them.
        let bindings = stratum.relation_bindings().values();
        for binding in bindings {
            self.record_collapse_type(binding)?;
        }
        let variable_stmts = self.gen_variables(stratum, &mut recursion, plan_graph)?;

        // Phase 3: the bodies, over the entered bindings and the variables.
        // A variable keyed only for joins with settled arrangements is
        // streamed into lookups there, rather than arranged.
        let steps = stratum.recursive_transformations();
        let settled = settled(stratum, &recursion.arranged);
        let variables: HashSet<u64> = recursion.variables.keys().copied().collect();
        let mut streamed = streamed_outputs(steps, &settled, &variables);
        if time == LoopTime::Once {
            for step in steps {
                if let Some(join) = self.leaf_joins.get(&step.output().fingerprint()) {
                    let (left, right) = step.binary_input();
                    let input = match join.rows {
                        Side::Left => left,
                        Side::Right => right,
                    };
                    let kind = if join.input.iter().any(Option::is_some) {
                        Streamed::References
                    } else {
                        Streamed::Rows
                    };
                    streamed.insert(input.fingerprint(), kind);
                }
            }
        }
        let in_loop = Loop {
            time,
            settled,
            streamed,
        };
        let body_stmts: Vec<TokenStream> = steps
            .iter()
            .map(|tx| {
                self.gen_operator(
                    &recursion.local_fp_to_ident,
                    tx,
                    &mut recursion.arranged,
                    stratum,
                    Some(&in_loop),
                    plan_graph,
                )
            })
            .collect::<Result<_, _>>()?;

        // Phase 4: each relation's binding, `next_X`, which the feedback and
        // the leave read.
        let binding_stmts =
            self.gen_relation_bindings(stratum, &mut recursion, time, plan_graph)?;

        // Phase 5: feedback, `recursive_X_var.set(next_X)`.
        let set_stmts = self.gen_feedback(stratum, &recursion, plan_graph)?;

        // Phase 6: leave. Last, as its operators are built last in the plan
        // graph.
        let (leave_pattern, leave_expr) = self.gen_leave(&leaving, &recursion, plan_graph)?;
        for binding in &leaving {
            self.global_fp_to_mutability
                .insert(binding.output().fingerprint(), mutability);
        }

        // Export: each leaving relation mapped from its collapse, outside
        // the loop.
        let mut export_stmts = Vec::new();
        for binding in &leaving {
            export_stmts.push(self.gen_binding_export(binding, plan_graph)?);
        }

        let body = quote! {
            |inner| {
                use ::flowlog_runtime::operators::Variable;
                #(#enter_stmts)*
                #(#variable_stmts)*
                #(#body_stmts)*
                #(#binding_stmts)*
                #(#set_stmts)*
                #leave_expr
            }
        };
        let inner_time = time.time_tokens();
        Ok(quote! {
            let #leave_pattern = scope.scoped::<#inner_time, _, _>("Iterative", #body);
            #(#export_stmts)*
        })
    }

    /// Returns `let in_X = X.enter(inner);` for each collection entering
    /// the loop of `stratum`, binding it in `recursion`, and binding an
    /// entering arrangement in the loop's arrangement cache as well.
    fn gen_enter(
        &self,
        stratum: &StratumPlanner,
        recursion: &mut Recursion,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Vec<TokenStream> {
        let mut stmts = Vec::new();
        let indices: HashSet<_> = stratum
            .recursive_transformations()
            .iter()
            .filter_map(|step| self.leaf_joins.get(&step.output().fingerprint()))
            .filter(|plan| plan.merge && plan.input.iter().chain(&plan.output).any(Option::is_some))
            .map(|plan| plan.arrangement)
            .collect();
        for collection in stratum.recursion_enter_collections() {
            let fp = collection.fingerprint();
            let source = self.find_entering_ident(fp);
            let entered = format_ident!("in_{}", source);
            // Clone before entering: an outer-scope arrangement shared
            // across strata through the program-wide cache may be entered
            // by several recursive blocks. TraceAgent is Rc-backed, so the
            // clone is cheap.
            stmts.push(quote! { let #entered = #source.clone().enter(inner); });
            if indices.contains(&fp) {
                let index = index_ident(&entered);
                stmts.push(quote! {
                    let #index = ::flowlog_runtime::operators::Arrangement::<#fp>::bind(&#entered);
                });
            }
            with_plan_graph(plan_graph, |plan_graph| {
                plan_graph.enter_operator(source.to_string(), entered.to_string());
            });
            if self.outer_fp_to_arrangement.contains_key(&fp) {
                recursion.arranged.insert(fp, entered.clone());
            }
            recursion.entered.insert(fp, entered);
        }
        stmts
    }

    /// Declares an empty feedback variable for each feedback collection,
    /// holding that collection's rows at the loop's weight, and registers
    /// it in `recursion`, after the loop's last iteration: the recursion
    /// limit of the dataflow's `loops`, less an iteration in reserve for
    /// each variable. A variable reports there a row it cannot advance,
    /// under its relation's name.
    fn gen_variables(
        &self,
        stratum: &StratumPlanner,
        recursion: &mut Recursion,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Vec<TokenStream>, CodegenError> {
        // Before `set` constrains the variable, closures may read its row
        // fields and arrangements dispatch on its weight. Both types must
        // be known at those uses.
        let weight = weight_tokens(recursion.mutability);
        let string_intern = self.config.str_intern_enabled();
        let variables = stratum.recursion_feedback_collections().len();
        let mut stmts = vec![quote! {
            let last_iteration = loops.last_iteration(#variables);
        }];
        for collection in stratum.recursion_feedback_collections() {
            let fp = collection.fingerprint();
            let kv_type = internal_kv_tokens(self.find_global_type(fp)?, string_intern);
            let relation = self.display_name(fp);
            let name = format_ident!("recursive_{}", self.find_global_ident(fp));
            with_plan_graph(plan_graph, |plan_graph| {
                plan_graph.recursive_feedback_operator(
                    relation.clone(),
                    name.to_string(),
                    name.to_string(),
                );
            });
            let var_name = format_ident!("{}_var", name);
            stmts.push(quote! {
                let (#var_name, #name) =
                    Variable::<_, #kv_type, #weight>::new(
                        inner, #relation, last_iteration, &loops,
                    );
            });
            recursion.variables.insert(fp, name);
        }
        recursion.local_fp_to_ident = recursion.entered.clone();
        recursion
            .local_fp_to_ident
            .extend(recursion.variables.clone());
        Ok(stmts)
    }

    /// Returns each relation's binding in `stratum` as `next_<fp>`, `fp`
    /// its collapse's, applying its planned operation to the union of its
    /// rule results and entered seed at the loop's `time`. Records the
    /// completed bindings in `recursion`.
    fn gen_relation_bindings(
        &mut self,
        stratum: &StratumPlanner,
        recursion: &mut Recursion,
        time: LoopTime,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Vec<TokenStream>, CodegenError> {
        let mutability = recursion.mutability;
        let mut stmts = Vec::new();
        for (idb_fp, binding) in stratum.relation_bindings() {
            let name = self.display_name(*idb_fp);
            let collapse_fp = binding.collapse().fingerprint();
            let next = format_ident!("next_{collapse_fp}");
            let parts = Self::recursive_parts(
                recursion,
                binding.input_seed(),
                binding.input_contributors(),
            )?;
            let rows = self.gen_relation_binding(&parts, binding, &next, Some(time), plan_graph)?;
            // Every relation binding of the loop shares the loop's weight.
            debug_assert_eq!(
                binding.output().mutability(),
                mutability,
                "`{name}` binds off the loop's weight"
            );
            stmts.push(quote! { let #next = #rows; });
            recursion.bindings.insert(collapse_fp, next);
        }
        Ok(stmts)
    }

    /// Returns `recursive_X_var.set(next_X);` for each feedback collection
    /// of `stratum`, in order, feeding the completed binding collapsing
    /// into it in `recursion` back into the loop.
    fn gen_feedback(
        &self,
        stratum: &StratumPlanner,
        recursion: &Recursion,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Vec<TokenStream>, CodegenError> {
        let mut stmts = Vec::new();
        for collection in stratum.recursion_feedback_collections() {
            let fp = collection.fingerprint();
            let next = recursion.binding(fp)?;
            let variable = recursion.variables.get(&fp).ok_or_else(|| {
                CodegenError::internal(format!(
                    "feedback collection fingerprint 0x{fp:016x} has no variable"
                ))
            })?;
            with_plan_graph(plan_graph, |plan_graph| {
                plan_graph.recursive_resultsin_operator(
                    self.display_name(fp),
                    next.to_string(),
                    next.to_string(),
                );
            });
            let var_name = format_ident!("{}_var", variable);
            stmts.push(quote! { #var_name.set(#next.clone()); });
        }
        Ok(stmts)
    }

    /// Returns the pattern binding the collections that leave the loop,
    /// the collapses of the `leaving` bindings, and the expression leaving
    /// them: each one's `next` binding in `recursion`, or, for a lattice
    /// relation leaving a static loop, the fold of that binding outside the
    /// loop, since a static merge keeps every iteration's answer. Records
    /// the scope exit in the plan graph, between the folds' inner side and
    /// their outer side.
    fn gen_leave(
        &self,
        leaving: &[&RelationBinding],
        recursion: &Recursion,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<(TokenStream, TokenStream), CodegenError> {
        let targets: Vec<Ident> = leaving
            .iter()
            .map(|binding| self.find_global_ident(binding.collapse().fingerprint()))
            .collect();
        let pattern = match targets.as_slice() {
            [ident] => quote! { #ident },
            _ => quote! { ( #(#targets),* ) },
        };

        let mut folds = Vec::with_capacity(leaving.len());
        for binding in leaving {
            let folds_at_exit = match binding {
                RelationBinding::Lattice { .. } => recursion.mutability == Mutability::Static,
                // A static choice stands from the first round with a
                // candidate, so each key leaves the loop with one row, and
                // a fold would take the least over every round instead.
                RelationBinding::Dedup { .. } | RelationBinding::Choice { .. } => false,
            };
            if !folds_at_exit {
                folds.push(None);
                continue;
            }
            let collapse_fp = binding.collapse().fingerprint();
            let folded = format_ident!("folded_{collapse_fp}");
            let next = recursion.binding(collapse_fp)?;
            let fold = self.gen_lattice_fold(binding, next, &folded, plan_graph)?;
            folds.push(Some((folded, fold)));
        }

        // An unbalanced leave is a codegen bug; surface it instead of
        // corrupting the addresses that follow.
        try_with_plan_graph(plan_graph, |plan_graph| plan_graph.leave_scope())
            .map_err(|e| CodegenError::internal(format!("recording recursive scope exit: {e}")))?;

        let mut leave_exprs = Vec::with_capacity(leaving.len());
        for ((binding, target), fold) in leaving.iter().zip(&targets).zip(folds) {
            let name = self.display_name(binding.output().fingerprint());
            let next = recursion.binding(binding.collapse().fingerprint())?;
            leave_exprs.push(match fold {
                Some((folded, fold)) => {
                    with_plan_graph(plan_graph, |plan_graph| {
                        plan_graph.recursive_post_leave_lattice_operator(
                            name,
                            folded.to_string(),
                            target.to_string(),
                        );
                    });
                    quote! {{ #fold #folded }}
                }
                None => {
                    with_plan_graph(plan_graph, |plan_graph| {
                        plan_graph.recursive_leave_operator(
                            name,
                            next.to_string(),
                            target.to_string(),
                        );
                    });
                    quote! { #next.leave(scope) }
                }
            });
        }
        let leave_expr = match leave_exprs.as_slice() {
            [expr] => quote! { #expr },
            _ => quote! { ( #(#leave_exprs),* ) },
        };
        Ok((pattern, leave_expr))
    }
}

// =============================================================================
// Pieces
// =============================================================================

impl Codegen {
    /// Returns the mutability shared by the loop body collections and
    /// relation bindings of `stratum`. Each body collection reads a
    /// feedback variable, directly or through another, and the planner
    /// factors everything else out as the stratum's prelude; so in a mutable
    /// loop only collections entered from outside can be static. A body
    /// whose collections disagree, or that has none, is a planner bug,
    /// reported as an internal error.
    fn recursive_mutability(&self, stratum: &StratumPlanner) -> Result<Mutability, CodegenError> {
        let outputs: Vec<_> = stratum
            .recursive_transformations()
            .iter()
            .map(|tx| tx.output())
            .collect();
        let Some(mutability) = outputs.first().map(|output| output.mutability()) else {
            return Err(CodegenError::internal("recursive stratum has no loop body"));
        };
        if let Some(output) = outputs
            .iter()
            .find(|output| output.mutability() != mutability)
        {
            return Err(CodegenError::internal(format!(
                "loop body collection 0x{:016x} is {:?} in a {mutability:?} loop",
                output.fingerprint(),
                output.mutability(),
            )));
        }
        Ok(mutability)
    }

    /// Names a relation's seed, then its rule results, inside the loop:
    /// the seed by its entered binding, each result by its loop binding,
    /// which for a feedback relation is its variable. Every weight is the
    /// plan's, where a loop-body collection carries the loop's weight.
    ///
    /// # Errors
    ///
    /// Returns an internal error if the seed has no entered binding.
    fn recursive_parts(
        recursion: &Recursion,
        seed: Option<&Collection>,
        contributors: &[Arc<Collection>],
    ) -> Result<Vec<(Ident, Mutability)>, CodegenError> {
        let entered = seed.map(|seed| {
            let fp = seed.fingerprint();
            let binding = recursion.entered.get(&fp).ok_or_else(|| {
                CodegenError::internal(format!(
                    "planned relation seed 0x{fp:016x} has no entered binding"
                ))
            })?;
            Ok((binding.clone(), seed.mutability()))
        });
        entered
            .into_iter()
            .chain(contributors.iter().map(|output| {
                Ok((
                    find_local_ident(&recursion.local_fp_to_ident, output.fingerprint()),
                    output.mutability(),
                ))
            }))
            .collect()
    }
}

/// Returns the arrangements entering the loop of `stratum` that are
/// settled: static, so complete before the outer clock's first time ends,
/// and so entered with every update at the loop's least time, which every
/// time in the loop sees. `arranged` is the loop's arrangement cache as the
/// enter left it.
#[must_use]
fn settled(stratum: &StratumPlanner, arranged: &HashMap<u64, Ident>) -> HashSet<u64> {
    stratum
        .recursion_enter_collections()
        .iter()
        .map(|collection| (collection.fingerprint(), collection.mutability()))
        .filter(|&(fp, mutability)| mutability == Mutability::Static && arranged.contains_key(&fp))
        .map(|(fp, _)| fp)
        .collect()
}

/// Returns the keyed outputs of `steps` that can stream into lookups.
/// Every reader must join the output with a settled arrangement. The
/// static leaf plan adds streams carrying ranges after this pass.
// Settled updates are at the loop's least time, so a match lands at
// the streamed pair's time. Keying a variable without dropping columns
// preserves its distinct rows. On a static leaf path, repeated matches
// survive at most until the head's first-occurrence check.
//
// A keying that several joins read streams to each of them, and each
// lookup exchanges and sorts its own copy of the pairs. Measured on the
// benchmarks, that costs less than arranging the pairs once and joining
// the arrangement in each.
#[must_use]
fn streamed_outputs(
    steps: &[Transformation],
    settled: &HashSet<u64>,
    variables: &HashSet<u64>,
) -> HashMap<u64, Streamed> {
    // Whether every step reading each collection so far looks it up.
    let mut looked_up: HashMap<u64, bool> = HashMap::new();
    for step in steps {
        let lookup = lookup_input(step, settled);
        for fp in step.input_fingerprints() {
            *looked_up.entry(fp).or_insert(true) &= lookup == Some(fp);
        }
    }
    let eligible =
        |step: &&Transformation| looked_up.get(&step.output().fingerprint()) == Some(&true);
    steps
        .iter()
        .filter(eligible)
        .filter(|step| keys_variable(step, variables))
        .map(|step| (step.output().fingerprint(), Streamed::Rows))
        .collect()
}

/// Returns `true` if `step` keys the rows of one of `variables`, using
/// each of their columns as is, so distinct rows key to distinct pairs.
#[must_use]
fn keys_variable(step: &Transformation, variables: &HashSet<u64>) -> bool {
    let input = step.inputs().0;
    if step.operation() != Operation::RowToKv || !variables.contains(&input.fingerprint()) {
        return false;
    }
    // A row column is addressed by its position alone.
    let flow = step.flow();
    let kept: HashSet<usize> = flow
        .key()
        .iter()
        .chain(flow.value().iter())
        .filter(|arg| arg.rest().is_empty())
        .filter_map(|arg| match arg.init() {
            FactorArgument::Var(TransformationArgument::KV((_, idx))) => Some(*idx),
            FactorArgument::Var(TransformationArgument::Jn(_))
            | FactorArgument::Const(_)
            | FactorArgument::FnCall { .. }
            | FactorArgument::Builtin { .. }
            | FactorArgument::Variant { .. }
            | FactorArgument::VariantRead { .. }
            | FactorArgument::Group(_)
            | FactorArgument::Tuple { .. }
            | FactorArgument::TupleProj { .. } => None,
        })
        .collect();
    (0..input.arity().1).all(|idx| kept.contains(&idx))
}

/// Returns the input `step` could look up in its other input: the one
/// that is not settled, when `step` is a join and the other one is.
#[must_use]
fn lookup_input(step: &Transformation, settled: &HashSet<u64>) -> Option<u64> {
    let (left, Some(right)) = step.inputs() else {
        return None;
    };
    if !step.operation().is_join() {
        return None;
    }
    let (left, right) = (left.fingerprint(), right.fingerprint());
    match (settled.contains(&left), settled.contains(&right)) {
        (false, true) => Some(left),
        (true, false) => Some(right),
        (false, false) | (true, true) => None,
    }
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use flowlog_parser::DataType;
    use flowlog_planner::planner::ProgramPlanner;
    use proc_macro2::Span;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;

    fn ident(name: &str) -> Ident {
        Ident::new(name, Span::call_site())
    }

    /// A static input `R` re-deriving itself: its recursive stratum binds
    /// `R` from what is loaded, entered as seed, and one loop result.
    const SELF_RECURSIVE: &str = ".decl R(a:int32)\n.input R\n.output R\nR(a+1) :- R(a), a < 2.\n";

    /// Returns `R`'s binding in the recursive stratum of a
    /// [`SELF_RECURSIVE`] plan.
    fn self_recursive_binding(plan: &ProgramPlanner) -> &RelationBinding {
        let stratum = plan
            .strata()
            .iter()
            .find(|stratum| stratum.is_recursive())
            .expect("R recurses");
        &stratum.relation_bindings()[&compute_fp("r")]
    }

    /// The plan's weights pass through: the seed at its outer weight, the
    /// result at the loop's.
    #[test]
    fn recursive_parts_name_the_entered_seed_and_the_loop_results() {
        let codegen = codegen(SELF_RECURSIVE);
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let binding = self_recursive_binding(&plan);
        let r = compute_fp("r");
        let loaded = binding.input_seed().expect("R is loaded").fingerprint();
        let head = binding.input_contributors()[0].fingerprint();
        let mut recursion = Recursion::new(Mutability::Static);
        recursion.entered.insert(loaded, ident("in_r_input"));
        recursion.variables.insert(r, ident("recursive_r"));
        recursion.local_fp_to_ident = [
            (loaded, ident("in_r_input")),
            (r, ident("recursive_r")),
            (head, ident("t_head")),
        ]
        .into();

        let parts = Codegen::recursive_parts(
            &recursion,
            binding.input_seed(),
            binding.input_contributors(),
        )
        .expect("the seed entered");
        assert_eq!(
            parts,
            vec![
                (ident("in_r_input"), Mutability::Static),
                (ident("t_head"), Mutability::Static),
            ]
        );
    }

    #[test]
    fn a_recursive_binding_without_a_seed_uses_its_rule_results() {
        let codegen = codegen(SELF_RECURSIVE);
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let binding = self_recursive_binding(&plan);
        let head = binding.input_contributors()[0].fingerprint();
        let mut recursion = Recursion::new(Mutability::Static);
        recursion.local_fp_to_ident.insert(head, ident("t_head"));

        let parts = Codegen::recursive_parts(&recursion, None, binding.input_contributors())
            .expect("nothing to enter");
        assert_eq!(parts, vec![(ident("t_head"), Mutability::Static)]);
    }

    /// Completed plans cannot contain an unresolved seed, so exercise the
    /// resolver directly to verify rejection at the codegen boundary.
    #[test]
    fn a_recursive_seed_without_an_entered_binding_is_an_internal_error() {
        let codegen = codegen(SELF_RECURSIVE);
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let binding = self_recursive_binding(&plan);
        let loaded = binding.input_seed().expect("R is loaded").fingerprint();
        let recursion = Recursion::new(Mutability::Static);

        let error = Codegen::recursive_parts(
            &recursion,
            binding.input_seed(),
            binding.input_contributors(),
        )
        .expect_err("the seed was never entered");
        assert!(matches!(&error, CodegenError::Internal(_)));
        assert!(
            error.to_string().contains(&format!(
                "planned relation seed 0x{loaded:016x} has no entered binding"
            )),
            "{error}"
        );
    }

    #[test]
    fn feedback_variables_hold_their_collections_type() {
        let mut codegen = codegen(
            ".decl R(a:int32,b:symbol,c:int64)\n.input R\n.output R\n\
             R(a+1,b,c) :- R(a,b,c), a < 2.\n",
        );
        codegen.config.str_intern = false;
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).unwrap();
        let stratum = plan
            .strata()
            .iter()
            .find(|plan| plan.is_recursive())
            .unwrap();
        // `gen_recursion` records these before it makes the variables.
        let bindings = stratum.relation_bindings().values();
        for binding in bindings {
            codegen.record_collapse_type(binding).unwrap();
        }
        let mut recursion = Recursion::new(Mutability::Static);
        let statements = codegen
            .gen_variables(stratum, &mut recursion, &mut None)
            .unwrap();
        let expected = quote! {
            let last_iteration = loops.last_iteration(1usize);
            let (recursive_rel_0_r_var, recursive_rel_0_r) =
                Variable::<_, (String, i64, i32), ::flowlog_runtime::diff::Static>::new(
                    inner, "R", last_iteration, &loops,
                );
        };
        let statements: TokenStream = statements.into_iter().collect();
        assert_eq!(statements.to_string(), expected.to_string());
    }

    #[test]
    fn feedback_types_are_registered_before_the_recursive_body_is_generated() {
        let mut codegen = codegen(
            ".decl R(a:int32,b:symbol,c:int64)\n.input R\n.output R\n\
             R(a+1,b,c) :- R(a,b,c), a < 2.\n",
        );
        codegen.config.str_intern = false;
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).unwrap();
        let stratum = plan
            .strata()
            .iter()
            .find(|stratum| stratum.is_recursive())
            .unwrap();
        let collapse = stratum.relation_bindings()[&compute_fp("r")].collapse();

        // Declarations initially populate the registry. Remove that entry so
        // only the recursive generator can supply the feedback variable's type.
        assert!(
            codegen
                .global_fp_to_type
                .remove(&collapse.fingerprint())
                .is_some()
        );
        let generated = codegen.gen_recursion(stratum, &mut None).unwrap();

        assert_eq!(
            codegen.find_global_type(collapse.fingerprint()).unwrap(),
            &(
                Vec::new(),
                vec![DataType::String, DataType::Int64, DataType::Int32],
            ),
        );
        let expected = quote! {
            let (recursive_rel_0_r_var, recursive_rel_0_r) =
                Variable::<_, (String, i64, i32), ::flowlog_runtime::diff::Static>::new
        };
        let generated = generated.to_string();
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    /// Declares the static graph `Arc` and set `Block`, the mutable graph
    /// `Edge`, and the relations the cases' rules derive.
    const GRAPHS: &str = ".decl Arc(x: int32, y: int32)\n.input Arc\n\
                          .decl Block(x: int32)\n.input Block\n\
                          .decl Edge(x: int32, y: int32) mutable\n\
                          .input Edge(IO=\"command\")\n\
                          .decl Tc(x: int32, y: int32)\n.output Tc\n\
                          .decl Reach(x: int32)\n.output Reach\n";

    /// Returns the nodes of the plan of `rules` over [`GRAPHS`], each as
    /// its name and its count of operators.
    fn plan_nodes(rules: &str) -> Vec<(String, usize)> {
        let mut codegen = codegen(&format!("{GRAPHS}{rules}"));
        let mut plan_graph = Some(PlanGraph::new(/* incremental */ false));
        let planner =
            ProgramPlanner::from_program(&codegen.program, &mut plan_graph).expect("plans");
        codegen
            .generate(&planner, &mut plan_graph)
            .expect("generates");
        plan_graph
            .expect("recorded")
            .nodes()
            .iter()
            .map(|node| (node.name.clone(), node.operators.len()))
            .collect()
    }

    /// A join of a variable's keying with a static relation looks the keyed
    /// rows up in the relation's arrangement, unless the keying drops a
    /// column or another step reads it; a join with a variable or a mutable
    /// relation stays a join, and so does one reading another join.
    // Cases: rules, lookups among the plan's nodes.
    #[rstest]
    #[case::keyed_by_value("Tc(x, y) :- Arc(x, y).\nTc(x, y) :- Tc(x, z), Arc(z, y).", 1)]
    #[case::keyed_alone("Reach(y) :- Arc(y, _).\nReach(y) :- Reach(x), Arc(x, y).", 1)]
    #[case::filtered("Tc(x, y) :- Arc(x, y).\nTc(x, y) :- Tc(x, z), Arc(z, y), x != y.", 1)]
    #[case::then_joined_again(
        "Tc(x, y) :- Arc(x, y).\nTc(x, y) :- Arc(a, x), Tc(a, b), Arc(b, y).",
        1
    )]
    #[case::with_a_variable("Tc(x, y) :- Arc(x, y).\nTc(x, y) :- Tc(x, z), Tc(z, y).", 0)]
    #[case::with_a_mutable_relation(
        "Reach(y) :- Edge(y, _).\nReach(y) :- Reach(x), Edge(x, y).",
        0
    )]
    #[case::also_antijoined(
        "Reach(y) :- Arc(y, _).\nReach(y) :- Reach(x), Arc(x, y).\n\
         Reach(x) :- Reach(x), !Block(x).",
        0
    )]
    #[case::dropping_a_column("Tc(x, y) :- Arc(x, y).\nTc(y, w) :- Tc(_, y), Arc(y, w).", 0)]
    fn a_variable_keyed_for_a_static_relation_is_looked_up(
        #[case] rules: &str,
        #[case] expected: usize,
    ) {
        let nodes = plan_nodes(&format!("{rules}\n"));
        let lookups = nodes
            .iter()
            .filter(|(name, _)| name.starts_with("Lookup"))
            .count();

        assert_eq!(lookups, expected, "{nodes:#?}");
    }

    /// The keying a lookup reads is a map alone: nothing arranges it.
    #[test]
    fn a_looked_up_keying_is_not_arranged() {
        let nodes = plan_nodes("Tc(x, y) :- Arc(x, y).\nTc(x, y) :- Tc(x, z), Arc(z, y).\n");
        let keying = |(name, _): &&(String, usize)| name.ends_with("<- Tc");

        assert_eq!(
            nodes.iter().filter(keying).collect::<Vec<_>>(),
            [&("Map: K:(V0), V:(V1) <- Tc".to_string(), 1)],
            "{nodes:#?}"
        );
    }

    /// A keying that two joins with static relations read streams to both:
    /// one map, looked up twice, and nothing arranges it.
    #[test]
    fn a_keying_two_lookups_read_streams_to_both() {
        let nodes = plan_nodes(
            "Reach(y) :- Arc(y, _).\nReach(y) :- Reach(x), Arc(x, y).\n\
             Reach(y) :- Reach(x), Arc(y, x).\n",
        );
        let keyings: Vec<_> = nodes
            .iter()
            .filter(|(name, _)| name.ends_with("<- Reach"))
            .collect();
        let lookups = nodes
            .iter()
            .filter(|(name, _)| name.starts_with("Lookup"))
            .count();

        assert_eq!(
            (keyings, lookups),
            (vec![&("Map: K:(V0) <- Reach".to_string(), 1)], 2),
            "{nodes:#?}"
        );
    }

    // Cases: rules, references enabled, (references, unions, full joins).
    #[rstest]
    #[case::static_chain(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).",
        true, (1, 1, 0)
    )]
    #[case::head_comparison(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y), x != y.",
        true, (0, 0, 0)
    )]
    #[case::deep_branches(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(c,x), Arc(a,c), Tc(a,b), Arc(b,d), Arc(d,y).",
        true, (1,1,0)
    )]
    #[case::key_only_feedback(
        ".decl Hub(a:int32,d:int32,e:int32)\n.input Hub\n\
         Tc(a,b) :- Arc(a,b). Tc(x,y) :- Tc(a,_), Hub(a,d,e), Arc(d,x), Arc(e,y).",
        true, (1,1,0)
    )]
    #[case::three_leaves(
        ".decl Trip(a:int32,b:int32,c:int32)\n.input Trip\n.output Trip\n\
         Trip(x,y,z) :- Arc(a,x), Arc(b,y), Trip(a,b,c), Arc(c,z).",
        true, (2,0,1)
    )]
    #[case::pinned(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).\n.plan (2,1,3)",
        true, (0,0,0)
    )]
    #[case::cycle_with_two_output_leaves(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Tc(a,b), Arc(b,c), Arc(c,a), Arc(a,x), Arc(b,y).",
        true, (1,1,0)
    )]
    #[case::retained_key(
        ".decl Trip(a:int32,b:int32,c:int32)\n.input Trip\n.output Trip\n\
         Trip(a,x,y) :- Arc(a,x), Trip(a,b,c), Arc(b,y).",
        true, (1,0,1)
    )]
    #[case::two_feedback_inputs(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Tc(b,c), Arc(c,y).",
        true, (1,1,0)
    )]
    #[case::shared_keying(
        ".decl Other(a:int32,b:int32)\n.input Other\n\
         Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).\n\
         Tc(x,b) :- Tc(a,b), Other(a,x).",
        true, (1,1,0)
    )]
    #[case::shared_reference(
        ".decl Other(a:int32,b:int32)\n.input Other\n\
         Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).\n\
         Tc(x,y) :- Arc(a,x), Tc(a,b), Other(b,y).",
        true, (1,2,0)
    )]
    #[case::shared_with_recursive_join(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).\n\
         Tc(x,y) :- Tc(x,a), Tc(a,y).",
        true, (0,0,0)
    )]
    #[case::shared_with_scalar_reader(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).\n\
         Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y), x != y.",
        true, (0,0,0)
    )]
    #[case::recursive_output_leaves(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Tc(x,a), Arc(a,b), Tc(b,y).",
        true, (0,0,0)
    )]
    #[case::disabled(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).",
        false, (0, 0, 0)
    )]
    #[case::single_join(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Tc(x,b), Arc(b,y).",
        true, (0, 0, 0)
    )]
    #[case::single_join_reversed(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(x,b), Tc(b,y).",
        true, (0, 0, 0)
    )]
    #[case::single_join_disabled(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Tc(x,b), Arc(b,y).",
        false, (0, 0, 0)
    )]
    #[case::single_join_pinned(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Tc(x,b), Arc(b,y).\n.plan (1,2)",
        true, (0, 0, 0)
    )]
    #[case::single_join_uses_key(
        ".decl Trip(a:int32,b:int32,c:int32)\n.input Trip\n.output Trip\n\
         Trip(x,b,y) :- Trip(x,a,b), Arc(b,y).",
        true, (0, 0, 0)
    )]
    #[case::single_join_filtered(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Tc(x,b), Arc(b,y), x != y.",
        true, (0, 0, 0)
    )]
    #[case::single_join_mutable(
        "Tc(x,y) :- Edge(x,y). Tc(x,y) :- Tc(x,b), Arc(b,y).",
        true, (0, 0, 0)
    )]
    #[case::append_loop(
        ".decl Seed(x: int32, y: int32) append\n.input Seed(IO=\"command\")\n\
         Tc(x,y) :- Seed(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).",
        true, (0, 0, 0)
    )]
    #[case::mutable_loop(
        "Tc(x,y) :- Edge(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).",
        true, (0, 0, 0)
    )]
    #[case::filtered_groups(
        "Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y), x != b, y != a.",
        true, (0, 0, 0)
    )]
    fn static_leaves_defer_only_on_paths_that_preserve_their_output_columns(
        #[case] rules: &str,
        #[case] enabled: bool,
        #[case] expected: (usize, usize, usize),
    ) {
        let mut codegen = codegen(&format!("{GRAPHS}{rules}\n"));
        codegen.config.join_references = enabled;
        let planner = ProgramPlanner::plan(&codegen.program, &mut None, enabled).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();
        let calls = |name: &str| {
            dataflow
                .matches(&format!(":: operators :: {name} "))
                .count()
        };
        assert_eq!(
            (
                calls("reference_join") + calls("reference_groups"),
                calls("expand_union")
                    + calls("expand_union_into")
                    + calls("transpose_expand")
                    + calls("transpose_expand_into"),
                calls("expand_join")
            ),
            expected,
            "{dataflow}"
        );
    }

    // Cases: rules, references enabled, static attachments.
    #[rstest]
    #[case::one_level("Tc(x,y) :- Arc(a,x), Tc(a,b), Arc(b,y).", true, 0)]
    #[case::shared_two_hop_branch(
        "Tc(x,y) :- Arc(c,x), Arc(a,c), Tc(a,b), Arc(b,d), Arc(d,y).",
        true,
        1
    )]
    #[case::three_hops_with_scalar("Tc(x,b) :- Tc(a,b), Arc(a,c), Arc(c,d), Arc(d,x).", true, 2)]
    #[case::filter_before_attaching_output(
        "Tc(x,b) :- Tc(a,b), Arc(a,c), Arc(c,x), Block(c).",
        true,
        1
    )]
    #[case::key_only_feedback_filters_hub_first(
        ".decl Hub(a:int32,d:int32,e:int32)\n.input Hub\n\
         Tc(x,y) :- Tc(a,_), Hub(a,d,e), Arc(d,x), Arc(e,y).",
        true,
        0
    )]
    #[case::two_groups_on_one_parent(
        ".decl Hub(a:int32,d:int32,e:int32)\n.input Hub\n\
         .decl Trip(a:int32,b:int32,c:int32)\n.input Trip\n.output Trip\n\
         Trip(x,y,b) :- Trip(a,_,b), Hub(a,d,e), Arc(d,x), Arc(e,y).",
        true,
        2
    )]
    #[case::fixed_order("Tc(x,b) :- Tc(a,b), Arc(a,c), Arc(c,x).\n.plan (1,2,3)", true, 0)]
    #[case::disabled("Tc(x,b) :- Tc(a,b), Arc(a,c), Arc(c,x).", false, 0)]
    fn static_ears_attach_before_recursive_lookups(
        #[case] rules: &str,
        #[case] enabled: bool,
        #[case] expected: usize,
    ) {
        let mut codegen = codegen(&format!("{GRAPHS}Tc(a,b) :- Arc(a,b).\n{rules}\n"));
        codegen.config.join_references = enabled;
        let planner = ProgramPlanner::plan(&codegen.program, &mut None, enabled).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();
        assert_eq!(
            dataflow.matches(":: operators :: attach ").count(),
            expected,
            "{dataflow}"
        );
    }

    #[rstest]
    #[case::forward("Tc(x,y) :- Tc(x,b), Arc(b,y).")]
    #[case::reverse("Tc(x,y) :- Arc(x,b), Tc(b,y).")]
    fn single_join_keeps_ordinary_lookup_with_references_enabled(#[case] rule: &str) {
        let generate = |enabled| {
            let mut codegen = codegen(&format!("{GRAPHS}Tc(x,y) :- Arc(x,y). {rule}\n"));
            codegen.config.join_references = enabled;
            let planner =
                ProgramPlanner::plan(&codegen.program, &mut None, enabled).expect("plans");
            codegen
                .generate(&planner, &mut None)
                .expect("generates")
                .dataflow
                .to_string()
        };
        let enabled = generate(true);
        assert_eq!(
            enabled.matches(":: operators :: lookup ").count(),
            1,
            "{enabled}"
        );
        assert_eq!(enabled, generate(false));
    }

    // Cases: rules without a usable reference path.
    #[rstest]
    #[case::one_static_leaf("Tc(x,y) :- Arc(x,a), Tc(a,b), Tc(b,y).")]
    #[case::disconnected_branch(
        ".decl Trip(a:int32,b:int32,c:int32)\n.input Trip\n.output Trip\n\
         Trip(x,y,z) :- Trip(a,b,z), Arc(a,b), Arc(c,x), Arc(c,y)."
    )]
    fn unused_reductions_preserve_the_ordinary_plan(#[case] rule: &str) {
        let generate = |enabled| {
            let mut codegen = codegen(&format!("{GRAPHS}Tc(x,y) :- Arc(x,y). {rule}\n"));
            codegen.config.join_references = enabled;
            let planner = ProgramPlanner::plan(&codegen.program, &mut None, enabled).unwrap();
            codegen
                .generate(&planner, &mut None)
                .unwrap()
                .dataflow
                .to_string()
        };
        assert_eq!(generate(true), generate(false));
    }

    // Cases: second lookup, index bindings.
    #[rstest]
    #[case::same_index("Arc(b,y)", 1)]
    #[case::reversed_index("Arc(y,b)", 2)]
    fn references_share_a_binding_only_for_the_same_arrangement(
        #[case] second: &str,
        #[case] bindings: usize,
    ) {
        let mut codegen = codegen(&format!(
            "{GRAPHS}Tc(x,y) :- Arc(x,y). Tc(x,y) :- Arc(a,x), Tc(a,b), {second}.\n"
        ));
        codegen.config.join_references = true;
        let planner = ProgramPlanner::plan(&codegen.program, &mut None, true).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();
        assert_eq!(
            dataflow.matches(":: operators :: Arrangement ").count(),
            bindings
        );
    }

    /// A lookup emits a key's pairs in the order of the join it replaces,
    /// the join's left input outer, whichever side the variable is on. The
    /// layout search can turn a join around, so the cases name the side the
    /// plan has the variable on, not the side the rule writes it on.
    // Cases: rules, lookups given rows outer, lookups given values outer.
    #[rstest]
    #[case::variable_on_the_left(
        "Tc(x, y) :- Arc(x, y).\nTc(x, y) :- Arc(a, x), Tc(a, b), Arc(b, y).",
        1,
        0
    )]
    #[case::variable_on_the_right("Tc(x, y) :- Arc(x, y).\nTc(x, y) :- Tc(x, z), Arc(z, y).", 0, 1)]
    fn a_lookup_keeps_the_order_of_the_join_it_replaces(
        #[case] rules: &str,
        #[case] rows_outer: usize,
        #[case] values_outer: usize,
    ) {
        let mut codegen = codegen(&format!("{GRAPHS}{rules}\n"));
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();
        let given = |outer: &str| {
            let path = format!(":: flowlog_runtime :: operators :: Outer :: {outer}");
            dataflow.matches(&path).count()
        };

        assert_eq!(
            (given("Rows"), given("Values")),
            (rows_outer, values_outer),
            "{dataflow}"
        );
    }
}
