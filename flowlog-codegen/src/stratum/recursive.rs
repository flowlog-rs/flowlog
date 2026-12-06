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
use flowlog_planner::planner::RelationBinding;
use flowlog_planner::planner::StratumPlanner;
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
    /// `in_X` for each collection `X` that enters the loop as rows.
    entered: HashMap<u64, Ident>,
    /// The arrangement cache inside the loop: each entering arrangement as
    /// it entered, then what the bodies arrange.
    arranged: HashMap<u64, Ident>,
    /// `recursive_X` for each feedback relation `X`, by the fingerprint of
    /// its binding's collapse: the variable holding it, which its rules
    /// read.
    variables: HashMap<u64, Ident>,
    /// Every binding a body reads: the entered ones, then the variables,
    /// which shadow an entered feedback relation.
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

        // Phase 2: feedback variables, after the entered bindings so that a
        // variable shadows the entered binding of its own relation.
        // Their physical types must be known before the bodies can record
        // the types of the contributors that will fill them.
        for binding in stratum.relation_bindings().values() {
            self.record_collapse_type(binding)?;
        }
        let variable_stmts = self.gen_variables(stratum, &mut recursion, plan_graph)?;

        // Phase 3: the bodies, over the entered bindings and the variables.
        let body_stmts: Vec<TokenStream> = stratum
            .recursive_transformations()
            .iter()
            .map(|tx| {
                self.gen_operator(
                    &recursion.local_fp_to_ident,
                    tx,
                    &mut recursion.arranged,
                    stratum,
                    Some(time),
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

    /// Returns the collection and arrangement bindings read inside the loop,
    /// entering each from its outer binding and recording its local name.
    fn gen_enter(
        &self,
        stratum: &StratumPlanner,
        recursion: &mut Recursion,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Vec<TokenStream> {
        let row_inputs: HashSet<u64> = stratum
            .recursive_transformations()
            .iter()
            .filter(|step| step.is_map())
            .flat_map(|step| step.input_fingerprints())
            .collect();
        let arranged_inputs: HashSet<u64> = stratum
            .recursive_transformations()
            .iter()
            .filter(|step| !step.is_map())
            .flat_map(|step| step.input_fingerprints())
            .collect();
        let fingerprints = stratum
            .recursion_enter_collections()
            .iter()
            .map(|collection| collection.fingerprint());
        self.gen_enter_bindings(
            fingerprints,
            &row_inputs,
            &arranged_inputs,
            recursion,
            plan_graph,
        )
    }

    /// Emits the scope bindings and records each entered representation in
    /// its own cache. Collections with no arrangement reader enter as rows.
    fn gen_enter_bindings(
        &self,
        fingerprints: impl IntoIterator<Item = u64>,
        row_inputs: &HashSet<u64>,
        arranged_inputs: &HashSet<u64>,
        recursion: &mut Recursion,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Vec<TokenStream> {
        let mut stmts = Vec::new();
        for fp in fingerprints {
            let arrangement = self
                .outer_fp_to_arrangement
                .get(&fp)
                .filter(|_| arranged_inputs.contains(&fp));
            if row_inputs.contains(&fp) || arrangement.is_none() {
                let source = self.find_global_ident(fp);
                let entered = format_ident!("in_{source}");
                stmts.push(quote! { let #entered = #source.clone().enter(inner); });
                with_plan_graph(plan_graph, |plan_graph| {
                    plan_graph.enter_operator(source.to_string(), entered.to_string());
                });
                recursion.entered.insert(fp, entered);
            }
            if let Some(source) = arrangement {
                let entered = format_ident!("in_{source}");
                // Outer arrangements can enter several loops, so each loop
                // receives its own cheap reference-counted handle.
                stmts.push(quote! { let #entered = #source.clone().enter(inner); });
                with_plan_graph(plan_graph, |plan_graph| {
                    plan_graph.enter_operator(source.to_string(), entered.to_string());
                });
                recursion.arranged.insert(fp, entered);
            }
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
    /// `R` from the entered `R` as seed and one loop result.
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
        let head = binding.input_contributors()[0].fingerprint();
        let mut recursion = Recursion::new(Mutability::Static);
        recursion.entered.insert(r, ident("in_r"));
        recursion.variables.insert(r, ident("recursive_r"));
        recursion.local_fp_to_ident = [(r, ident("recursive_r")), (head, ident("t_head"))].into();

        let parts = Codegen::recursive_parts(
            &recursion,
            binding.input_seed(),
            binding.input_contributors(),
        )
        .expect("the seed entered");
        assert_eq!(
            parts,
            vec![
                (ident("in_r"), Mutability::Static),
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
                "planned relation seed 0x{:016x} has no entered binding",
                compute_fp("r")
            )),
            "{error}"
        );
    }

    /// Plans at this stack level do not introduce a layout adapter reading
    /// an external arrangement. Supply the reader sets at the scope boundary.
    // Cases: row read, arrangement read, bindings, row cache, arrangement cache.
    #[rstest]
    #[case::arrangement_only(
        false,
        true,
        quote! { let in_source_arr = source_arr.clone().enter(inner); },
        None,
        Some("in_source_arr"),
    )]
    #[case::both_representations(
        true,
        true,
        quote! {
            let in_source = source.clone().enter(inner);
            let in_source_arr = source_arr.clone().enter(inner);
        },
        Some("in_source"),
        Some("in_source_arr"),
    )]
    #[case::unused_cached_arrangement(
        true,
        false,
        quote! { let in_source = source.clone().enter(inner); },
        Some("in_source"),
        None,
    )]
    fn recursive_entry_binds_only_the_representations_read(
        #[case] reads_rows: bool,
        #[case] reads_arrangement: bool,
        #[case] expected: TokenStream,
        #[case] entered: Option<&str>,
        #[case] arranged: Option<&str>,
    ) {
        let mut codegen = codegen(SELF_RECURSIVE);
        let fp = compute_fp("source");
        codegen.global_fp_to_ident.insert(fp, ident("source"));
        codegen
            .outer_fp_to_arrangement
            .insert(fp, ident("source_arr"));
        let row_inputs = reads_rows.then_some(fp).into_iter().collect();
        let arranged_inputs = reads_arrangement.then_some(fp).into_iter().collect();

        let mut recursion = Recursion::new(Mutability::Static);
        let generated: TokenStream = codegen
            .gen_enter_bindings(
                [fp],
                &row_inputs,
                &arranged_inputs,
                &mut recursion,
                &mut None,
            )
            .into_iter()
            .collect();

        assert_eq!(generated.to_string(), expected.to_string());
        assert_eq!(
            recursion.entered,
            entered.map(|name| (fp, ident(name))).into_iter().collect()
        );
        assert_eq!(
            recursion.arranged,
            arranged.map(|name| (fp, ident(name))).into_iter().collect()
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
        let mut recursion = Recursion::new(Mutability::Static);
        let statements = codegen
            .gen_variables(stratum, &mut recursion, &mut None)
            .unwrap();
        let expected = quote! {
            let last_iteration = loops.last_iteration(1usize);
            let (recursive_rel_0_r_var, recursive_rel_0_r) =
                Variable::<_, (i32, String, i64), ::flowlog_runtime::diff::Static>::new(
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
                vec![DataType::Int32, DataType::String, DataType::Int64],
            ),
        );
        let expected = quote! {
            let (recursive_rel_0_r_var, recursive_rel_0_r) =
                Variable::<_, (i32, String, i64), ::flowlog_runtime::diff::Static>::new
        };
        let generated = generated.to_string();
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }
}
