//! [`Skeleton`]: a generated engine's fragments, grouped by where each goes
//! in the frontend's `main` or engine, and the order codegen fills them in.

use flowlog_planner::planner::StratumPlanner;
use flowlog_profiler::PlanGraph;
use proc_macro2::TokenStream;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;
use crate::io::output::Output;
use crate::profiling::Profiling;

// =============================================================================
// Skeleton
// =============================================================================

/// A generated engine's fragments, each ready to splice where its field
/// says in the frontend's own `main` or engine.
///
/// The fragments name what the frontend must have in scope where it splices
/// them: `worker` inside the worker closure, `Ts` from `declarations`,
/// `loops` for a `dataflow` that [has loops](Self::has_loops), `idle_park`
/// for `step_and_publish`, and in an incremental engine `ProbeHandle` for
/// `dataflow` and the epoch's `time_stamp` for `step_and_publish`.
///
/// `loops` is a `flowlog_runtime::Loops` every worker shares, at the run's
/// recursion limit. A loop still changing at the limit reports into it
/// before its work is done: as a failure, which fails the run, or as a
/// warning to pass on with the results.
///
/// `idle_park` is the longest an idle worker may park in one step, as
/// Timely's `step_or_park` takes it; `flowlog_runtime::idle_park` chooses
/// one for a process.
pub struct Skeleton {
    /// File-level declarations: `type Ts` when there is a `dataflow`, and the
    /// profiler's plan graph const.
    pub declarations: TokenStream,
    /// Before `timely::execute`: one shared emitter per output, which the
    /// host reads the output from once the workers are done.
    pub emitters: TokenStream,
    /// Among the worker closure's captures: a handle to each emitter, so
    /// the host keeps its own.
    pub emitter_captures: TokenStream,
    /// At the top of the worker: the profiler's install and worker-local
    /// emitters.
    pub worker_init: TokenStream,
    /// The whole `let <handles> = worker.dataflow(...)` statement: the
    /// inputs, the strata, the outputs, and an incremental engine's probes.
    /// Its own scope, at `time::Once`, computes every static collection
    /// once; an incremental engine nests the rest in a scope at
    /// `time::Epoch`, which static collections enter. Each scope inspects
    /// its own outputs: `once_probe` probes the static ones, and `probe`
    /// the rest. Empty when the program has none of them to build.
    pub dataflow: TokenStream,
    /// Whether `dataflow` has a loop, and so names `loops`.
    pub has_loops: bool,
    /// Once the inputs of an epoch, or of the run, are in: steps the worker
    /// until the work is done, then publishes each worker-local emitter's
    /// buffered rows to its emitter, even for a failed run, whose results
    /// the frontend must not read. When profiled, it flushes the profiler's
    /// metrics periodically and writes their tables once the work is done.
    /// An incremental engine's work includes its static outputs, which
    /// complete only once every static input is closed: the frontend closes
    /// them before its first step loop.
    pub step_and_publish: TokenStream,
}

impl Codegen {
    /// Runs every code-generation pass and lays the fragments out as a
    /// [`Skeleton`].
    pub(crate) fn gen_skeleton(
        &mut self,
        strata: &[StratumPlanner],
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Skeleton, CodegenError> {
        let dataflow = self.gen_once_scope(strata, plan_graph)?;
        let Output {
            emitters,
            emitter_captures,
            local_emitters,
            publishes,
        } = self.gen_output();

        // After every other pass, so the plan graph it bakes in is complete.
        let Profiling {
            declarations: profiling_declarations,
            install,
            park_bound,
            periodic_flush,
            metrics_write,
        } = self.gen_profiling(plan_graph.as_ref())?;

        // An incremental engine steps until both scopes' outputs are
        // complete: `probe` tells for the `Epoch` scope's, and `once_probe`
        // for the `Once` scope's, which the first epoch completes. A batch
        // engine runs to completion instead.
        let steps = if self.program.is_incremental() {
            quote! {
                while probe.less_than(&time_stamp) || !once_probe.done() {
                    #park_bound
                    worker.step_or_park(idle_park);
                    #periodic_flush
                }
            }
        } else {
            // A fully pruned program has no dataflow to wake a parked worker.
            quote! {
                while worker.has_dataflows() {
                    #park_bound
                    worker.step_or_park(idle_park);
                    #periodic_flush
                }
            }
        };
        // Only a dataflow names `Ts`.
        let outer_time = (!dataflow.is_empty()).then(|| self.outer_time_tokens());

        Ok(Skeleton {
            declarations: quote! {
                #outer_time
                #profiling_declarations
            },
            emitters: quote! { #(#emitters)* },
            emitter_captures: quote! { #(#emitter_captures)* },
            worker_init: quote! {
                #install
                #(#local_emitters)*
            },
            dataflow,
            has_loops: strata.iter().any(StratumPlanner::is_recursive),
            step_and_publish: quote! {
                #steps
                #metrics_write
                #(#publishes)*
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use flowlog_planner::planner::ProgramPlanner;
    use flowlog_profiler::PlanGraph;
    use proc_macro2::TokenStream;
    use quote::quote;
    use rstest::rstest;

    use crate::test_harness::codegen;

    /// Append edges, their closure, and a negation under an append filter.
    const APPEND_PROGRAM: &str = "
        .decl Edge(src: int32, dst: int32) append
        .input Edge
        .decl Block(node: int32) append
        .input Block
        .decl Reach(src: int32, dst: int32)
        Reach(s, d) :- Edge(s, d).
        Reach(s, d) :- Reach(s, m), Edge(m, d).
        .output Reach
        .decl Open(src: int32, dst: int32)
        Open(x, y) :- Edge(x, y), !Block(x).
        .output Open
    ";

    /// Arrangements must know the feedback weight before the loop's final
    /// assignment constrains it, so they can choose the append operators.
    #[test]
    fn an_append_program_dispatches_on_its_weight() {
        let mut codegen = codegen(APPEND_PROGRAM);
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();
        for expected in [
            ":: flowlog_runtime :: operators :: arrange (",
            ":: flowlog_runtime :: operators :: arrange_self (",
            ":: flowlog_runtime :: time :: LexLoop",
            "Variable :: < _ , (i32 , i32) , :: flowlog_runtime :: diff :: Append >",
        ] {
            assert!(dataflow.contains(expected), "{expected}\n{dataflow}");
        }
        assert!(!dataflow.contains("arrange_by_key ()"), "{dataflow}");
        assert!(!dataflow.contains("arrange_by_self ()"), "{dataflow}");
    }

    /// `R` is loaded, derived by a first stratum, and derived again by a
    /// second that `Aux` holds back: each of the three bindings has an
    /// ident of its own, so none shadows another.
    #[test]
    fn each_binding_of_a_relation_binds_under_its_own_ident() {
        let mut codegen = codegen(
            ".decl E(x: int32)\n.input E\n\
             .decl Aux(x: int32)\n\
             .decl R(x: int32)\n.input R\n.output R\n\
             Aux(x) :- E(x).\nR(x) :- E(x).\nR(x) :- Aux(x).\n",
        );
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();
        for binding in [
            "let rel_2_r_input =",
            "let rel_2_r_stratum_0 =",
            "let rel_2_r =",
        ] {
            assert_eq!(
                dataflow.matches(binding).count(),
                1,
                "{binding}\n{dataflow}"
            );
        }
    }

    /// A program whose every output was pruned has nothing to build, so it
    /// gets no dataflow, nor the `Ts` only a dataflow names. A program with
    /// no input but a derived output still builds one.
    // Cases: program, builds, declarations.
    #[rstest]
    #[case::derived_output(
        ".decl A(x: int32)\nA(x) :- A(x).\n.output A\n",
        true,
        quote! { type Ts = ::flowlog_runtime::time::Once; },
    )]
    #[case::pruned_output(".decl A(x: int32)\n.output A\n", false, quote! {})]
    fn only_a_program_with_something_to_build_has_a_dataflow(
        #[case] source: &str,
        #[case] builds: bool,
        #[case] declarations: TokenStream,
    ) {
        let mut codegen = codegen(source);
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let skeleton = codegen.generate(&planner, &mut None).expect("generates");
        assert_eq!(
            !skeleton.dataflow.is_empty(),
            builds,
            "{}",
            skeleton.dataflow
        );
        assert_eq!(skeleton.declarations.to_string(), declarations.to_string());
    }

    /// Only a dataflow with a loop names `loops`, so only for one does the
    /// frontend pass it in.
    // Cases: program, has loops.
    #[rstest]
    #[case::recursive(APPEND_PROGRAM, true)]
    #[case::non_recursive(
        ".decl E(x: int32)\n.input E\n.decl P(x: int32)\nP(x) :- E(x).\n.output P\n",
        false
    )]
    #[case::recursion_pruned(
        ".decl A(x: int32)\nA(x) :- A(x).\n.decl B(x: int32)\n.input B\n.output B\n",
        false
    )]
    fn only_a_dataflow_with_a_loop_names_loops(#[case] source: &str, #[case] has_loops: bool) {
        let mut codegen = codegen(source);
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let skeleton = codegen.generate(&planner, &mut None).expect("generates");
        assert_eq!(skeleton.has_loops, has_loops);
        let dataflow = skeleton.dataflow.to_string();
        assert_eq!(dataflow.contains("& loops"), has_loops, "{dataflow}");
    }

    /// Once its work is done, a worker writes its profile, when profiled,
    /// and publishes its outputs, whether or not the run failed: a run
    /// that failed stepping still leaves its profile, and its frontend
    /// reads no result.
    // Cases: program, profiled, the expected `step_and_publish`.
    #[rstest]
    #[case::batch(
        ".decl E(x: int32)\n.input E\n.decl P(x: int32)\nP(x) :- E(x).\n.output P\n",
        false,
        quote! {
            while worker.has_dataflows() {
                worker.step_or_park(idle_park);
            }
            local_emitter_p.publish();
        },
    )]
    #[case::profiled_batch(
        ".decl E(x: int32)\n.input E\n.decl P(x: int32)\nP(x) :- E(x).\n.output P\n",
        true,
        quote! {
            while worker.has_dataflows() {
                let idle_park = profiler.idle_park(idle_park);
                worker.step_or_park(idle_park);
                profiler.flush_if_due(0);
            }
            profiler.end_transaction(0);
            local_emitter_p.publish();
        },
    )]
    #[case::profiled_incremental(
        APPEND_PROGRAM,
        true,
        quote! {
            while probe.less_than(&time_stamp) || !once_probe.done() {
                let idle_park = profiler.idle_park(idle_park);
                worker.step_or_park(idle_park);
                profiler.flush_if_due(time_stamp - 1);
            }
            profiler.end_transaction(time_stamp - 1);
            local_emitter_reach.publish();
            local_emitter_open.publish();
        },
    )]
    fn a_worker_publishes_whether_or_not_the_run_failed(
        #[case] source: &str,
        #[case] profiled: bool,
        #[case] step_and_publish: TokenStream,
    ) {
        let mut codegen = codegen(source);
        codegen.config.profile = profiled;
        let mut plan_graph = profiled.then(|| PlanGraph::new(codegen.program.is_incremental()));
        let planner =
            ProgramPlanner::from_program(&codegen.program, &mut plan_graph).expect("plans");
        let skeleton = codegen
            .generate(&planner, &mut plan_graph)
            .expect("generates");
        assert_eq!(
            skeleton.step_and_publish.to_string(),
            step_and_publish.to_string()
        );
    }
}
