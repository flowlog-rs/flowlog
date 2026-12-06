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
/// `loops` for a `dataflow` that [has loops](Self::has_loops), and in an
/// incremental engine `ProbeHandle` for `dataflow` and the epoch's
/// `time_stamp` for `step_loop`.
///
/// `loops` is a `flowlog_runtime::Loops` every worker shares, at the run's
/// recursion limit. A loop still changing at the limit reports into it,
/// which every worker sees once its `step_loop` ends: as a failure, when
/// the run failed and `publish` must not follow, or as a warning to pass
/// on with the results.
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
    /// until the work is done. When profiled, it flushes the profiler's
    /// metrics periodically and writes their tables when the loop completes,
    /// even after a recorded failure such as a recursion limit or a batch
    /// input-load error. An incremental startup-load failure stops before
    /// the loop; a panic during a step bypasses the final write as well.
    /// An incremental engine's work includes its static outputs,
    /// which complete only once every static input is closed: the frontend
    /// closes them before its first step loop.
    pub step_loop: TokenStream,
    /// After the step loop: publishes each worker-local emitter's buffered
    /// rows to its emitter.
    pub publish: TokenStream,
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
                    worker.step();
                    #periodic_flush
                }
            }
        } else {
            quote! { while worker.step() { #periodic_flush } }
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
            step_loop: quote! {
                #steps
                #metrics_write
            },
            publish: quote! { #(#publishes)* },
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

    /// A frontend checks for a failure only once its step loop ends, so a
    /// profiled step loop that ends by writing the profiler's tables leaves
    /// a run that failed in the loop its profile too.
    // Cases: program, the transaction the tables belong to.
    #[rstest]
    #[case::batch(
        ".decl E(x: int32)\n.input E\n.decl P(x: int32)\nP(x) :- E(x).\n.output P\n",
        quote! { 0 },
    )]
    #[case::incremental(APPEND_PROGRAM, quote! { time_stamp - 1 })]
    fn a_profiled_step_loop_ends_by_writing_the_tables(
        #[case] source: &str,
        #[case] transaction: TokenStream,
    ) {
        let mut codegen = codegen(source);
        codegen.config.profile = true;
        let mut plan_graph = Some(PlanGraph::new(codegen.program.is_incremental()));
        let planner =
            ProgramPlanner::from_program(&codegen.program, &mut plan_graph).expect("plans");
        let step_loop = codegen
            .generate(&planner, &mut plan_graph)
            .expect("generates")
            .step_loop
            .to_string();
        let write = quote! { profiler.end_transaction(#transaction); }.to_string();
        assert!(step_loop.ends_with(&write), "{step_loop}");
    }
}
