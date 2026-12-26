//! `BatchEngine` struct + `run()` body assembly for library mode.
//!
//! The generated engine is a host-side buffer with a terminal `run()`
//! method. Users stage typed tuples via `insert_<rel>(Vec<rel::Foo>)` (or
//! `set_<rel>()` for nullary presence facts), and text files by their
//! paths via `insert_<rel>_file` or `load_inputs`; `run()` spins up timely
//! workers, builds the dataflow, steps to fixpoint, and drains the shared
//! output buffers into `BatchResults`, beside the warnings of any loop
//! that returned at the recursion limit. It returns the error of a loop
//! that failed at it, or of a file that could not be read.
//!
//! Runtime loaders partition and convert the staged rows on each worker,
//! and read each worker's share of a staged file as the compiler binary's
//! loaders do. See the top-level crate docs for the typical `build.rs` +
//! `include!()` pattern.

use flowlog_codegen::Skeleton;
use flowlog_codegen::input_field_ident;
use flowlog_codegen::input_handle_ident;
use flowlog_codegen::output_emitter_ident;
use flowlog_codegen::user_tuple_tokens;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use super::staged_file::declared_files;
use super::staged_file::gen_insert_weight;
use super::staged_file::gen_loads;
use super::staged_file::gen_stage;
use super::staged_file::gen_staged_file;
use crate::bindings::collect_file_rels;
use crate::bindings::insert_file_ident;
use crate::bindings::insert_ident;
use crate::bindings::printsize_field_ident;
use crate::bindings::results_field_ident;
use crate::bindings::user_tuple_ident;
use crate::bindings::warnings_field_ident;

pub(crate) fn gen_lib_engine(
    program: &Program,
    uses_ord: bool,
    skeleton: &Skeleton,
) -> TokenStream {
    let edbs = program.edbs();
    let file_rels = collect_file_rels(program);
    let declared = declared_files(program);
    // Only an engine with a method that stages a file keeps any.
    let stages_files = !file_rels.is_empty() || !declared.is_empty();

    let staged_file = stages_files.then(gen_staged_file);
    let struct_def = gen_engine_struct(&edbs, stages_files);
    let new_body = gen_new_body(&edbs, stages_files);
    let method_blocks = edbs.iter().map(|rel| gen_one_rel_methods(rel));
    let file_methods = file_rels.iter().map(|rel| gen_file_method(rel));
    let load_inputs = gen_load_inputs(&declared);
    // Only an engine that stages files can fail to read one.
    let file_errors = stages_files.then(|| {
        quote! {
            ///
            /// Returns `RuntimeError::RunFailed` too if a staged file cannot
            /// be opened, or holds a row that cannot be decoded. As in the
            /// compiler binary, each worker stops at the first file it
            /// cannot read, in the order staged, and the `errors` hold its
            /// `RuntimeError::Load`.
        }
    });
    let run_body = gen_run_body(program, &edbs, stages_files, skeleton, uses_ord);

    quote! {
        #staged_file

        #struct_def

        impl BatchEngine {
            /// Stages inputs for a run with `workers` timely workers, whose
            /// loops fail at `RecursionLimit::MAX`. A zero worker count is
            /// treated as one.
            pub fn new(workers: usize) -> Self {
                Self::with_recursion_limit(workers, ::flowlog_runtime::RecursionLimit::MAX)
            }

            /// Stages inputs for a run with `workers` timely workers, whose
            /// loops stop at `recursion_limit`. A zero worker count is
            /// treated as one.
            pub fn with_recursion_limit(
                workers: usize,
                recursion_limit: ::flowlog_runtime::RecursionLimit,
            ) -> Self {
                let workers = workers.max(1);
                #new_body
            }

            #(#method_blocks)*

            #(#file_methods)*

            #load_inputs

            /// Runs the dataflow over the staged inputs, each loop to its
            /// fixpoint or its recursion limit, and returns every output.
            ///
            /// # Errors
            ///
            /// Returns `RuntimeError::CannotStart` if the operating system
            /// refuses a worker thread. The workers already started then
            /// panic on their own threads, which aborts a host built with
            /// `panic = "abort"`.
            ///
            /// Returns `RuntimeError::RunFailed` if a loop fails at its
            /// recursion limit, still changing in its last iteration under
            /// `RecursionLimit::error_at`: it needs more iterations to
            /// reach its fixpoint, or never reaches one. Its `errors` hold
            /// a `RuntimeError::RecursionLimit` for each such relation.
            #file_errors
            ///
            /// # Panics
            ///
            /// Panics if a worker thread panics. With more than one worker,
            /// `run` may never return instead: timely tells the other
            /// workers nothing of the panic, so they wait on it forever.
            ///
            /// Panics if `workers` is too large for a `Vec` of that many
            /// channels, as `usize::MAX` is: timely allocates one before
            /// it starts any worker.
            pub fn run(self) -> Result<BatchResults, ::flowlog_runtime::RuntimeError> {
                #run_body
            }
        }
    }
}

// =============================================================================
// Staged inputs
// =============================================================================

fn gen_engine_struct(edbs: &[&Relation], stages_files: bool) -> TokenStream {
    let fields: Vec<TokenStream> = edbs
        .iter()
        .map(|rel| {
            let field = data_field_ident(rel);
            let tuple_ty = user_tuple_tokens(&rel.data_type());
            quote! { #field: Vec<#tuple_ty> }
        })
        .collect();
    let staged_files = stages_files.then(|| quote! { staged_files: Vec<StagedFile>, });

    quote! {
        pub struct BatchEngine {
            #(#fields,)*
            #staged_files
            workers: usize,
            recursion_limit: ::flowlog_runtime::RecursionLimit,
        }
    }
}

fn gen_new_body(edbs: &[&Relation], stages_files: bool) -> TokenStream {
    let inits: Vec<TokenStream> = edbs
        .iter()
        .map(|rel| {
            let f = data_field_ident(rel);
            quote! { #f: Vec::new() }
        })
        .collect();
    let staged_files = stages_files.then(|| quote! { staged_files: Vec::new(), });
    quote! {
        Self {
            #(#inits,)*
            #staged_files
            workers,
            recursion_limit,
        }
    }
}

// =============================================================================
// Input methods
// =============================================================================

fn gen_one_rel_methods(rel: &Relation) -> TokenStream {
    let name = rel.name();
    let data = data_field_ident(rel);

    if rel.arity() == 0 {
        let set = format_ident!("set_{}", name);
        return quote! {
            /// Stages the nullary fact to assert when `run()` starts the
            /// workers. A fact never staged does not hold.
            pub fn #set(&mut self) {
                self.#data.push(());
            }
        };
    }

    let struct_ident = user_tuple_ident(rel);
    let insert = insert_ident(rel);
    quote! {
        /// Appends typed rows to this relation's staged input.
        /// Rows are loaded when `run()` starts the workers.
        pub fn #insert(&mut self, items: Vec<rel::#struct_ident>) {
            self.#data.extend(items);
        }
    }
}

/// `insert_<rel>_file`, which stages a text file of `rel`'s rows.
fn gen_file_method(rel: &Relation) -> TokenStream {
    let insert_file = insert_file_ident(rel);
    let stage = gen_stage(
        rel,
        quote! { path.as_ref().to_path_buf() },
        gen_insert_weight(),
    );
    quote! {
        /// Stages a text file of this relation's rows, beside any staged
        /// with `insert_*`. Each worker reads its share of the file when
        /// `run()` starts the workers, as the compiler binary's workers
        /// read a fact file.
        pub fn #insert_file(&mut self, path: impl AsRef<std::path::Path>) {
            #stage
        }
    }
}

/// `load_inputs`, which every batch engine has, as every compiler binary
/// takes a fact directory: a host need not know whether its program reads
/// a file, and still builds after an edit leaves it none to read.
fn gen_load_inputs(declared: &[(&Relation, &str)]) -> TokenStream {
    if declared.is_empty() {
        return quote! {
            /// Stages nothing: no `.input` of the program names a text
            /// file.
            pub fn load_inputs(&mut self, _fact_dir: impl AsRef<std::path::Path>) {}
        };
    }
    let stages = declared.iter().map(|(rel, filename)| {
        gen_stage(
            rel,
            quote! { fact_dir.join(#filename) },
            gen_insert_weight(),
        )
    });
    quote! {
        /// Stages the text file each `.input` names, under `fact_dir`, as
        /// the compiler binary reads its fact directory: each relation
        /// whose `.input` reads a text file gets the rows of that file
        /// when `run()` starts the workers, beside any staged otherwise.
        /// A relation read from SQLite is still staged with `insert_*`.
        /// Each call stages the files again.
        pub fn load_inputs(&mut self, fact_dir: impl AsRef<std::path::Path>) {
            let fact_dir = fact_dir.as_ref();
            #(#stages)*
        }
    }
}

// =============================================================================
// Run assembly
// =============================================================================

fn gen_run_body(
    program: &Program,
    edbs: &[&Relation],
    stages_files: bool,
    skeleton: &Skeleton,
    uses_ord: bool,
) -> TokenStream {
    let Skeleton {
        emitters,
        emitter_captures,
        worker_init,
        dataflow,
        has_loops,
        step_and_publish,
        ..
    } = skeleton;

    let staged_inputs = gen_staged_inputs(edbs);
    let inputs_new_args = edbs.iter().map(|rel| input_handle_ident(rel.name()));
    // `gen_inputs_container` gives `Inputs::new` these parameters exactly
    // when `has_inputs` holds, so the call asks the same question.
    let coordinates = program
        .has_inputs()
        .then(|| quote! { worker.peers(), worker.index(), #uses_ord, });
    let typed_ingest = gen_typed_ingest(edbs);
    // A worker that cannot read a file still closes its inputs, all static
    // in a batch engine, and drains like the others: closing them is what
    // lets the dataflow drain. `run` returns the error after.
    let file_loads = stages_files.then(|| gen_loads(quote! { &staged_files }));
    let drain_locals = gen_drain_blocks(program);
    let result_fields = gen_result_fields(program);
    let warnings = warnings_field_ident();
    // Only a dataflow with loops names them.
    let capture_loops = has_loops.then(|| quote! { let loops = loops.clone(); });
    let take_files = stages_files.then(|| quote! { let staged_files = self.staged_files; });
    // Only a worker that reads files records a failure itself.
    let capture_failure = stages_files.then(|| quote! { let failure = failure.clone(); });

    quote! {
        let workers = self.workers;
        let recursion_limit = self.recursion_limit;
        #(#staged_inputs)*
        #take_files
        let failure = ::flowlog_runtime::Failure::new();
        let loops = ::flowlog_runtime::Loops::new(recursion_limit, &failure);

        #emitters

        // With `Config::process`, `execute` fails only when the operating
        // system refuses a thread. Timely then drops the builders of the
        // workers it has not started, so each worker it has started panics
        // on its own thread, finding a channel to one of them closed. See
        // `communication/src/allocator/process.rs` in timely 0.32.0,
        // https://github.com/TimelyDataflow/timely-dataflow/tree/da506a1
        let guards = ::flowlog_runtime::timely::execute(::flowlog_runtime::timely::Config::process(workers), {
            #capture_loops
            #capture_failure
            #emitter_captures

            move |worker| {
                #worker_init

                #dataflow

                let mut inputs = Inputs::new(
                    #(#inputs_new_args,)* #coordinates
                ).expect("invalid input worker coordinates");
                #(#typed_ingest)*
                #file_loads
                inputs.apply_inline_all();
                inputs.close_static();

                #step_and_publish
            }
        })
        .map_err(|message| ::flowlog_runtime::RuntimeError::CannotStart { workers, message })?;
        // Joins the workers in order, panicking at the first that panicked.
        drop(guards);

        failure.check()?;

        // Before the outputs' locals, one of which may be named `loops`.
        let #warnings = loops.warnings();
        #(#drain_locals)*
        Ok(BatchResults {
            #(#result_fields,)*
            #warnings,
        })
    }
}

/// Shares each relation's staged rows without assigning worker partitions.
fn gen_staged_inputs(edbs: &[&Relation]) -> Vec<TokenStream> {
    // Loaders borrow the same source and select their own partitions. Sharing
    // it avoids generated worker buckets, but keeps the source alive through
    // execution and copies owned string fields when they are not interned.
    edbs.iter()
        .map(|rel| {
            let data = data_field_ident(rel);
            quote! { let #data = std::sync::Arc::new(self.#data); }
        })
        .collect()
}

/// Gives every loader the same source so it can select its worker's share.
fn gen_typed_ingest(edbs: &[&Relation]) -> Vec<TokenStream> {
    edbs.iter()
        .map(|rel| {
            let field = input_field_ident(rel.name());
            let data = data_field_ident(rel);
            quote! {
                inputs.#field.load_rows(#data.as_slice(), ::flowlog_runtime::diff::Weight::one())
                    .expect("failed to load staged rows");
            }
        })
        .collect()
}

// =========================================================================
// Result assembly: post-`timely::execute`, drain shared buffers into typed
// locals on the host thread, then fold them into `BatchResults`.
// =========================================================================

fn gen_result_fields(program: &Program) -> Vec<TokenStream> {
    let mut fields = Vec::new();
    for rel in program.output_idbs() {
        let ident = results_field_ident(rel);
        fields.push(quote! { #ident });
    }
    for rel in program.printsize_idbs() {
        let ident = printsize_field_ident(rel);
        fields.push(quote! { #ident });
    }
    fields
}

/// Binds runtime snapshots and independent counts to public result fields.
fn gen_drain_blocks(program: &Program) -> Vec<TokenStream> {
    let mut blocks = Vec::new();
    for rel in program.output_idbs() {
        let field = results_field_ident(rel);
        let emitter = output_emitter_ident(rel.name());
        blocks.push(quote! { let #field = #emitter.emit_host::<false, _>(); });
    }
    for rel in program.printsize_idbs() {
        let field = printsize_field_ident(rel);
        let emitter = output_emitter_ident(rel.name());
        blocks.push(quote! { let #field: usize = #emitter.batch_size(); });
    }
    blocks
}

// =========================================================================
// Ident helpers.
// =========================================================================

fn data_field_ident(rel: &Relation) -> Ident {
    format_ident!("{}_data", rel.name())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;

    fn engine(source: &str) -> String {
        let skeleton = Skeleton {
            declarations: TokenStream::new(),
            emitters: TokenStream::new(),
            emitter_captures: TokenStream::new(),
            worker_init: TokenStream::new(),
            dataflow: TokenStream::new(),
            has_loops: false,
            step_and_publish: TokenStream::new(),
        };
        gen_lib_engine(&program(source), /* uses_ord */ false, &skeleton).to_string()
    }

    /// Every batch engine has `load_inputs`, but only an engine that
    /// stages a file keeps any: `load_inputs` stages one for a nullary
    /// relation, which has no file method, and none for a command input,
    /// which has one.
    // Cases: the input `E`, (has a file method, `load_inputs` stages its
    // file, the engine keeps staged files).
    #[rstest]
    #[case::text_file(".decl E(x: int32)\n.input E", (true, true, true))]
    #[case::command(".decl E(x: int32)\n.input E(IO=\"command\")", (true, false, true))]
    #[case::nullary_text_file(".decl E()\n.input E", (false, true, true))]
    #[case::sqlite(".decl E(x: int32)\n.input E(IO=\"sqlite\")", (false, false, false))]
    fn an_engine_keeps_staged_files_only_where_a_method_stages_one(
        #[case] input: &str,
        #[case] expected: (bool, bool, bool),
    ) {
        let engine = engine(&format!("{input}\n.output E\n"));
        assert!(engine.contains("fn load_inputs"), "{engine}");
        assert_eq!(
            (
                engine.contains("fn insert_e_file"),
                engine.contains("fact_dir . join (\"E.facts\")"),
                engine.contains("staged_files : Vec < StagedFile >"),
            ),
            expected,
            "{engine}",
        );
    }
}
