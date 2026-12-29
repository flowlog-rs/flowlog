//! `BatchEngine` struct + `run()` body assembly for library mode.
//!
//! The generated engine is a host-side buffer with a terminal `run()`
//! method. Users stage typed tuples via `insert_<rel>(Vec<rel::Foo>)` (or
//! `set_<rel>()` for nullary presence facts); `run()` spins up timely
//! workers, builds the dataflow, steps to fixpoint, and drains the shared
//! output buffers into `BatchResults`, beside the warnings of any loop that
//! returned at the recursion limit, or returns the error of one that failed
//! at it.
//!
//! Runtime loaders partition and convert the staged rows on each worker.
//! Library mode has no file I/O; users load their own data. See the
//! top-level crate docs for the typical `build.rs` + `include!()` pattern.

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

    let struct_def = gen_engine_struct(&edbs);
    let new_body = gen_new_body(&edbs);
    let method_blocks = edbs.iter().map(|rel| gen_one_rel_methods(rel));
    let run_body = gen_run_body(program, &edbs, skeleton, uses_ord);

    quote! {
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

fn gen_engine_struct(edbs: &[&Relation]) -> TokenStream {
    let fields: Vec<TokenStream> = edbs
        .iter()
        .map(|rel| {
            let field = data_field_ident(rel);
            let tuple_ty = user_tuple_tokens(&rel.data_type());
            quote! { #field: Vec<#tuple_ty> }
        })
        .collect();

    quote! {
        pub struct BatchEngine {
            #(#fields,)*
            workers: usize,
            recursion_limit: ::flowlog_runtime::RecursionLimit,
        }
    }
}

fn gen_new_body(edbs: &[&Relation]) -> TokenStream {
    let inits: Vec<TokenStream> = edbs
        .iter()
        .map(|rel| {
            let f = data_field_ident(rel);
            quote! { #f: Vec::new() }
        })
        .collect();
    quote! {
        Self {
            #(#inits,)*
            workers,
            recursion_limit,
        }
    }
}

// =============================================================================
// Per-relation user API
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
    let insert = format_ident!("insert_{}", name);
    quote! {
        /// Appends typed rows to this relation's staged input.
        /// Rows are loaded when `run()` starts the workers.
        pub fn #insert(&mut self, items: Vec<rel::#struct_ident>) {
            self.#data.extend(items);
        }
    }
}

// =============================================================================
// Run assembly
// =============================================================================

fn gen_run_body(
    program: &Program,
    edbs: &[&Relation],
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
    let drain_locals = gen_drain_blocks(program);
    let result_fields = gen_result_fields(program);
    let warnings = warnings_field_ident();
    // Only a dataflow with loops names them.
    let capture_loops = has_loops.then(|| quote! { let loops = loops.clone(); });

    quote! {
        let workers = self.workers;
        let recursion_limit = self.recursion_limit;
        #(#staged_inputs)*
        let failure = ::flowlog_runtime::Failure::new();
        let loops = ::flowlog_runtime::Loops::new(recursion_limit, &failure);

        #emitters

        let mut config = ::flowlog_runtime::timely::Config::process(workers);
        config.worker = config.worker.idle_spin(::std::time::Duration::from_millis(1));
        // With `Config::process`, `execute` fails only when the operating
        // system refuses a thread. Timely then drops the builders of the
        // workers it has not started, so each worker it has started panics
        // on its own thread, finding a channel to one of them closed. See
        // `communication/src/allocator/process.rs` in timely 0.32.0,
        // https://github.com/TimelyDataflow/timely-dataflow/tree/da506a1
        let guards = ::flowlog_runtime::timely::execute(config, {
            #capture_loops
            #emitter_captures

            move |worker| {
                #worker_init

                #dataflow

                let mut inputs = Inputs::new(
                    #(#inputs_new_args,)* #coordinates
                ).expect("invalid input worker coordinates");
                #(#typed_ingest)*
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
