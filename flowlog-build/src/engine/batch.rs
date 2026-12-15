//! `BatchEngine` struct + `run()` body assembly for library mode.
//!
//! The generated engine is a host-side buffer with a terminal `run()`
//! method. Users stage typed tuples via `insert_<rel>(Vec<rel::Foo>)` (or
//! `set_<rel>()` for nullary presence facts); `run()` computes every output
//! and drains the shared output buffers into `BatchResults`, beside the
//! warnings of any loop that returned at the recursion limit.
//!
//! A dataflow engine's `run()` spins up timely workers, builds the
//! dataflow, and steps it to fixpoint; runtime loaders partition and
//! convert the staged rows on each worker. A lite engine's `run()` computes
//! each collection on the calling thread, straight from the staged rows
//! ([`Skeleton::lite`]).
//!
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

    let struct_def = gen_engine_struct(&edbs, skeleton.lite);
    let constructors = gen_constructors(&edbs, skeleton.lite);
    let method_blocks = edbs.iter().map(|rel| gen_one_rel_methods(rel));
    let run_body = if skeleton.lite {
        gen_lite_run_body(program, &edbs, skeleton)
    } else {
        gen_run_body(program, &edbs, skeleton, uses_ord)
    };

    quote! {
        #struct_def

        impl BatchEngine {
            #constructors

            #(#method_blocks)*

            /// Runs the program over the staged inputs, each loop to its
            /// fixpoint or its recursion limit, and returns every output.
            ///
            /// # Panics
            ///
            /// Panics if a loop fails at its recursion limit, still
            /// changing in its last iteration under
            /// `RecursionLimit::error_at`: it needs more iterations to
            /// reach its fixpoint, or never reaches one.
            pub fn run(self) -> BatchResults {
                #run_body
            }
        }
    }
}

// =============================================================================
// Staged inputs
// =============================================================================

/// The engine's struct: each input's staged rows, the recursion limit, and,
/// for a dataflow engine, the number of workers its run starts.
fn gen_engine_struct(edbs: &[&Relation], lite: bool) -> TokenStream {
    let fields: Vec<TokenStream> = edbs
        .iter()
        .map(|rel| {
            let field = data_field_ident(rel);
            let tuple_ty = user_tuple_tokens(&rel.data_type());
            quote! { #field: Vec<#tuple_ty> }
        })
        .collect();
    let workers = (!lite).then(|| quote! { workers: usize, });

    quote! {
        pub struct BatchEngine {
            #(#fields,)*
            #workers
            recursion_limit: ::flowlog_runtime::RecursionLimit,
        }
    }
}

/// The engine's constructors, `new` and `with_recursion_limit`. A lite
/// engine's take a worker count too, so a host calls either engine's the
/// same way, and ignore it.
fn gen_constructors(edbs: &[&Relation], lite: bool) -> TokenStream {
    let inits = edbs.iter().map(|rel| {
        let field = data_field_ident(rel);
        quote! { #field: Vec::new(), }
    });
    let (workers_doc, workers, workers_init) = if lite {
        (
            " A lite engine runs on the calling thread and ignores `workers`.",
            format_ident!("_workers"),
            TokenStream::new(),
        )
    } else {
        (
            " It runs on `workers` timely workers, or one if `workers` is zero.",
            format_ident!("workers"),
            quote! { workers: workers.max(1), },
        )
    };
    quote! {
        /// Stages inputs for a run whose loops fail at
        /// `RecursionLimit::MAX`.
        #[doc = #workers_doc]
        pub fn new(workers: usize) -> Self {
            Self::with_recursion_limit(workers, ::flowlog_runtime::RecursionLimit::MAX)
        }

        /// Stages inputs for a run whose loops stop at `recursion_limit`.
        #[doc = #workers_doc]
        pub fn with_recursion_limit(
            #workers: usize,
            recursion_limit: ::flowlog_runtime::RecursionLimit,
        ) -> Self {
            Self {
                #(#inits)*
                #workers_init
                recursion_limit,
            }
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
            /// Stages the nullary fact for `run()` to assert. A fact never
            /// staged does not hold.
            pub fn #set(&mut self) {
                self.#data.push(());
            }
        };
    }

    let struct_ident = user_tuple_ident(rel);
    let insert = format_ident!("insert_{}", name);
    quote! {
        /// Appends typed rows to this relation's staged input, which
        /// `run()` loads.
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

        ::flowlog_runtime::timely::execute(::flowlog_runtime::timely::Config::process(workers), {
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
        .expect("timely::execute failed");

        let messages = failure.messages();
        assert!(messages.is_empty(), "{}", messages.join("\n"));

        // Before the outputs' locals, one of which may be named `loops`.
        let #warnings = loops.warnings();
        #(#drain_locals)*
        BatchResults {
            #(#result_fields,)*
            #warnings,
        }
    }
}

/// A lite engine's `run()`: the dataflow's statements compute every
/// collection on the calling thread, straight from the staged rows, with no
/// timely worker to start, schedule, or track progress for.
fn gen_lite_run_body(program: &Program, edbs: &[&Relation], skeleton: &Skeleton) -> TokenStream {
    let Skeleton {
        emitters,
        worker_init,
        dataflow,
        step_and_publish,
        ..
    } = skeleton;
    // The rows each input loads, under its handle's name.
    let staged_rows = edbs.iter().map(|rel| {
        let handle = input_handle_ident(rel.name());
        let data = data_field_ident(rel);
        quote! { let #handle = self.#data.as_slice(); }
    });
    let drain_locals = gen_drain_blocks(program);
    let result_fields = gen_result_fields(program);
    let warnings = warnings_field_ident();

    quote! {
        let failure = ::flowlog_runtime::Failure::new();
        let loops = ::flowlog_runtime::Loops::new(self.recursion_limit, &failure);

        #emitters

        // As a worker's closure does, the block frees the run's collections
        // before the outputs drain.
        {
            #worker_init
            #(#staged_rows)*

            #dataflow

            #step_and_publish
        }

        let messages = failure.messages();
        assert!(messages.is_empty(), "{}", messages.join("\n"));

        // Before the outputs' locals, one of which may be named `loops`.
        let #warnings = loops.warnings();
        #(#drain_locals)*
        BatchResults {
            #(#result_fields,)*
            #warnings,
        }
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
// Result assembly: after the run, drain shared buffers into typed locals on
// the host thread, then fold them into `BatchResults`.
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
