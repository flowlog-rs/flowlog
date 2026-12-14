//! `BatchEngine` struct + `run()` body assembly for library mode.
//!
//! The generated engine is a host-side buffer with a terminal `run()`
//! method. Users stage typed tuples via `insert_<rel>(Vec<rel::Foo>)` (or
//! `set_<rel>()` for nullary presence facts), stage text rows by relation
//! name via `stage_text`, or name the directory `load_inputs` reads the
//! program's text-file inputs from; `run()` spins up timely workers,
//! builds the dataflow, steps to fixpoint, and drains the shared output
//! buffers into `BatchResults`, beside the warnings of any loop that
//! returned at the recursion limit. It returns the error of a loop that
//! failed at it, or of a file that could not be read.
//!
//! Runtime loaders partition and convert the staged rows on each worker,
//! and read each worker's share of an input file as the compiler binary's
//! loaders do. See the top-level crate docs for the typical `build.rs` +
//! `include!()` pattern.

use flowlog_codegen::Skeleton;
use flowlog_codegen::input_field_ident;
use flowlog_codegen::input_handle_ident;
use flowlog_codegen::output_emitter_ident;
use flowlog_codegen::relation_marker_ident;
use flowlog_codegen::user_tuple_tokens;
use flowlog_parser::InputSource;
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
    let files = text_file_inputs(program);

    let struct_def = gen_engine_struct(&edbs, &files);
    let new_body = gen_new_body(&edbs, &files);
    let method_blocks = edbs.iter().map(|rel| gen_one_rel_methods(rel));
    let stage_text = gen_stage_text(&edbs);
    let load_inputs = gen_load_inputs(&files);
    // Only a program with files to read can fail to read one.
    let file_errors = (!files.is_empty()).then(|| {
        quote! {
            ///
            /// It returns `RuntimeError::Run` too if an input file in the
            /// directory `load_inputs` names cannot be opened, or holds a
            /// row that cannot be decoded. As in the compiler binary, each
            /// worker stops at the first file it cannot read and names it.
        }
    });
    let run_body = gen_run_body(program, &edbs, &files, skeleton, uses_ord);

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

            #stage_text

            #load_inputs

            /// Runs the dataflow over the staged inputs, each loop to its
            /// fixpoint or its recursion limit, and returns every output.
            ///
            /// # Errors
            ///
            /// Returns `RuntimeError::Run` if a loop fails at its recursion
            /// limit, still changing in its last iteration under
            /// `RecursionLimit::error_at`: it needs more iterations to
            /// reach its fixpoint, or never reaches one.
            #file_errors
            pub fn run(self) -> Result<BatchResults, ::flowlog_runtime::RuntimeError> {
                #run_body
            }
        }
    }
}

// =============================================================================
// Staged inputs
// =============================================================================

fn gen_engine_struct(edbs: &[&Relation], files: &[(&Relation, &str)]) -> TokenStream {
    let fields: Vec<TokenStream> = edbs
        .iter()
        .map(|rel| {
            let field = data_field_ident(rel);
            let tuple_ty = user_tuple_tokens(&rel.data_type());
            quote! { #field: Vec<#tuple_ty> }
        })
        .collect();
    // Only `run` reads it, and only where the program has files to read.
    let fact_dir = (!files.is_empty()).then(|| quote! { fact_dir: Option<std::path::PathBuf>, });

    quote! {
        pub struct BatchEngine {
            #(#fields,)*
            #fact_dir
            workers: usize,
            recursion_limit: ::flowlog_runtime::RecursionLimit,
        }
    }
}

fn gen_new_body(edbs: &[&Relation], files: &[(&Relation, &str)]) -> TokenStream {
    let inits: Vec<TokenStream> = edbs
        .iter()
        .map(|rel| {
            let f = data_field_ident(rel);
            quote! { #f: Vec::new() }
        })
        .collect();
    let fact_dir = (!files.is_empty()).then(|| quote! { fact_dir: None, });
    quote! {
        Self {
            #(#inits,)*
            #fact_dir
            workers,
            recursion_limit,
        }
    }
}

/// The program's inputs that a text file holds, each beside the filename
/// its `.input` gives. A SQLite input is not among them: reading one needs
/// the runtime's `sqlite` feature, which a library crate may not enable.
fn text_file_inputs(program: &Program) -> Vec<(&Relation, &str)> {
    program
        .file_inputs()
        .filter(|(rel, _)| matches!(rel.input(), Some(InputSource::File { .. })))
        .collect()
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

/// `stage_text`, which every batch engine has, as it has `load_inputs`: a
/// host that stages rows by name need not know which relations its program
/// reads.
fn gen_stage_text(edbs: &[&Relation]) -> TokenStream {
    // Not `insert_text`: a relation named `Text` has a typed method of
    // that name. No relation's method starts with `stage_`.
    //
    // Keyed by the names `INPUTS` gives, in any ASCII case, as the
    // compiler binary matches the relation a command names.
    let arms: Vec<TokenStream> = edbs
        .iter()
        .filter(|rel| rel.input().is_some())
        .map(|rel| {
            let key = rel.raw_name().to_ascii_lowercase();
            let data = data_field_ident(rel);
            let marker = relation_marker_ident(rel.name());
            quote! {
                #key => self.#data.push(::flowlog_runtime::io::input::decode_put::<#marker, _>(text)?),
            }
        })
        .collect();
    if arms.is_empty() {
        return quote! {
            /// Stages nothing: the program reads no input, so `INPUTS` is
            /// empty.
            ///
            /// # Errors
            ///
            /// Returns `RuntimeError::NotAnInput` for every `relation`.
            pub fn stage_text(
                &mut self,
                relation: &str,
                _text: &str,
            ) -> Result<(), ::flowlog_runtime::RuntimeError> {
                Err(::flowlog_runtime::RuntimeError::NotAnInput { relation: relation.to_owned() })
            }
        };
    }
    quote! {
        /// Stages one row of the input `relation`, given as text as a line
        /// of an input file holds it, without its terminator: cells
        /// separated by the `delimiter` `INPUTS` gives for it. `relation`
        /// is a name `INPUTS` gives, in any ASCII case. Rows are loaded
        /// when `run()` starts the workers, beside any staged with
        /// `insert_*`.
        ///
        /// An empty `text` is decoded like any other. A host forwarding a
        /// file's lines skips those `load_inputs` would: a header, which
        /// `INPUTS` gives as `has_header`, and an empty line of an input
        /// with columns.
        ///
        /// # Errors
        ///
        /// Returns `RuntimeError::NotAnInput` if `INPUTS` does not list
        /// `relation`, or `RuntimeError::Load` if `text` holds a line
        /// terminator or is not a row of it. Either way, nothing is
        /// staged.
        pub fn stage_text(
            &mut self,
            relation: &str,
            text: &str,
        ) -> Result<(), ::flowlog_runtime::RuntimeError> {
            match relation.to_ascii_lowercase().as_str() {
                #(#arms)*
                _ => {
                    return Err(::flowlog_runtime::RuntimeError::NotAnInput {
                        relation: relation.to_owned(),
                    });
                }
            }
            Ok(())
        }
    }
}

/// `load_inputs`, which every batch engine has, as every compiler binary
/// takes a fact directory: a host need not know whether its program reads
/// a file, and still builds after an edit leaves it none to read.
fn gen_load_inputs(files: &[(&Relation, &str)]) -> TokenStream {
    if files.is_empty() {
        return quote! {
            /// Reads nothing: the program has no text-file input. Its
            /// inputs are staged with `insert_*`.
            pub fn load_inputs(&mut self, _fact_dir: impl AsRef<std::path::Path>) {}
        };
    }
    quote! {
        /// Reads the program's text-file inputs from `fact_dir` when
        /// `run()` starts the workers, as the compiler binary reads its
        /// fact directory: each relation whose `.input` reads a text file
        /// gets the rows of the file the directive names, beside any staged
        /// with `insert_*`. A relation read from SQLite is still staged
        /// with `insert_*`. A later call replaces `fact_dir`.
        pub fn load_inputs(&mut self, fact_dir: impl AsRef<std::path::Path>) {
            self.fact_dir = Some(fact_dir.as_ref().to_path_buf());
        }
    }
}

// =============================================================================
// Run assembly
// =============================================================================

fn gen_run_body(
    program: &Program,
    edbs: &[&Relation],
    files: &[(&Relation, &str)],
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
    let file_reads = gen_file_reads(files);
    let drain_locals = gen_drain_blocks(program);
    let result_fields = gen_result_fields(program);
    let warnings = warnings_field_ident();
    // Only a dataflow with loops names them.
    let capture_loops = has_loops.then(|| quote! { let loops = loops.clone(); });
    // Only a worker that reads files records a failure itself.
    let reads_files = !files.is_empty();
    let stage_fact_dir = reads_files.then(|| quote! { let fact_dir = self.fact_dir; });
    let capture_failure = reads_files.then(|| quote! { let failure = failure.clone(); });

    quote! {
        let workers = self.workers;
        let recursion_limit = self.recursion_limit;
        #(#staged_inputs)*
        #stage_fact_dir
        let failure = ::flowlog_runtime::Failure::new();
        let loops = ::flowlog_runtime::Loops::new(recursion_limit, &failure);

        #emitters

        ::flowlog_runtime::timely::execute(::flowlog_runtime::timely::Config::process(workers), {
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
                #file_reads
                inputs.apply_inline_all();
                inputs.close_static();

                #step_and_publish
            }
        })
        .expect("timely::execute failed");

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

/// Reads each worker's share of the text-file inputs under `fact_dir`, up
/// to the first it cannot read.
fn gen_file_reads(files: &[(&Relation, &str)]) -> Option<TokenStream> {
    // As in the compiler binary, a worker stops at the first file it cannot
    // read and records why. Closing the inputs, all static in a batch
    // engine, is what lets the dataflow drain, so that worker still closes
    // them and drains like the others, and `run` returns the error after.
    let reads = files.iter().map(|(rel, filename)| {
        let field = input_field_ident(rel.name());
        quote! {
            inputs.#field.load_file(
                &fact_dir.join(#filename),
                ::flowlog_runtime::diff::Weight::one(),
            )?;
        }
    });
    (!files.is_empty()).then(|| {
        quote! {
            if let Some(fact_dir) = &fact_dir {
                let loaded: Result<(), ::flowlog_runtime::RuntimeError> = (|| {
                    #(#reads)*
                    Ok(())
                })();
                if let Err(error) = loaded {
                    failure.record(error.to_string());
                }
            }
        }
    })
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

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;

    /// Renders the engine of the program that reads `Edge`, as `input`
    /// declares it, into `Out`, around an empty dataflow.
    fn engine(input: &str) -> String {
        let source = format!(
            ".decl Edge(x: int32)\n{input}\n.decl Out(x: int32)\nOut(x) :- Edge(x).\n.output Out\n"
        );
        let skeleton = Skeleton {
            declarations: TokenStream::new(),
            emitters: TokenStream::new(),
            emitter_captures: TokenStream::new(),
            worker_init: TokenStream::new(),
            dataflow: TokenStream::new(),
            has_loops: false,
            step_and_publish: TokenStream::new(),
        };
        gen_lib_engine(&program(&source), /* uses_ord */ false, &skeleton).to_string()
    }

    /// Every batch engine has `load_inputs`, but reads only a text file with
    /// it: a SQLite input is still staged.
    #[rstest]
    #[case::named_file(".input Edge(filename=\"e.tsv\")", true)]
    #[case::default_file(".input Edge", true)]
    #[case::sqlite(".input Edge(IO=\"sqlite\")", false)]
    #[case::no_input("Edge(1).", false)]
    fn load_inputs_reads_only_text_files(#[case] input: &str, #[case] reads_file: bool) {
        let engine = engine(input);
        assert!(engine.contains("fn load_inputs"), "{engine}");
        assert_eq!(engine.contains("load_file"), reads_file, "{engine}");
    }

    /// Every batch engine has `stage_text`, which takes rows of a relation
    /// an `.input` reads, wherever it reads them from, by its name in
    /// lowercase; a relation only the program's facts give is not an input.
    #[rstest]
    #[case::named_file(".input Edge(filename=\"e.tsv\")", true)]
    #[case::command(".input Edge(IO=\"command\")", true)]
    #[case::sqlite(".input Edge(IO=\"sqlite\")", true)]
    #[case::no_input("Edge(1).", false)]
    fn stage_text_takes_rows_of_every_input(#[case] input: &str, #[case] takes: bool) {
        let engine = engine(input);
        assert!(engine.contains("fn stage_text"), "{engine}");
        assert_eq!(engine.contains("\"edge\" =>"), takes, "{engine}");
    }
}
