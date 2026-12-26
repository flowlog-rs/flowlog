//! The text files a library engine stages.
//!
//! A host stages a file by its path, through `insert_<rel>_file`,
//! `remove_<rel>_file` or `load_inputs`, and each worker reads its share of
//! the file when the engine loads its inputs, as the compiler binary's
//! workers read a fact file. Both engines keep a staged file as the
//! `StagedFile` emitted here and load it in the loop emitted here; each
//! emits its own methods around them.

use flowlog_codegen::input_field_ident;
use flowlog_parser::InputSource;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use proc_macro2::TokenStream;
use quote::quote;

/// Returns each input whose `.input` names a text file, beside the
/// filename: the files `load_inputs` stages. A SQLite input is not among
/// them: reading one needs the runtime's `sqlite` feature, which a library
/// crate may not enable.
pub(super) fn declared_files(program: &Program) -> Vec<(&Relation, &str)> {
    program
        .file_inputs()
        .filter(|(rel, _)| match rel.input() {
            Some(InputSource::File { .. }) => true,
            Some(InputSource::Sqlite { .. } | InputSource::Command { .. }) | None => false,
        })
        .collect()
}

/// Emits `StagedFile`, which both engines keep a staged file as.
pub(super) fn gen_staged_file() -> TokenStream {
    // A function pointer, not the relation's name or its place among the
    // inputs: the call that stages a file names the loader and the weight
    // once, and no match over the relations has to agree with it.
    quote! {
        /// A text file staged for a relation.
        struct StagedFile {
            path: ::std::path::PathBuf,
            /// Loads a worker's share of the file at `path` into the
            /// relation, at the weight of the call that staged it.
            load: fn(
                &mut Inputs,
                &::std::path::Path,
            ) -> Result<(), ::flowlog_runtime::RuntimeError>,
        }
    }
}

/// Emits the weight an inserted row loads at, in either engine and
/// whatever its relation's mutability.
pub(super) fn gen_insert_weight() -> TokenStream {
    quote! { ::flowlog_runtime::diff::Weight::one() }
}

/// Emits the statement of an engine method that stages the file at `path`,
/// a `PathBuf` expression, for `rel`, its rows to load at weight `diff`.
pub(super) fn gen_stage(rel: &Relation, path: TokenStream, diff: TokenStream) -> TokenStream {
    let field = input_field_ident(rel.name());
    quote! {
        self.staged_files.push(StagedFile {
            path: #path,
            load: |inputs, path| inputs.#field.load_file(path, #diff),
        });
    }
}

/// Emits a worker's load of each of `files` into `inputs`, in the order
/// staged. As in the compiler binary, the worker stops at the first file
/// it cannot read; it records why in `failure`.
pub(super) fn gen_loads(files: TokenStream) -> TokenStream {
    quote! {
        for file in #files {
            if let Err(error) = (file.load)(&mut inputs, &file.path) {
                failure.record(error);
                break;
            }
        }
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;

    // Cases: how `E` gets its rows, the file `load_inputs` stages for it.
    #[rstest]
    #[case::named_file(".input E(filename=\"e.tsv\")", Some("e.tsv"))]
    #[case::default_file(".input E", Some("E.facts"))]
    #[case::sqlite(".input E(IO=\"sqlite\")", None)]
    #[case::command(".input E(IO=\"command\")", None)]
    #[case::inline_facts("E(1).", None)]
    fn only_an_input_that_names_a_text_file_declares_one(
        #[case] input: &str,
        #[case] filename: Option<&str>,
    ) {
        let program = program(&format!(".decl E(x: int32)\n{input}\n.output E\n"));
        let declared: Vec<(&str, &str)> = declared_files(&program)
            .into_iter()
            .map(|(rel, filename)| (rel.name(), filename))
            .collect();
        let expected: Vec<(&str, &str)> = filename
            .map(|filename| ("e", filename))
            .into_iter()
            .collect();
        assert_eq!(declared, expected);
    }
}
