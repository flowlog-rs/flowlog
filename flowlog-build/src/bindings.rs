//! Library-mode Rust bindings.
//!
//! Relation names determine the generated `rel` tuple aliases and result
//! fields. Validation rejects names that Rust cannot represent or that
//! collide after conversion. Runtime loaders and emitters convert between
//! engine storage and these public tuple types. `INPUTS` and `OUTPUTS`
//! list the relations by the names their `.decl`s spell, with their
//! columns and text files.

use std::collections::HashMap;
use std::io;

use flowlog_codegen::relation_marker_ident;
use flowlog_codegen::user_tuple_tokens;
use flowlog_common::is_plain_rust_ident;
use flowlog_parser::Attribute;
use flowlog_parser::InputSource;
use flowlog_parser::OutputSink;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use crate::BuildError;

// =============================================================================
// Rust names
// =============================================================================

/// Preserves the canonical relation name as a results field.
///
/// Requires [`validate_api_surface`] to have accepted the program.
pub(super) fn results_field_ident(rel: &Relation) -> Ident {
    format_ident!("{}", rel.name())
}

/// Gives a `.printsize` results field its `<name>_size` suffix.
pub(super) fn printsize_field_ident(rel: &Relation) -> Ident {
    format_ident!("{}_size", rel.name())
}

/// The results field of the recursion limit's warnings, which every
/// program's results carry.
const WARNINGS_FIELD: &str = "warnings";

/// Names the results field of the recursion limit's warnings, which
/// [`validate_api_surface`] keeps from every relation.
#[must_use]
pub(super) fn warnings_field_ident() -> Ident {
    format_ident!("{WARNINGS_FIELD}")
}

/// Converts the canonical relation name into a PascalCase tuple alias.
///
/// Requires [`validate_api_surface`] to have accepted the program.
pub(super) fn user_tuple_ident(rel: &Relation) -> Ident {
    format_ident!("{}", pascal_case(rel.name()))
}

fn pascal_case(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut capitalize = true;
    for c in name.chars() {
        if c == '_' || c == '-' {
            capitalize = true;
            continue;
        }
        if capitalize {
            out.extend(c.to_uppercase());
            capitalize = false;
        } else {
            out.push(c);
        }
    }
    out
}

// =============================================================================
// Tuple aliases
// =============================================================================

/// Emits `rel` aliases for non-nullary input and output relations.
///
/// Aliases use ordinary Rust field types, independent of engine storage.
/// Requires [`validate_api_surface`] to have accepted the program.
pub(super) fn gen_public_rel_module(program: &Program) -> TokenStream {
    let aliases = collect_user_rels(program).into_iter().map(|rel| {
        let ident = user_tuple_ident(rel);
        let tuple_ty = user_tuple_tokens(&rel.data_type());
        quote! { pub type #ident = #tuple_ty; }
    });

    // An alias names a column of an algebraic data type through `adt`.
    // Only where one does: the import would otherwise be unused.
    let names_adt = collect_user_rels(program)
        .into_iter()
        .any(Relation::holds_adt);
    let adt_import = names_adt.then(|| quote! { use super::adt; });
    quote! {
        pub mod rel {
            #adt_import
            #(#aliases)*
        }
    }
}

/// Includes each non-nullary input or output relation once, inputs first.
fn collect_user_rels(program: &Program) -> Vec<&Relation> {
    let mut seen: Vec<&Relation> = Vec::new();
    for rel in program.edbs().into_iter().chain(program.output_idbs()) {
        if rel.arity() == 0 {
            continue;
        }
        if !seen.iter().any(|r| r.name() == rel.name()) {
            seen.push(rel);
        }
    }
    seen
}

// =============================================================================
// Manifest
// =============================================================================

/// Emits `INPUTS` and `OUTPUTS`, which list the program's inputs and
/// outputs with their columns and text files, for a host that moves rows
/// by name.
///
/// Each text setting is its relation's own constant, so the manifest
/// cannot disagree with the code that uses it: an input's `delimiter` and
/// `has_header` are `INPUT_DELIMITER` and `INPUT_HAS_HEADER`, which
/// `stage_text` and the file reader use, and an output's `delimiter` is
/// `OUTPUT_DELIMITER`, which `text` and the file writer use.
pub(super) fn gen_manifest(program: &Program) -> TokenStream {
    let inputs = program.edbs().into_iter().filter_map(|rel| {
        let file = match rel.input()? {
            InputSource::File { filename, .. } => quote! { Some(#filename) },
            InputSource::Command { .. } | InputSource::Sqlite { .. } => quote! { None },
        };
        let name = rel.raw_name();
        let columns = rel.attributes().iter().map(Attribute::name);
        let marker = relation_marker_ident(rel.name());
        Some(quote! {
            ::flowlog_runtime::io::InputRelation {
                name: #name,
                columns: &[#(#columns),*],
                file: #file,
                delimiter: <#marker as ::flowlog_runtime::io::Relation>::INPUT_DELIMITER,
                has_header: <#marker as ::flowlog_runtime::io::Relation>::INPUT_HAS_HEADER,
            }
        })
    });
    let outputs = program.output_idbs().into_iter().filter_map(|rel| {
        let file = match rel.output_sink()? {
            OutputSink::File { filename, .. } => quote! { Some(#filename) },
            OutputSink::Sqlite { .. } => quote! { None },
        };
        let name = rel.raw_name();
        let columns = rel.attributes().iter().map(Attribute::name);
        let marker = relation_marker_ident(rel.name());
        Some(quote! {
            ::flowlog_runtime::io::OutputRelation {
                name: #name,
                columns: &[#(#columns),*],
                file: #file,
                delimiter: <#marker as ::flowlog_runtime::io::Relation>::OUTPUT_DELIMITER,
            }
        })
    });
    quote! {
        /// The program's inputs in declaration order: every relation an
        /// `.input` reads and some output needs.
        pub const INPUTS: &[::flowlog_runtime::io::InputRelation] = &[#(#inputs),*];

        /// The program's outputs in declaration order.
        pub const OUTPUTS: &[::flowlog_runtime::io::OutputRelation] = &[#(#outputs),*];
    }
}

// =============================================================================
// Name validation
// =============================================================================

/// Rejects invalid or colliding Rust names in the generated library API.
///
/// Result fields preserve canonical relation names; tuple aliases use
/// PascalCase. Neither escapes Rust keywords. Output and `.printsize`
/// fields share one namespace, beside the warnings field, while tuple
/// aliases have their own.
pub(super) fn validate_api_surface(program: &Program) -> Result<(), BuildError> {
    // Both directives add fields to the same result struct, so a size
    // field must also be checked against ordinary output fields.
    let mut fields: HashMap<String, String> = HashMap::new();
    for rel in program.output_idbs() {
        ensure_plain_ident(rel.name(), rel.raw_name(), "a results field")?;
        ensure_not_warnings(rel)?;
        ensure_unique(
            &mut fields,
            rel.name().to_string(),
            rel.raw_name(),
            "results field",
        )?;
    }
    for rel in program.printsize_idbs() {
        let field = printsize_field_ident(rel).to_string();
        ensure_unique(&mut fields, field, rel.raw_name(), "results field")?;
    }

    let mut aliases: HashMap<String, String> = HashMap::new();
    for rel in collect_user_rels(program) {
        let stem = pascal_case(rel.name());
        ensure_plain_ident(&stem, rel.raw_name(), "a `rel::` type alias")?;
        ensure_unique(&mut aliases, stem, rel.raw_name(), "`rel::` type alias")?;
    }

    Ok(())
}

/// Rejects names that cannot be emitted as plain Rust identifiers.
fn ensure_plain_ident(name: &str, raw_name: &str, what: &str) -> Result<(), BuildError> {
    if !is_plain_rust_ident(name) {
        return Err(BuildError::from(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "relation `{raw_name}` cannot be exposed through the library API: \
                 `{name}` is not usable as {what} (it is a Rust keyword): rename \
                 the relation, or drop its `.output`/`.printsize` directive"
            ),
        )));
    }
    Ok(())
}

/// Rejects an output whose results field would be the warnings field. A
/// size field, suffixed `_size`, never is.
fn ensure_not_warnings(rel: &Relation) -> Result<(), BuildError> {
    if rel.name() != WARNINGS_FIELD {
        return Ok(());
    }
    Err(BuildError::from(io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "relation `{}` cannot be exposed through the library API: `{WARNINGS_FIELD}` \
             is the results field of the recursion limit's warnings: rename the relation, \
             or drop its `.output` directive",
            rel.raw_name(),
        ),
    )))
}

/// Records a generated name, rejecting a collision with a prior owner.
fn ensure_unique(
    owners: &mut HashMap<String, String>,
    ident: String,
    raw_name: &str,
    what: &str,
) -> Result<(), BuildError> {
    if let Some(prev) = owners.insert(ident.clone(), raw_name.to_string()) {
        return Err(BuildError::from(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "relations `{prev}` and `{raw_name}` would both surface as the \
                 {what} `{ident}` in the generated library API: rename one of them"
            ),
        )));
    }
    Ok(())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_codegen::input_field_ident;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("Edge", ["in_edge", "edge", "edge_size", "Edge"])]
    #[case("method_lookup", ["in_method_lookup", "method_lookup", "method_lookup_size", "MethodLookup"])]
    #[case("type_", ["in_type_", "type_", "type__size", "Type"])]
    #[case("crate_", ["in_crate_", "crate_", "crate__size", "Crate"])]
    fn relation_names_define_rust_bindings(#[case] name: &str, #[case] expected: [&str; 4]) {
        let program = program(&format!(
            ".decl {name}(x: int32)\n.input {name}\n.output {name}\n.printsize {name}\n"
        ));
        validate_api_surface(&program).expect("valid bindings");
        let rel = &program.relations()[0];
        assert_eq!(
            [
                input_field_ident(rel.name()).to_string(),
                results_field_ident(rel).to_string(),
                printsize_field_ident(rel).to_string(),
                user_tuple_ident(rel).to_string(),
            ],
            expected,
        );
    }

    #[rstest]
    #[case("type")]
    #[case("match")]
    #[case("in")]
    #[case("loop")]
    #[case("self")]
    #[case("crate")]
    #[case("super")]
    #[case("yield")]
    #[case("try")]
    fn keyword_result_fields_are_rejected(#[case] name: &str) {
        let program = program(&format!(
            ".decl {name}(x: int32)\n.input {name}\n.output {name}\n"
        ));
        let BuildError::Io(error) = validate_api_surface(&program).expect_err("keyword field");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            format!(
                "relation `{name}` cannot be exposed through the library API: \
                 `{name}` is not usable as a results field (it is a Rust keyword): rename \
                 the relation, or drop its `.output`/`.printsize` directive"
            ),
        );
    }

    #[rstest]
    #[case(
        ".decl self(x: int32)\n.input self\n.printsize self\n",
        "relation `self` cannot be exposed through the library API: \
         `Self` is not usable as a `rel::` type alias (it is a Rust keyword): rename \
         the relation, or drop its `.output`/`.printsize` directive"
    )]
    #[case(
        ".decl foo_bar(x: int32)\n.input foo_bar\n.output foo_bar\n\
         .decl foo__bar(x: int32)\n.input foo__bar\n.output foo__bar\n",
        "relations `foo_bar` and `foo__bar` would both surface as the \
         `rel::` type alias `FooBar` in the generated library API: rename one of them"
    )]
    #[case(
        ".decl x(v: int32)\n.input x\n.printsize x\n\
         .decl x_size(v: int32)\n.input x_size\n.output x_size\n",
        "relations `x_size` and `x` would both surface as the \
         results field `x_size` in the generated library API: rename one of them"
    )]
    fn converted_name_conflicts_are_rejected(#[case] source: &str, #[case] expected: &str) {
        let program = program(source);
        let BuildError::Io(error) = validate_api_surface(&program).expect_err("invalid binding");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), expected);
    }

    /// Every program's results carry the recursion limit's warnings, so no
    /// output may take their field, however its name is cased.
    // Cases: relation, error.
    #[rstest]
    #[case(
        "warnings",
        "relation `warnings` cannot be exposed through the library API: `warnings` is the \
         results field of the recursion limit's warnings: rename the relation, or drop its \
         `.output` directive"
    )]
    #[case(
        "Warnings",
        "relation `Warnings` cannot be exposed through the library API: `warnings` is the \
         results field of the recursion limit's warnings: rename the relation, or drop its \
         `.output` directive"
    )]
    fn an_output_cannot_take_the_warnings_field(#[case] name: &str, #[case] expected: &str) {
        let output = program(&format!(
            ".decl {name}(x: int32)\n.input {name}\n.output {name}\n"
        ));
        let BuildError::Io(error) = validate_api_surface(&output).expect_err("warnings field");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), expected);
    }

    /// A size field is suffixed, so `warnings_size` stays clear of the
    /// warnings field.
    #[test]
    fn a_sized_relation_named_warnings_is_accepted() {
        let sized = program(".decl warnings(x: int32)\n.input warnings\n.printsize warnings\n");
        validate_api_surface(&sized).expect("a size field is `warnings_size`");
    }

    #[test]
    fn keyword_input_names_are_valid_with_prefixed_or_suffixed_fields() {
        let program = program(".decl Type(x: int32)\n.input Type\n.printsize Type\n");
        validate_api_surface(&program).expect("valid bindings");
        let rel = &program.relations()[0];
        assert_eq!(input_field_ident(rel.name()).to_string(), "in_type");
        assert_eq!(printsize_field_ident(rel).to_string(), "type_size");
        assert_eq!(user_tuple_ident(rel).to_string(), "Type");
    }

    #[rstest]
    #[case(
        ".decl Edge(id: int32, label: string, score: f64)\n.input Edge\n.output Edge\n",
        quote! { pub mod rel { pub type Edge = (i32, String, f64); } }
    )]
    #[case(
        ".decl Enabled()\n.input Enabled\n.output Enabled\n",
        quote! { pub mod rel {} }
    )]
    #[case(
        ".type Sign = Neg {} | Pos {}\n\
         .decl Signs(id: int32, s: Sign)\nSigns(1, $Pos()).\n.output Signs\n",
        quote! { pub mod rel { use super::adt; pub type Signs = (i32, adt::Sign); } }
    )]
    #[case(
        ".decl Seed(id: int32)\n.input Seed\n\
         .decl Result(id: int32)\nResult(x) :- Seed(x).\n.output Result\n",
        quote! { pub mod rel { pub type Seed = (i32,); pub type Result = (i32,); } }
    )]
    #[case(
        ".decl Counted(id: int32)\nCounted(1).\n\
         .decl Summary(id: int32)\nSummary(x) :- Counted(x).\n.printsize Summary\n",
        quote! { pub mod rel { pub type Counted = (i32,); } }
    )]
    fn tuple_aliases_cover_input_and_output_values_once(
        #[case] source: &str,
        #[case] expected: TokenStream,
    ) {
        let program = program(source);
        validate_api_surface(&program).expect("valid bindings");
        assert_eq!(
            gen_public_rel_module(&program).to_string(),
            expected.to_string()
        );
    }

    /// `INPUTS` gives each input as its `.decl` spells it, its columns in
    /// lowercase, the text file its `.input` reads, if any, and the text
    /// settings its relation declares.
    // Cases: directive, file.
    #[rstest]
    #[case::named_file(".input Edge(filename=\"e.tsv\")", quote! { Some("e.tsv") })]
    #[case::default_file(".input Edge", quote! { Some("Edge.facts") })]
    #[case::command(".input Edge(IO=\"command\")", quote! { None })]
    #[case::sqlite(".input Edge(IO=\"sqlite\")", quote! { None })]
    fn inputs_name_the_text_file_each_reads(#[case] input: &str, #[case] file: TokenStream) {
        let program = program(&format!(
            ".decl Edge(Src: int32, dst: int32)\n{input}\n.output Edge\n"
        ));
        let marker = relation_marker_ident(program.relations()[0].name());
        let expected = quote! {
            pub const INPUTS: &[::flowlog_runtime::io::InputRelation] = &[
                ::flowlog_runtime::io::InputRelation {
                    name: "Edge",
                    columns: &["src", "dst"],
                    file: #file,
                    delimiter: <#marker as ::flowlog_runtime::io::Relation>::INPUT_DELIMITER,
                    has_header: <#marker as ::flowlog_runtime::io::Relation>::INPUT_HAS_HEADER,
                }
            ];
        };
        let manifest = gen_manifest(&program).to_string();
        assert!(manifest.contains(&expected.to_string()), "{manifest}");
    }

    /// `OUTPUTS` gives each output as its `.decl` spells it, its columns in
    /// lowercase, the text file its `.output` writes, if any, and the
    /// delimiter its relation declares.
    // Cases: directive, file.
    #[rstest]
    #[case::named_file(".output Reach(filename=\"r.tsv\")", quote! { Some("r.tsv") })]
    #[case::default_file(".output reach", quote! { Some("Reach.csv") })]
    #[case::sqlite(".output Reach(IO=\"sqlite\")", quote! { None })]
    fn outputs_name_the_text_file_each_writes(#[case] output: &str, #[case] file: TokenStream) {
        let program = program(&format!(
            ".decl Seed(x: int32)\nSeed(1).\n\
             .decl Reach(X: int32)\nReach(x) :- Seed(x).\n{output}\n"
        ));
        let marker = relation_marker_ident(program.output_idbs()[0].name());
        let expected = quote! {
            pub const OUTPUTS: &[::flowlog_runtime::io::OutputRelation] = &[
                ::flowlog_runtime::io::OutputRelation {
                    name: "Reach",
                    columns: &["x"],
                    file: #file,
                    delimiter: <#marker as ::flowlog_runtime::io::Relation>::OUTPUT_DELIMITER,
                }
            ];
        };
        let manifest = gen_manifest(&program).to_string();
        assert!(manifest.contains(&expected.to_string()), "{manifest}");
    }

    /// A relation only the program's facts give is not an input, and one
    /// only `.printsize` counts is not an output.
    #[test]
    fn the_manifest_omits_fact_only_inputs_and_counted_outputs() {
        let program = program(
            ".decl Seed(x: int32)\nSeed(1).\n\
             .decl Reach(X: int32)\nReach(x) :- Seed(x).\n.output Reach\n\
             .decl Count(x: int32)\nCount(x) :- Seed(x).\n.printsize Count\n",
        );
        let inputs = quote! {
            pub const INPUTS: &[::flowlog_runtime::io::InputRelation] = &[];
        };
        let marker = relation_marker_ident(program.output_idbs()[0].name());
        let outputs = quote! {
            pub const OUTPUTS: &[::flowlog_runtime::io::OutputRelation] = &[
                ::flowlog_runtime::io::OutputRelation {
                    name: "Reach",
                    columns: &["x"],
                    file: Some("Reach.csv"),
                    delimiter: <#marker as ::flowlog_runtime::io::Relation>::OUTPUT_DELIMITER,
                }
            ];
        };
        let manifest = gen_manifest(&program).to_string();
        assert!(manifest.contains(&inputs.to_string()), "{manifest}");
        assert!(manifest.contains(&outputs.to_string()), "{manifest}");
    }
}
