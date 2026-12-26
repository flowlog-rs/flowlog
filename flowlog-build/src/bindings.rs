//! Library-mode Rust bindings.
//!
//! Relation names determine the generated `rel` tuple aliases, result
//! fields and input methods. Validation rejects names that Rust cannot
//! represent or that collide after conversion. Runtime loaders and
//! emitters convert between engine storage and these public tuple types.

use std::collections::HashMap;
use std::io;

use flowlog_codegen::user_tuple_tokens;
use flowlog_common::is_plain_rust_ident;
use flowlog_parser::InputSource;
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

/// Names the method that stages rows for an input of positive arity.
pub(super) fn insert_ident(rel: &Relation) -> Ident {
    format_ident!("insert_{}", rel.name())
}

/// Names the method that stages a text file for an input: its row
/// method's name with a `_file` suffix.
///
/// Requires [`validate_api_surface`] to have accepted the program.
pub(super) fn insert_file_ident(rel: &Relation) -> Ident {
    format_ident!("insert_{}_file", rel.name())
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
// File methods
// =============================================================================

/// Includes each input relation a host can stage a text file for: one of
/// positive arity that is not read from SQLite and has no tuple column. As
/// in the binary, where a command may name a file for any input, the
/// relation's `.input` need not name one. A SQLite input is left out
/// because its reader needs the runtime's `sqlite` feature, which a library
/// crate may not enable, a nullary one because its fact is staged with
/// `set_*`, and one with a tuple column because no text decodes as a
/// tuple: the parser refuses its `.input` alike, and a host fills it with
/// typed rows.
pub(super) fn collect_file_rels(program: &Program) -> Vec<&Relation> {
    program
        .edbs()
        .into_iter()
        .filter(|rel| rel.arity() > 0)
        .filter(|rel| match rel.input() {
            Some(InputSource::Sqlite { .. }) => false,
            Some(InputSource::File { .. } | InputSource::Command { .. }) | None => true,
        })
        .filter(|rel| {
            !rel.attributes()
                .iter()
                .any(|attribute| attribute.data_type().is_tuple())
        })
        .collect()
}

// =============================================================================
// Name validation
// =============================================================================

/// Rejects invalid or colliding Rust names in the generated library API.
///
/// Result fields preserve canonical relation names; tuple aliases use
/// PascalCase. Neither escapes Rust keywords. Output and `.printsize`
/// fields share one namespace, beside the warnings field, while tuple
/// aliases have their own. So have the methods that stage an input's rows
/// and its text files.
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

    // A file method is a row method's name with a suffix, which the name
    // of another relation may end in. An incremental engine's `remove_*`
    // methods collide only where these do.
    let mut methods: HashMap<String, String> = HashMap::new();
    let row_rels = program.edbs().into_iter().filter(|rel| rel.arity() > 0);
    for rel in row_rels {
        let method = insert_ident(rel).to_string();
        ensure_unique(&mut methods, method, rel.raw_name(), "input method")?;
    }
    for rel in collect_file_rels(program) {
        let method = insert_file_ident(rel).to_string();
        ensure_unique(&mut methods, method, rel.raw_name(), "input method")?;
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

    // Cases: relation, [input field, results field, size field, tuple alias,
    // row method, file method].
    #[rstest]
    #[case("Edge", ["in_edge", "edge", "edge_size", "Edge", "insert_edge", "insert_edge_file"])]
    #[case(
        "method_lookup",
        [
            "in_method_lookup",
            "method_lookup",
            "method_lookup_size",
            "MethodLookup",
            "insert_method_lookup",
            "insert_method_lookup_file",
        ]
    )]
    #[case(
        "type_",
        ["in_type_", "type_", "type__size", "Type", "insert_type_", "insert_type__file"]
    )]
    #[case(
        "crate_",
        ["in_crate_", "crate_", "crate__size", "Crate", "insert_crate_", "insert_crate__file"]
    )]
    fn relation_names_define_rust_bindings(#[case] name: &str, #[case] expected: [&str; 6]) {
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
                insert_ident(rel).to_string(),
                insert_file_ident(rel).to_string(),
            ],
            expected,
        );
    }

    // Cases: the input `E`, whether a file can be staged for it.
    #[rstest]
    #[case::text_file(".decl E(x: int32)\n.input E", true)]
    #[case::command(".decl E(x: int32)\n.input E(IO=\"command\")", true)]
    #[case::inline_facts(".decl E(x: int32)\nE(1).", true)]
    #[case::sqlite(".decl E(x: int32)\n.input E(IO=\"sqlite\")", false)]
    #[case::nullary(".decl E()\n.input E", false)]
    #[case::tuple_column(".type P = (a: int32, b: int32)\n.decl E(p: P)", false)]
    fn a_file_is_staged_for_every_input_but_a_sqlite_nullary_or_tuple_one(
        #[case] source: &str,
        #[case] staged: bool,
    ) {
        let program = program(&format!("{source}\n.output E\n"));
        let names: Vec<&str> = collect_file_rels(&program)
            .into_iter()
            .map(Relation::name)
            .collect();
        let expected: &[&str] = if staged { &["e"] } else { &[] };
        assert_eq!(names, expected);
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

    // Cases: program, error.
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
    #[case(
        ".decl x(v: int32)\n.input x\n.output x\n\
         .decl x_file(v: int32)\n.input x_file\n.output x_file\n",
        "relations `x_file` and `x` would both surface as the \
         input method `insert_x_file` in the generated library API: rename one of them"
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
}
