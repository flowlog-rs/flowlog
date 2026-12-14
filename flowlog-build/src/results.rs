//! Library-mode result-struct codegen.
//!
//! Two structs, two semantics:
//!
//! - `BatchResults` (returned by `BatchEngine::run()`) is a
//!   snapshot. One field per output-surfaced relation:
//!     - `.output Foo` (arity > 0): `pub foo: Vec<rel::Foo>`
//!     - `.output Foo` (nullary): `pub foo: bool`
//!     - `.printsize Foo`: `pub foo_size: usize`
//!
//!   Its `text` method gives the rows of an output, named in any ASCII
//!   case, one at a time as the lines of its output file.
//!
//! - `IncrementalResults` (returned by `Transaction::commit()`) is a
//!   delta. The engine forwards the per-epoch differential output
//!   without folding it into a running state; callers that want a
//!   snapshot maintain it themselves. Per relation:
//!     - `.output Foo` (arity > 0): `pub foo: Vec<(rel::Foo, i32)>`
//!     - `.output Foo` (nullary): `pub foo: i32` (net diff)
//!     - `.printsize Foo`: `pub foo_size: i32` (size delta)
//!
//! A relation carrying both directives gets both fields. Both structs also
//! carry `pub warnings: Vec<String>`, one for each loop that returned at
//! the recursion limit, so no `.output` relation may be named `warnings`.

use flowlog_codegen::relation_marker_ident;
use flowlog_parser::Program;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use crate::bindings::printsize_field_ident;
use crate::bindings::results_field_ident;
use crate::bindings::user_tuple_ident;
use crate::bindings::warnings_field_ident;

/// `BatchResults`, returned by `BatchEngine::run()`, and its `text`.
pub(crate) fn gen_batch_results(program: &Program) -> TokenStream {
    let struct_ident = format_ident!("BatchResults");
    let mut fields: Vec<TokenStream> = Vec::new();

    for rel in program.output_idbs() {
        let field = results_field_ident(rel);
        if rel.arity() == 0 {
            fields.push(quote! { pub #field: bool });
        } else {
            let tuple_struct = user_tuple_ident(rel);
            fields.push(quote! { pub #field: Vec<rel::#tuple_struct> });
        }
    }

    for rel in program.printsize_idbs() {
        let field = printsize_field_ident(rel);
        fields.push(quote! { pub #field: usize });
    }

    let warnings = warnings_field_ident();
    fields.push(quote! {
        /// A warning for each loop that returned at the recursion limit,
        /// before reaching a fixpoint: results may be incomplete or wrong.
        pub #warnings: Vec<String>
    });

    let text = gen_text(program);
    quote! {
        #[derive(Clone, Debug, Default)]
        pub struct #struct_ident {
            #(#fields),*
        }

        impl #struct_ident {
            #text
        }
    }
}

/// `text`, which every `BatchResults` has, as every `BatchEngine` has
/// `stage_text`: a host that reads rows by name need not know which
/// relations its program outputs.
fn gen_text(program: &Program) -> TokenStream {
    // Keyed by the names `OUTPUTS` gives, in any ASCII case, as
    // `stage_text` keys the names `INPUTS` gives.
    let arms: Vec<TokenStream> = program
        .output_idbs()
        .into_iter()
        .map(|rel| {
            let key = rel.raw_name().to_ascii_lowercase();
            let field = results_field_ident(rel);
            let marker = relation_marker_ident(rel.name());
            // A nullary output's field holds whether its one row does.
            let rows = if rel.arity() == 0 {
                quote! { if self.#field { &[()] } else { &[] } }
            } else {
                quote! { &self.#field }
            };
            quote! {
                #key => Box::new(::flowlog_runtime::io::output::encode_lines::<#marker, _>(#rows)?),
            }
        })
        .collect();
    // Boxed, as each output's rows have a type of their own; not
    // `impl Iterator`, which from the 2024 edition on borrows `relation`
    // as well as `self`.
    if arms.is_empty() {
        return quote! {
            /// Gives no rows: the program has no output, so `OUTPUTS` is
            /// empty.
            ///
            /// # Errors
            ///
            /// Returns `RuntimeError::NotAnOutput` for every `relation`.
            pub fn text(
                &self,
                relation: &str,
            ) -> Result<Box<dyn Iterator<Item = String> + Send + '_>, ::flowlog_runtime::RuntimeError> {
                Err(::flowlog_runtime::RuntimeError::NotAnOutput { relation: relation.to_owned() })
            }
        };
    }
    quote! {
        /// Returns the rows of the output `relation`, in its field's order,
        /// as the lines its output file holds, without terminators: cells
        /// separated by the `delimiter` `OUTPUTS` gives for it, and a
        /// nullary relation that holds as one line, `True`. An output to
        /// SQLite has no such file; its lines take the same form.
        /// `relation` is a name `OUTPUTS` gives, in any ASCII case.
        ///
        /// Each line is encoded only when the iterator reaches it. Cells are
        /// neither quoted nor escaped: a cell whose text holds the
        /// delimiter, a string or, under a comma, a tuple such as `(1, 2)`,
        /// gives its line more cells, and a string that holds a `\n` gives
        /// a line `stage_text` refuses; it keeps a `\r` as data.
        ///
        /// # Errors
        ///
        /// Returns `RuntimeError::NotAnOutput` if `OUTPUTS` does not list
        /// `relation`.
        pub fn text(
            &self,
            relation: &str,
        ) -> Result<Box<dyn Iterator<Item = String> + Send + '_>, ::flowlog_runtime::RuntimeError> {
            Ok(match relation.to_ascii_lowercase().as_str() {
                #(#arms)*
                _ => {
                    return Err(::flowlog_runtime::RuntimeError::NotAnOutput {
                        relation: relation.to_owned(),
                    });
                }
            })
        }
    }
}

/// `IncrementalResults`, returned by `Transaction::commit()`. Carries
/// the deltas produced by the just-closed epoch, not a snapshot.
pub(crate) fn gen_incremental_results(program: &Program) -> TokenStream {
    let struct_ident = format_ident!("IncrementalResults");
    let mut fields: Vec<TokenStream> = Vec::new();

    for rel in program.output_idbs() {
        let field = results_field_ident(rel);
        if rel.arity() == 0 {
            fields.push(quote! { pub #field: i32 });
        } else {
            let tuple_struct = user_tuple_ident(rel);
            fields.push(quote! { pub #field: Vec<(rel::#tuple_struct, i32)> });
        }
    }

    for rel in program.printsize_idbs() {
        let field = printsize_field_ident(rel);
        fields.push(quote! { pub #field: i32 });
    }

    let warnings = warnings_field_ident();
    fields.push(quote! {
        /// A warning for each loop that has returned at the recursion
        /// limit, before reaching a fixpoint, in this epoch or an earlier
        /// one: results may be incomplete or wrong.
        pub #warnings: Vec<String>
    });

    quote! {
        #[derive(Clone, Debug, Default)]
        pub struct #struct_ident {
            #(#fields),*
        }
    }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;

    /// Every `BatchResults` has `text`, which gives the rows of a relation
    /// an `.output` names, nullary or not, by its name in lowercase; a
    /// relation only `.printsize` names is not an output.
    #[rstest]
    #[case::output(".decl Out(x: int32)\nOut(1).\n.output Out", true)]
    #[case::nullary(".decl Out()\nOut().\n.output Out", true)]
    #[case::printsize(".decl Out(x: int32)\nOut(1).\n.printsize Out", false)]
    fn text_gives_rows_of_every_output(#[case] source: &str, #[case] gives: bool) {
        let results = gen_batch_results(&program(source)).to_string();
        assert!(results.contains("fn text"), "{results}");
        assert_eq!(results.contains("\"out\" =>"), gives, "{results}");
        assert!(results.contains("NotAnOutput"), "{results}");
    }
}
