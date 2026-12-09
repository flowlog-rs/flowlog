//! Algebraic data types as Rust enums.
//!
//! Each `.type` with variants becomes one enum of the generated `adt`
//! module, the type and its variants named as the program names them, so
//! that code outside the generated crate can name them too. The parser
//! refuses a name Rust reserves, so every name is an identifier as it
//! stands. [`gen_adt_types`] emits the module's items; [`adt_type_tokens`]
//! and [`adt_variant_tokens`] name a type and one of its values from any
//! module that has `adt` in scope.

use flowlog_parser::AdtType;
use flowlog_parser::Program;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

/// Returns the items of the generated `adt` module: one enum per algebraic
/// data type `program` declares, in declaration order, each with its
/// `::flowlog_runtime::adt::Adt` impl and a `Display` that prints a value
/// as output writes it. `None` when the program declares none, so that no
/// empty module is emitted.
#[must_use]
pub fn gen_adt_types(program: &Program) -> Option<TokenStream> {
    let adts = program.adts();
    if adts.is_empty() {
        return None;
    }
    let enums = adts.into_iter().map(gen_adt);
    Some(quote! { #(#enums)* })
}

/// Returns the enum for `adt` with its `Adt` and `Display` impls.
fn gen_adt(adt: &AdtType) -> TokenStream {
    let type_name = adt.name();
    let type_ident = format_ident!("{type_name}");
    let variant_names = adt.variants();
    let variant_idents: Vec<Ident> = variant_names
        .iter()
        .map(|variant| format_ident!("{variant}"))
        .collect();
    // Every path is absolute: the program may name a type `Option`.
    quote! {
        #[derive(
            Clone,
            Copy,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            Debug,
            ::flowlog_runtime::serde::Serialize,
            ::flowlog_runtime::serde::Deserialize,
        )]
        #[serde(crate = "::flowlog_runtime::serde")]
        pub enum #type_ident {
            #(#variant_idents,)*
        }

        impl ::flowlog_runtime::adt::Adt for #type_ident {
            const NAME: &'static str = #type_name;

            fn variant(&self) -> &'static str {
                match self {
                    #(Self::#variant_idents => #variant_names,)*
                }
            }

            fn from_variant(variant: &str) -> ::core::option::Option<Self> {
                match variant {
                    #(#variant_names => ::core::option::Option::Some(Self::#variant_idents),)*
                    _ => ::core::option::Option::None,
                }
            }
        }

        // What output writes for the value, for the host to print one by.
        impl ::core::fmt::Display for #type_ident {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.write_str("$")?;
                f.write_str(::flowlog_runtime::adt::Adt::variant(self))
            }
        }
    }
}

/// Returns the path of `adt`'s enum, from a module with the generated
/// `adt` module in scope.
pub(crate) fn adt_type_tokens(adt: &AdtType) -> TokenStream {
    let name = format_ident!("{}", adt.name());
    quote! { adt::#name }
}

/// Returns the path of the value of `adt` whose variant is spelled
/// `variant`, from a module with the generated `adt` module in scope.
pub(crate) fn adt_variant_tokens(adt: &AdtType, variant: &str) -> TokenStream {
    let name = format_ident!("{}", adt.name());
    let variant = format_ident!("{variant}");
    quote! { adt::#name::#variant }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use quote::quote;

    use super::*;
    use crate::test_harness::codegen;

    /// The program declaring `types` and one relation to output.
    fn program(types: &str) -> Program {
        let source = format!("{types}\n.decl R(x: int32)\nR(1).\n.output R\n");
        codegen(&source).program
    }

    #[test]
    fn each_adt_becomes_an_enum_that_spells_its_variants() {
        let program = program(".type Sign = Neg {} | Pos {}");
        let expected = quote! {
            #[derive(
                Clone,
                Copy,
                PartialEq,
                Eq,
                PartialOrd,
                Ord,
                Hash,
                Debug,
                ::flowlog_runtime::serde::Serialize,
                ::flowlog_runtime::serde::Deserialize,
            )]
            #[serde(crate = "::flowlog_runtime::serde")]
            pub enum Sign {
                Neg,
                Pos,
            }

            impl ::flowlog_runtime::adt::Adt for Sign {
                const NAME: &'static str = "Sign";

                fn variant(&self) -> &'static str {
                    match self {
                        Self::Neg => "Neg",
                        Self::Pos => "Pos",
                    }
                }

                fn from_variant(variant: &str) -> ::core::option::Option<Self> {
                    match variant {
                        "Neg" => ::core::option::Option::Some(Self::Neg),
                        "Pos" => ::core::option::Option::Some(Self::Pos),
                        _ => ::core::option::Option::None,
                    }
                }
            }

            impl ::core::fmt::Display for Sign {
                fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                    f.write_str("$")?;
                    f.write_str(::flowlog_runtime::adt::Adt::variant(self))
                }
            }
        };
        let types = gen_adt_types(&program).expect("one type");
        assert_eq!(types.to_string(), expected.to_string());
    }

    #[test]
    fn a_program_without_an_adt_has_no_types() {
        let program = program(".type Id <: int32");
        assert!(gen_adt_types(&program).is_none());
    }

    #[test]
    fn a_type_and_its_value_are_named_through_the_adt_module() {
        let program = program(".type Sign = Neg {} | Pos {}");
        let adt = program.adts()[0];
        assert_eq!(
            adt_type_tokens(adt).to_string(),
            quote! { adt::Sign }.to_string()
        );
        assert_eq!(
            adt_variant_tokens(adt, "Pos").to_string(),
            quote! { adt::Sign::Pos }.to_string()
        );
    }
}
