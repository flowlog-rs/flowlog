//! Algebraic data types as Rust enums.
//!
//! Each `.type` with variants becomes one enum of the generated `adt`
//! module, the type and its variants named as the program names them, so
//! that code outside the generated crate can name them too. The parser
//! refuses a name Rust reserves, so every name is an identifier as it
//! stands. A variant's fields are its enum variant's, by position and in
//! the type a column of the field's type is stored as: a float is an
//! `OrderedFloat`, and a string a `Symbol` when strings are interned. A
//! hidden method per field reads it out of a value, for a rule's patterns.
//! [`gen_adt_types`] emits the module's items; [`adt_type_tokens`] and
//! [`adt_variant_tokens`] name a type and one of its variants from any
//! module that has `adt` in scope.

use flowlog_parser::AdtType;
use flowlog_parser::DataType;
use flowlog_parser::Program;
use flowlog_parser::Variant;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use crate::ty::data::column_is_copy;
use crate::ty::data::internal_column_tokens;

/// Returns the items of the generated `adt` module: one enum per algebraic
/// data type `program` declares, in declaration order, each with its
/// `::flowlog_runtime::adt::Adt` impl and the `Display` that trait asks
/// for. `None` when the program declares none, so that no empty module is
/// emitted. `string_intern` says whether a string field is stored as a
/// `Symbol`.
#[must_use]
pub fn gen_adt_types(program: &Program, string_intern: bool) -> Option<TokenStream> {
    let adts = program.adts();
    if adts.is_empty() {
        return None;
    }
    let enums = adts.into_iter().map(|adt| gen_adt(adt, string_intern));
    Some(quote! { #(#enums)* })
}

/// Returns the enum for `adt` with its `Adt` and `Display` impls.
fn gen_adt(adt: &AdtType, string_intern: bool) -> TokenStream {
    let type_name = adt.name();
    let type_ident = format_ident!("{type_name}");
    let variants = adt.variants();
    let declarations = variants
        .iter()
        .map(|variant| variant_declaration(variant, string_intern));
    let displays = variants
        .iter()
        .map(|variant| variant_display(variant, string_intern));
    // A variant with fields has no value its name alone spells.
    let fieldless = variants
        .iter()
        .filter(|variant| variant.fields().is_empty());
    let field_reads: Vec<TokenStream> = variants
        .iter()
        .flat_map(|variant| variant_field_reads(adt, variant, string_intern))
        .collect();
    let field_reads = (!field_reads.is_empty()).then(|| {
        quote! {
            impl #type_ident {
                #(#field_reads)*
            }
        }
    });
    let (fieldless_names, fieldless_idents): (Vec<&str>, Vec<Ident>) = fieldless
        .map(|variant| (variant.name(), format_ident!("{}", variant.name())))
        .unzip();
    // A type that holds a `String` is cloned where every other is copied.
    let mut fields = variants.iter().flat_map(Variant::fields);
    let copy = fields
        .all(|field| column_is_copy(field, string_intern))
        .then(|| quote! { Copy, });
    // Every path is absolute: the program may name a type `Option`.
    quote! {
        #[derive(
            Clone,
            #copy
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
            #(#declarations,)*
        }

        impl ::flowlog_runtime::adt::Adt for #type_ident {
            const NAME: &'static str = #type_name;

            fn from_variant(variant: &str) -> ::core::option::Option<Self> {
                match variant {
                    #(#fieldless_names => ::core::option::Option::Some(Self::#fieldless_idents),)*
                    _ => ::core::option::Option::None,
                }
            }
        }

        #field_reads

        impl ::core::fmt::Display for #type_ident {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                match self {
                    #(#displays)*
                }
            }
        }
    }
}

/// Returns the enum variant `variant` declares: its name, and the stored
/// type of each field it has.
fn variant_declaration(variant: &Variant, string_intern: bool) -> TokenStream {
    let ident = format_ident!("{}", variant.name());
    if variant.fields().is_empty() {
        return quote! { #ident };
    }
    let fields = variant
        .fields()
        .iter()
        .map(|field| field_type_tokens(field, string_intern));
    quote! { #ident(#(#fields),*) }
}

/// Returns the stored type of a variant's field, as the `adt` module
/// itself names it: another algebraic data type is its sibling there.
fn field_type_tokens(field: &DataType, string_intern: bool) -> TokenStream {
    match field {
        DataType::Adt(adt) => {
            let ident = format_ident!("{}", adt.name());
            quote! { #ident }
        }
        DataType::IntLit
        | DataType::FloatLit
        | DataType::VariantLit
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::String
        | DataType::Bool
        | DataType::FixedTuple(_) => internal_column_tokens(field, string_intern),
    }
}

/// Returns one method per field of `variant`, which reads that field out
/// of a value that is the variant. A rule's pattern calls it on the rows
/// its test of the variant kept, so any other value is a planning bug.
/// The methods are the generated dataflow's, hidden from a host's docs.
fn variant_field_reads(adt: &AdtType, variant: &Variant, string_intern: bool) -> Vec<TokenStream> {
    let ident = format_ident!("{}", variant.name());
    let arity = variant.fields().len();
    // A type's only variant is every value's, and a `_` arm after it is
    // one no value reaches.
    let other = (adt.variants().len() > 1).then(|| {
        let message = format!("a `{}` that is no `{}`", adt.name(), variant.name());
        quote! { _ => ::core::unreachable!(#message), }
    });
    let read = |(index, field): (usize, &DataType)| {
        let name = adt_field_ident(variant.name(), index);
        let field_type = field_type_tokens(field, string_intern);
        let skipped = (0..arity).map(|at| {
            if at == index {
                quote! { field }
            } else {
                quote! { _ }
            }
        });
        quote! {
            #[doc(hidden)]
            #[allow(non_snake_case)]
            pub fn #name(self) -> #field_type {
                match self {
                    Self::#ident(#(#skipped),*) => field,
                    #other
                }
            }
        }
    };
    variant.fields().iter().enumerate().map(read).collect()
}

/// Returns the name of the method that reads field `index` of the variant
/// spelled `variant`. No variant has it: a variant's name begins with no
/// `_`.
fn adt_field_ident(variant: &str, index: usize) -> Ident {
    format_ident!("_{variant}_{index}")
}

/// Returns the `match` arm that prints a value of `variant` as Souffle
/// writes one to a file: `$Top`, `$Cst(3)`, `$Pair(1, x)`.
fn variant_display(variant: &Variant, string_intern: bool) -> TokenStream {
    let ident = format_ident!("{}", variant.name());
    if variant.fields().is_empty() {
        let text = format!("${}", variant.name());
        return quote! { Self::#ident => f.write_str(#text), };
    }
    let open = format!("${}(", variant.name());
    let bindings: Vec<Ident> = (0..variant.fields().len())
        .map(|index| format_ident!("f{index}"))
        .collect();
    let typed_bindings = bindings.iter().zip(variant.fields()).enumerate();
    let writes = typed_bindings.map(|(index, (binding, field))| {
        let separator = (index > 0).then(|| quote! { f.write_str(", ")?; });
        // A symbol is a key into the interner, which holds its text.
        let write = if string_intern && field == &DataType::String {
            quote! { f.write_str(::flowlog_runtime::intern::resolve(*#binding))?; }
        } else {
            quote! { ::core::fmt::Display::fmt(#binding, f)?; }
        };
        quote! { #separator #write }
    });
    quote! {
        Self::#ident(#(#bindings),*) => {
            f.write_str(#open)?;
            #(#writes)*
            f.write_str(")")
        }
    }
}

/// Returns the path of `adt`'s enum, from a module with the generated
/// `adt` module in scope.
pub(crate) fn adt_type_tokens(adt: &AdtType) -> TokenStream {
    let name = format_ident!("{}", adt.name());
    quote! { adt::#name }
}

/// Returns the path of `adt`'s variant spelled `variant`, from a module
/// with the generated `adt` module in scope: the value itself when the
/// variant has no fields, and otherwise the function that builds a value
/// from them.
pub(crate) fn adt_variant_tokens(adt: &AdtType, variant: &str) -> TokenStream {
    let name = format_ident!("{}", adt.name());
    let variant = format_ident!("{variant}");
    quote! { adt::#name::#variant }
}

/// Returns the test that `value`, a value of `adt`, is the variant
/// spelled `variant`, which has fields.
pub(crate) fn adt_is_variant_tokens(
    adt: &AdtType,
    variant: &str,
    value: &TokenStream,
) -> TokenStream {
    let path = adt_variant_tokens(adt, variant);
    quote! { ::core::matches!(#value, #path(..)) }
}

/// Returns field `index` of `value`, a value of an algebraic data type
/// that is the variant spelled `variant`.
pub(crate) fn adt_field_tokens(variant: &str, index: usize, value: &TokenStream) -> TokenStream {
    let read = adt_field_ident(variant, index);
    quote! { #value.#read() }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use quote::quote;
    use rstest::rstest;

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
                    match self {
                        Self::Neg => f.write_str("$Neg"),
                        Self::Pos => f.write_str("$Pos"),
                    }
                }
            }
        };
        let types = gen_adt_types(&program, false).expect("one type");
        assert_eq!(types.to_string(), expected.to_string());
    }

    /// The enum generated for the one type `types` declares last, as text.
    fn last_enum(types: &str, string_intern: bool) -> String {
        let program = program(types);
        let adt = *program.adts().last().expect("a type");
        gen_adt(adt, string_intern).to_string()
    }

    /// A field is stored as a column of its type is, a value prints its
    /// fields in parentheses, and a method reads each field out of it.
    /// Only a variant without fields is a value its name alone spells.
    #[test]
    fn a_variant_with_fields_holds_them_by_position() {
        let types = ".type Sign = Neg {} | Pos {}\n\
                     .type Val = Top {} | Num { f: f32, s: Sign } | Pair { a: int32, s: string }";
        let generated = last_enum(types, true);
        let declared = quote! {
            pub enum Val {
                Top,
                Num(::flowlog_runtime::ordered_float::OrderedFloat<f32>, Sign),
                Pair(i32, ::flowlog_runtime::intern::Symbol),
            }
        };
        let read = quote! {
            match variant {
                "Top" => ::core::option::Option::Some(Self::Top),
                _ => ::core::option::Option::None,
            }
        };
        let printed = quote! {
            match self {
                Self::Top => f.write_str("$Top"),
                Self::Num(f0, f1) => {
                    f.write_str("$Num(")?;
                    ::core::fmt::Display::fmt(f0, f)?;
                    f.write_str(", ")?;
                    ::core::fmt::Display::fmt(f1, f)?;
                    f.write_str(")")
                }
                Self::Pair(f0, f1) => {
                    f.write_str("$Pair(")?;
                    ::core::fmt::Display::fmt(f0, f)?;
                    f.write_str(", ")?;
                    f.write_str(::flowlog_runtime::intern::resolve(*f1))?;
                    f.write_str(")")
                }
            }
        };
        let field_read = quote! {
            #[doc(hidden)]
            #[allow(non_snake_case)]
            pub fn _Pair_1(self) -> ::flowlog_runtime::intern::Symbol {
                match self {
                    Self::Pair(_, field) => field,
                    _ => ::core::unreachable!("a `Val` that is no `Pair`"),
                }
            }
        };
        for part in [declared, read, printed, field_read] {
            let part = part.to_string();
            assert!(generated.contains(&part), "no `{part}` in `{generated}`");
        }
    }

    /// A `String` is cloned, so a type that holds one, in a field of its
    /// own or of a type it holds, is not `Copy`.
    // Cases: the types, whether strings are interned, whether the last
    // type is `Copy`.
    #[rstest]
    #[case::a_string(".type Val = Cst { s: string }", false, false)]
    #[case::an_interned_string(".type Val = Cst { s: string }", true, true)]
    #[case::a_number(".type Val = Cst { n: int32 }", false, true)]
    #[case::a_string_in_a_field(
        ".type Val = Cst { s: string }\n.type Wrap = W { inner: Val }",
        false,
        false
    )]
    fn an_adt_is_copy_unless_it_holds_a_string(
        #[case] types: &str,
        #[case] string_intern: bool,
        #[case] copy: bool,
    ) {
        let derives_copy = last_enum(types, string_intern).contains("Clone , Copy ,");
        assert_eq!(derives_copy, copy);
    }

    /// Every value of a type with one variant is that variant, so its
    /// field reads have no arm for another.
    #[test]
    fn the_only_variant_reads_its_field_of_every_value() {
        let expected = quote! {
            impl Wrap {
                #[doc(hidden)]
                #[allow(non_snake_case)]
                pub fn _W_0(self) -> i32 {
                    match self {
                        Self::W(field) => field,
                    }
                }
            }
        };
        let generated = last_enum(".type Wrap = W { n: int32 }", false);
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    #[test]
    fn a_program_without_an_adt_has_no_types() {
        let program = program(".type Id <: int32");
        assert!(gen_adt_types(&program, false).is_none());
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
