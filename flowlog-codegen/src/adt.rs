//! Algebraic data types as Rust enums.
//!
//! Each `.type` with variants becomes one enum of the generated `adt`
//! module, the type and its variants named as the program names them, so
//! that code outside the generated crate can name them too. The parser
//! refuses a name Rust reserves, so every name is an identifier as it
//! stands. A variant's fields are its enum variant's, by position and in
//! the type a column of the field's type is stored as: a float is an
//! `OrderedFloat`, and a string a `Symbol` when strings are interned. A
//! field of a recursive type that holds a value of the type's own cycle
//! is an `Arc` of it, as an enum cannot hold itself in place. A hidden
//! method per field reads it out of a value, for a rule's patterns.
//! [`gen_adt_types`] emits the module's items; [`adt_type_tokens`] and
//! [`adt_variant_tokens`] name a type and one of its variants from any
//! module that has `adt` in scope, and [`adt_value_tokens`] builds a
//! value of a variant with fields.

use std::collections::BTreeMap;
use std::sync::Arc;

use flowlog_parser::AdtType;
use flowlog_parser::DataType;
use flowlog_parser::Program;
use flowlog_parser::Variant;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use crate::CodegenError;
use crate::ty::data::column_is_copy;
use crate::ty::data::internal_column_tokens;

/// Returns the items of the generated `adt` module: one enum per algebraic
/// data type `program` declares, in the order of their names, each with its
/// `::flowlog_runtime::adt::Adt` impl and the `Display` that trait asks
/// for. `None` when the program declares none, so that no empty module is
/// emitted. `string_intern` says whether a string field is stored as a
/// `Symbol`.
#[must_use]
pub fn gen_adt_types(program: &Program, string_intern: bool) -> Option<TokenStream> {
    let adt_decls = program.adts();
    if adt_decls.is_empty() {
        return None;
    }
    let enums = adt_decls
        .values()
        .map(|adt| gen_adt(adt_decls, adt, string_intern));
    Some(quote! { #(#enums)* })
}

/// Returns the enum for `adt`, one of the types in `adt_decls`, with its
/// `Adt` and `Display` impls.
fn gen_adt(
    adt_decls: &BTreeMap<Arc<str>, Arc<AdtType>>,
    adt: &AdtType,
    string_intern: bool,
) -> TokenStream {
    let type_name = adt.name();
    let type_ident = format_ident!("{type_name}");
    let variants = adt.variants();
    let declarations = variants
        .iter()
        .map(|variant| variant_declaration(adt, variant, string_intern));
    let displays = variants
        .iter()
        .map(|variant| variant_display(variant, string_intern));
    let read_variants = variants.iter().map(|variant| variant_read(adt, variant));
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
    let value_cmp = string_intern
        .then(|| gen_value_cmp(adt_decls, adt))
        .flatten();
    // A type that holds a `String` or an `Arc` is cloned where every
    // other is copied.
    let mut fields = variants.iter().flat_map(Variant::fields);
    let copy = fields
        .all(|field| column_is_copy(adt_decls, field, string_intern))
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

            fn read_variant<'a>(
                variant: &str,
                text: &'a str,
            ) -> ::core::option::Option<(Self, &'a str)> {
                match variant {
                    #(#read_variants)*
                    _ => ::core::option::Option::None,
                }
            }

            #value_cmp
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

/// Returns the enum variant that `variant`, a variant of `adt`, declares:
/// its name, and the stored type of each field it has.
fn variant_declaration(adt: &AdtType, variant: &Variant, string_intern: bool) -> TokenStream {
    let ident = format_ident!("{}", variant.name());
    if variant.fields().is_empty() {
        return quote! { #ident };
    }
    let fields = variant
        .fields()
        .iter()
        .map(|field| field_type_tokens(adt, field, string_intern));
    quote! { #ident(#(#fields),*) }
}

/// Returns the stored type of a field of `adt`, as the `adt` module
/// itself names it: a type of `adt`'s own cycle in an `Arc`.
// A row derived from a recursive value holds it: a rule that puts one
// more element on a list makes a row that holds the list. An `Arc`
// shares the list among those rows, where a `Box` copies it into each,
// at the cost of a reference count on each node, which every worker
// that clones the value writes. Measured on one worker: lists of up to
// 3,000 elements, each one element longer than the last, took 0.7
// billion instructions and 7 MB shared against 16.7 billion and 284 MB
// copied, and 200,000 trees of six nodes took 11.6 billion and 319 MB
// against 19.1 billion and 649 MB.
fn field_type_tokens(adt: &AdtType, field: &DataType, string_intern: bool) -> TokenStream {
    let held = held_type_tokens(field, string_intern);
    if adt.recurs_in(field) {
        quote! { ::std::sync::Arc<#held> }
    } else {
        held
    }
}

/// Returns the type of the value a variant's field holds, as the `adt`
/// module itself names it: another algebraic data type is its sibling
/// there.
fn held_type_tokens(field: &DataType, string_intern: bool) -> TokenStream {
    match field {
        DataType::Adt(name) => {
            let ident = format_ident!("{name}");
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

/// Returns the override of `Adt::value_cmp` for `adt` when strings are
/// interned, which compares an interned string by its text where the
/// derived order would compare the strings' keys. `None` if no variant
/// holds a string: the derived order is then the one. `adt_decls` holds
/// the declaration of `adt` and of the types its fields hold.
fn gen_value_cmp(
    adt_decls: &BTreeMap<Arc<str>, Arc<AdtType>>,
    adt: &AdtType,
) -> Option<TokenStream> {
    let variants = adt.variants().iter();
    let compare = variants.filter_map(|variant| variant_value_cmp(adt_decls, adt, variant));
    let arms: Vec<TokenStream> = compare.collect();
    if arms.is_empty() {
        return None;
    }
    // Two values of different variants, or of a variant without a string,
    // are in the derived order. A type's only variant leaves no such pair.
    let derived =
        (adt.variants().len() > 1).then(|| quote! { _ => ::core::cmp::Ord::cmp(self, other), });
    // A type whose only variant begins with the type itself has no value,
    // and its comparison begins with a call of itself whatever it is
    // given, which rustc warns of. The declaration causes that, so the
    // lint is allowed on the comparison of such a type alone.
    let always_recurs = match adt.variants() {
        [only] => only.fields().first() == Some(&adt.data_type()),
        _ => false,
    };
    let allow = always_recurs.then(|| quote! { #[allow(unconditional_recursion)] });
    Some(quote! {
        #allow
        fn value_cmp(&self, other: &Self) -> ::core::cmp::Ordering {
            match (self, other) {
                #(#arms)*
                #derived
            }
        }
    })
}

/// Returns the `match` arm of `Adt::value_cmp` that compares two values of
/// `variant`, a variant of `adt`, when strings are interned: their fields
/// in turn, an interned string by its text. `None` if `variant` holds no
/// string, in a field of its own or of a type it holds, which
/// `adt_decls` holds the declaration of.
fn variant_value_cmp(
    adt_decls: &BTreeMap<Arc<str>, Arc<AdtType>>,
    adt: &AdtType,
    variant: &Variant,
) -> Option<TokenStream> {
    let holds_string = |field: &DataType| {
        field.any_scalar(adt_decls, &|scalar| matches!(scalar, DataType::String))
    };
    if !variant.fields().iter().any(holds_string) {
        return None;
    }
    let ident = format_ident!("{}", variant.name());
    let arity = variant.fields().len();
    let ours: Vec<Ident> = (0..arity).map(|index| format_ident!("a{index}")).collect();
    let theirs: Vec<Ident> = (0..arity).map(|index| format_ident!("b{index}")).collect();
    let pairs = ours.iter().zip(&theirs).zip(variant.fields());
    let mut fields = pairs.map(|((a, b), field)| {
        if field == &DataType::String {
            quote! {
                ::core::cmp::Ord::cmp(
                    ::flowlog_runtime::intern::resolve(*#a),
                    ::flowlog_runtime::intern::resolve(*#b),
                )
            }
        } else if holds_string(field) {
            if adt.recurs_in(field) {
                // The values are in the `Arc` each side borrows.
                quote! { ::flowlog_runtime::adt::Adt::value_cmp(&**#a, &**#b) }
            } else {
                quote! { ::flowlog_runtime::adt::Adt::value_cmp(#a, #b) }
            }
        } else {
            quote! { ::core::cmp::Ord::cmp(#a, #b) }
        }
    });
    let first = fields.next()?;
    let rest = fields.map(|field| quote! { .then_with(|| #field) });
    Some(quote! {
        (Self::#ident(#(#ours),*), Self::#ident(#(#theirs),*)) => #first #(#rest)*,
    })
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
        let held_type = held_type_tokens(field, string_intern);
        let skipped = (0..arity).map(|at| {
            if at == index {
                quote! { field }
            } else {
                quote! { _ }
            }
        });
        // Other rows may hold the same `Arc`: the read takes the value
        // out of it as its last holder, and clones the value if not.
        let held = if adt.recurs_in(field) {
            quote! { ::std::sync::Arc::unwrap_or_clone(field) }
        } else {
            quote! { field }
        };
        quote! {
            #[doc(hidden)]
            #[allow(non_snake_case)]
            pub fn #name(self) -> #held_type {
                match self {
                    Self::#ident(#(#skipped),*) => #held,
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

/// Returns the `match` arm that reads a value of `variant`, a variant of
/// `adt`, from the text after its name: each field in turn between `(`
/// and `)`, with a `,` before each but the first, and whitespace allowed
/// before each of the three. It reads the alternate form
/// [`variant_display`] writes, and the plain form but where a string
/// does not read back: `flowlog_runtime::adt::Adt::from_text` says which.
fn variant_read(adt: &AdtType, variant: &Variant) -> TokenStream {
    let name = variant.name();
    let ident = format_ident!("{name}");
    if variant.fields().is_empty() {
        return quote! { #name => ::core::option::Option::Some((Self::#ident, text)), };
    }
    let bindings: Vec<Ident> = (0..variant.fields().len())
        .map(|index| format_ident!("f{index}"))
        .collect();
    let reads = bindings.iter().enumerate().map(|(index, binding)| {
        let before = if index == 0 { '(' } else { ',' };
        quote! {
            let text = text.trim_start().strip_prefix(#before)?;
            let (#binding, text) = ::flowlog_runtime::adt::ReadField::read_field(text)?;
        }
    });
    let held = bindings
        .iter()
        .zip(variant.fields())
        .map(|(binding, field)| {
            if adt.recurs_in(field) {
                quote! { ::std::sync::Arc::new(#binding) }
            } else {
                quote! { #binding }
            }
        });
    quote! {
        #name => {
            #(#reads)*
            let text = text.trim_start().strip_prefix(')')?;
            ::core::option::Option::Some((Self::#ident(#(#held),*), text))
        }
    }
}

/// Returns the `match` arm that prints a value of `variant` as Souffle
/// writes one to a file: `$Top`, `$Cst(3)`, `$Pair(1, x)`, and in the
/// alternate form with each string quoted, `$Pair(1, "x")`, and each
/// float's zero without its sign.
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
        let write = if field == &DataType::String {
            // A symbol is a key into the interner, which holds its text.
            let text = if string_intern {
                quote! { ::flowlog_runtime::intern::resolve(*#binding) }
            } else {
                quote! { #binding.as_str() }
            };
            // The alternate form tells where each string ends.
            quote! {
                if f.alternate() {
                    ::core::fmt::Debug::fmt(#text, f)?;
                } else {
                    f.write_str(#text)?;
                }
            }
        } else if matches!(field, DataType::Float32 | DataType::Float64) {
            // The two zeros are one value, so the alternate form spells
            // both `0`.
            quote! {
                if f.alternate() && #binding.0 == 0.0 {
                    f.write_str("0")?;
                } else {
                    ::core::fmt::Display::fmt(#binding, f)?;
                }
            }
        } else {
            // A field of another algebraic data type prints in the form
            // `f` asks for.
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

/// Returns the path of the enum of the algebraic data type named `adt`,
/// from a module with the generated `adt` module in scope.
pub(crate) fn adt_type_tokens(adt: &str) -> TokenStream {
    let name = format_ident!("{adt}");
    quote! { adt::#name }
}

/// Returns the path of the variant spelled `variant` of the algebraic
/// data type named `adt`, from a module with the generated `adt` module
/// in scope: the value itself when the variant has no fields, and
/// otherwise the function that builds a value from them.
pub(crate) fn adt_variant_tokens(adt: &str, variant: &str) -> TokenStream {
    let name = format_ident!("{adt}");
    let variant = format_ident!("{variant}");
    quote! { adt::#name::#variant }
}

/// Returns the value of `adt`'s variant spelled `variant` whose fields
/// hold `args`, one per field in declaration order. A field that is an
/// `Arc` gets its argument in one.
///
/// # Errors
///
/// Returns an internal error if `adt` declares no such variant, or one
/// of another number of fields: the type check lets neither through.
pub(crate) fn adt_value_tokens(
    adt: &AdtType,
    variant: &str,
    args: &[TokenStream],
) -> Result<TokenStream, CodegenError> {
    let name = adt.name();
    let Some(declared) = adt.variant(variant) else {
        let detail = format!("`{name}` declares no variant `{variant}`");
        return Err(CodegenError::internal(detail));
    };
    let fields = declared.fields();
    if args.len() != fields.len() {
        let detail = format!(
            "`{variant}` of `{name}` has {} fields and is given {} arguments",
            fields.len(),
            args.len()
        );
        return Err(CodegenError::internal(detail));
    }
    let build = adt_variant_tokens(name, variant);
    let held = args.iter().zip(fields).map(|(arg, field)| {
        if adt.recurs_in(field) {
            quote! { ::std::sync::Arc::new(#arg) }
        } else {
            arg.clone()
        }
    });
    Ok(quote! { #build(#(#held),*) })
}

/// Returns the test that `value`, a value of the algebraic data type
/// named `adt`, is the variant spelled `variant`, which has fields.
pub(crate) fn adt_is_variant_tokens(adt: &str, variant: &str, value: &TokenStream) -> TokenStream {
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

                fn read_variant<'a>(
                    variant: &str,
                    text: &'a str,
                ) -> ::core::option::Option<(Self, &'a str)> {
                    match variant {
                        "Neg" => ::core::option::Option::Some((Self::Neg, text)),
                        "Pos" => ::core::option::Option::Some((Self::Pos, text)),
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
        let adt_decls = program.adts();
        // The declarations are held by name, so the last one written is
        // read off the source.
        let last = types.rsplit(".type ").next().expect("a type");
        let name = last.split(' ').next().expect("a name");
        gen_adt(adt_decls, &adt_decls[name], string_intern).to_string()
    }

    /// A field is stored as a column of its type is, a value prints its
    /// fields in parentheses, in the alternate form a string quoted and a
    /// float's zero without its sign, a method reads each field out of it,
    /// and it is read back from its name and then each field in turn.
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
            "Top" => ::core::option::Option::Some((Self::Top, text)),
            "Num" => {
                let text = text.trim_start().strip_prefix('(')?;
                let (f0, text) = ::flowlog_runtime::adt::ReadField::read_field(text)?;
                let text = text.trim_start().strip_prefix(',')?;
                let (f1, text) = ::flowlog_runtime::adt::ReadField::read_field(text)?;
                let text = text.trim_start().strip_prefix(')')?;
                ::core::option::Option::Some((Self::Num(f0, f1), text))
            }
        };
        let printed = quote! {
            match self {
                Self::Top => f.write_str("$Top"),
                Self::Num(f0, f1) => {
                    f.write_str("$Num(")?;
                    if f.alternate() && f0.0 == 0.0 {
                        f.write_str("0")?;
                    } else {
                        ::core::fmt::Display::fmt(f0, f)?;
                    }
                    f.write_str(", ")?;
                    ::core::fmt::Display::fmt(f1, f)?;
                    f.write_str(")")
                }
                Self::Pair(f0, f1) => {
                    f.write_str("$Pair(")?;
                    ::core::fmt::Display::fmt(f0, f)?;
                    f.write_str(", ")?;
                    if f.alternate() {
                        ::core::fmt::Debug::fmt(::flowlog_runtime::intern::resolve(*f1), f)?;
                    } else {
                        f.write_str(::flowlog_runtime::intern::resolve(*f1))?;
                    }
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

    /// A `String` is cloned, and so is the `Arc` a recursive type holds
    /// its own in, so a type that holds either, in a field of its own or
    /// of a type it holds, is not `Copy`.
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
    #[case::its_own_type(".type List = Nil {} | Cons { head: int32, tail: List }", true, false)]
    #[case::a_recursive_type_in_a_field(
        ".type List = Nil {} | Cons { head: int32, tail: List }\n.type Wrap = W { inner: List }",
        true,
        false
    )]
    fn an_adt_is_copy_unless_it_holds_a_string_or_a_recursive_type(
        #[case] types: &str,
        #[case] string_intern: bool,
        #[case] copy: bool,
    ) {
        let derives_copy = last_enum(types, string_intern).contains("Clone , Copy ,");
        assert_eq!(derives_copy, copy);
    }

    /// The derived order is a program's unless an interned string is
    /// compared, so only then is `value_cmp` overridden, through a field
    /// of another type too, and of a type of its own cycle through the
    /// `Arc` that holds it. Values the override has no arm for stay in
    /// the derived order, and a type's only variant leaves none.
    // Cases: the types, whether strings are interned, the override.
    #[rstest]
    #[case::a_string_not_interned(".type Val = Cst { s: string }", false, None)]
    #[case::no_string(".type Val = Cst { n: int32 }", true, None)]
    #[case::the_only_variant(
        ".type Val = Cst { s: string }",
        true,
        Some(quote! {
            match (self, other) {
                (Self::Cst(a0), Self::Cst(b0)) => ::core::cmp::Ord::cmp(
                    ::flowlog_runtime::intern::resolve(*a0),
                    ::flowlog_runtime::intern::resolve(*b0),
                ),
            }
        })
    )]
    #[case::a_string_after_a_number(
        ".type Val = Top {} | Pair { n: int32, s: string }",
        true,
        Some(quote! {
            match (self, other) {
                (Self::Pair(a0, a1), Self::Pair(b0, b1)) => ::core::cmp::Ord::cmp(a0, b0)
                    .then_with(|| ::core::cmp::Ord::cmp(
                        ::flowlog_runtime::intern::resolve(*a1),
                        ::flowlog_runtime::intern::resolve(*b1),
                    )),
                _ => ::core::cmp::Ord::cmp(self, other),
            }
        })
    )]
    #[case::a_string_in_a_field(
        ".type Val = Cst { s: string }\n.type Wrap = Nil {} | W { inner: Val }",
        true,
        Some(quote! {
            match (self, other) {
                (Self::W(a0), Self::W(b0)) => ::flowlog_runtime::adt::Adt::value_cmp(a0, b0),
                _ => ::core::cmp::Ord::cmp(self, other),
            }
        })
    )]
    #[case::its_own_type_without_a_string(
        ".type List = Nil {} | Cons { head: int32, tail: List }",
        true,
        None
    )]
    #[case::a_string_before_its_own_type(
        ".type List = Nil {} | Cons { head: string, tail: List }",
        true,
        Some(quote! {
            match (self, other) {
                (Self::Cons(a0, a1), Self::Cons(b0, b1)) => ::core::cmp::Ord::cmp(
                    ::flowlog_runtime::intern::resolve(*a0),
                    ::flowlog_runtime::intern::resolve(*b0),
                )
                .then_with(|| ::flowlog_runtime::adt::Adt::value_cmp(&**a1, &**b1)),
                _ => ::core::cmp::Ord::cmp(self, other),
            }
        })
    )]
    #[case::a_string_in_another_type_of_its_cycle(
        ".type Tree = Leaf { label: string } | Node { kids: Forest }\n\
         .type Forest = Empty {} | More { first: Tree, rest: Forest }",
        true,
        Some(quote! {
            match (self, other) {
                (Self::More(a0, a1), Self::More(b0, b1)) =>
                    ::flowlog_runtime::adt::Adt::value_cmp(&**a0, &**b0)
                        .then_with(|| ::flowlog_runtime::adt::Adt::value_cmp(&**a1, &**b1)),
                _ => ::core::cmp::Ord::cmp(self, other),
            }
        })
    )]
    fn an_adt_orders_an_interned_string_by_its_text(
        #[case] types: &str,
        #[case] string_intern: bool,
        #[case] expected: Option<TokenStream>,
    ) {
        let generated = last_enum(types, string_intern);
        match expected {
            Some(body) => assert!(generated.contains(&body.to_string()), "{generated}"),
            None => assert!(!generated.contains("value_cmp"), "{generated}"),
        }
    }

    /// A type whose only variant begins with the type itself has a
    /// comparison that never returns without a call of itself, and one
    /// with another variant, or with another field first, does not.
    // Cases: types, whether the lint is allowed on the comparison.
    #[rstest]
    #[case::the_only_variant_begins_with_the_type(
        ".type Loop = More { next: Loop, label: string }",
        true
    )]
    #[case::the_only_variant_holds_the_type_later(
        ".type Loop = More { label: string, next: Loop }",
        false
    )]
    #[case::another_variant(".type Names = More { rest: Names, name: string } | End {}", false)]
    fn an_adt_whose_comparison_always_recurs_allows_the_lint(
        #[case] types: &str,
        #[case] allowed: bool,
    ) {
        let generated = last_enum(types, true);
        let allow = quote! { #[allow(unconditional_recursion)] }.to_string();
        assert_eq!(generated.contains(&allow), allowed, "{generated}");
    }

    /// The variant declares such a field as an `Arc` of the type.
    #[test]
    fn a_field_of_the_type_itself_is_read_into_an_arc() {
        let expected = quote! {
            ::core::option::Option::Some((Self::Cons(f0, ::std::sync::Arc::new(f1)), text))
        };
        let generated = last_enum(
            ".type List = Nil {} | Cons { head: int32, tail: List }",
            false,
        );
        assert!(generated.contains(&expected.to_string()), "{generated}");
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

    /// `Tree` and `Forest`, which hold one another.
    const TREE_AND_FOREST: &str = ".type Tree = Leaf {} | Node { kids: Forest }\n\
         .type Forest = Empty {} | More { first: Tree, rest: Forest }";

    /// An enum cannot hold itself in place, nor a type that holds it.
    #[test]
    fn a_field_of_the_types_own_cycle_is_held_in_an_arc() {
        let generated = last_enum(TREE_AND_FOREST, false);
        let declared = quote! {
            pub enum Forest {
                Empty,
                More(::std::sync::Arc<Tree>, ::std::sync::Arc<Forest>),
            }
        };
        let declared = declared.to_string();
        assert!(generated.contains(&declared), "{generated}");
    }

    /// A rule's pattern binds the value, not the `Arc` it is stored in.
    #[test]
    fn a_read_of_a_field_held_in_an_arc_gives_the_value_out_of_it() {
        let generated = last_enum(TREE_AND_FOREST, false);
        let field_read = quote! {
            #[doc(hidden)]
            #[allow(non_snake_case)]
            pub fn _More_0(self) -> Tree {
                match self {
                    Self::More(field, _) => ::std::sync::Arc::unwrap_or_clone(field),
                    _ => ::core::unreachable!("a `Forest` that is no `More`"),
                }
            }
        };
        let field_read = field_read.to_string();
        assert!(generated.contains(&field_read), "{generated}");
    }

    /// An argument goes into its field as the field is stored: one of the
    /// type's own cycle in an `Arc`.
    #[test]
    fn a_value_holds_each_argument_as_its_field_is_stored() {
        let program = program(".type List = Nil {} | Cons { head: int32, tail: List }");
        let adt = &program.adts()["List"];
        let args = [quote! { h }, quote! { t }];
        let value = adt_value_tokens(adt, "Cons", &args).expect("`Cons` has two fields");
        let expected = quote! { adt::List::Cons(h, ::std::sync::Arc::new(t)) };
        assert_eq!(value.to_string(), expected.to_string());
    }

    /// The type check lets no such value through, so one that reaches
    /// here is a bug to report, not a program to generate.
    // Cases: the variant, how many arguments it is given.
    #[rstest]
    #[case::a_variant_its_type_does_not_declare("Snoc", 2)]
    #[case::an_argument_too_few("Cons", 1)]
    #[case::an_argument_too_many("Cons", 3)]
    fn a_value_its_variant_cannot_hold_is_an_internal_error(
        #[case] variant: &str,
        #[case] given: usize,
    ) {
        let program = program(".type List = Nil {} | Cons { head: int32, tail: List }");
        let adt = &program.adts()["List"];
        let args = vec![quote! { x }; given];
        let error = adt_value_tokens(adt, variant, &args).expect_err("no such value");
        assert!(matches!(&error, CodegenError::Internal(_)), "{error}");
    }

    #[test]
    fn a_type_and_its_value_are_named_through_the_adt_module() {
        assert_eq!(
            adt_type_tokens("Sign").to_string(),
            quote! { adt::Sign }.to_string()
        );
        assert_eq!(
            adt_variant_tokens("Sign", "Pos").to_string(),
            quote! { adt::Sign::Pos }.to_string()
        );
    }
}
