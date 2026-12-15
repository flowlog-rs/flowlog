//! Constants: a literal as the Rust token of its column type, shared by
//! terms, constraints, and inline facts.

use std::any::type_name;
use std::str::FromStr;

use flowlog_parser::Constant;
use flowlog_parser::DataType;
use proc_macro2::Literal;
use proc_macro2::TokenStream;
use quote::ToTokens;
use quote::quote;

use crate::CodegenError;
use crate::adt::adt_variant_tokens;
use crate::ty::data::Strings;

/// Returns the Rust expression for one constant, parsed from its spelling
/// at its pinned type. A number carries its type's suffix, so it keeps its
/// width where nothing else fixes it (an unsuffixed `bshl(1, 31)` computes
/// in `i32`); a float is wrapped in `OrderedFloat`; a string is held as
/// `strings` holds it, a shared one borrowing the literal's text.
///
/// A variant constant is its type's enum value in the generated `adt`
/// module.
///
/// Returns an internal error for an unpinned literal family, a tuple, or a
/// spelling that does not parse at its type: the typechecker pins every
/// literal to a scalar type its spelling fits, and the parser gives every
/// variant constant its type.
pub(crate) fn const_to_token(
    constant: &Constant,
    strings: Strings,
) -> Result<TokenStream, CodegenError> {
    let text = constant.text();
    Ok(match constant.ty() {
        DataType::Int8 => Literal::i8_suffixed(parse(constant)?).into_token_stream(),
        DataType::Int16 => Literal::i16_suffixed(parse(constant)?).into_token_stream(),
        DataType::Int32 => Literal::i32_suffixed(parse(constant)?).into_token_stream(),
        DataType::Int64 => Literal::i64_suffixed(parse(constant)?).into_token_stream(),
        DataType::UInt8 => Literal::u8_suffixed(parse(constant)?).into_token_stream(),
        DataType::UInt16 => Literal::u16_suffixed(parse(constant)?).into_token_stream(),
        DataType::UInt32 => Literal::u32_suffixed(parse(constant)?).into_token_stream(),
        DataType::UInt64 => Literal::u64_suffixed(parse(constant)?).into_token_stream(),
        DataType::Float32 => {
            let lit = Literal::f32_suffixed(parse(constant)?);
            quote! { ::flowlog_runtime::ordered_float::OrderedFloat(#lit) }
        }
        DataType::Float64 => {
            let lit = Literal::f64_suffixed(parse(constant)?);
            quote! { ::flowlog_runtime::ordered_float::OrderedFloat(#lit) }
        }
        DataType::String => match strings {
            Strings::Owned => quote! { #text.to_string() },
            Strings::Interned => quote! { ::flowlog_runtime::intern::intern(#text) },
            Strings::Shared => quote! { ::flowlog_runtime::lite::Text::from(#text) },
        },
        DataType::Bool => {
            let b = bool_value(constant).ok_or_else(|| {
                CodegenError::internal(format!(
                    "boolean constant `{text}` is neither `True` nor `False`"
                ))
            })?;
            quote! { #b }
        }
        DataType::IntLit | DataType::FloatLit => {
            return Err(CodegenError::internal(format!(
                "polymorphic literal {constant:?} reached codegen; \
                 typechecker should have pinned it"
            )));
        }
        DataType::FixedTuple(_) => {
            return Err(CodegenError::internal(format!(
                "tuple-typed constant `{text}` cannot appear as a literal"
            )));
        }
        DataType::Adt(adt) => adt_variant_tokens(adt, text),
        DataType::VariantLit => {
            return Err(CodegenError::internal(format!(
                "variant constant `{text}` reached codegen without its type; \
                 the parser should have looked its variant up"
            )));
        }
    })
}

/// Returns a `bool` constant's value; `None` for a constant of another type
/// or with text that is neither `True` nor `False`.
pub(crate) fn bool_value(constant: &Constant) -> Option<bool> {
    match (constant.ty(), constant.text()) {
        (DataType::Bool, "True") => Some(true),
        (DataType::Bool, "False") => Some(false),
        _ => None,
    }
}

/// Returns a constant's spelling parsed as `T`.
fn parse<T: FromStr>(constant: &Constant) -> Result<T, CodegenError> {
    let text = constant.text();
    text.parse().map_err(|_| {
        CodegenError::internal(format!(
            "constant `{text}` does not parse as {}",
            type_name::<T>()
        ))
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;

    // Cases: type, spelling, strings, expression.
    #[rstest]
    #[case::int(DataType::Int32, "7", Strings::Owned, quote! { 7i32 })]
    #[case::negative_int(DataType::Int64, "-7", Strings::Owned, quote! { -7i64 })]
    #[case::unsigned(DataType::UInt8, "255", Strings::Owned, quote! { 255u8 })]
    #[case::float(DataType::Float64, "1.5", Strings::Owned, quote! { ::flowlog_runtime::ordered_float::OrderedFloat(1.5f64) })]
    #[case::whole_float(DataType::Float32, "2", Strings::Owned, quote! { ::flowlog_runtime::ordered_float::OrderedFloat(2f32) })]
    #[case::string(DataType::String, "a", Strings::Owned, quote! { "a".to_string() })]
    #[case::interned_string(
        DataType::String,
        "a",
        Strings::Interned,
        quote! { ::flowlog_runtime::intern::intern("a") }
    )]
    #[case::shared_string(
        DataType::String,
        "a",
        Strings::Shared,
        quote! { ::flowlog_runtime::lite::Text::from("a") }
    )]
    #[case::true_bool(DataType::Bool, "True", Strings::Owned, quote! { true })]
    #[case::false_bool(DataType::Bool, "False", Strings::Owned, quote! { false })]
    fn a_constant_lowers_to_its_typed_literal(
        #[case] ty: DataType,
        #[case] text: &str,
        #[case] strings: Strings,
        #[case] expected: TokenStream,
    ) {
        let token = const_to_token(&Constant::new(ty, text), strings).expect("pinned");
        assert_eq!(token.to_string(), expected.to_string());
    }

    #[test]
    fn a_variant_constant_lowers_to_its_enum_value() {
        let source = ".type Sign = Neg {} | Pos {}\n.decl R(s: Sign)\nR($Pos()).\n.output R\n";
        let sign = codegen(source).program.relations()[0].data_type().remove(0);
        let token = const_to_token(&Constant::new(sign, "Pos"), Strings::Owned).expect("typed");
        assert_eq!(token.to_string(), quote! { adt::Sign::Pos }.to_string());
    }
}
