//! Terms: a rule's arguments (variables, constants, arithmetic, built-in and
//! UDF calls) as Rust expressions, shared by the projections, comparisons,
//! and constraints above.

use proc_macro2::TokenStream;
use quote::quote;

use crate::ty::data::Strings;

pub(crate) mod arithmetic;
pub(crate) mod builtin;
pub(crate) mod constant;
pub(crate) mod udf;

/// Returns a string operand as a `&str`, resolving an interned key.
pub(super) fn as_str(operand: &TokenStream, strings: Strings) -> TokenStream {
    if strings.interned() {
        quote! { ::flowlog_runtime::intern::resolve(#operand) }
    } else {
        quote! { #operand.as_str() }
    }
}

/// Returns an owned `String` expression as a string value held as
/// `strings` holds it.
pub(super) fn emit_string(owned: TokenStream, strings: Strings) -> TokenStream {
    match strings {
        Strings::Owned => owned,
        Strings::Interned => quote! { ::flowlog_runtime::intern::intern(&#owned) },
        Strings::Shared => quote! { ::flowlog_runtime::lite::Text::from(#owned) },
    }
}
