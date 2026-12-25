//! Terms: a rule's arguments (variables, constants, arithmetic, built-in and
//! UDF calls) as Rust expressions, shared by the projections, comparisons,
//! and constraints above.

use proc_macro2::TokenStream;
use quote::quote;

pub(crate) mod arithmetic;
pub(crate) mod builtin;
pub(crate) mod constant;
pub(crate) mod udf;

/// Returns a string operand as a `&str`, resolving an interned key.
pub(super) fn as_str(operand: &TokenStream, string_intern: bool) -> TokenStream {
    if string_intern {
        quote! { ::flowlog_runtime::intern::resolve(#operand) }
    } else {
        quote! { #operand.as_str() }
    }
}

/// A variable as its closure binds it, which a term reads as an owned
/// value or, when it only borrows it, in place.
struct Binding {
    /// The binding: a row pattern's field, or a field of `k`, `v`, `lv`,
    /// or `rv`.
    tokens: TokenStream,
    /// Whether the variable's column is `Copy`.
    is_copy: bool,
}

impl Binding {
    /// Returns the variable as an owned value: the binding itself for a
    /// `Copy` column, its clone otherwise.
    fn value(self) -> TokenStream {
        let Self { tokens, is_copy } = self;
        if is_copy {
            tokens
        } else {
            quote! { #tokens.clone() }
        }
    }

    /// Returns the binding itself, for a term that only borrows the
    /// variable, as `&str` and `format!` do: a clone would be wasted work.
    fn in_place(self) -> TokenStream {
        self.tokens
    }
}
