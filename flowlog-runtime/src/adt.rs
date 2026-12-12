//! Columns of an algebraic data type.
//!
//! Generated code declares one Rust enum per `.type` with variants and
//! implements [`Adt`] for it. Output writes such a column as the enum
//! displays it, which is how Souffle prints one: `$` and the variant's
//! name, then its fields in parentheses if it has any. Input reads a
//! value without fields back from that text.

use std::fmt::Display;

/// A column type generated from an algebraic data type.
///
/// [`Display`] prints a value as output writes it: `$Top`, `$Cst(3)`,
/// `$Pair(1, x)`, a string field as its text alone.
///
/// The enum's own derived order compares variants in declaration order.
/// It keeps rows sorted in an arrangement and is no order of the program:
/// `<` is not defined on these values.
pub trait Adt: Clone + Ord + Display + 'static {
    /// The type's name, spelled as the program declares it.
    const NAME: &'static str;

    /// The value of the variant spelled `variant`, or `None` if the type
    /// declares no variant of that name without fields.
    #[must_use]
    fn from_variant(variant: &str) -> Option<Self>;
}

// =============================================================================
// Test support
// =============================================================================

/// The enum generated code would declare for
/// `.type Sign = Neg {} | Zer {} | Pos {}`, for this crate's tests.
#[cfg(test)]
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, serde::Serialize, serde::Deserialize,
)]
pub(crate) enum Sign {
    Neg,
    Zer,
    Pos,
}

#[cfg(test)]
impl std::fmt::Display for Sign {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Neg => "$Neg",
            Self::Zer => "$Zer",
            Self::Pos => "$Pos",
        })
    }
}

#[cfg(test)]
impl Adt for Sign {
    const NAME: &'static str = "Sign";

    fn from_variant(variant: &str) -> Option<Self> {
        match variant {
            "Neg" => Some(Self::Neg),
            "Zer" => Some(Self::Zer),
            "Pos" => Some(Self::Pos),
            _ => None,
        }
    }
}
