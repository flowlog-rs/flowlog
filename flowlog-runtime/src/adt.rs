//! Columns of an algebraic data type.
//!
//! Generated code declares one Rust enum per `.type` with variants and
//! implements [`Adt`] for it. Output writes such a column through the
//! trait, as `$` and the variant's name, which is how Souffle prints one.

/// A column type generated from an algebraic data type.
///
/// The enum's own derived order compares variants in declaration order.
/// It keeps rows sorted in an arrangement and is no order of the program:
/// `<` is not defined on these values.
pub trait Adt: Copy + Ord + 'static {
    /// The value's variant, spelled as the program declares it.
    #[must_use]
    fn variant(&self) -> &'static str;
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
impl Adt for Sign {
    fn variant(&self) -> &'static str {
        match self {
            Self::Neg => "Neg",
            Self::Zer => "Zer",
            Self::Pos => "Pos",
        }
    }
}
