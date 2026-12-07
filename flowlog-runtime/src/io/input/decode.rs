//! Decoding source rows for dataflow input.
//!
//! [`Decode`] is the contract of a row's type, and [`Decoder`] that of a
//! relation, whose rows' type may not say what they hold. [`text`] parses
//! text rows through [`DecodeCell`](text::DecodeCell), while [`typed`]
//! converts typed rows through [`DecodeField`](typed::DecodeField).

#[cfg(feature = "sqlite")]
pub mod sqlite;
pub mod text;
pub mod typed;

use crate::error::RuntimeError;
use crate::io::Relation;

// =============================================================================
// Decode
// =============================================================================

/// Converts source rows into values for dataflow input.
pub trait Decode<Src: ?Sized>: Sized {
    /// Return an error when any part of the row cannot be decoded.
    fn decode(src: &Src) -> Result<Self, RuntimeError>;
}

// =============================================================================
// Decoder
// =============================================================================

/// A relation whose rows decode from `Src`.
// A bound on the relation, where `R::Tuple: Decode<Src>` would do for every
// relation of tuples. A `dynamic::Row` is one type whatever relation holds
// it, so the kinds of its cells are data, and only its relation has them.
// Passing them to `Decode::decode`, as a parameter or on the source row,
// would hand every tuple's decoder something it ignores. Asking the
// relation costs this second trait, and a text reader that takes its
// decoder as a value where its row type alone would name one.
pub trait Decoder<Src>: Relation {
    /// Returns the row `src` holds, or an error when any part of it cannot
    /// be decoded.
    fn decode(&self, src: &Src) -> Result<Self::Tuple, RuntimeError>;
}

/// A relation of tuples decodes a row as its tuple's [`Decode`] does.
impl<Src, R: Relation> Decoder<Src> for R
where
    R::Tuple: Decode<Src>,
{
    #[inline]
    fn decode(&self, src: &Src) -> Result<R::Tuple, RuntimeError> {
        R::Tuple::decode(src)
    }
}
