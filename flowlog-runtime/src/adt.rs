//! Columns of an algebraic data type.
//!
//! Generated code declares one Rust enum per `.type` with variants and
//! implements [`Adt`] for it. Output writes such a column as the enum
//! displays it, which is how Souffle prints one: `$` and the variant's
//! name, then its fields in parentheses if it has any. Input reads a
//! value without fields back from that text.

use std::cmp::Ordering;
use std::fmt::Display;

#[cfg(test)]
use crate::intern::Symbol;
#[cfg(test)]
use crate::intern::resolve;

/// A column type generated from an algebraic data type.
///
/// [`Display`] prints a value as output writes it: `$Top`, `$Cst(3)`,
/// `$Pair(1, x)`, a string field as its text alone. The alternate form,
/// `{:#}`, is one text for each value: it quotes and escapes each string
/// field, `$Pair(1, "x")`, so that no two values print alike, and writes
/// a float field's zero without its sign, as the two zeros are equal.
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

    /// Compares `self` with `other` in the order a choice and an ordered
    /// output rank values by: variants in declaration order, then fields
    /// in turn, a string by its text. The derived order is that one
    /// unless a field is an interned string, whose key orders by when the
    /// string was first interned; a type that holds one overrides this.
    #[must_use]
    fn value_cmp(&self, other: &Self) -> Ordering {
        self.cmp(other)
    }
}

/// A value ordered by [`Adt::value_cmp`], for a sort key that holds one.
#[derive(Debug, Clone, Copy)]
pub struct ByValue<'value, A>(pub &'value A);

impl<A: Adt> PartialEq for ByValue<'_, A> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<A: Adt> Eq for ByValue<'_, A> {}

impl<A: Adt> PartialOrd for ByValue<'_, A> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<A: Adt> Ord for ByValue<'_, A> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.value_cmp(other.0)
    }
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

/// The enum generated code would declare for
/// `.type Tag = Named { s: symbol }` when strings are interned, for this
/// crate's tests.
#[cfg(test)]
#[derive(
    Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, serde::Serialize, serde::Deserialize,
)]
pub(crate) enum Tag {
    Named(Symbol),
}

#[cfg(test)]
impl std::fmt::Display for Tag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self::Named(name) = self;
        f.write_str("$Named(")?;
        if f.alternate() {
            std::fmt::Debug::fmt(resolve(*name), f)?;
        } else {
            f.write_str(resolve(*name))?;
        }
        f.write_str(")")
    }
}

#[cfg(test)]
impl Adt for Tag {
    const NAME: &'static str = "Tag";

    fn from_variant(_: &str) -> Option<Self> {
        None
    }

    fn value_cmp(&self, other: &Self) -> Ordering {
        let (Self::Named(ours), Self::Named(theirs)) = (self, other);
        resolve(*ours).cmp(resolve(*theirs))
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::intern::intern;

    #[test]
    fn a_type_that_overrides_nothing_is_in_its_derived_order() {
        assert_eq!(Adt::value_cmp(&Sign::Neg, &Sign::Pos), Ordering::Less);
        assert_eq!(Adt::value_cmp(&Sign::Pos, &Sign::Pos), Ordering::Equal);
    }

    /// A key orders by when its string was interned, so the derived order
    /// puts the string interned first before the other.
    #[test]
    fn by_value_orders_an_interned_string_by_its_text() {
        let interned_first = Tag::Named(intern("by_value: b"));
        let interned_second = Tag::Named(intern("by_value: a"));
        assert!(interned_first < interned_second);
        assert!(ByValue(&interned_second) < ByValue(&interned_first));
        assert_eq!(ByValue(&interned_first), ByValue(&interned_first));
    }
}
