//! Columns of an algebraic data type.
//!
//! Generated code declares one Rust enum per `.type` with variants and
//! implements [`Adt`] for it. Output writes such a column as the enum
//! displays it, which is how Souffle prints one: `$` and the variant's
//! name, then its fields in parentheses if it has any. Input reads a
//! value back from that text, each field through [`ReadField`].
//!
//! A field of a recursive type that holds a value of the type's own cycle
//! is an `Arc` of it, or its [`AdtSymbol`](crate::intern::AdtSymbol) when
//! strings are interned.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt::Display;

use ordered_float::FloatCore;
use ordered_float::OrderedFloat;

use crate::intern::Symbol;
use crate::intern::intern;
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

    /// Reads the variant named `variant` from `text`, which follows that
    /// name: its fields in parentheses, each through [`ReadField`], if it
    /// has any, with the whitespace [`Self::from_text`] allows. Returns
    /// the value with the text after it, or `None` if the type has no
    /// such variant or `text` does not begin with its fields.
    #[must_use]
    fn read_variant<'a>(variant: &str, text: &'a str) -> Option<(Self, &'a str)>;

    /// The value `text` spells from end to end, or `None`. As Souffle's
    /// `readADT` allows, whitespace may come between a `$` and the name
    /// after it, before the `(`, `,` and `)` around the fields, and before
    /// a field. None may come around the value. A refused value may leave
    /// interned the strings of the fields read before the refusal.
    ///
    /// The alternate form of [`Display`] reads back as the value it
    /// printed. The plain form writes a string as its text alone, so it
    /// does not where a string begins with whitespace or `"` or holds `,`
    /// or `)`: that reads back as another value, or as none.
    ///
    /// A type that interns its strings or its own values interns each as
    /// it is read, so those of a text refused further on stay interned.
    #[must_use]
    fn from_text(text: &str) -> Option<Self> {
        // A value without fields is its name alone, and is read as one
        // first: about 65 instructions a cell, measured, against about
        // 155 through `read_value`, which looks for where the name ends.
        // A value with fields pays one comparison of names that fails.
        let named = |name| Self::read_variant(name, "");
        if let Some((value, _)) = text.strip_prefix('$').and_then(named) {
            return Some(value);
        }
        match read_value(text)? {
            (value, "") => Some(value),
            (..) => None,
        }
    }

    /// Compares `self` with `other` in the order a choice and an ordered
    /// output rank values by: variants in declaration order, then fields
    /// in turn, a string by its text. The derived order is that one
    /// unless a field is a [`Symbol`] or an
    /// [`AdtSymbol`](crate::intern::AdtSymbol), which orders by when its
    /// string or value was first interned; a type that holds one
    /// overrides this.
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
// ReadField
// =============================================================================

/// A field of a variant, read out of the text of a value.
pub trait ReadField: Sized {
    /// Reads the field that begins `text`, after any whitespace, and
    /// returns it with the text after it; `None` if no value of the type
    /// is there.
    #[must_use]
    fn read_field(text: &str) -> Option<(Self, &str)>;
}

/// A number or a boolean runs to the `,` or `)` after it, and ignores
/// the whitespace around it, as its cell does.
macro_rules! read_field {
    ($($ty:ty),+ $(,)?) => {$(
        impl ReadField for $ty {
            #[inline]
            fn read_field(text: &str) -> Option<(Self, &str)> {
                let (field, rest) = text.split_at(text.find([',', ')'])?);
                let field: $ty = field.trim().parse().ok()?;
                Some((field, rest))
            }
        }
    )+};
}

read_field!(i8, i16, i32, i64, u8, u16, u32, u64, bool, f32, f64);

impl<F: FloatCore + ReadField> ReadField for OrderedFloat<F> {
    #[inline]
    fn read_field(text: &str) -> Option<(Self, &str)> {
        let (field, rest) = F::read_field(text)?;
        Some((Self(field), rest))
    }
}

impl ReadField for String {
    #[inline]
    fn read_field(text: &str) -> Option<(Self, &str)> {
        let (field, rest) = read_string(text.trim_start())?;
        Some((field.into_owned(), rest))
    }
}

impl ReadField for Symbol {
    #[inline]
    fn read_field(text: &str) -> Option<(Self, &str)> {
        let (field, rest) = read_string(text.trim_start())?;
        // Interned before the rest of the value is read: a value refused
        // after this field leaves the string interned and its ordinal
        // taken, as a row refused at a later column does, and as
        // Souffle's `readADT` does. Checking the whole value first would
        // keep a refused one out, for a second pass over each that is
        // read: about 30 ns a cell, measured, on about 50 for one string
        // field already interned and about 155 for a new string.
        Some((intern(&field), rest))
    }
}

impl<A: Adt> ReadField for A {
    #[inline]
    fn read_field(text: &str) -> Option<(Self, &str)> {
        read_value(text.trim_start())
    }
}

/// Reads the value that begins `text` with its `$`, and returns it with
/// the text after it.
#[must_use]
fn read_value<A: Adt>(text: &str) -> Option<(A, &str)> {
    let text = text.strip_prefix('$')?.trim_start();
    let ends_name = |c: char| !c.is_ascii_alphanumeric() && c != '_';
    let (variant, text) = text.split_at(text.find(ends_name).unwrap_or(text.len()));
    A::read_variant(variant, text)
}

/// Reads the string field that begins `text`, and returns it with the
/// text after it. A string that begins with `"` runs to its closing `"`,
/// escaped as the alternate form of [`Display`] writes one. Any other
/// runs to the next `,` or `)`, with what whitespace it ends in.
/// [`Adt::from_text`] says which strings the plain form does not give
/// back.
#[must_use]
fn read_string(text: &str) -> Option<(Cow<'_, str>, &str)> {
    let Some(mut rest) = text.strip_prefix('"') else {
        let (field, rest) = text.split_at(text.find([',', ')'])?);
        return Some((Cow::Borrowed(field), rest));
    };
    // A string with no escape is the text between its quotes, and is
    // borrowed: about 34 ns a field against 67 copied, measured. The
    // loop below copies what it reads, an escape standing for another
    // character than it spells, and finds the first escape a second
    // time, about 7 ns.
    let (plain, at_stop) = rest.split_at(rest.find(['"', '\\'])?);
    if let Some(after) = at_stop.strip_prefix('"') {
        return Some((Cow::Borrowed(plain), after));
    }
    let mut field = String::new();
    loop {
        let (plain, at_stop) = rest.split_at(rest.find(['"', '\\'])?);
        field.push_str(plain);
        let mut after_stop = at_stop.chars();
        if after_stop.next() == Some('"') {
            return Some((Cow::Owned(field), after_stop.as_str()));
        }
        let escaped = after_stop.next()?;
        rest = after_stop.as_str();
        field.push(match (escaped, rest.strip_prefix('{')) {
            ('n', _) => '\n',
            ('r', _) => '\r',
            ('t', _) => '\t',
            ('0', _) => '\0',
            ('u', Some(code_on)) => {
                let (code, after_code) = code_on.split_once('}')?;
                rest = after_code;
                char::from_u32(u32::from_str_radix(code, 16).ok()?)?
            }
            // Any other character after a backslash is kept, as in
            // Souffle, which keeps the letter of the five escapes above
            // too.
            (kept, _) => kept,
        });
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

    fn read_variant<'a>(variant: &str, text: &'a str) -> Option<(Self, &'a str)> {
        match variant {
            "Neg" => Some((Self::Neg, text)),
            "Zer" => Some((Self::Zer, text)),
            "Pos" => Some((Self::Pos, text)),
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

    fn read_variant<'a>(variant: &str, text: &'a str) -> Option<(Self, &'a str)> {
        match variant {
            "Named" => {
                let text = text.trim_start().strip_prefix('(')?;
                let (f0, text) = ReadField::read_field(text)?;
                let text = text.trim_start().strip_prefix(')')?;
                Some((Self::Named(f0), text))
            }
            _ => None,
        }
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
    use rstest::rstest;

    use super::*;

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

    #[test]
    fn a_number_field_ignores_whitespace_and_runs_to_a_comma_or_a_parenthesis() {
        assert_eq!(i32::read_field(" 42 , x)"), Some((42, ", x)")));
        assert_eq!(bool::read_field("true)"), Some((true, ")")));
        let half = OrderedFloat(0.5_f64);
        assert_eq!(
            OrderedFloat::<f64>::read_field("0.5,2)"),
            Some((half, ",2)"))
        );
    }

    /// Output writes a space after the `,` before a field, which is none
    /// of the string, and Souffle keeps the whitespace a string ends with.
    #[test]
    fn a_string_field_begins_after_whitespace_and_keeps_what_it_ends_with() {
        let read = String::read_field(" x y , z)");
        assert_eq!(read, Some(("x y ".to_owned(), ", z)")));
        let read = Symbol::read_field(" x y , z)");
        assert_eq!(read, Some((intern("x y "), ", z)")));
    }

    // Cases: text, the string read and the text after it.
    #[rstest]
    #[case::a_comma_and_a_parenthesis(r#""a, b)" , z)"#, Some(("a, b)", " , z)")))]
    #[case::a_quote_and_a_backslash(r#""say \"hi\" \\ bye")"#, Some((r#"say "hi" \ bye"#, ")")))]
    #[case::a_control_character(r#""one\ntwo\t\0\r\u{1b}")"#, Some(("one\ntwo\t\0\r\u{1b}", ")")))]
    #[case::any_other_character_after_a_backslash(r#""a\qb\u")"#, Some(("aqbu", ")")))]
    #[case::empty(r#""")"#, Some(("", ")")))]
    #[case::unclosed(r#""a, b)"#, None)]
    #[case::a_backslash_at_the_end(r#""a\"#, None)]
    #[case::no_character_of_that_number(r#""\u{110000}")"#, None)]
    fn a_quoted_string_field_runs_to_its_closing_quote(
        #[case] text: &str,
        #[case] read: Option<(&str, &str)>,
    ) {
        let read = read.map(|(field, rest)| (field.to_owned(), rest));
        assert_eq!(String::read_field(text), read);
    }

    #[test]
    fn a_field_of_an_adt_begins_after_whitespace() {
        assert_eq!(Sign::read_field(" $Pos )"), Some((Sign::Pos, " )")));
    }

    #[test]
    fn a_field_that_is_no_value_of_its_type_is_refused() {
        assert_eq!(i32::read_field("x)"), None);
        assert_eq!(Sign::read_field("$Odd)"), None);
    }

    #[test]
    fn a_field_with_no_comma_or_parenthesis_after_it_is_refused() {
        assert_eq!(i32::read_field("42"), None);
        assert_eq!(String::read_field("x"), None);
    }

    // Cases: text, the string the value read from it holds.
    #[rstest]
    #[case::as_printed("$Named(x)", Some("x"))]
    #[case::an_empty_string("$Named()", Some(""))]
    #[case::whitespace_before_the_name("$ Named(x)", Some("x"))]
    #[case::whitespace_before_the_fields("$Named (x)", Some("x"))]
    #[case::whitespace_before_the_field("$Named( x)", Some("x"))]
    #[case::whitespace_before_the_closing_parenthesis(r#"$Named("x" )"#, Some("x"))]
    #[case::whitespace_before_the_value(" $Named(x)", None)]
    #[case::text_after_the_value("$Named(x) ", None)]
    #[case::unclosed("$Named(x", None)]
    #[case::without_its_fields("$Named", None)]
    #[case::another_variant("$Other(x)", None)]
    #[case::without_its_dollar("Named(x)", None)]
    fn a_value_is_read_from_the_whole_of_its_text(#[case] text: &str, #[case] name: Option<&str>) {
        let named = name.map(|name| Tag::Named(intern(name)));
        assert_eq!(Tag::from_text(text), named);
    }

    #[test]
    fn a_variant_without_fields_is_not_read_with_parentheses() {
        assert_eq!(Sign::from_text("$Pos"), Some(Sign::Pos));
        assert_eq!(Sign::from_text("$Pos()"), None);
    }

    /// The alternate form quotes a string, so it reads back whatever the
    /// string holds; the plain form reads back all but the strings
    /// `Adt::from_text` names.
    // Cases: string.
    #[rstest]
    #[case::plain("read back")]
    #[case::empty("")]
    #[case::what_ends_a_field("a, b) c")]
    #[case::a_quote_and_a_backslash("say \"hi\" \\ bye")]
    #[case::control_characters("one\ntwo\t\0\r\u{1b}")]
    #[case::whitespace_at_both_ends("  x  ")]
    #[case::past_ascii("\u{e9} \u{301}")]
    fn a_value_is_read_back_from_its_alternate_form(#[case] string: &str) {
        let tag = Tag::Named(intern(string));
        assert_eq!(Tag::from_text(&format!("{tag:#}")), Some(tag));
    }

    #[test]
    fn a_value_is_read_back_from_its_plain_form() {
        let tag = Tag::Named(intern("read back"));
        assert_eq!(Tag::from_text(&tag.to_string()), Some(tag));
    }
}
