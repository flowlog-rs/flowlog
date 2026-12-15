//! Shared text: a lite engine's string column.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Deref;
use std::sync::Arc;

/// A string that clones without copying: a lite engine's string column
/// when strings are not interned.
///
/// A literal borrows its text; any other string is shared behind a
/// reference count, so cloning a row clones no text. Equality, order and
/// hashing are the text's, exactly as for `String`.
#[derive(Clone)]
pub struct Text(Repr);

// The count is atomic, not an `Rc`'s: an emitter sorts its rows on several
// threads.
#[derive(Clone)]
enum Repr {
    Literal(&'static str),
    Shared(Arc<str>),
}

impl Text {
    /// Returns the text.
    #[inline]
    #[must_use]
    pub fn as_str(&self) -> &str {
        match &self.0 {
            Repr::Literal(text) => text,
            Repr::Shared(text) => text,
        }
    }
}

impl Default for Text {
    #[inline]
    fn default() -> Self {
        Self(Repr::Literal(""))
    }
}

impl From<&'static str> for Text {
    #[inline]
    fn from(text: &'static str) -> Self {
        Self(Repr::Literal(text))
    }
}

impl From<String> for Text {
    #[inline]
    fn from(text: String) -> Self {
        Self(Repr::Shared(Arc::from(text)))
    }
}

impl From<Text> for String {
    #[inline]
    fn from(text: Text) -> Self {
        text.as_str().to_owned()
    }
}

impl Deref for Text {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for Text {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for Text {}

impl PartialOrd for Text {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Text {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl Hash for Text {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl fmt::Debug for Text {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), out)
    }
}

impl fmt::Display for Text {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.as_str(), out)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;

    use super::*;

    fn hash(text: &Text) -> u64 {
        let mut hasher = DefaultHasher::new();
        text.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn a_literal_and_a_shared_string_compare_by_text() {
        let literal = Text::from("b");
        let shared = Text::from("b".to_owned());
        assert_eq!(literal, shared);
        assert_eq!(hash(&literal), hash(&shared));
        assert!(Text::from("a".to_owned()) < literal);
        assert!(shared < Text::from("c"));
    }

    #[test]
    fn a_clone_shares_the_text() {
        let text = Text::from("shared".to_owned());
        let clone = text.clone();
        assert!(std::ptr::eq(text.as_str(), clone.as_str()));
    }

    #[test]
    fn the_default_is_the_least_text() {
        assert_eq!(Text::default(), Text::from(String::new()));
        assert!(Text::default() <= Text::from("\0"));
    }

    #[test]
    fn it_formats_and_converts_as_its_text() {
        let spelled = "a \"b\"";
        let text = Text::from(spelled.to_owned());
        assert_eq!(text.to_string(), spelled);
        assert_eq!(format!("{text:?}"), format!("{spelled:?}"));
        assert_eq!(String::from(text), spelled);
    }
}
