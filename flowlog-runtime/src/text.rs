//! String functions whose semantics FlowLog defines itself, as functions
//! generated code calls. A built-in that is exactly a `str` method, such
//! as `trim`, is emitted inline instead.
//!
//! A position counts characters, as `strlen` and `substr` do, so a
//! position one built-in returns is one another takes.

/// The position, in characters, where `part` first occurs in `text`, or
/// `-1` if it never does. An empty `part` occurs at `0`. A position past
/// `i32::MAX` is `i32::MAX`, so a match is never read as missing.
#[must_use]
pub fn index_of(text: &str, part: &str) -> i32 {
    // `find` returns a byte offset on a character boundary, so the slice
    // before it is whole characters.
    text.find(part).map_or(-1, |byte| {
        i32::try_from(text[..byte].chars().count()).unwrap_or(i32::MAX)
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    /// A position counts characters, not bytes: `\u{e9}` is two bytes in
    /// UTF-8 but one position.
    // Cases: text, part, position.
    #[rstest]
    #[case::at_the_start("abc", "a", 0)]
    #[case::first_of_two("abcabc", "bc", 1)]
    #[case::absent("abc", "d", -1)]
    #[case::empty_part("abc", "", 0)]
    #[case::empty_text("", "a", -1)]
    #[case::after_a_wide_character("\u{e9}t\u{e9}", "t", 1)]
    fn index_of_counts_characters(#[case] text: &str, #[case] part: &str, #[case] position: i32) {
        assert_eq!(index_of(text, part), position);
    }
}
