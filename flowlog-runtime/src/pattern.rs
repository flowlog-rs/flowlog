//! Regular-expression patterns, as `match` tests them.
//!
//! `match(pattern, s)` holds when `pattern` matches the whole of `s`, as in
//! Souffle, and a pattern that is not a valid regular expression matches
//! nothing. Generated code compiles a literal pattern once, through
//! [`compile`], and a pattern computed per row through [`cached`].

use std::cell::RefCell;
use std::rc::Rc;

use regex::Regex;
use rustc_hash::FxHashMap;

/// Compiles `pattern` to match only a whole string, or returns `None` if
/// `pattern` is not a valid regular expression.
#[must_use]
pub fn compile(pattern: &str) -> Option<Regex> {
    // A regex search matches anywhere in the text, so the anchors make the
    // match whole. The group makes them bind the whole pattern: without it,
    // `a|b` would anchor as `^a|b$`, which accepts "ab".
    Regex::new(&format!("^(?:{pattern})$")).ok()
}

/// Returns `pattern` compiled as by [`compile`], from this thread's cache.
///
/// Each thread keeps the patterns it compiles, so rows that share a pattern
/// compile it about once per thread rather than once per row. Returning the
/// regex, rather than testing a string, leaves the caller to compute the
/// string only for a pattern that compiles.
#[must_use]
pub fn cached(pattern: &str) -> Option<Rc<Regex>> {
    CACHE.with_borrow_mut(|cache| {
        if let Some(regex) = cache.get(pattern) {
            return regex.clone();
        }
        if cache.len() == CACHE_CAPACITY
            && let Some(evicted) = cache.keys().next().cloned()
        {
            cache.remove(&evicted);
        }
        let regex = compile(pattern).map(Rc::new);
        cache.insert(pattern.into(), regex.clone());
        regex
    })
}

// A computed pattern is a value of the row, and compiling a pattern costs
// far more than matching one, so `cached` keeps what it compiles. Each
// thread keeps its own cache, which no other thread writes, so a lookup
// takes no lock; the cost is that every thread compiles a pattern once.
// The cache is a map rather than the direct-mapped slots of `intern`: a
// lookup here is a call, not code inlined at every call site, and a map
// holds any set of patterns up to its capacity without two of them
// evicting each other.
//
// A full cache evicts whichever entry the map yields first. Rows often
// cycle through a set of patterns, one row per pattern in turn; when the
// set outgrows the cache, evicting the oldest entry, or clearing the
// cache, would then miss on every row. The first entry the map yields
// churns while the others stay, so most rows still hit.

/// Number of compiled patterns each thread keeps.
// An entry holds a compiled regex: about 10 KiB for a simple pattern, and
// over 100 KiB for one with a Unicode class such as `\w`. A full cache thus
// holds a few MiB per thread, and tens of MiB with such classes. Tests use
// a handful of entries, so that a few patterns already fill it.
const CACHE_CAPACITY: usize = if cfg!(test) { 1 << 2 } else { 1 << 8 };

thread_local! {
    /// Each pattern this thread compiled, `None` for one that is invalid.
    static CACHE: RefCell<FxHashMap<Box<str>, Option<Rc<Regex>>>> = RefCell::default();
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    /// Tests `pattern` against the whole of `s` as generated code does.
    fn is_match(pattern: &str, s: &str) -> bool {
        cached(pattern).is_some_and(|regex| regex.is_match(s))
    }

    /// A pattern matches only a whole string, and its alternatives anchor
    /// together rather than one at each end.
    #[rstest]
    #[case::prefix_and_rest("a.*", "applet", true)]
    #[case::inside_only("a.*", "java", false)]
    #[case::both_alternatives("a|b", "ab", false)]
    #[case::one_alternative("a|b", "b", true)]
    #[case::empty_on_empty("", "", true)]
    #[case::empty_on_text("", "a", false)]
    fn a_pattern_matches_only_a_whole_string(
        #[case] pattern: &str,
        #[case] s: &str,
        #[case] expected: bool,
    ) {
        assert_eq!(
            compile(pattern).is_some_and(|regex| regex.is_match(s)),
            expected
        );
        assert_eq!(is_match(pattern, s), expected);
    }

    /// A pattern that does not compile matches nothing, not even itself.
    #[test]
    fn an_invalid_pattern_matches_nothing() {
        assert!(compile("(").is_none());
        assert!(!is_match("(", "("));
        assert!(!is_match("(", "("));
    }

    /// A thread keeps every pattern it compiled, valid or not, keyed by
    /// the pattern as written.
    #[test]
    fn a_thread_keeps_the_patterns_it_compiled() {
        assert!(is_match("a.*", "applet"));
        assert!(!is_match("b.*", "applet"));
        assert!(!is_match("(", "applet"));
        assert!(is_match("a.*", "a"));
        CACHE.with_borrow(|cache| {
            let mut patterns: Vec<&str> = cache.keys().map(AsRef::as_ref).collect();
            patterns.sort_unstable();
            assert_eq!(patterns, ["(", "a.*", "b.*"]);
            assert!(cache["("].is_none());
        });
    }

    /// A full cache evicts one entry for the next new pattern, keeps the
    /// rest, and answers the new pattern as before.
    #[test]
    fn a_full_cache_evicts_one_entry() {
        let patterns: Vec<String> = (0..CACHE_CAPACITY).map(|i| format!("x{i}")).collect();
        for pattern in &patterns {
            assert!(is_match(pattern, pattern));
        }
        assert!(is_match("x+", "xxx"));
        assert!(!is_match("x+", "y"));
        CACHE.with_borrow(|cache| {
            assert_eq!(cache.len(), CACHE_CAPACITY);
            assert!(cache.contains_key("x+"));
            let kept = patterns.iter().filter(|p| cache.contains_key(p.as_str()));
            assert_eq!(kept.count(), CACHE_CAPACITY - 1);
        });
    }
}
