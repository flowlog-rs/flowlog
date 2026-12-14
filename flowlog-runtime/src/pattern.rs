//! Regular-expression patterns, as `match` tests them.
//!
//! `match(pattern, s)` holds when `pattern` matches the whole of `s`, as in
//! Souffle, and a pattern that does not compile matches nothing. Generated
//! code compiles a literal pattern once, through [`compile`], and a pattern
//! computed per row through [`cached`].

use std::cell::RefCell;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::rc::Rc;

use regex::Regex;
use regex::RegexBuilder;
use regex_syntax::ast::parse::Parser;
use rustc_hash::FxHashMap;

/// Compiles `pattern` to match only a whole string, or returns `None` if it
/// does not compile.
#[must_use]
pub fn compile(pattern: &str) -> Option<Regex> {
    Regex::new(&anchored(pattern)?).ok()
}

/// Returns `pattern` compiled as by [`compile`], from this thread's cache.
///
/// Each thread keeps the patterns it compiles, so rows that share a pattern
/// compile it about once per thread rather than once per row; a pattern too
/// large to keep compiles on every call. Returning the regex, rather than
/// testing a string, leaves the caller to compute the string only for a
/// pattern that compiles.
#[must_use]
pub fn cached(pattern: &str) -> Option<Rc<Regex>> {
    let compiled = if pattern.len() > MAX_KEPT_PATTERN_BYTES {
        Compiled::TooLarge
    } else {
        CACHE.with_borrow_mut(|cache| {
            if let Some(compiled) = cache.get(pattern) {
                return compiled.clone();
            }
            // Each `RandomState` is keyed anew, so its hash of nothing is a
            // random number.
            if cache.len() == CACHE_CAPACITY
                && let Some(evicted) = cache
                    .keys()
                    .nth(RandomState::new().hash_one(()) as usize % CACHE_CAPACITY)
                    .cloned()
            {
                cache.remove(&evicted);
            }
            let compiled = Compiled::new(pattern);
            cache.insert(pattern.into(), compiled.clone());
            compiled
        })
    };
    match compiled {
        Compiled::Regex(regex) => Some(regex),
        Compiled::Invalid => None,
        Compiled::TooLarge => compile(pattern).map(Rc::new),
    }
}

/// Returns `pattern` anchored to match only a whole string, or `None` if it
/// does not parse.
fn anchored(pattern: &str) -> Option<String> {
    // A regex search matches anywhere in the text, so the anchors make the
    // match whole. The group makes them bind the whole pattern: without it,
    // `a|b` would anchor as `^a|b$`, which accepts "ab".
    //
    // Wrapping the text keeps the pattern's meaning only if the pattern
    // parses alone, so it is parsed first, at a small cost next to the
    // compile. Otherwise the `)` of the invalid `a)|(b` would close the
    // group early, and the wrapped pattern would compile. A comment that
    // ends the pattern, as in `(?x)a #c`, would hide the group's close, so
    // a newline ends it first.
    let parsed = Parser::new().parse_with_comments(pattern).ok()?;
    let ends_in_comment = parsed
        .comments
        .last()
        .is_some_and(|comment| comment.span.end.offset == pattern.len());
    let newline = if ends_in_comment { "\n" } else { "" };
    Some(format!("^(?:{pattern}{newline})$"))
}

/// What compiling a pattern gave, as a thread keeps it.
#[derive(Clone)]
enum Compiled {
    /// The pattern, compiled within [`MAX_KEPT_REGEX_BYTES`].
    Regex(Rc<Regex>),
    /// The pattern does not compile, at any size.
    Invalid,
    /// The pattern is too large to keep, so it compiles on every use.
    TooLarge,
}

impl Compiled {
    /// Compiles `pattern` within the size a thread keeps.
    fn new(pattern: &str) -> Self {
        let Some(anchored) = anchored(pattern) else {
            return Self::Invalid;
        };
        match RegexBuilder::new(&anchored)
            .size_limit(MAX_KEPT_REGEX_BYTES)
            .dfa_size_limit(MAX_KEPT_REGEX_BYTES)
            .build()
        {
            Ok(regex) => Self::Regex(Rc::new(regex)),
            Err(regex::Error::CompiledTooBig(_)) => Self::TooLarge,
            Err(_) => Self::Invalid,
        }
    }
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
// The cache shares each regex it keeps through an `Rc`: a borrow cannot
// leave the thread-local, and a cloned `Regex` starts without the search
// caches its matches fill, so each row would fill them anew.
//
// A full cache evicts an entry picked at random. Rows often cycle through
// a set of patterns, one row per pattern in turn; when the set outgrows
// the cache, evicting the oldest entry, or clearing the cache, would then
// miss on every row, while a random pick still keeps part of the set. Nor
// does it keep an entry for good, as evicting the first entry the map
// yields would: a pattern the thread no longer uses gives way in time to
// those it uses now.
//
// Capacity alone does not bound what a cache keeps: a pattern of a few
// bytes, such as `\w{100}`, compiles to MiBs, and searches grow a regex's
// cache of DFA states. So a thread keeps a pattern only up to
// `MAX_KEPT_PATTERN_BYTES`, compiled within `MAX_KEPT_REGEX_BYTES`, and
// compiles any other on every use, with the default limits of `compile`,
// so that a pattern matches the same whether kept or not.

/// Number of patterns each thread keeps.
// An entry keeps about 10 KiB for a simple pattern, and up to about
// 1.25 MiB for one with Unicode classes such as `\w`, most of it in the
// one-pass DFA that the regex crate builds, within 1 MiB, for a pattern
// with groups. A full cache thus keeps a few MiB per thread for simple
// patterns, and about 320 MiB at most.
const CACHE_CAPACITY: usize = 1 << 8;

/// Longest pattern, in bytes, that a thread keeps.
// A pattern is its own key, kept even when it keeps no regex, as when it
// is invalid; the limit bounds the keys of a full cache to 1 MiB.
const MAX_KEPT_PATTERN_BYTES: usize = 1 << 12;

/// Size limit, in bytes, of a regex that a thread keeps, and capacity of
/// the cache of DFA states that its searches build.
// Common patterns compile within it, and search as fast as with the
// default 2 MiB of DFA states; with 64 KiB, a pattern with a few Unicode
// classes searches several times slower.
const MAX_KEPT_REGEX_BYTES: usize = 1 << 18;

thread_local! {
    /// Each pattern this thread compiled, with what compiling it gave.
    static CACHE: RefCell<FxHashMap<Box<str>, Compiled>> = RefCell::default();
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
    /// together rather than one at each end. A comment that ends a pattern
    /// hides none of the anchoring.
    #[rstest]
    #[case::prefix_and_rest("a.*", "applet", true)]
    #[case::inside_only("a.*", "java", false)]
    #[case::both_alternatives("a|b", "ab", false)]
    #[case::one_alternative("a|b", "b", true)]
    #[case::empty_on_empty("", "", true)]
    #[case::empty_on_text("", "a", false)]
    #[case::ending_comment("(?x)a|b # either", "b", true)]
    #[case::ending_comment_on_both("(?x)a|b # either", "ab", false)]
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

    /// A pattern that does not compile matches nothing, not even itself,
    /// whether compiled anew or found in the cache. So does one that
    /// compiles only once anchored, as its `)` closes the anchors' group.
    #[rstest]
    #[case::unclosed("(", "(")]
    #[case::closing_the_anchors_group("a)|(b", "ab")]
    fn an_invalid_pattern_matches_nothing(#[case] pattern: &str, #[case] s: &str) {
        assert!(compile(pattern).is_none());
        assert!(!is_match(pattern, s));
        assert!(!is_match(pattern, s));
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
            assert!(matches!(cache["a.*"], Compiled::Regex(_)));
            assert!(matches!(cache["("], Compiled::Invalid));
        });
    }

    /// A hit returns the very regex the thread kept, with the search
    /// caches its matches filled, rather than compiling the pattern anew;
    /// a pattern too large to keep compiles anew on every call.
    #[test]
    fn only_a_kept_pattern_shares_its_regex() {
        let kept = cached("a.*").unwrap();
        assert!(Rc::ptr_eq(&kept, &cached("a.*").unwrap()));
        let large = r"\w{20}";
        let first = cached(large).unwrap();
        assert!(!Rc::ptr_eq(&first, &cached(large).unwrap()));
    }

    /// A pattern too long to keep, or one that compiles too large, matches
    /// as a kept one would; only the large one leaves an entry, and that
    /// entry keeps no regex.
    #[test]
    fn a_pattern_too_large_to_keep_matches_the_same() {
        let long = "a".repeat(MAX_KEPT_PATTERN_BYTES + 1);
        assert!(is_match(&long, &long));
        assert!(!is_match(&long, "a"));
        assert!(!is_match(&format!("({long}"), &long));
        // Each `\w` compiles to tens of KiB, as it spans all of Unicode.
        let large = r"\w{20}";
        assert!(is_match(large, &"\u{e9}".repeat(20)));
        assert!(!is_match(large, &"\u{e9}".repeat(19)));
        CACHE.with_borrow(|cache| {
            assert_eq!(cache.len(), 1);
            assert!(matches!(cache[large], Compiled::TooLarge));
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

    /// A full cache gives way to the patterns a thread uses now: in time,
    /// every one of them hits, however full the cache was of others.
    #[test]
    fn a_full_cache_gives_way_to_the_patterns_in_use() {
        for i in 0..CACHE_CAPACITY {
            assert!(is_match(&format!("old{i}"), &format!("old{i}")));
        }
        let patterns: Vec<String> = (0..CACHE_CAPACITY / 4).map(|i| format!("new{i}")).collect();
        let round = || -> Vec<Rc<Regex>> { patterns.iter().map(|p| cached(p).unwrap()).collect() };
        for _ in 0..32 {
            round();
        }
        let kept = round();
        assert!(
            kept.iter()
                .zip(round())
                .all(|(kept, now)| Rc::ptr_eq(kept, &now))
        );
    }
}
