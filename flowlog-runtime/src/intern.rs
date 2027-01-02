//! Thread-safe interning of strings and of the values of a recursive
//! algebraic data type, and the numbers `ord` reports.
//!
//! [`intern`] and [`resolve`] answer a repeated lookup from caches owned by
//! the calling thread and fall back to a shared table that assigns a
//! [`Symbol`] to each distinct string. [`intern_adt`] and [`resolve_adt`]
//! go straight to the [`AdtInterner`] of a recursive algebraic data type,
//! which assigns an [`AdtSymbol`] to each distinct value of the type.
//! [`ord`] numbers a symbol by its key and a tuple in a table of its own
//! type.

use std::cell::Cell;
use std::cmp::Ordering;
use std::fmt;
use std::fmt::Display;
use std::hash::BuildHasher;
use std::hash::Hash;
use std::marker::PhantomData;
use std::num::NonZeroU32;
use std::sync::LazyLock;

use ordered_float::FloatCore;
use ordered_float::OrderedFloat;
use rustc_hash::FxBuildHasher;
use serde::Deserialize;
use serde::Serialize;

use crate::adt::Adt;
use crate::intern::table::Interner;

#[cfg(feature = "sqlite")]
pub mod dictionary;
mod ordinal;
mod table;

pub use ordinal::Ordinal;
pub use ordinal::ord;
pub use table::AdtInterner;

// =============================================================================
// Symbol
// =============================================================================

/// The key of an interned string: its position in the shared table, plus one.
///
/// Two symbols are equal exactly when their texts are. Symbols order by
/// position, the order in which the process first interned their texts, not
/// by text. The representation is a `NonZeroU32`, so an `Option<Symbol>`
/// costs no more than a `Symbol`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
#[repr(transparent)]
pub struct Symbol(NonZeroU32);

impl Symbol {
    /// The least symbol: that of the first position, which need not have
    /// a text yet.
    pub const MIN: Self = Self(NonZeroU32::MIN);

    /// Returns the position of the symbol's text in the shared table.
    #[must_use]
    pub fn index(self) -> usize {
        self.0.get() as usize - 1
    }

    /// Returns the symbol's number, its position plus one: the identity that
    /// `ord` reports for its text (see [`ord`]).
    #[must_use]
    pub fn ordinal(self) -> u32 {
        self.0.get()
    }

    /// Returns the symbol numbered `ordinal`, or `None` for zero, which
    /// numbers no symbol. The symbol need not have a text yet.
    #[must_use]
    pub fn from_ordinal(ordinal: u32) -> Option<Self> {
        NonZeroU32::new(ordinal).map(Self)
    }

    /// Returns the symbol of the text at `index`, or `None` if `index` lies
    /// beyond the last position a symbol can name.
    #[must_use]
    fn from_index(index: usize) -> Option<Self> {
        let key = u32::try_from(index).ok()?.checked_add(1)?;
        NonZeroU32::new(key).map(Self)
    }
}

impl From<String> for Symbol {
    /// Returns the symbol of `text`, as [`intern`] does.
    ///
    /// # Panics
    ///
    /// Where [`intern`] does.
    #[inline]
    fn from(text: String) -> Self {
        intern(&text)
    }
}

impl From<Symbol> for String {
    /// Returns a copy of the text [`resolve`] reads under `key`.
    ///
    /// # Panics
    ///
    /// Where [`resolve`] does.
    #[inline]
    fn from(key: Symbol) -> Self {
        resolve(key).to_owned()
    }
}

// =============================================================================
// Shared interner and per-thread caches
// =============================================================================

/// Global string interner shared across all FlowLog engines in the process.
///
/// **Limitation**: this is a process-local pool. In a distributed DD
/// deployment (multiple machines), each process gets its own independent
/// `INTERNER`, so `Symbol` values are NOT comparable across machines.
/// Distributed support would require a global interning protocol or
/// switching back to `String`-keyed collections.
static INTERNER: LazyLock<Interner> = LazyLock::new(Interner::default);

// An `intern` that reaches `INTERNER` hashes the string and takes a read lock
// on a `DashMap` shard, and generated code looks strings up per row: a string
// literal in a rule is interned for every row the rule derives, and a string
// passed to a user-defined function is resolved on every call. Workers that
// look up the same hot strings all write the same lock words, so with many
// workers the lookups queue on a few cache lines. Each thread therefore
// answers repeated lookups from caches of its own, which no other thread
// writes. A cached answer never goes stale, because the interner never frees
// a string or reassigns a symbol. The cost is the caches' memory on every
// thread that interns or resolves (see `CACHE_SLOTS`) and, on an `intern`
// miss, a hash of the string that `INTERNER` then computes again. A `resolve`
// that reaches `INTERNER` takes no lock, only an index into its table, so its
// cache saves less; it stays until a measurement shows it costs more than it
// saves.
//
// Both caches are direct-mapped: a lookup reads the one slot its key or hash
// picks, and a miss overwrites that slot. Two hot strings that share a slot
// then evict each other on every lookup, and each pays a shared lookup, no
// more than without the caches. A set-associative cache would evict less,
// but would compare several entries on every lookup, and the lookup is
// inlined into every call site in generated code.

/// Slot count of each per-thread cache.
// Each slot takes 40 bytes, 24 in `RESOLVE_CACHE` and 16 in `INTERN_CACHE`,
// so every thread that interns or resolves holds 640 KiB. The caches pay off
// only on the strings a program looks up again and again, the literals of
// its rules and the values it joins on, and a direct-mapped cache keeps them
// only while few of them share a slot: with slots well beyond that hot set,
// a hot string rarely evicts another, and fewer slots bring back shared
// lookups. More slots than that buy little and cost memory on every such
// thread. Keep it a power of two, so that `%` compiles to a mask. Tests use
// a handful of slots, so that a few strings already evict one another.
const CACHE_SLOTS: usize = if cfg!(test) { 1 << 4 } else { 1 << 14 };

/// A cached [`resolve`] answer; `key` is `None` until the slot is filled.
#[derive(Clone, Copy)]
struct ResolveSlot {
    key: Option<Symbol>,
    string: &'static str,
}

/// A cached [`intern`] answer for a string whose `FxBuildHasher` hash is
/// `hash`; `key` is `None` until the slot is filled.
#[derive(Clone, Copy)]
struct InternSlot {
    hash: u64,
    key: Option<Symbol>,
}

thread_local! {
    static RESOLVE_CACHE: Box<[Cell<ResolveSlot>]> =
        vec![Cell::new(ResolveSlot { key: None, string: "" }); CACHE_SLOTS].into_boxed_slice();
    static INTERN_CACHE: Box<[Cell<InternSlot>]> =
        vec![Cell::new(InternSlot { hash: 0, key: None }); CACHE_SLOTS].into_boxed_slice();
}

/// Returns the symbol of `s`, interning `s` first if no thread has yet.
///
/// Every thread receives the same symbol for the same text.
///
/// # Panics
///
/// If `s` is new and the shared interner already holds `u32::MAX` strings.
#[inline(always)]
pub fn intern(s: &str) -> Symbol {
    let hash = FxBuildHasher.hash_one(s);
    INTERN_CACHE.with(|cache| {
        let slot = &cache[hash as usize % CACHE_SLOTS];
        let cached = slot.get();
        // Different strings can share a hash, so only the text confirms a hit.
        if let Some(key) = cached.key
            && cached.hash == hash
            && resolve(key) == s
        {
            return key;
        }
        let key = intern_shared(s);
        slot.set(InternSlot {
            hash,
            key: Some(key),
        });
        key
    })
}

/// Interns `s` in [`INTERNER`], bypassing the per-thread caches.
///
/// # Panics
///
/// As [`intern`].
// Out of line, so that the code generated for each `intern` call carries
// the cache lookup but not the shared table's lookup and insertion.
#[inline(never)]
fn intern_shared(s: &str) -> Symbol {
    INTERNER.intern(s)
}

/// Returns the text interned under `key`.
///
/// # Panics
///
/// If no string was interned under `key`.
#[inline(always)]
pub fn resolve(key: Symbol) -> &'static str {
    RESOLVE_CACHE.with(|cache| {
        let slot = &cache[key.index() % CACHE_SLOTS];
        let cached = slot.get();
        if cached.key == Some(key) {
            return cached.string;
        }
        let string = resolve_shared(key);
        slot.set(ResolveSlot {
            key: Some(key),
            string,
        });
        string
    })
}

/// Resolves `key` in [`INTERNER`], bypassing the per-thread caches.
///
/// # Panics
///
/// As [`resolve`].
// Out of line, so that the code generated for each `resolve` call carries
// the cache lookup but not the shared table's lookup and its panic.
#[inline(never)]
fn resolve_shared(key: Symbol) -> &'static str {
    INTERNER
        .resolve(key)
        .unwrap_or_else(|| panic!("no string was interned under symbol {}", key.ordinal()))
}

// =============================================================================
// AdtSymbol
// =============================================================================

/// An algebraic data type whose values are interned, each type's in an
/// [`AdtInterner`] of its own, which generated code declares.
pub trait InternedAdt: Adt + Hash {
    /// The interner of the type's values.
    #[must_use]
    fn interner() -> &'static AdtInterner<Self>;
}

/// The key of an interned value of `A`: its position in `A`'s interner,
/// plus one, as a [`Symbol`] is the key of an interned string.
///
/// Two symbols are equal exactly when their values are, so they compare
/// and hash without a look at the values, however deep those are. Symbols
/// order by position, the order in which the process first interned their
/// values, not by value: [`AdtSymbol::value_cmp`] gives that order. A
/// symbol is of one process: another's interner gives the same value
/// another symbol.
///
/// The representation is a `NonZeroU32`, as a `Symbol`'s is, so a variant
/// without fields takes the zero and adds no room: a list of numbers,
/// `Nil | Cons(i32, AdtSymbol<Self>)`, is eight bytes.
// The derives bound `A` by what `InternedAdt` asks of it already. `Clone`
// and `Copy` are written out: a derived `Copy` would ask `A` to be
// `Copy`, and no `A` is held here.
#[derive(PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct AdtSymbol<A> {
    key: NonZeroU32,
    marker: PhantomData<fn() -> A>,
}

impl<A> AdtSymbol<A> {
    /// Returns the position of the symbol's value in its interner.
    #[must_use]
    fn index(self) -> usize {
        self.key.get() as usize - 1
    }

    /// Returns the symbol of the value at `index`, or `None` if `index`
    /// lies beyond the last position a symbol can name.
    #[must_use]
    fn from_index(index: usize) -> Option<Self> {
        let key = u32::try_from(index).ok()?.checked_add(1)?;
        let key = NonZeroU32::new(key)?;
        Some(Self {
            key,
            marker: PhantomData,
        })
    }
}

impl<A: InternedAdt> AdtSymbol<A> {
    /// Compares the values of the two symbols by [`Adt::value_cmp`].
    ///
    /// # Panics
    ///
    /// As [`resolve_adt`].
    // Equal symbols are one value, which needs no walk: two trees that
    // share a left branch are told apart by their right ones alone.
    #[must_use]
    pub fn value_cmp(&self, other: &Self) -> Ordering {
        if self == other {
            return Ordering::Equal;
        }
        resolve_adt(*self).value_cmp(resolve_adt(*other))
    }
}

impl<A> Clone for AdtSymbol<A> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<A> Copy for AdtSymbol<A> {}

/// Prints the value, as an `Arc` does, or `AdtSymbol(position)` for a
/// symbol no value was interned under, as when another process wrote it.
// A symbol is printed in the message of an assertion or of a panic, where
// a panic of its own would hide the failure being reported.
impl<A: InternedAdt + fmt::Debug> fmt::Debug for AdtSymbol<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match A::interner().resolve(*self) {
            Some(value) => fmt::Debug::fmt(value, f),
            None => write!(f, "AdtSymbol({})", self.index()),
        }
    }
}

/// Prints the value in the form `f` asks for.
///
/// # Panics
///
/// As [`resolve_adt`].
impl<A: InternedAdt> Display for AdtSymbol<A> {
    // Inlined into the `fmt` of the value that holds the symbol, with the
    // lookup kept out of that frame: a nested value is then printed in
    // one frame a level, as through an `Arc`. Measured on the default
    // stack, a list 65,200 long is written this way, and one of 26,400
    // overflowed it with the lookup in the frame.
    #[inline(always)]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[inline(never)]
        fn resolved<A: InternedAdt>(key: AdtSymbol<A>) -> &'static A {
            resolve_adt(key)
        }
        Display::fmt(resolved(*self), f)
    }
}

/// Returns the symbol of `value`, interning `value` first if no thread
/// has yet.
///
/// Every thread receives the same symbol for equal values. Equal values
/// may differ in the sign of a float's zero or in the bits of a NaN, and
/// both then resolve to the one interned first. Generated code interns a
/// zero without its sign ([`normalize_zero`]), so it interns no two values
/// that differ in one, and a caller that builds a value itself does the
/// same. A NaN keeps its bits: every NaN prints and compares alike, so
/// only a caller that reads the bits can tell which was interned first.
///
/// # Panics
///
/// If `value` is new and `A`'s interner already holds `u32::MAX` values.
#[must_use]
pub fn intern_adt<A: InternedAdt>(value: A) -> AdtSymbol<A> {
    A::interner().intern(value)
}

/// Returns the value interned under `key`.
///
/// # Panics
///
/// If no value was interned under `key`, as when another process wrote
/// it.
#[must_use]
pub fn resolve_adt<A: InternedAdt>(key: AdtSymbol<A>) -> &'static A {
    let value = A::interner().resolve(key);
    value.unwrap_or_else(|| panic!("no {} was interned under symbol {}", A::NAME, key.index()))
}

/// Returns `value` with the sign of a zero dropped, as a variant's float
/// field holds one when strings are interned. An interner stores equal
/// values once and `0.0` equals `-0.0`, so of two values that differ in
/// that sign alone the first interned would stand for both, and which is
/// first differs from run to run on several workers.
#[must_use]
pub fn normalize_zero<F: FloatCore>(value: OrderedFloat<F>) -> OrderedFloat<F> {
    // Compared, not added to: `value + 0.0` is `0.0` for either zero as
    // well, but it also quiets a signaling NaN, which changes its bits.
    if value.0 == F::zero() {
        OrderedFloat(F::zero())
    } else {
        value
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use rstest::rstest;

    use super::*;
    use crate::adt::ReadField;

    #[test]
    fn resolve_returns_the_interned_text() {
        assert_eq!(resolve(intern("roundtrip")), "roundtrip");
    }

    #[test]
    fn a_text_converts_to_its_symbol_and_back() {
        let key = Symbol::from("converted".to_owned());
        assert_eq!(key, intern("converted"));
        assert_eq!(String::from(key), "converted");
    }

    #[test]
    fn a_symbol_names_the_index_it_was_made_from() {
        let symbol = Symbol::from_index(41).expect("fits a symbol");
        assert_eq!(symbol.index(), 41);
    }

    #[test]
    fn an_ordinal_is_the_index_plus_one() {
        let symbol = Symbol::from_index(0).expect("fits a symbol");
        assert_eq!(symbol.ordinal(), 1);
    }

    #[test]
    fn the_least_symbol_is_that_of_the_first_index() {
        assert_eq!(Symbol::MIN.index(), 0);
    }

    #[test]
    fn a_symbol_roundtrips_through_its_ordinal() {
        let symbol = intern("numbered");
        assert_eq!(Symbol::from_ordinal(symbol.ordinal()), Some(symbol));
    }

    #[test]
    fn ordinal_zero_makes_no_symbol() {
        assert_eq!(Symbol::from_ordinal(0), None);
    }

    #[test]
    fn the_index_past_the_last_symbol_makes_no_symbol() {
        assert_eq!(Symbol::from_index(u32::MAX as usize), None);
    }

    /// Twice as many strings as slots: by pigeonhole, slots of both caches
    /// answer for more than one string, and the second pass finds answers
    /// evicted.
    #[test]
    fn evicted_strings_keep_their_keys() {
        let texts: Vec<String> = (0..2 * CACHE_SLOTS)
            .map(|i| format!("evicted-{i}"))
            .collect();
        let keys: Vec<Symbol> = texts.iter().map(|text| intern(text)).collect();
        for (text, &key) in texts.iter().zip(&keys) {
            assert_eq!(intern(text), key);
            assert_eq!(resolve(key), text);
        }
    }

    /// A thread whose caches hold nothing yet answers from the shared
    /// interner: the same key for the same text, and the text of a key
    /// another thread interned.
    #[test]
    fn a_new_thread_agrees_on_keys_and_texts() {
        let key = intern("handed over");
        let (same, text) = thread::spawn(move || (intern("handed over"), resolve(key)))
            .join()
            .expect("the other thread panicked");
        assert_eq!((same, text), (key, "handed over"));
    }

    /// Different strings can share a hash, so a slot holding another
    /// string's key under the same hash is a miss: only the text confirms a
    /// hit. Two texts with one 64-bit hash are impractical to find, so the
    /// test plants the collision in the slot.
    #[test]
    fn a_shared_hash_with_another_text_is_a_miss() {
        let other = intern("collision-other");
        let hash = FxBuildHasher.hash_one("collision-text");
        INTERN_CACHE.with(|cache| {
            cache[hash as usize % CACHE_SLOTS].set(InternSlot {
                hash,
                key: Some(other),
            });
        });
        let key = intern("collision-text");
        assert_ne!(key, other);
        assert_eq!(resolve(key), "collision-text");
    }

    #[test]
    #[should_panic(expected = "no string was interned under symbol")]
    fn resolving_a_key_never_interned_panics() {
        let key = Symbol::from_index(u32::MAX as usize - 1).expect("fits a symbol");
        resolve(key);
    }

    /// The enum generated code would declare for
    /// `.type Names = End {} | More { name: symbol, rest: Names }` when
    /// strings are interned, and its own values with them.
    #[derive(
        Clone,
        Copy,
        PartialEq,
        Eq,
        PartialOrd,
        Ord,
        Hash,
        Debug,
        serde::Serialize,
        serde::Deserialize,
    )]
    enum Names {
        End,
        More(Symbol, AdtSymbol<Self>),
    }

    impl Display for Names {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Self::End => f.write_str("$End"),
                Self::More(name, rest) => {
                    f.write_str("$More(")?;
                    if f.alternate() {
                        fmt::Debug::fmt(resolve(*name), f)?;
                    } else {
                        f.write_str(resolve(*name))?;
                    }
                    f.write_str(", ")?;
                    Display::fmt(rest, f)?;
                    f.write_str(")")
                }
            }
        }
    }

    impl Adt for Names {
        const NAME: &'static str = "Names";

        fn read_variant<'a>(variant: &str, text: &'a str) -> Option<(Self, &'a str)> {
            match variant {
                "End" => Some((Self::End, text)),
                "More" => {
                    let text = text.trim_start().strip_prefix('(')?;
                    let (f0, text) = ReadField::read_field(text)?;
                    let text = text.trim_start().strip_prefix(',')?;
                    let (f1, text) = ReadField::read_field(text)?;
                    let text = text.trim_start().strip_prefix(')')?;
                    Some((Self::More(f0, intern_adt(f1)), text))
                }
                _ => None,
            }
        }

        fn value_cmp(&self, other: &Self) -> Ordering {
            match (self, other) {
                (Self::More(a0, a1), Self::More(b0, b1)) => {
                    Ord::cmp(resolve(*a0), resolve(*b0)).then_with(|| AdtSymbol::value_cmp(a1, b1))
                }
                _ => Ord::cmp(self, other),
            }
        }
    }

    impl InternedAdt for Names {
        fn interner() -> &'static AdtInterner<Self> {
            static INTERNER: LazyLock<AdtInterner<Names>> = LazyLock::new(AdtInterner::default);
            &INTERNER
        }
    }

    /// The list of `names`, each tail interned.
    fn names(names: &[&str]) -> Names {
        let more = |rest, name: &&str| Names::More(intern(name), intern_adt(rest));
        names.iter().rev().fold(Names::End, more)
    }

    #[test]
    fn resolve_adt_returns_the_interned_value() {
        let symbol = intern_adt(names(&["a", "b"]));
        assert_eq!(resolve_adt(symbol), &names(&["a", "b"]));
    }

    #[test]
    fn the_index_past_the_last_adt_symbol_makes_no_symbol() {
        assert!(AdtSymbol::<Names>::from_index(u32::MAX as usize).is_none());
    }

    /// A variant without fields takes the value no symbol has, so a list
    /// of numbers is no wider than its one variant with fields.
    #[test]
    fn an_adt_symbol_leaves_a_value_for_a_variant_without_fields() {
        assert_eq!(size_of::<Option<AdtSymbol<Names>>>(), size_of::<u32>());
    }

    #[test]
    #[should_panic(expected = "no Names was interned under symbol")]
    fn resolving_an_adt_symbol_never_interned_panics() {
        let key = AdtSymbol::<Names>::from_index(u32::MAX as usize - 1).expect("fits a symbol");
        let _ = resolve_adt(key);
    }

    #[test]
    fn equal_values_receive_one_adt_symbol() {
        let first = intern_adt(names(&["c", "d"]));
        assert_eq!(first, intern_adt(names(&["c", "d"])));
    }

    #[test]
    fn distinct_values_receive_distinct_adt_symbols() {
        assert_ne!(intern_adt(names(&["e"])), intern_adt(names(&["f"])));
    }

    /// The derived order is by when each value was interned, so it puts
    /// the value interned first before the other.
    #[test]
    fn adt_symbols_order_by_when_interned_and_value_cmp_by_value() {
        let interned_first = intern_adt(names(&["by_symbol: b"]));
        let interned_second = intern_adt(names(&["by_symbol: a"]));
        assert!(interned_first < interned_second);
        assert_eq!(
            interned_first.value_cmp(&interned_second),
            Ordering::Greater
        );
        assert_eq!(interned_first.value_cmp(&interned_first), Ordering::Equal);
    }

    /// The alternate form quotes the string in the tail too.
    #[test]
    fn an_adt_symbol_prints_its_value_in_the_form_asked_for() {
        let list = names(&["a", "b, c)"]);
        assert_eq!(list.to_string(), "$More(a, $More(b, c), $End))");
        assert_eq!(format!("{list:#}"), r#"$More("a", $More("b, c)", $End))"#);
    }

    #[test]
    fn a_value_that_holds_an_adt_symbol_is_read_back_from_its_text() {
        let list = names(&["read", "back"]);
        assert_eq!(Names::from_text(&list.to_string()), Some(list));
    }

    #[test]
    fn an_adt_symbol_prints_for_debugging_as_its_value_does() {
        let symbol = intern_adt(Names::End);
        assert_eq!(format!("{symbol:?}"), "End");
    }

    #[test]
    fn an_adt_symbol_never_interned_prints_its_position_for_debugging() {
        let key = AdtSymbol::<Names>::from_index(u32::MAX as usize - 1).expect("fits a symbol");
        assert_eq!(format!("{key:?}"), "AdtSymbol(4294967294)");
    }

    /// The sign of a zero is all that goes: every other value is itself.
    // Cases: value, value held.
    #[rstest]
    #[case::a_negative_zero(-0.0, 0.0)]
    #[case::a_zero(0.0, 0.0)]
    #[case::a_negative_number(-1.5, -1.5)]
    #[case::the_least_positive_number(f64::from_bits(1), f64::from_bits(1))]
    #[case::negative_infinity(f64::NEG_INFINITY, f64::NEG_INFINITY)]
    #[case::a_negative_nan(-f64::NAN, -f64::NAN)]
    #[case::a_signaling_nan(
        f64::from_bits(0x7ff0_0000_0000_0001),
        f64::from_bits(0x7ff0_0000_0000_0001)
    )]
    fn normalize_zero_drops_the_sign_of_a_zero_alone(#[case] value: f64, #[case] held: f64) {
        let normalized = normalize_zero(OrderedFloat(value));
        assert_eq!(normalized.0.to_bits(), held.to_bits());
    }
}
