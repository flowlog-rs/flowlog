//! The shared tables: [`Interner`] behind [`super::intern`] and
//! [`super::resolve`], and [`AdtInterner`] behind [`super::intern_adt`]
//! and [`super::resolve_adt`].

use std::hash::Hash;

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use rustc_hash::FxBuildHasher;

use crate::intern::AdtSymbol;
use crate::intern::Symbol;

// =============================================================================
// Interner
// =============================================================================

/// A thread-safe table of strings, each stored once and numbered in the
/// order the table first received it.
///
/// The table never frees a string or reassigns a [`Symbol`], so a text
/// borrowed from it lives as long as the process.
pub(super) struct Interner {
    symbols: DashMap<&'static str, Symbol, FxBuildHasher>,
    texts: boxcar::Vec<&'static str>,
}

impl Default for Interner {
    fn default() -> Self {
        // Interned texts come from the program (`.dl` literals and input
        // facts), never from an adversary, so we take `FxBuildHasher` over
        // the default SipHash for the per-byte win, accepting that the table
        // would be wide open to HashDoS if untrusted input ever reached it.
        Self {
            symbols: DashMap::with_hasher(FxBuildHasher),
            texts: boxcar::Vec::new(),
        }
    }
}

impl Interner {
    /// Returns the symbol of `s`, storing `s` first if no thread has yet.
    ///
    /// Every thread receives the same symbol for the same text, and a text
    /// stored after another receives the greater symbol.
    ///
    /// # Panics
    ///
    /// If `s` is new and the table already holds `u32::MAX` strings.
    pub(super) fn intern(&self, s: &str) -> Symbol {
        if let Some(symbol) = self.symbols.get(s) {
            return *symbol;
        }
        // The map owns its key for the life of the process, so the text is
        // leaked rather than arena-packed: each distinct string costs one
        // allocation, on its first `intern` only, and no code here is
        // `unsafe`. The entry API needs that owned key before it says whether
        // the text is new, so when two threads store the same new text at
        // once, the loser's copy leaks too; such races are rare, and the
        // table frees nothing anyway.
        let text: &'static str = Box::leak(Box::from(s));
        *self.symbols.entry(text).or_insert_with(|| {
            let index = self.texts.push(text);
            Symbol::from_index(index).unwrap_or_else(|| {
                panic!("string interner cannot hold more than {} strings", u32::MAX)
            })
        })
    }

    /// Returns the text stored under `symbol`, or `None` if the table has
    /// not stored one.
    #[must_use]
    pub(super) fn resolve(&self, symbol: Symbol) -> Option<&'static str> {
        self.texts.get(symbol.index()).copied()
    }

    /// Iterates over symbols and strings from the zero-based `start` index.
    /// Concurrent insertions may be omitted.
    #[cfg(feature = "sqlite")]
    pub(super) fn iter_from(&self, start: usize) -> impl Iterator<Item = (Symbol, &'static str)> {
        (start..self.texts.count()).filter_map(|position| {
            let text = *self.texts.get(position)?;
            let symbol = Symbol::from_index(position).expect("a stored position fits a symbol");
            Some((symbol, text))
        })
    }
}

// =============================================================================
// AdtInterner
// =============================================================================

/// A thread-safe table of the values of one algebraic data type, each
/// given one symbol, numbered in the order the table first received it.
///
/// The table never frees a value or reassigns an [`AdtSymbol`], so a
/// value borrowed from it lives as long as the table.
// A value no row holds any more stays stored, as a string of `Interner`
// does: a symbol is then a number that is copied and compared with no
// count to keep, at the cost of that memory until the table goes.
//
// The table holds each value twice, as the key that finds its symbol and
// in the list that finds it by position, where `Interner` leaks one text
// for both. A value is its fields inline, numbers and symbols, so the
// second copy costs its size again.
pub struct AdtInterner<A> {
    symbols: DashMap<A, AdtSymbol<A>, FxBuildHasher>,
    values: boxcar::Vec<A>,
}

impl<A: Eq + Hash> Default for AdtInterner<A> {
    fn default() -> Self {
        // The values come from the program and its inputs, as the strings
        // of `Interner` do, and take `FxBuildHasher` for the same reason.
        Self {
            symbols: DashMap::with_hasher(FxBuildHasher),
            values: boxcar::Vec::new(),
        }
    }
}

impl<A: Clone + Eq + Hash> AdtInterner<A> {
    /// Returns the symbol of `value`, storing `value` first if no thread
    /// has yet.
    ///
    /// Every thread receives the same symbol for equal values, and a
    /// value stored after another receives the greater symbol.
    ///
    /// # Panics
    ///
    /// If `value` is new and the table already holds `u32::MAX` values.
    pub(super) fn intern(&self, value: A) -> AdtSymbol<A> {
        if let Some(symbol) = self.symbols.get(&value) {
            return *symbol;
        }
        // The entry holds its shard of the map until the symbol is in it,
        // so of two threads that store one new value at once, the second
        // finds the first's symbol.
        match self.symbols.entry(value) {
            Entry::Occupied(stored) => *stored.get(),
            Entry::Vacant(vacant) => {
                let index = self.values.push(vacant.key().clone());
                let symbol = AdtSymbol::from_index(index).unwrap_or_else(|| {
                    panic!(
                        "an algebraic data type's interner cannot hold more than {} values",
                        u32::MAX
                    )
                });
                vacant.insert(symbol);
                symbol
            }
        }
    }

    /// Returns the value stored under `symbol`, or `None` if the table
    /// has not stored one.
    #[must_use]
    pub(super) fn resolve(&self, symbol: AdtSymbol<A>) -> Option<&A> {
        self.values.get(symbol.index())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use super::*;

    #[test]
    fn the_same_text_receives_one_symbol() {
        let table = Interner::default();
        assert_eq!(table.intern("same"), table.intern("same"));
    }

    #[test]
    fn distinct_texts_receive_distinct_symbols() {
        let table = Interner::default();
        assert_ne!(table.intern("one"), table.intern("two"));
    }

    /// Symbols number texts densely from the first index in storing order,
    /// which lets a caller index a table of its own by symbol.
    #[test]
    fn symbols_number_texts_in_storing_order() {
        let table = Interner::default();
        let indices: Vec<usize> = ["first", "second", "third"]
            .map(|text| table.intern(text).index())
            .to_vec();
        assert_eq!(indices, [0, 1, 2]);
    }

    #[test]
    fn resolve_returns_the_stored_text() {
        let table = Interner::default();
        let symbol = table.intern("stored");
        assert_eq!(table.resolve(symbol), Some("stored"));
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn iter_from_starts_at_the_given_index() {
        let table = Interner::default();
        let symbols = ["zero", "one", "two"].map(|text| table.intern(text));
        let walked: Vec<(Symbol, &str)> = table.iter_from(1).collect();
        assert_eq!(walked, vec![(symbols[1], "one"), (symbols[2], "two")]);
    }

    #[test]
    fn resolve_is_none_for_a_symbol_the_table_never_stored() {
        let table = Interner::default();
        let symbol = Symbol::from_index(7).expect("fits a symbol");
        assert_eq!(table.resolve(symbol), None);
    }

    /// Threads storing one set of new texts at once agree on every symbol
    /// and store each text once, however the races go.
    #[test]
    fn racing_threads_agree_on_symbols() {
        const THREADS: usize = 8;
        const TEXTS: usize = 256;
        let table = Interner::default();
        let texts: Vec<String> = (0..TEXTS).map(|i| format!("raced-{i}")).collect();
        let answers: Vec<Vec<Symbol>> = thread::scope(|scope| {
            let workers: Vec<_> = (0..THREADS)
                .map(|_| scope.spawn(|| texts.iter().map(|text| table.intern(text)).collect()))
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().expect("a worker panicked"))
                .collect()
        });
        for answer in &answers {
            assert_eq!(answer, &answers[0]);
        }
        let mut indices: Vec<usize> = answers[0].iter().map(|symbol| symbol.index()).collect();
        indices.sort_unstable();
        assert_eq!(indices, (0..TEXTS).collect::<Vec<_>>());
        for (text, &symbol) in texts.iter().zip(&answers[0]) {
            assert_eq!(table.resolve(symbol), Some(text.as_str()));
        }
    }

    #[test]
    fn equal_values_receive_one_adt_symbol() {
        let table = AdtInterner::default();
        let first = table.intern("same".to_owned());
        assert!(first == table.intern("same".to_owned()));
    }

    #[test]
    fn distinct_values_receive_distinct_adt_symbols() {
        let table = AdtInterner::default();
        assert!(table.intern("one") != table.intern("two"));
    }

    #[test]
    fn adt_symbols_number_values_in_storing_order() {
        let table = AdtInterner::default();
        let indices =
            ["first", "second", "first", "third"].map(|value| table.intern(value).index());
        assert_eq!(indices, [0, 1, 0, 2]);
    }

    #[test]
    fn resolve_returns_the_stored_value() {
        let table = AdtInterner::default();
        let symbol = table.intern("stored");
        assert_eq!(table.resolve(symbol), Some(&"stored"));
    }

    #[test]
    fn resolve_is_none_for_an_adt_symbol_the_table_never_stored() {
        let table = AdtInterner::default();
        table.intern("only");
        let symbol = AdtSymbol::from_index(7).expect("fits a symbol");
        assert_eq!(table.resolve(symbol), None);
    }

    /// Threads storing one set of new values at once agree on every
    /// symbol and store each value once, however the races go.
    #[test]
    fn racing_threads_agree_on_adt_symbols() {
        const THREADS: usize = 8;
        const VALUES: usize = 256;
        let table = AdtInterner::default();
        let barrier = Barrier::new(THREADS);
        let answers: Vec<Vec<AdtSymbol<usize>>> = thread::scope(|scope| {
            let workers: Vec<_> = (0..THREADS)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        (0..VALUES).map(|value| table.intern(value)).collect()
                    })
                })
                .collect();
            workers
                .into_iter()
                .map(|worker| worker.join().expect("a worker panicked"))
                .collect()
        });
        for answer in &answers {
            assert!(answer == &answers[0], "two threads disagree on a symbol");
        }
        let mut indices: Vec<usize> = answers[0].iter().map(|symbol| symbol.index()).collect();
        indices.sort_unstable();
        assert_eq!(indices, (0..VALUES).collect::<Vec<_>>());
        let values_with_symbols = (0..VALUES).zip(&answers[0]);
        for (value, &symbol) in values_with_symbols {
            assert_eq!(table.resolve(symbol), Some(&value));
        }
    }
}
