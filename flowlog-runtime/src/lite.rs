//! Lite batch evaluation: the dataflow operators (`crate::operators`),
//! each computed where it is called, over rows in memory, rather than
//! built into a timely dataflow that is stepped to completion afterwards.
//!
//! A lite engine is a batch engine's generated code with its operator
//! paths pointed here: the same calls, with the same arguments and
//! closures, in the same order, on one thread. It needs neither timely nor
//! differential, so it builds without the `dataflow` feature. Each piece
//! of the dataflow has a lite counterpart:
//!
//! | Dataflow                       | Lite                                |
//! |--------------------------------|-------------------------------------|
//! | collection: a stream of diffs  | [`Collection`]: rows in a vector    |
//! | arrangement: an indexed trace  | [`Arrangement`]: rows sorted by key |
//! | operator: scheduled by timely  | function: runs when called          |
//! | iterative scope, its feedback  | [`Scope::scoped`], [`Variable`]     |
//! | input session, its loader      | [`input`]                           |
//!
//! Every relation of a batch program is a presence (`diff::Static`)
//! relation, so a collection stands for a set: it may hold a row more than
//! once until a [`dedup`] or an arrangement drops the copies, and no
//! operator depends on how many copies there are.
//!
//! A loop iterates naively: each iteration runs its rules over every row
//! its variables hold, not only over those the iteration before added.
//!
//! A string column holds a [`Text`] unless the program interns its
//! strings: copying a row then shares its strings' text rather than
//! copying it.
//!
//! A large program's statements run in parts, each in a function of its
//! own ([`outline`]), which the compiler optimizes apart from the others.
//!
//! [`input`]: fn@input

mod arrangement;
mod collection;
mod input;
mod iteration;
mod operators;
mod text;

pub use arrangement::Arranged;
pub use arrangement::Arrangement;
pub use arrangement::KeyArrangement;
pub use arrangement::arrange;
pub use arrangement::arrange_self;
pub use collection::Collection;
pub use input::input;
pub use input::with_facts;
pub use iteration::LoopScope;
pub use iteration::Scope;
pub use iteration::Variable;
pub use operators::New;
pub use operators::Outer;
pub use operators::antijoin;
pub use operators::dedup;
pub use operators::filter;
pub use operators::join;
pub use operators::lookup;
pub use operators::lookup_range;
pub use operators::map;
pub use operators::map_in_place;
pub use operators::unit;
pub use text::Text;

/// Returns `f()`, run in a function of its own, which is never inlined.
///
/// An optimizer's time on a function grows faster than the function: one
/// function of a large program's thousands of statements takes it
/// minutes. A lite engine runs such statements in parts, each a closure
/// this function runs.
#[inline(never)]
pub fn outline<R>(f: impl FnOnce() -> R) -> R {
    f()
}
