//! Collecting and emitting relation results.
//!
//! [`Emitter`] collects worker updates and selects their output order.
//! [`encode_lines`] gives a host's rows as the lines of an output file.
//! Internally, `encode` converts tuples into typed rows or text; `writer`
//! owns destination buffering and record layout.

pub(super) mod atomic;
mod emitter;
mod encode;
mod sort;
mod writer;

pub use emitter::Emitter;
pub use writer::file::encode_lines;
#[cfg(feature = "sqlite")]
pub use writer::sqlite::SqliteWriter;
