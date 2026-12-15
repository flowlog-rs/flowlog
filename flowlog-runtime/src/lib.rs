//! FlowLog runtime: types and re-exports consumed by generated code.
//!
//! This crate is the runtime half of the FlowLog toolchain. Code generated
//! by `flowlog-build` runs on it, and so do executables built by
//! `flowlog-compiler`. The `cli` and `shell` features serve those
//! executables with argument parsing and the interactive shell. In library
//! mode, pair it with `flowlog-build` in your `[build-dependencies]`:
//!
//! ```toml
//! [dependencies]
//! flowlog-runtime = "0.7"
//!
//! [build-dependencies]
//! flowlog-build = "0.8"
//! ```
//!
//! Call [`initialize`] during startup, before runtime I/O or worker threads.
//! A library engine's `with_recursion_limit` takes a [`RecursionLimit`],
//! which bounds its loops; [`Loops`] shares it with every worker.
//!
//! ## What's in this crate
//!
//! | Module | Purpose |
//! |--------|---------|
//! | [`adt`] | Columns of an algebraic data type |
//! | [`diff`] | Update weights and their arithmetic |
//! | [`io`] | Reading relations into the engine, and the helpers around it |
//! | [`error`] | Runtime I/O and profiling registration errors |
//! | [`intern`] | Thread-safe string interning pool |
//! | [`profile`] | Operator metrics, heap accounting, and profiling tables |
//! | [`operators`] | Named dataflow operators used by generated rules |
//! | [`lite`] | The same operators, computed on the calling thread for a lite engine |
//! | [`arith`] | Arithmetic operators whose semantics FlowLog defines itself |
//! | [`time`] | Engine and loop timestamps |
//! | [`txn`] | Transactions, and their broadcast to incremental workers |
//! | `shell` | Interactive shell of incremental executables (`shell` feature) |
//!
//! The `dataflow` feature, on by default, provides `operators`, `profile`,
//! and the timely and differential dataflow they run on. A lite engine
//! needs none of it, so its crate may turn the default features off.
//!
//! The re-exported crates (`timely`, `differential_dataflow`, etc.) are
//! used internally by the generated code; you should not need to
//! reference them directly.

pub mod adt;
#[cfg(feature = "cli")]
mod args;
pub mod arith;
pub mod diff;
pub mod error;
mod failure;
mod init;
pub mod intern;
pub mod io;
pub mod lite;
#[cfg(feature = "dataflow")]
pub mod operators;
#[cfg(feature = "dataflow")]
pub mod profile;
mod recursion;
pub mod row;
#[cfg(feature = "shell")]
pub mod shell;
pub mod time;
pub mod txn;

// Re-exports for generated code, which names these crates only through
// them (`::flowlog_runtime::timely::*` and so on) and so always builds
// against this crate's versions. Users should not need them directly.
#[cfg(feature = "dataflow")]
#[doc(hidden)]
pub use differential_dataflow;
pub use error::Origin;
pub use error::Position;
pub use error::RuntimeError;
pub use failure::Failure;
pub use init::initialize;
#[doc(hidden)]
pub use ordered_float;
pub use recursion::Loops;
pub use recursion::RecursionLimit;
#[doc(hidden)]
pub use regex;
#[doc(hidden)]
pub use serde;
#[cfg(feature = "dataflow")]
#[doc(hidden)]
pub use timely;

#[cfg(feature = "cli")]
pub use crate::args::RuntimeArgs;
