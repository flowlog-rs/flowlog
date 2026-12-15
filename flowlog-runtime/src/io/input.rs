//! Reading a relation's rows into the engine.
//!
//! [`Loader`] owns the session, applies update weights, and manages progress.
//! Internally, `reader` selects each worker's share of a source and yields
//! decoded rows. `decode` parses text cells or converts typed host fields
//! into the relation's tuple representation. `with_kept_sqlite_connections`
//! brackets the startup load, within which a worker reads every relation
//! of a SQLite database through one connection.
//!
//! Only `decode` serves a lite engine, which loads its rows itself; the
//! rest needs the `dataflow` feature.

pub(crate) mod decode;
#[cfg(feature = "dataflow")]
pub(crate) mod loader;
#[cfg(feature = "dataflow")]
pub(crate) mod reader;

#[cfg(feature = "dataflow")]
pub use loader::Loader;
#[cfg(all(feature = "dataflow", feature = "sqlite"))]
pub use reader::sqlite::with_kept_sqlite_connections;
