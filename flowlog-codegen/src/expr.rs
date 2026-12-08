//! Expressions inside operator closures, from a rule's arguments and filters:
//!
//! - [`param`]: the closure's parameters.
//! - [`projection`]: the key and value tuples it emits.
//! - [`compare`] and [`constraint`]: the predicates it filters on.
//! - [`range`]: the range a join's comparisons hold one side's values in.
//! - [`aggregation`]: an aggregation's kind, and the split and merge around
//!   its column or a choice domain's key.
//! - [`term`]: the terms all of the above are built from.

pub(crate) mod aggregation;
pub(crate) mod compare;
pub(crate) mod constraint;
pub(crate) mod param;
pub(crate) mod projection;
pub(crate) mod range;
pub(crate) mod term;
