//! Layout variables, native producer lookups, and conversion costs. Candidate
//! evaluation reads the existing plan without constructing another plan graph.

pub(super) mod calc_cost;
pub(super) mod feed_cost;
pub(super) mod plan_index;
pub(super) mod variables;
