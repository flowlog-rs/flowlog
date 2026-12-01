//! Physical field-layout choices and their application to native plan steps.
//!
//! `rewrite` keeps expressions and collection metadata consistent when an
//! operator's inputs, output columns, or join direction change.

mod plan;
#[expect(
    dead_code,
    unused_imports,
    reason = "Later stack layers connect the binding rewriter and layout optimizer."
)]
mod rewrite;
