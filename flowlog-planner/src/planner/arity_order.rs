//! Physical field-layout choices and their application to native plan steps.
//!
//! `rewrite` keeps expressions and collection metadata consistent when an
//! operator's inputs, output columns, or join direction change.

mod layout_plan;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Later stack layers connect the binding rewriter and layout optimizer."
    )
)]
mod rewrite;
