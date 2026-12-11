//! Physical field-layout choices and their application to native plan steps.
//!
//! `assignment` holds what is selected and where. `rewrite` applies it,
//! keeping expressions and collection metadata consistent when an
//! operator's inputs, output columns, or join direction change.

mod assignment;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Later stack layers connect the binding rewriter and layout optimizer."
    )
)]
mod rewrite;
