//! Physical field-layout choices and their application to native plan steps.
//!
//! `column_order` is one new column order. `assignment` holds which order
//! is selected where. `selection` scores an assignment by the conversions
//! it costs. `rewrite` applies an assignment, keeping expressions and
//! collection metadata consistent when an operator's inputs, output
//! columns, or join direction change.

mod assignment;
mod column_order;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "A later stack layer calls the rewrite from the layout optimizer."
    )
)]
mod rewrite;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Later stack layers select and apply native layouts."
    )
)]
mod selection;
