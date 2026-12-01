//! Validated column permutations and atomic rewrites of native operators.

mod binding_rewrite;
mod expression_rewrite;
mod permutation;
mod plan_rewrite;
mod transformation_rewrite;
mod upstream_rewrite;

pub(super) use permutation::LayoutPermutation;
pub(super) use plan_rewrite::apply;
pub(super) use transformation_rewrite::InputRewrite;
pub(super) use transformation_rewrite::JoinOrientation;
