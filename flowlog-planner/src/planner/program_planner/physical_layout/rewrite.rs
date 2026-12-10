//! Validated column permutations and atomic rewrites of native operators.

mod expression_rewrite;
mod permutation;
mod transformation_rewrite;

pub(super) use permutation::LayoutPermutation;
pub(super) use transformation_rewrite::InputRewrite;
pub(super) use transformation_rewrite::JoinOrientation;
