//! Layout constraints, direct alignment search, and local conversion costs.
//! Costs hold their direct inputs without traversing producer chains.

use super::layout_plan::LayoutLocation;
use super::layout_plan::StepLocation;
use crate::planner::RelationBinding;
use crate::planner::Transformation;

pub(super) mod calc_cost;
pub(super) mod conversion_cost;
mod direct_mapping;
mod optimize;
mod utils;

/// An immediate producer with its original physical layout. Native objects
/// are borrowed so candidate evaluation does not need another plan lookup.
#[derive(Debug, Clone, Copy)]
pub(super) enum Source<'plan> {
    Input {
        relation: u64,
        width: usize,
    },
    Transformation {
        location: StepLocation,
        step: &'plan Transformation,
    },
    BindingCollapse {
        stratum: usize,
        relation: u64,
        binding: &'plan RelationBinding,
    },
    BindingOutput {
        binding: &'plan RelationBinding,
    },
    Unit,
}

impl Source<'_> {
    #[must_use]
    pub(super) fn layout(self) -> Option<LayoutLocation> {
        match self {
            Self::Input { relation, .. } => Some(LayoutLocation::Input(relation)),
            Self::Transformation { location, .. } => Some(LayoutLocation::Transformation(location)),
            Self::BindingCollapse {
                stratum, relation, ..
            } => Some(LayoutLocation::BindingCollapse { stratum, relation }),
            Self::BindingOutput { .. } | Self::Unit => None,
        }
    }

    #[must_use]
    pub(super) fn arity(self) -> (usize, usize) {
        match self {
            Self::Input { width, .. } => (0, width),
            Self::Transformation { step, .. } => step.output().arity(),
            Self::BindingCollapse { binding, .. } => binding.collapse().arity(),
            Self::BindingOutput { binding, .. } => binding.output().arity(),
            Self::Unit => (0, 0),
        }
    }
}
