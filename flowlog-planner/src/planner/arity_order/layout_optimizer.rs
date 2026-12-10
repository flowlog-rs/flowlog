//! Layout constraints, direct alignment search, and local conversion costs.
//! Costs hold their direct inputs without traversing producer chains.

use std::collections::BTreeMap;

use super::layout_plan::LayoutAssignment;
use super::layout_plan::LayoutLocation;
use super::layout_plan::StepLocation;
use crate::planner::Collection;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;

pub(super) mod calc_cost;
pub(super) mod conversion_cost;
mod direct_mapping;
mod optimize;
mod utils;

/// An immediate producer or a consumer's required view of it. Native objects
/// are borrowed so candidate evaluation does not need another plan lookup.
#[derive(Debug, Clone, Copy)]
pub(super) enum Source<'plan> {
    Input {
        relation: u64,
        width: usize,
    },
    Transformation {
        location: StepLocation,
        layout: LayoutLocation,
        step: &'plan Transformation,
    },
    BindingCollapse {
        stratum: usize,
        relation: u64,
        binding: &'plan RelationBinding,
        // The loop variable and the stream after leave share a layout choice.
        feedback: bool,
    },
    BindingOutput {
        binding: &'plan RelationBinding,
    },
    InputView {
        location: LayoutLocation,
        producer: Option<LayoutLocation>,
        reader: &'plan Collection,
        collapse: Option<&'plan RelationBinding>,
    },
    Unit,
}

impl<'plan> Source<'plan> {
    #[must_use]
    pub(super) fn layout(self) -> Option<LayoutLocation> {
        match self {
            Self::Input { relation, .. } => Some(LayoutLocation::Input(relation)),
            Self::Transformation { layout, .. } => Some(layout),
            Self::BindingCollapse {
                stratum, relation, ..
            } => Some(LayoutLocation::BindingCollapse { stratum, relation }),
            Self::InputView { location, .. } => Some(location),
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
            Self::InputView { reader, .. } => reader.arity(),
            Self::Unit => (0, 0),
        }
    }

    #[must_use]
    fn input_view(self, location: LayoutLocation, reader: &'plan Collection) -> Self {
        let collapse = match self {
            Self::BindingCollapse { binding, .. } => Some(binding),
            Self::InputView { collapse, .. } => collapse,
            Self::Input { .. }
            | Self::Transformation { .. }
            | Self::BindingOutput { .. }
            | Self::Unit => None,
        };
        Self::InputView {
            location,
            producer: self.producer_layout(),
            reader,
            collapse,
        }
    }

    #[must_use]
    fn producer_layout(self) -> Option<LayoutLocation> {
        match self {
            Self::InputView { producer, .. } => producer,
            Self::Input { .. }
            | Self::Transformation { .. }
            | Self::BindingCollapse { .. }
            | Self::BindingOutput { .. }
            | Self::Unit => self.layout(),
        }
    }
}

/// Selects layouts and join directions under the conversion-cost budget.
pub(super) fn optimize(
    plan: &[StratumPlanner],
    input_layouts: &BTreeMap<u64, Vec<TransformationArgument>>,
) -> Result<LayoutAssignment, PlanError> {
    let costs = calc_cost::prepare_costs(plan, input_layouts)?;
    optimize::optimize(plan, &costs)
}
