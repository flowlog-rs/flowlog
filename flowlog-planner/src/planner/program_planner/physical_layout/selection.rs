//! Scores a layout assignment by the sorting it costs.
//!
//! Every place of the plan that emits rows in a layout is a cost term:
//! a step, an adapter between a producer and a reader, an input of a
//! binding. `cost` lists the terms of a plan and sums their scores for an
//! assignment; `conversion` turns one term under an assignment into the
//! reordering it performs. A term holds its direct inputs, so scoring it
//! does not follow producer chains.
//!
//! Terms are prepared from the plan before the rewrite, one per place a
//! conversion can happen. The rewrite can then share a map or an adapter
//! that was charged here as separate conversions.

use flowlog_parser::Program;

use super::assignment::LayoutAssignment;
use super::assignment::LayoutLocation;
use super::assignment::StepLocation;
use crate::planner::Collection;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;

mod conversion;
pub(super) mod cost;
mod direct_mapping;
mod optimize;

/// Returns the assignment the layout search selects for `plan`, which was
/// planned from `program`; the empty assignment when it finds none that
/// scores lower than the plan's own layouts.
///
/// # Errors
///
/// Returns an internal error when the cost terms of `plan` cannot be
/// listed (see [`cost::prepare_costs`]) or searched (see
/// [`optimize::optimize`]).
pub(super) fn select(
    plan: &[StratumPlanner],
    program: &Program,
) -> Result<LayoutAssignment, PlanError> {
    let costs = cost::prepare_costs(plan, program)?;
    optimize::optimize(plan, &costs)
}

/// What a part of the plan emits: a loaded input, a step's output, or a
/// binding's collapse or export. Native objects are borrowed so candidate
/// evaluation does not need another plan lookup.
#[derive(Debug, Clone, Copy)]
pub(super) enum Producer<'plan> {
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
        /// `true` for the loop's feedback variable, `false` for what leaves
        /// the loop. The two share one layout choice.
        feedback: bool,
    },
    BindingOutput {
        binding: &'plan RelationBinding,
    },
    Unit,
}

impl Producer<'_> {
    /// Returns where the layout it emits is selected; `None` for one that
    /// always emits the layout it was planned with.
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

    /// Returns how many key and value columns it emits.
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

/// One input of a step or of a binding. The reader selects the layout it
/// wants at a location of its own, apart from the one its producer emits;
/// where the two differ, the rewrite puts an adapter between them.
#[derive(Debug, Clone, Copy)]
pub(super) struct InputView<'plan> {
    /// Where the layout the reader wants is selected.
    pub(super) location: LayoutLocation,
    /// What the reader reads.
    pub(super) producer: Producer<'plan>,
    /// The input as the reader names it: the producer's rows under the
    /// reader's own column names.
    pub(super) reader: &'plan Collection,
}

/// One end of a cost term: what a producer emits, or what a reader reads.
#[derive(Debug, Clone, Copy)]
pub(super) enum Source<'plan> {
    Produced(Producer<'plan>),
    Read(InputView<'plan>),
}

impl<'plan> Source<'plan> {
    /// Returns where the layout at this end is selected: the producer's
    /// own location, or the reader's.
    #[must_use]
    pub(super) fn layout(self) -> Option<LayoutLocation> {
        match self {
            Self::Produced(producer) => producer.layout(),
            Self::Read(view) => Some(view.location),
        }
    }

    /// Returns what is emitted behind this end: the producer itself, or
    /// the one a reader reads.
    #[must_use]
    pub(super) fn producer(self) -> Producer<'plan> {
        match self {
            Self::Produced(producer) => producer,
            Self::Read(view) => view.producer,
        }
    }

    /// Returns how many key and value columns this end holds.
    #[must_use]
    pub(super) fn arity(self) -> (usize, usize) {
        match self {
            Self::Produced(producer) => producer.arity(),
            Self::Read(view) => view.reader.arity(),
        }
    }
}
