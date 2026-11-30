//! Field requests for aligning one layout region with one selected neighbor.
//! Only ordinary joins expose a choice of physical left and right sides.

use std::collections::BTreeSet;

use super::super::plan::LayoutAssignment;
use super::super::plan::StepLocation;
use super::feed_cost::FeedCost;
use super::plan_index::PlanIndex;
use super::plan_index::Source;
use super::variables::Column;
use super::variables::Variable;
use super::variables::Variables;
use crate::planner::Operation;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Neighbor {
    Downstream,
    Upstream,
}

impl Neighbor {
    /// Requests upstream columns in target order, or target columns in scan
    /// order. Columns with no direct lineage leave upstream orders unchanged.
    #[must_use]
    pub(super) fn requested_columns(
        self,
        index: &PlanIndex<'_>,
        cost: &FeedCost,
        choice: &LayoutAssignment,
    ) -> Option<Vec<Column>> {
        match self {
            Self::Downstream => cost.upstream_columns(index, choice),
            Self::Upstream => cost.scan_columns(index, choice),
        }
    }
}

/// The independent choices that can change one sorting contribution.
#[derive(Debug, Default)]
pub(super) struct Mapping {
    pub(super) inputs: BTreeSet<Variable>,
    pub(super) joins: BTreeSet<StepLocation>,
}

impl Mapping {
    #[must_use]
    pub(super) fn new(index: &PlanIndex<'_>, variables: &Variables, cost: &FeedCost) -> Self {
        let mut mapping = Self::default();
        for source in cost.sources(index) {
            if let Source::Transformation(location) = source {
                let step = index.transformation(location);
                let raw = cost.raw_output == Some(location);
                if matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv) && raw {
                    mapping.joins.insert(location);
                    mapping.inputs.insert(Variable::Join(location));
                }
                if raw {
                    continue;
                }
            }
            if let Some(output) = source.layout() {
                mapping.inputs.extend(variables.output(output));
            }
        }
        mapping
    }
}

/// Changes a join's physical sides without modifying the native plan.
pub(super) fn flip_join(choice: &mut LayoutAssignment, location: StepLocation) {
    if !choice.swapped_joins.remove(&location) {
        choice.swapped_joins.insert(location);
    }
}
