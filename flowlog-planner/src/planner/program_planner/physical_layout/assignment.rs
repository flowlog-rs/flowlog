//! The layouts selected for a plan and the locations they are selected at.
//! Locations refer to the original plan, before rewriting updates content
//! fingerprints.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::rewrite::LayoutPermutation;

/// Where a step of a stratum runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum StepScope {
    /// Outside the loop, over static rows: once.
    Static,
    /// Outside the loop, over rows that change with each epoch.
    NonStatic,
    /// Inside the stratum's loop.
    Recursive,
}

/// A step: the one at `index` among those that run in `scope`, in the
/// stratum at position `stratum`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct StepLocation {
    pub(super) stratum: usize,
    pub(super) scope: StepScope,
    pub(super) index: usize,
}

/// A place in the plan where a layout is selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum LayoutLocation {
    /// The rows the input relation of this fingerprint is loaded as.
    Input(u64),
    /// What a step emits. Not selected for a keying of rows that only a
    /// join of its stratum and scope reads, outside a loop: it emits the
    /// layout of that join's input.
    Transformation(StepLocation),
    /// What a step that is not a map reads as one of its inputs. Input
    /// indices name the original sides: zero is left and one is right.
    TransformationInput { step: StepLocation, input: usize },
    /// What the binding of `relation` reads as the contributor at position
    /// `contributor`.
    BindingContributor {
        stratum: usize,
        relation: u64,
        contributor: usize,
    },
    /// What the binding of `relation` collapses its inputs to.
    BindingCollapse { stratum: usize, relation: u64 },
}

/// The layouts selected for a plan and the joins that exchange their
/// sides. Permutations use the original slots within each key or value
/// region.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct LayoutAssignment {
    pub(super) layouts: BTreeMap<LayoutLocation, LayoutPermutation>,
    pub(super) swapped_joins: BTreeSet<StepLocation>,
}

impl LayoutAssignment {
    /// Returns the layout selected at `location`, which holds a collection
    /// of `arity`: the layout it already has when none is selected.
    #[must_use]
    pub(super) fn layout(
        &self,
        location: LayoutLocation,
        arity: (usize, usize),
    ) -> LayoutPermutation {
        self.layouts
            .get(&location)
            .cloned()
            .unwrap_or_else(|| LayoutPermutation::identity(arity))
    }

    /// Returns `true` if the join at `location` exchanges its sides.
    #[must_use]
    pub(super) fn is_swapped(&self, location: StepLocation) -> bool {
        self.swapped_joins.contains(&location)
    }
}
