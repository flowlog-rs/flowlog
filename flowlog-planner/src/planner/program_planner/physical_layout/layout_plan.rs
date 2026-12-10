//! Stable native plan locations and candidate choices. Locations refer to the
//! original plan, before rewriting updates content fingerprints.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::rewrite::LayoutPermutation;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum StepScope {
    Static,
    NonStatic,
    Recursive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct StepLocation {
    pub(super) stratum: usize,
    pub(super) scope: StepScope,
    pub(super) index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum LayoutLocation {
    Input(u64),
    Transformation(StepLocation),
    /// Input indices name the original sides: zero is left and one is right.
    TransformationInput {
        step: StepLocation,
        input: usize,
    },
    BindingContributor {
        stratum: usize,
        relation: u64,
        contributor: usize,
    },
    BindingCollapse {
        stratum: usize,
        relation: u64,
    },
}

/// Permutations use the original slots within each key or value region.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct LayoutAssignment {
    pub(super) layouts: BTreeMap<LayoutLocation, LayoutPermutation>,
    pub(super) swapped_joins: BTreeSet<StepLocation>,
}

impl LayoutAssignment {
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

    #[must_use]
    pub(super) fn is_swapped(&self, location: StepLocation) -> bool {
        self.swapped_joins.contains(&location)
    }
}
