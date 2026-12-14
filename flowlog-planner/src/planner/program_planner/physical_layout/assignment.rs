//! A layout assignment: which column order is selected at which place of a
//! plan. `rewrite` applies one.
//!
//! A place is named by position ([`StepLocation`], [`LayoutLocation`]),
//! not by fingerprint: a fingerprint follows content, so rewriting a
//! collection renames it and everything computed from it. The positions
//! are those of the plan before the rewrite; they do not index the
//! rewritten plan, which gains adapters.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use super::column_order::ColumnOrder;

/// Where a step of a stratum runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum StepScope {
    /// Outside the loop, over static rows, so it runs once.
    Static,
    /// Outside the loop, over rows that change with each epoch.
    NonStatic,
    /// Inside the stratum's loop.
    Recursive,
}

impl fmt::Display for StepScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Static => "static",
            Self::NonStatic => "non-static",
            Self::Recursive => "recursive",
        })
    }
}

/// A step: the one at `index` among those that run in `scope`, in the
/// stratum at position `stratum`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct StepLocation {
    pub(super) stratum: usize,
    pub(super) scope: StepScope,
    pub(super) index: usize,
}

impl fmt::Display for StepLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            stratum,
            scope,
            index,
        } = self;
        write!(f, "{scope} step {index} of stratum {stratum}")
    }
}

/// A place in the plan where a layout is selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum LayoutLocation {
    /// The rows the input relation of this fingerprint is loaded as.
    Input(u64),
    /// What a step emits.
    Transformation(StepLocation),
    /// What a step that is not a map reads as one of its inputs. Input
    /// indices name the original sides: zero is left and one is right.
    TransformationInput { step: StepLocation, input: usize },
    /// What the binding of `relation` collapses its inputs to, and so
    /// reads each of them as.
    BindingCollapse { stratum: usize, relation: u64 },
}

impl fmt::Display for LayoutLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(relation) => write!(f, "input relation 0x{relation:016x}"),
            Self::Transformation(step) => write!(f, "the output of {step}"),
            Self::TransformationInput { step, input } => write!(f, "input {input} of {step}"),
            Self::BindingCollapse { stratum, relation } => write!(
                f,
                "the collapse of relation 0x{relation:016x} in stratum {stratum}"
            ),
        }
    }
}

/// The layouts selected for a plan and the joins that exchange their
/// sides. Column orders use the original slots within the key block and
/// the value block.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct LayoutAssignment {
    pub(super) layouts: BTreeMap<LayoutLocation, ColumnOrder>,
    pub(super) swapped_joins: BTreeSet<StepLocation>,
}

impl LayoutAssignment {
    /// Returns the layout selected at `location`, which holds a collection
    /// of `arity`: the layout it already has when none is selected.
    #[must_use]
    pub(super) fn layout(&self, location: LayoutLocation, arity: (usize, usize)) -> ColumnOrder {
        self.layouts
            .get(&location)
            .cloned()
            .unwrap_or_else(|| ColumnOrder::identity(arity))
    }

    /// Returns `true` if this assignment keeps every layout and every join
    /// direction of the plan.
    #[must_use]
    pub(super) fn is_empty(&self) -> bool {
        self.layouts.is_empty() && self.swapped_joins.is_empty()
    }

    /// Returns `true` if the join at `location` exchanges its sides.
    #[must_use]
    pub(super) fn is_swapped(&self, location: StepLocation) -> bool {
        self.swapped_joins.contains(&location)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    const STEP: StepLocation = StepLocation {
        stratum: 0,
        scope: StepScope::Static,
        index: 2,
    };

    // Cases: location, how an error message names it.
    #[rstest]
    #[case::input(LayoutLocation::Input(0x2a), "input relation 0x000000000000002a")]
    #[case::step(
        LayoutLocation::Transformation(STEP),
        "the output of static step 2 of stratum 0"
    )]
    #[case::step_input(
        LayoutLocation::TransformationInput {
            step: StepLocation { stratum: 1, scope: StepScope::Recursive, index: 0 },
            input: 1,
        },
        "input 1 of recursive step 0 of stratum 1",
    )]
    #[case::non_static_step(
        LayoutLocation::Transformation(StepLocation { scope: StepScope::NonStatic, ..STEP }),
        "the output of non-static step 2 of stratum 0",
    )]
    #[case::collapse(
        LayoutLocation::BindingCollapse { stratum: 3, relation: 0x2a },
        "the collapse of relation 0x000000000000002a in stratum 3",
    )]
    fn a_location_is_shown_by_its_place_in_the_plan(
        #[case] location: LayoutLocation,
        #[case] expected: &str,
    ) {
        assert_eq!(location.to_string(), expected);
    }

    #[test]
    fn layout_returns_the_order_selected_at_a_location() {
        let order = ColumnOrder::try_new(vec![1, 0], vec![0]).unwrap();
        let mut assignment = LayoutAssignment::default();
        assignment
            .layouts
            .insert(LayoutLocation::Transformation(STEP), order.clone());

        assert_eq!(
            assignment.layout(LayoutLocation::Transformation(STEP), (2, 1)),
            order
        );
    }

    #[test]
    fn layout_keeps_the_order_of_a_location_with_none_selected() {
        let assignment = LayoutAssignment::default();

        assert_eq!(
            assignment.layout(LayoutLocation::Input(7), (2, 1)),
            ColumnOrder::try_new(vec![0, 1], vec![0]).unwrap()
        );
    }

    // Cases: layouts selected, joins swapped, empty.
    #[rstest]
    #[case::nothing_selected(false, false, true)]
    #[case::a_layout(true, false, false)]
    #[case::a_swapped_join(false, true, false)]
    fn an_assignment_is_empty_when_it_selects_no_layout_and_swaps_no_join(
        #[case] selects_layout: bool,
        #[case] swaps_join: bool,
        #[case] empty: bool,
    ) {
        let mut assignment = LayoutAssignment::default();
        if selects_layout {
            assignment
                .layouts
                .insert(LayoutLocation::Input(1), ColumnOrder::identity((0, 2)));
        }
        if swaps_join {
            assignment.swapped_joins.insert(STEP);
        }

        assert_eq!(assignment.is_empty(), empty);
    }

    #[test]
    fn is_swapped_holds_only_for_a_join_that_exchanges_its_sides() {
        let mut assignment = LayoutAssignment::default();
        assignment.swapped_joins.insert(STEP);

        assert!(assignment.is_swapped(STEP));
        assert!(!assignment.is_swapped(StepLocation { index: 3, ..STEP }));
    }
}
