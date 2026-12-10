//! Direct alignment requests and local key or binding-input constraints.
//! Shared producers keep independent requirements at each consumer input.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::rewrite::LayoutPermutation;
use super::Source;
use super::calc_cost::CostTerm;
use super::conversion_cost::Column;
use super::conversion_cost::SortSite;
use crate::planner::Operation;
use crate::planner::PlanError;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Neighbor {
    Downstream,
    Upstream,
}

impl Neighbor {
    /// Requests upstream columns in target order, or target columns in scan
    /// order. Only columns with direct lineage contribute to upstream requests.
    #[must_use]
    pub(super) fn requested_columns(
        self,
        // Supplies the column correspondence used to form the request.
        // Conversion scores are evaluated separately.
        conversion: &CostTerm<'_>,
        choice: &LayoutAssignment,
    ) -> Option<Vec<Column>> {
        let scan = conversion.analyze(choice)?;
        Some(match self {
            Self::Downstream => scan.source_columns(),
            Self::Upstream => scan.target_columns(),
        })
    }
}

// =============================================================================
// Native search targets
// =============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum LayoutPart {
    Key,
    Value,
}

/// A key or value permutation at its original native plan location.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct LayoutTarget {
    pub(super) output: LayoutLocation,
    pub(super) part: LayoutPart,
}

impl LayoutTarget {
    #[must_use]
    pub(super) fn for_output(output: LayoutLocation) -> [Self; 2] {
        [LayoutPart::Key, LayoutPart::Value].map(|part| Self { output, part })
    }

    /// Resolves one consumer requirement to the order it must follow.
    #[must_use]
    pub(super) fn owner(self, coupled: &BTreeMap<Self, Self>) -> Self {
        coupled.get(&self).copied().unwrap_or(self)
    }

    /// Returns the selected order, or an internal error for a missing source.
    pub(super) fn order(
        self,
        choice: &LayoutAssignment,
        sources: &BTreeMap<LayoutLocation, Source<'_>>,
    ) -> Result<Vec<usize>, PlanError> {
        let layout = choice.layout(self.output, source_arity(sources, self.output)?);
        Ok(match self.part {
            LayoutPart::Key => layout.key().to_vec(),
            LayoutPart::Value => layout.value().to_vec(),
        })
    }

    /// Updates this order and its dependent inputs, preserving their other
    /// layout part. Reports whether the assignment changed. Returns an
    /// internal error for a missing source or an invalid order.
    pub(super) fn set_order(
        self,
        choice: &mut LayoutAssignment,
        sources: &BTreeMap<LayoutLocation, Source<'_>>,
        coupled: &BTreeMap<Self, Self>,
        order: &[usize],
    ) -> Result<bool, PlanError> {
        let owner = self.owner(coupled);
        let dependents = coupled
            .iter()
            .filter_map(|(&dependent, &source)| (source == owner).then_some(dependent))
            .chain(std::iter::once(owner));
        let mut updates = Vec::new();
        for target in dependents {
            let arity = source_arity(sources, target.output)?;
            let current = choice.layout(target.output, arity);
            let layout = match target.part {
                LayoutPart::Key => {
                    LayoutPermutation::try_new(order.to_vec(), current.value().to_vec())?
                }
                LayoutPart::Value => {
                    LayoutPermutation::try_new(current.key().to_vec(), order.to_vec())?
                }
            };
            if layout.arity() != arity {
                return Err(PlanError::internal(format!(
                    "layout target {target:?} requires arity {arity:?}, but order {order:?} \
                     produces {:?}",
                    layout.arity(),
                )));
            }
            let layout = (layout != LayoutPermutation::identity(arity)).then_some(layout);
            if choice.layouts.get(&target.output) != layout.as_ref() {
                updates.push((target.output, layout));
            }
        }
        let changed = !updates.is_empty();
        for (output, layout) in updates {
            if let Some(layout) = layout {
                choice.layouts.insert(output, layout);
            } else {
                choice.layouts.remove(&output);
            }
        }
        Ok(changed)
    }

    /// Preserves unmentioned columns after the requested original slots and
    /// reports whether the assignment changed. Returns an internal error for
    /// a missing source or an invalid order.
    pub(super) fn align(
        self,
        choice: &mut LayoutAssignment,
        sources: &BTreeMap<LayoutLocation, Source<'_>>,
        coupled: &BTreeMap<Self, Self>,
        requested: &[Column],
    ) -> Result<bool, PlanError> {
        let owner = self.owner(coupled);
        let mut ranks = BTreeMap::new();
        let columns = requested.iter().enumerate();
        for (rank, column) in columns {
            let (key_width, _) = source_arity(sources, column.output)?;
            let (part, slot) = if column.field < key_width {
                (LayoutPart::Key, column.field)
            } else {
                (LayoutPart::Value, column.field - key_width)
            };
            let target = Self {
                output: column.output,
                part,
            };
            if target.owner(coupled) == owner {
                ranks.entry(slot).or_insert(rank);
            }
        }
        let mut order = owner.order(choice, sources)?;
        order.sort_by_key(|slot| ranks.get(slot).copied().unwrap_or(usize::MAX));
        owner.set_order(choice, sources, coupled, &order)
    }
}

fn source_arity(
    sources: &BTreeMap<LayoutLocation, Source<'_>>,
    output: LayoutLocation,
) -> Result<(usize, usize), PlanError> {
    sources
        .get(&output)
        .map(|source| source.arity())
        .ok_or_else(|| PlanError::internal(format!("missing source for layout {output:?}")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Target {
    Layout(LayoutTarget),
    Join(StepLocation),
}

/// Couples only consumer requirements: binary keys follow the left input,
/// and binding contributors follow their own collapse. These are
/// disjoint boundaries, so the dependencies have no chains.
///
/// # Panics
///
/// Panics in debug builds if a target is registered twice or its owner
/// itself follows another target.
#[must_use]
pub(super) fn coupled_targets(costs: &[CostTerm<'_>]) -> BTreeMap<LayoutTarget, LayoutTarget> {
    let mut coupled = BTreeMap::new();
    let mut couple = |dependent, owner| {
        let previous = coupled.insert(dependent, owner);
        debug_assert!(
            previous.is_none(),
            "layout target {dependent:?} already has owner {previous:?} while registering {owner:?}"
        );
    };
    for cost in costs {
        if let Source::Transformation { step, .. } = cost.output
            && !step.is_unary()
            && let [Some(left), Some(right)] = [cost.inputs[0].layout(), cost.inputs[1].layout()]
        {
            couple(
                LayoutTarget {
                    output: right,
                    part: LayoutPart::Key,
                },
                LayoutTarget {
                    output: left,
                    part: LayoutPart::Key,
                },
            );
        }
        let SortSite::BindingInput { input, .. } = cost.site else {
            continue;
        };
        let Source::BindingCollapse {
            stratum,
            relation,
            binding,
            ..
        } = cost.output
        else {
            continue;
        };
        if input == 0 && binding.input_seed().is_some() {
            continue;
        }
        if let Some(output) = cost.inputs[0].layout() {
            let collapse = LayoutLocation::BindingCollapse { stratum, relation };
            let parts = LayoutTarget::for_output(output)
                .into_iter()
                .zip(LayoutTarget::for_output(collapse));
            for (dependent, owner) in parts {
                couple(dependent, owner);
            }
        }
    }
    #[cfg(debug_assertions)]
    for (dependent, owner) in &coupled {
        debug_assert!(
            !coupled.contains_key(owner),
            "layout target {dependent:?} follows {owner:?}, which follows {:?}",
            coupled[owner]
        );
    }
    coupled
}

/// Choices that can change a conversion's input scan or target order.
#[derive(Debug, Default)]
pub(super) struct Mapping {
    pub(super) inputs: BTreeSet<Target>,
    pub(super) outputs: BTreeSet<Target>,
    pub(super) join: Option<StepLocation>,
}

impl Mapping {
    #[must_use]
    pub(super) fn new(cost: &CostTerm<'_>, coupled: &BTreeMap<LayoutTarget, LayoutTarget>) -> Self {
        let targets = |source: Source<'_>| {
            source
                .layout()
                .into_iter()
                .flat_map(LayoutTarget::for_output)
                .map(|target| Target::Layout(target.owner(coupled)))
        };
        let mut mapping = Self {
            inputs: cost.inputs.iter().copied().flat_map(targets).collect(),
            outputs: targets(cost.output).collect(),
            join: None,
        };
        if let Source::Transformation { location, step, .. } = cost.output
            && matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv)
        {
            mapping.join = Some(location);
            mapping.inputs.insert(Target::Join(location));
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use flowlog_common::compute_fp;
    use rstest::rstest;

    use super::super::calc_cost::prepare_costs;
    use super::super::conversion_cost::SortSite;
    use super::*;
    use crate::test_harness::program_planner;

    // Cases: initial order, requested relation, requested fields, aligned order.
    #[rstest]
    #[case::projection(&[0, 1, 2], 1, &[2, 0], &[2, 0, 1])]
    #[case::unrelated_owner(&[2, 0, 1], 2, &[1, 0], &[2, 0, 1])]
    #[case::nonidentity_remainder(&[2, 1, 0], 1, &[2], &[2, 1, 0])]
    #[case::empty_request(&[1, 2, 0], 1, &[], &[1, 2, 0])]
    fn alignment_preserves_columns_missing_from_the_request(
        #[case] initial: &[usize],
        #[case] requested_relation: u64,
        #[case] requested_fields: &[usize],
        #[case] expected: &[usize],
    ) {
        let output = LayoutLocation::Input(1);
        let target = LayoutTarget {
            output,
            part: LayoutPart::Value,
        };
        let sources: BTreeMap<_, _> = [1, 2]
            .map(|relation| {
                (
                    LayoutLocation::Input(relation),
                    Source::Input { relation, width: 3 },
                )
            })
            .into_iter()
            .collect();
        let requests: Vec<_> = requested_fields
            .iter()
            .map(|&field| Column {
                output: LayoutLocation::Input(requested_relation),
                field,
            })
            .collect();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            output,
            LayoutPermutation::try_new(Vec::new(), initial.to_vec()).unwrap(),
        );

        target
            .align(&mut choice, &sources, &BTreeMap::new(), &requests)
            .unwrap();

        assert_eq!(choice.layout(output, (0, 3)).value(), expected);
    }

    #[test]
    fn join_neighbors_request_columns_in_scan_and_target_order() {
        let plan = program_planner(
            ".decl L(k:int32,x:int32,y:int32)\n.input L\n\
             .decl R(k:int32,z:int32)\n.input R\n\
             .decl Out(x:int32,y:int32,z:int32,total:int32)\n.printsize Out\n\
             Out(x,y,z,x+z) :- L(k,x,y), R(k,z).",
        );
        let inputs = ["l", "r"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let join = costs
            .iter()
            .find(|cost| {
                matches!(cost.output, Source::Transformation { step, .. } if step.operation().is_join())
            })
            .unwrap();
        let left = join.inputs[0].layout().unwrap();
        let right = join.inputs[1].layout().unwrap();
        let output = join.output.layout().unwrap();
        let mut choice = LayoutAssignment::default();
        choice.layouts.insert(
            left,
            LayoutPermutation::try_new(vec![0], vec![1, 0]).unwrap(),
        );
        choice.layouts.insert(
            output,
            LayoutPermutation::try_new(Vec::new(), vec![2, 3, 0, 1]).unwrap(),
        );

        let upstream_columns =
            [(right, 1), (left, 1), (left, 2)].map(|(output, field)| Column { output, field });
        assert_eq!(
            Neighbor::Downstream
                .requested_columns(join, &choice)
                .unwrap(),
            upstream_columns
        );
        let downstream_columns = [1, 0, 2, 3].map(|field| Column { output, field });
        assert_eq!(
            Neighbor::Upstream.requested_columns(join, &choice).unwrap(),
            downstream_columns
        );
    }

    #[test]
    fn a_join_direction_is_only_a_dependency_of_its_own_conversion() {
        let plan = program_planner(
            ".decl A(k:int32,a:int32)\n.input A\n\
             .decl B(k:int32,b:int32)\n.input B\n\
             .decl Out(a:int32,b:int32)\n.printsize Out\n\
             Out(a,b) :- A(k,a), B(k,b).",
        );
        let inputs: BTreeMap<_, _> = [compute_fp("a"), compute_fp("b")]
            .map(|relation| (relation, plan.input_layout(relation).unwrap().to_vec()))
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let coupled = coupled_targets(&costs);
        let cost = costs
            .iter()
            .find(|cost| {
                matches!(cost.output,
                Source::Transformation { step, .. }
                if matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv))
            })
            .unwrap();
        let SortSite::Transformation(join) = cost.site else {
            unreachable!()
        };
        let mapping = Mapping::new(cost, &coupled);
        assert_eq!(mapping.join, Some(join));
        assert!(mapping.inputs.contains(&Target::Join(join)));
        let output_targets =
            LayoutTarget::for_output(LayoutLocation::Transformation(join)).map(Target::Layout);
        for output in output_targets {
            assert!(!mapping.inputs.contains(&output));
        }

        let downstream = costs
            .iter()
            .find(|cost| {
                cost.site != SortSite::Transformation(join)
                    && cost.inputs.iter().any(|source| {
                        matches!(source,
                        Source::Transformation { location, .. } if *location == join)
                    })
            })
            .unwrap();
        let mapping = Mapping::new(downstream, &coupled);
        assert_eq!(mapping.join, None);
        assert!(!mapping.inputs.contains(&Target::Join(join)));
        for output in output_targets {
            assert!(mapping.inputs.contains(&output));
        }
    }

    #[test]
    fn shared_heads_keep_their_binding_row_permutations_independent() {
        let plan = program_planner(
            ".decl A(x:int32,z:int32)\n.decl B(z:int32,y:int32)\n\
             .decl V(x:int32,y:int32)\n.decl W(x:int32,y:int32)\n\
             .input A\n.input B\n.printsize V\n.printsize W\n\
             V(x,y) :- A(x,z), B(z,y).\n\
             W(x,y) :- B(z,y), A(x,z).",
        );
        let inputs: BTreeMap<_, _> = ["a", "b"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let sources: BTreeMap<_, _> = costs
            .iter()
            .flat_map(|cost| {
                cost.inputs
                    .iter()
                    .copied()
                    .chain(std::iter::once(cost.output))
            })
            .filter_map(|source| source.layout().map(|location| (location, source)))
            .collect();
        let coupled = coupled_targets(&costs);
        let bindings: Vec<_> = costs
            .iter()
            .filter_map(|cost| {
                if !matches!(cost.site, SortSite::BindingInput { .. }) {
                    return None;
                }
                let Source::BindingCollapse {
                    stratum, relation, ..
                } = cost.output
                else {
                    return None;
                };
                Some((
                    LayoutLocation::BindingCollapse { stratum, relation },
                    cost.inputs[0].layout().unwrap(),
                ))
            })
            .collect();
        assert_eq!(bindings.len(), 2);
        assert_ne!(bindings[0].1, bindings[1].1);
        let adapters: Vec<_> = bindings
            .iter()
            .map(|(_, input)| {
                costs
                    .iter()
                    .find(|cost| cost.site == SortSite::InputAdapter(*input))
                    .unwrap()
            })
            .collect();
        let producer = adapters[0].inputs[0].layout().unwrap();
        assert_eq!(adapters[1].inputs[0].layout(), Some(producer));
        let target = LayoutTarget {
            output: bindings[0].0,
            part: LayoutPart::Value,
        };
        let mut choice = LayoutAssignment::default();
        target
            .set_order(&mut choice, &sources, &coupled, &[1, 0])
            .unwrap();
        let expectations = [
            (bindings[0].0, [1, 0]),
            (adapters[0].output.layout().unwrap(), [1, 0]),
            (bindings[1].0, [0, 1]),
            (adapters[1].output.layout().unwrap(), [0, 1]),
            (producer, [0, 1]),
        ];
        for (output, expected) in expectations {
            assert_eq!(
                choice.layout(output, sources[&output].arity()).value(),
                expected,
            );
        }
    }

    #[test]
    fn a_derived_input_seed_is_independent_of_its_binding_collapse() {
        let plan = program_planner(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl R(a:int32,b:int32)\n.input R\n.printsize R\n\
             R(a,b) :- E(a,b).",
        );
        let relation = compute_fp("r");
        let inputs = [compute_fp("e"), relation]
            .map(|input| (input, plan.input_layout(input).unwrap().to_vec()))
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let seed = costs
            .iter()
            .find(|cost| {
                matches!(cost.site, SortSite::BindingInput { relation: output, input: 0, .. }
                    if output == relation)
            })
            .unwrap();
        let SortSite::BindingInput { stratum, .. } = seed.site else {
            unreachable!()
        };
        let input = seed.inputs[0].layout().unwrap();
        assert_eq!(input, LayoutLocation::Input(relation));
        let contributor = LayoutLocation::BindingContributor {
            stratum,
            relation,
            contributor: 0,
        };
        let collapse = seed.output.layout().unwrap();
        let coupled = coupled_targets(&costs);
        for part in [LayoutPart::Key, LayoutPart::Value] {
            assert_eq!(
                coupled.get(&LayoutTarget {
                    output: input,
                    part
                }),
                None
            );
            let target = LayoutTarget {
                output: contributor,
                part,
            };
            assert_eq!(
                target.owner(&coupled),
                LayoutTarget {
                    output: collapse,
                    part
                }
            );
        }
    }

    // Cases: source, operation family, left value order, right value order.
    #[rstest]
    #[case::join(
        ".decl L(k:int32,l:int32,a:int32,b:int32)\n.input L\n\
         .decl R(k:int32,l:int32,c:int32,d:int32)\n.input R\n\
         .decl Out(a:int32,b:int32,c:int32,d:int32)\n.printsize Out\n\
         Out(a,b,c,d) :- L(k,l,a,b), R(k,l,c,d).",
        &[Operation::JoinToRow, Operation::JoinToKv], &[1, 0], &[1, 0]
    )]
    #[case::aggregation(
        ".decl L(k:int32,l:int32,v:int32)\n.input L\n\
         .decl R(k:int32,l:int32)\n.input R\n\
         .decl Out(k:int32,l:int32,n:int32)\n.printsize Out\n\
         Out(k,l,n) :- R(k,l), n = count : { L(k,l,v) }.",
        &[Operation::AggregateToRow, Operation::AggregateToKv], &[0], &[]
    )]
    fn aligning_either_consumer_key_preserves_values_and_shared_producers(
        #[case] source: &str,
        #[case] operations: &[Operation],
        #[case] left_values: &[usize],
        #[case] right_values: &[usize],
    ) {
        let plan = program_planner(source);
        let inputs: BTreeMap<_, _> = ["l", "r"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let sources: BTreeMap<_, _> = costs
            .iter()
            .flat_map(|cost| {
                cost.inputs
                    .iter()
                    .copied()
                    .chain(std::iter::once(cost.output))
            })
            .filter_map(|source| source.layout().map(|location| (location, source)))
            .collect();
        let coupled = coupled_targets(&costs);
        let binary = costs
            .iter()
            .find(|cost| {
                matches!(cost.output,
            Source::Transformation { step, .. } if !step.is_unary() && operations.contains(&step.operation()))
            })
            .unwrap();
        let left = binary.inputs[0].layout().unwrap();
        let right = binary.inputs[1].layout().unwrap();
        let target = LayoutTarget {
            output: right,
            part: LayoutPart::Key,
        };
        let requests = [
            Column {
                output: right,
                field: 1,
            },
            Column {
                output: right,
                field: 0,
            },
        ];
        let mut choice = LayoutAssignment::default();
        for (input, values) in [(left, left_values), (right, right_values)] {
            choice.layouts.insert(
                input,
                LayoutPermutation::try_new(vec![0, 1], values.to_vec()).unwrap(),
            );
        }

        target
            .align(&mut choice, &sources, &coupled, &requests)
            .unwrap();

        assert_eq!(choice.layout(left, sources[&left].arity()).key(), [1, 0]);
        assert_eq!(choice.layout(right, sources[&right].arity()).key(), [1, 0]);
        assert_eq!(
            choice.layout(left, sources[&left].arity()).value(),
            left_values
        );
        assert_eq!(
            choice.layout(right, sources[&right].arity()).value(),
            right_values
        );
        let changed: BTreeSet<_> = choice.layouts.keys().copied().collect();
        assert_eq!(changed, BTreeSet::from([left, right]));
    }
}
