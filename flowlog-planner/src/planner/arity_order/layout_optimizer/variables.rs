//! Permutation regions shared by join keys and by binding contributors. A
//! shared region applies one original-slot order to every native output.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::rewrite::LayoutPermutation;
use super::plan_index::PlanIndex;
use crate::planner::PlanError;
use crate::planner::RelationBinding;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Variable {
    Layout(usize),
    Join(StepLocation),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Column {
    pub(super) output: LayoutLocation,
    pub(super) field: usize,
}

#[derive(Debug)]
struct Region {
    members: Vec<RegionMember>,
    width: usize,
    fixed: bool,
}

#[derive(Debug, Clone, Copy)]
struct RegionMember {
    output: LayoutLocation,
    key: bool,
}

#[derive(Debug)]
pub(super) struct Variables {
    regions: Vec<Region>,
    outputs: BTreeMap<LayoutLocation, [usize; 2]>,
}

impl Variables {
    /// Couples equal join-key slots and each binding's contributor rows.
    /// Choice rows are fixed because physical value order selects a winner.
    pub(super) fn try_new(index: &PlanIndex<'_>) -> Result<Self, PlanError> {
        let boundaries = index.boundaries();
        let mut outputs = BTreeMap::new();
        let mut widths = Vec::new();
        for &output in &boundaries {
            let (key, value) = index.arity(output);
            outputs.insert(output, [widths.len(), widths.len() + 1]);
            widths.extend([key, value]);
        }
        let mut parents: Vec<_> = (0..widths.len()).collect();
        for (location, step) in index.transformations() {
            if step.is_unary() {
                continue;
            }
            let sources = index.inputs(location);
            if let [Some(left), Some(right)] = [sources[0].layout(), sources[1].layout()] {
                merge(&mut parents, &widths, outputs[&left][0], outputs[&right][0])?;
            }
        }
        let mut fixed = BTreeSet::new();
        for ((stratum, relation), binding) in index.bindings() {
            let collapse = LayoutLocation::BindingCollapse { stratum, relation };
            let collapse_regions = outputs[&collapse];
            if matches!(binding, RelationBinding::Choice { .. }) {
                fixed.extend(collapse_regions);
            }
            let skip_seed = usize::from(binding.input_seed().is_some());
            let contributors = index
                .binding_inputs(stratum, relation)
                .iter()
                .skip(skip_seed);
            for &source in contributors {
                let Some(output) = source.layout() else {
                    continue;
                };
                let source_regions = outputs[&output];
                let arity = index.arity(output);
                let expected = index.arity(collapse);
                if arity != expected {
                    return Err(PlanError::internal(format!(
                        "binding 0x{relation:016x} requires arity {expected:?}, but \
                         contributor {output:?} has arity {arity:?}"
                    )));
                }
                let regions = source_regions.into_iter().zip(collapse_regions);
                for (source, target) in regions {
                    merge(&mut parents, &widths, source, target)?;
                }
            }
        }
        let mut regions = Vec::<Region>::new();
        let mut roots = BTreeMap::new();
        for (&output, members) in &mut outputs {
            let members = members.iter_mut().enumerate();
            for (side, member) in members {
                let original = *member;
                let root = root(&parents, original);
                let region = *roots.entry(root).or_insert_with(|| {
                    regions.push(Region {
                        members: Vec::new(),
                        width: widths[original],
                        fixed: false,
                    });
                    regions.len() - 1
                });
                regions[region].members.push(RegionMember {
                    output,
                    key: side == 0,
                });
                regions[region].fixed |= fixed.contains(&original);
                *member = region;
            }
        }
        Ok(Self { regions, outputs })
    }

    #[must_use]
    pub(super) fn output(&self, output: LayoutLocation) -> [Variable; 2] {
        self.outputs[&output].map(Variable::Layout)
    }

    #[must_use]
    pub(super) fn fixed(&self) -> BTreeSet<Variable> {
        self.regions
            .iter()
            .enumerate()
            .filter_map(|(index, region)| {
                (region.fixed || region.width <= 1).then_some(Variable::Layout(index))
            })
            .collect()
    }

    /// Returns the movable whole-row region of an unkeyed output.
    #[must_use]
    pub(super) fn row(&self, index: &PlanIndex<'_>, output: LayoutLocation) -> Option<usize> {
        (index.arity(output).0 == 0).then_some(self.outputs[&output][1])
    }

    #[must_use]
    pub(super) fn order(
        &self,
        index: &PlanIndex<'_>,
        choice: &LayoutAssignment,
        region: usize,
    ) -> Vec<usize> {
        let RegionMember { output, key } = self.regions[region].members[0];
        let layout = choice.layout(output, index.arity(output));
        if key {
            layout.key().to_vec()
        } else {
            layout.value().to_vec()
        }
    }

    /// Applies a valid region permutation to all its coupled native outputs.
    pub(super) fn set_order(
        &self,
        index: &PlanIndex<'_>,
        choice: &mut LayoutAssignment,
        region: usize,
        order: &[usize],
    ) -> Result<(), PlanError> {
        LayoutPermutation::try_new(Vec::new(), order.to_vec())?;
        if order.len() != self.regions[region].width {
            return Err(PlanError::internal(format!(
                "layout region {region} requires {} positions, but order {order:?} has {}",
                self.regions[region].width,
                order.len(),
            )));
        }
        for &RegionMember { output, key } in &self.regions[region].members {
            let arity = index.arity(output);
            let current = choice.layout(output, arity);
            let layout = if key {
                LayoutPermutation::try_new(order.to_vec(), current.value().to_vec())?
            } else {
                LayoutPermutation::try_new(current.key().to_vec(), order.to_vec())?
            };
            if layout == LayoutPermutation::identity(arity) {
                choice.layouts.remove(&output);
            } else {
                choice.layouts.insert(output, layout);
            }
        }
        Ok(())
    }

    /// Preserves unmentioned columns after the requested original columns.
    pub(super) fn align(
        &self,
        index: &PlanIndex<'_>,
        choice: &mut LayoutAssignment,
        region: usize,
        requested: &[Column],
    ) -> Result<(), PlanError> {
        let mut ranks = BTreeMap::new();
        for &RegionMember { output, key } in &self.regions[region].members {
            let key_width = index.arity(output).0;
            let columns = requested.iter().enumerate();
            for (rank, column) in columns {
                if column.output != output {
                    continue;
                }
                let slot = if key {
                    Some(column.field).filter(|&field| field < key_width)
                } else {
                    column.field.checked_sub(key_width)
                };
                if let Some(slot) = slot.filter(|&slot| slot < self.regions[region].width) {
                    ranks.entry(slot).or_insert(rank);
                }
            }
        }
        let mut order = self.order(index, choice, region);
        order.sort_by_key(|slot| ranks.get(slot).copied().unwrap_or(usize::MAX));
        self.set_order(index, choice, region, &order)
    }
}

fn merge(
    parents: &mut [usize],
    widths: &[usize],
    left: usize,
    right: usize,
) -> Result<(), PlanError> {
    if widths[left] != widths[right] {
        return Err(PlanError::internal(format!(
            "cannot couple layout region {left} of width {} with region {right} of width {}",
            widths[left], widths[right],
        )));
    }
    let left = root(parents, left);
    let right = root(parents, right);
    parents[left.max(right)] = left.min(right);
    Ok(())
}

#[must_use]
fn root(parents: &[usize], mut index: usize) -> usize {
    while parents[index] != index {
        index = parents[index];
    }
    index
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;

    use super::*;
    use crate::planner::Operation;
    use crate::test_harness::program_planner;

    #[test]
    fn join_keys_move_together_while_each_value_region_stays_independent() {
        let plan = program_planner(
            ".decl L(x:int32,y:int32,a:int32)\n\
             .decl R(x:int32,y:int32,b:int32)\n\
             .decl Out(a:int32,b:int32)\n\
             .input L\n.input R\n.printsize Out\n\
             Out(a,b) :- L(x,y,a), R(x,y,b).",
        );
        let inputs: BTreeMap<_, _> = ["l", "r"]
            .map(|name| {
                let relation = compute_fp(name);
                (relation, plan.input_layout(relation).unwrap().to_vec())
            })
            .into_iter()
            .collect();
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let variables = Variables::try_new(&index).unwrap();
        let (join, _) = index
            .transformations()
            .find(|(_, step)| {
                matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv)
            })
            .unwrap();
        let inputs = index.inputs(join);
        let left = inputs[0].layout().unwrap();
        let right = inputs[1].layout().unwrap();
        let [left_key, left_value] = variables.output(left);
        let [right_key, right_value] = variables.output(right);
        assert_eq!(left_key, right_key);
        assert_ne!(left_value, right_value);
        let Variable::Layout(region) = left_key else {
            unreachable!()
        };
        let mut choice = LayoutAssignment::default();
        variables
            .set_order(&index, &mut choice, region, &[1, 0])
            .unwrap();
        assert_eq!(choice.layout(left, index.arity(left)).key(), [1, 0]);
        assert_eq!(choice.layout(right, index.arity(right)).key(), [1, 0]);
    }

    #[test]
    fn shared_head_outputs_couple_their_binding_row_permutations() {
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
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let variables = Variables::try_new(&index).unwrap();
        let bindings: Vec<_> = index
            .bindings()
            .map(|((stratum, relation), binding)| {
                (
                    LayoutLocation::BindingCollapse { stratum, relation },
                    binding.input_contributors()[0].fingerprint(),
                )
            })
            .collect();
        assert_eq!(bindings.len(), 2);
        assert_eq!(bindings[0].1, bindings[1].1);
        assert_eq!(
            variables.output(bindings[0].0)[1],
            variables.output(bindings[1].0)[1]
        );
    }
}
