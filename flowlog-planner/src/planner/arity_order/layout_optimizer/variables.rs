//! Permutation regions shared by join keys and by binding contributors. A
//! shared region applies one original-slot order to every native output.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::super::layout_plan::LayoutAssignment;
use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::rewrite::LayoutPermutation;
use super::Source;
use super::calc_cost::CostTerm;
use super::conversion_cost::SortSite;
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
struct OutputRegions {
    arity: (usize, usize),
    regions: [usize; 2],
}

#[derive(Debug)]
pub(super) struct Variables {
    regions: Vec<Region>,
    outputs: BTreeMap<LayoutLocation, OutputRegions>,
}

impl Variables {
    /// Couples equal join-key slots and each binding's contributor rows.
    /// Choice rows are fixed because physical value order selects a winner.
    pub(super) fn try_new(costs: &[CostTerm<'_>]) -> Result<Self, PlanError> {
        let mut outputs = BTreeMap::new();
        for cost in costs {
            let sources = cost.inputs.iter().chain(std::iter::once(&cost.output));
            for source in sources {
                if let Some(output) = source.layout() {
                    outputs.entry(output).or_insert_with(|| OutputRegions {
                        arity: source.arity(),
                        regions: [0; 2],
                    });
                }
            }
        }
        let mut widths = Vec::new();
        for output in outputs.values_mut() {
            output.regions = [widths.len(), widths.len() + 1];
            widths.extend([output.arity.0, output.arity.1]);
        }
        let mut parents: Vec<_> = (0..widths.len()).collect();
        for cost in costs {
            let Source::Transformation { step, .. } = cost.output else {
                continue;
            };
            if step.is_unary() {
                continue;
            }
            let sources = &cost.inputs;
            if let [Some(left), Some(right)] = [sources[0].layout(), sources[1].layout()] {
                merge(
                    &mut parents,
                    &widths,
                    outputs[&left].regions[0],
                    outputs[&right].regions[0],
                )?;
            }
        }
        let mut fixed = BTreeSet::new();
        for cost in costs {
            let Source::BindingCollapse {
                stratum,
                relation,
                binding,
            } = cost.output
            else {
                continue;
            };
            let collapse = LayoutLocation::BindingCollapse { stratum, relation };
            let collapse_regions = outputs[&collapse].regions;
            if matches!(binding, RelationBinding::Choice { .. }) {
                fixed.extend(collapse_regions);
            }
            let SortSite::BindingInput { input, .. } = cost.site else {
                continue;
            };
            if input == 0 && binding.input_seed().is_some() {
                continue;
            }
            let Some(output) = cost.inputs[0].layout() else {
                continue;
            };
            let source = &outputs[&output];
            let expected = outputs[&collapse].arity;
            if source.arity != expected {
                return Err(PlanError::internal(format!(
                    "binding 0x{relation:016x} requires arity {expected:?}, but \
                     contributor {output:?} has arity {:?}",
                    source.arity,
                )));
            }
            let regions = source.regions.into_iter().zip(collapse_regions);
            for (source, target) in regions {
                merge(&mut parents, &widths, source, target)?;
            }
        }
        let mut regions = Vec::<Region>::new();
        let mut roots = BTreeMap::new();
        for (&output, assigned) in &mut outputs {
            let members = assigned.regions.iter_mut().enumerate();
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
        self.outputs[&output].regions.map(Variable::Layout)
    }

    #[must_use]
    pub(super) fn arity(&self, output: LayoutLocation) -> (usize, usize) {
        self.outputs[&output].arity
    }

    #[must_use = "consume the iterator to read layout locations"]
    pub(super) fn locations(&self) -> impl Iterator<Item = LayoutLocation> + '_ {
        self.outputs.keys().copied()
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

    /// Returns the whole-row region of an unkeyed output.
    #[must_use]
    pub(super) fn row(&self, output: LayoutLocation) -> Option<usize> {
        (self.arity(output).0 == 0).then_some(self.outputs[&output].regions[1])
    }

    #[must_use]
    pub(super) fn order(&self, choice: &LayoutAssignment, region: usize) -> Vec<usize> {
        let RegionMember { output, key } = self.regions[region].members[0];
        let layout = choice.layout(output, self.arity(output));
        if key {
            layout.key().to_vec()
        } else {
            layout.value().to_vec()
        }
    }

    /// Applies a valid region permutation to all its coupled native outputs.
    pub(super) fn set_order(
        &self,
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
            let arity = self.arity(output);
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
        choice: &mut LayoutAssignment,
        region: usize,
        requested: &[Column],
    ) -> Result<(), PlanError> {
        let mut ranks = BTreeMap::new();
        for &RegionMember { output, key } in &self.regions[region].members {
            let key_width = self.arity(output).0;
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
        let mut order = self.order(choice, region);
        order.sort_by_key(|slot| ranks.get(slot).copied().unwrap_or(usize::MAX));
        self.set_order(choice, region, &order)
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
    use crate::planner::arity_order::layout_optimizer::calc_cost::prepare_costs;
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
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let variables = Variables::try_new(&costs).unwrap();
        let join = costs
            .iter()
            .find(|cost| {
                matches!(cost.output, Source::Transformation { step, .. }
                    if matches!(step.operation(), Operation::JoinToRow | Operation::JoinToKv))
            })
            .unwrap();
        let left = join.inputs[0].layout().unwrap();
        let right = join.inputs[1].layout().unwrap();
        let [left_key, left_value] = variables.output(left);
        let [right_key, right_value] = variables.output(right);
        assert_eq!(left_key, right_key);
        assert_ne!(left_value, right_value);
        let Variable::Layout(region) = left_key else {
            unreachable!()
        };
        let mut choice = LayoutAssignment::default();
        variables.set_order(&mut choice, region, &[1, 0]).unwrap();
        assert_eq!(choice.layout(left, variables.arity(left)).key(), [1, 0]);
        assert_eq!(choice.layout(right, variables.arity(right)).key(), [1, 0]);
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
        let costs = prepare_costs(plan.strata(), &inputs).unwrap();
        let variables = Variables::try_new(&costs).unwrap();
        let bindings: Vec<_> = costs
            .iter()
            .filter_map(|cost| {
                if !matches!(cost.site, SortSite::BindingInput { .. }) {
                    return None;
                }
                let Source::BindingCollapse {
                    stratum,
                    relation,
                    binding,
                } = cost.output
                else {
                    return None;
                };
                Some((
                    LayoutLocation::BindingCollapse { stratum, relation },
                    binding.input_contributors()[0].fingerprint(),
                ))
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
