//! Scoped producer lookups over the native plan. Locations survive candidate
//! evaluation; content fingerprints change only when a selection is applied.

use std::collections::BTreeMap;

use flowlog_parser::Atom;

use super::super::layout_plan::LayoutLocation;
use super::super::layout_plan::StepLocation;
use super::super::layout_plan::StepScope;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;

/// A direct input's producer, including a fixed export between strata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Source {
    Input(u64),
    Transformation(StepLocation),
    BindingCollapse { stratum: usize, relation: u64 },
    BindingOutput { stratum: usize, relation: u64 },
    Unit,
}

impl Source {
    #[must_use]
    pub(super) fn layout(self) -> Option<LayoutLocation> {
        match self {
            Self::Input(relation) => Some(LayoutLocation::Input(relation)),
            Self::Transformation(location) => Some(LayoutLocation::Transformation(location)),
            Self::BindingCollapse { stratum, relation } => {
                Some(LayoutLocation::BindingCollapse { stratum, relation })
            }
            Self::BindingOutput { .. } | Self::Unit => None,
        }
    }
}

/// References native objects; it owns neither transformations nor layouts.
#[derive(Debug)]
pub(super) struct PlanIndex<'plan> {
    plan: &'plan [StratumPlanner],
    input_layouts: &'plan BTreeMap<u64, Vec<TransformationArgument>>,
    inputs: BTreeMap<StepLocation, Vec<Source>>,
    bindings: BTreeMap<(usize, u64), Vec<Source>>,
}

impl<'plan> PlanIndex<'plan> {
    /// Resolves each read in its execution scope, keeping an outer seed
    /// separate from a feedback collapse with the same relation name.
    pub(super) fn try_new(
        plan: &'plan [StratumPlanner],
        input_layouts: &'plan BTreeMap<u64, Vec<TransformationArgument>>,
    ) -> Result<Self, PlanError> {
        let mut index = Self {
            plan,
            input_layouts,
            inputs: BTreeMap::new(),
            bindings: BTreeMap::new(),
        };
        let mut available: BTreeMap<u64, Source> = input_layouts
            .keys()
            .map(|&relation| (relation, Source::Input(relation)))
            .collect();
        available.insert(Atom::unit_fingerprint(), Source::Unit);
        let strata = plan.iter().enumerate();
        for (stratum_index, stratum) in strata {
            for scope in [StepScope::Static, StepScope::NonStatic] {
                index.index_steps(stratum_index, scope, &mut available)?;
            }
            if stratum.is_recursive() && stratum.recursion_leave_bindings().next().is_none() {
                continue;
            }
            let mut recursive = available.clone();
            for collection in stratum.recursion_feedback_collections() {
                let relation = stratum
                    .relation_bindings()
                    .iter()
                    .find_map(|(&relation, binding)| {
                        (binding.collapse().fingerprint() == collection.fingerprint())
                            .then_some(relation)
                    })
                    .ok_or_else(|| {
                        PlanError::internal(format!(
                            "feedback collection {:#018x} in stratum {stratum_index} has no relation binding",
                            collection.fingerprint(),
                        ))
                    })?;
                recursive.insert(
                    collection.fingerprint(),
                    Source::BindingCollapse {
                        stratum: stratum_index,
                        relation,
                    },
                );
            }
            index.index_steps(stratum_index, StepScope::Recursive, &mut recursive)?;
            for (&relation, binding) in stratum.relation_bindings() {
                let mut sources = Vec::new();
                if let Some(seed) = binding.input_seed() {
                    sources.push(resolve(&available, seed.fingerprint())?);
                }
                for contributor in binding.input_contributors() {
                    sources.push(resolve(&recursive, contributor.fingerprint())?);
                }
                index.bindings.insert((stratum_index, relation), sources);
            }
            // Only exports and non-recursive steps exist outside this loop.
            for (&relation, binding) in stratum.relation_bindings() {
                let output = if binding.collapse() == binding.output() {
                    Source::BindingCollapse {
                        stratum: stratum_index,
                        relation,
                    }
                } else {
                    Source::BindingOutput {
                        stratum: stratum_index,
                        relation,
                    }
                };
                available.insert(relation, output);
            }
        }
        Ok(index)
    }

    fn index_steps(
        &mut self,
        stratum: usize,
        scope: StepScope,
        available: &mut BTreeMap<u64, Source>,
    ) -> Result<(), PlanError> {
        let steps = match scope {
            StepScope::Static => self.plan[stratum].non_recursive_static_transformations(),
            StepScope::NonStatic => self.plan[stratum].non_recursive_non_static_transformations(),
            StepScope::Recursive => self.plan[stratum].recursive_transformations(),
        };
        let steps = steps.iter().enumerate();
        for (index, step) in steps {
            let location = StepLocation {
                stratum,
                scope,
                index,
            };
            let (left, right) = step.inputs();
            let mut sources = vec![resolve(available, left.fingerprint())?];
            if let Some(right) = right {
                sources.push(resolve(available, right.fingerprint())?);
            }
            self.inputs.insert(location, sources);
            available.insert(
                step.output().fingerprint(),
                Source::Transformation(location),
            );
        }
        Ok(())
    }

    #[must_use]
    pub(super) fn plan(&self) -> &[StratumPlanner] {
        self.plan
    }

    #[must_use = "consume the iterator to read native transformations"]
    pub(super) fn transformations(
        &self,
    ) -> impl Iterator<Item = (StepLocation, &'plan Transformation)> + '_ {
        self.inputs
            .keys()
            .copied()
            .map(move |location| (location, self.transformation(location)))
    }

    #[must_use]
    pub(super) fn transformation(&self, location: StepLocation) -> &'plan Transformation {
        let plan = &self.plan[location.stratum];
        let steps = match location.scope {
            StepScope::Static => plan.non_recursive_static_transformations(),
            StepScope::NonStatic => plan.non_recursive_non_static_transformations(),
            StepScope::Recursive => plan.recursive_transformations(),
        };
        &steps[location.index]
    }

    #[must_use]
    pub(super) fn inputs(&self, location: StepLocation) -> &[Source] {
        &self.inputs[&location]
    }

    #[must_use]
    pub(super) fn binding(&self, stratum: usize, relation: u64) -> &'plan RelationBinding {
        &self.plan[stratum].relation_bindings()[&relation]
    }

    #[must_use]
    pub(super) fn binding_inputs(&self, stratum: usize, relation: u64) -> &[Source] {
        &self.bindings[&(stratum, relation)]
    }

    #[must_use = "consume the iterator to read active bindings"]
    pub(super) fn bindings(
        &self,
    ) -> impl Iterator<Item = ((usize, u64), &'plan RelationBinding)> + '_ {
        self.bindings
            .keys()
            .map(|&(stratum, relation)| ((stratum, relation), self.binding(stratum, relation)))
    }

    #[must_use]
    pub(super) fn arity(&self, location: LayoutLocation) -> (usize, usize) {
        match location {
            LayoutLocation::Input(relation) => (0, self.input_layouts[&relation].len()),
            LayoutLocation::Transformation(location) => {
                self.transformation(location).output().arity()
            }
            LayoutLocation::BindingCollapse { stratum, relation } => {
                self.binding(stratum, relation).collapse().arity()
            }
        }
    }

    #[must_use]
    pub(super) fn boundaries(&self) -> Vec<LayoutLocation> {
        let mut boundaries: Vec<_> = self
            .input_layouts
            .keys()
            .copied()
            .map(LayoutLocation::Input)
            .collect();
        boundaries.extend(
            self.inputs
                .keys()
                .copied()
                .map(LayoutLocation::Transformation),
        );
        boundaries.extend(
            self.bindings
                .keys()
                .map(|&(stratum, relation)| LayoutLocation::BindingCollapse { stratum, relation }),
        );
        boundaries
    }
}

fn resolve(available: &BTreeMap<u64, Source>, fingerprint: u64) -> Result<Source, PlanError> {
    available.get(&fingerprint).copied().ok_or_else(|| {
        PlanError::internal(format!(
            "layout input 0x{fingerprint:016x} has no producer in this scope"
        ))
    })
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;

    use super::*;
    use crate::test_harness::program_planner;

    #[test]
    fn recursive_reads_use_the_collapse_while_the_seed_keeps_its_outer_producer() {
        let plan = program_planner(
            ".decl Arc(a:int32,b:int32)\n\
             .decl Reach(a:int32,b:int32)\n\
             .input Arc\n\
             .printsize Reach\n\
             Reach(a,b) :- Arc(a,b).\n\
             Reach(a,b) :- Reach(a,c), Arc(c,b).",
        );
        let arc = compute_fp("arc");
        let reach = compute_fp("reach");
        let inputs = BTreeMap::from([(arc, plan.input_layout(arc).unwrap().to_vec())]);
        let index = PlanIndex::try_new(plan.strata(), &inputs).unwrap();
        let recursive = plan
            .strata()
            .iter()
            .position(StratumPlanner::is_recursive)
            .unwrap();
        let seed = index.binding_inputs(recursive, reach)[0];
        assert!(
            matches!(seed,
                Source::BindingCollapse { stratum, relation } if stratum < recursive && relation == reach
            ) || matches!(seed,
                Source::Transformation(location) if location.scope != StepScope::Recursive
            )
        );
        let feedback = Source::BindingCollapse {
            stratum: recursive,
            relation: reach,
        };
        assert!(index.transformations().any(|(location, _)| {
            location.stratum == recursive
                && location.scope == StepScope::Recursive
                && index.inputs(location).contains(&feedback)
        }));
    }
}
