//! Physical field-layout choices and their application to native plan steps.
//!
//! `column_order` is one new column order. `assignment` holds which order
//! is selected where. `selection` scores an assignment by the conversions
//! it costs and searches for one that scores lower than the plan's own.
//! `rewrite` applies an assignment, keeping expressions and collection
//! metadata consistent when an operator's inputs, output columns, or join
//! direction change.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use flowlog_parser::Program;
use flowlog_profiler::PlanGraph;

use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;

mod assignment;
mod column_order;
mod rewrite;
mod selection;

/// Selects column orders and join directions for `plan` that cost less
/// sorting than its own, and rewrites `plan` to them. Stratification,
/// sharing, and mutability stay as planned, and so does what every relation
/// holds. `program` is the one `plan` was planned from.
///
/// `input_layouts` is brought up to where each loaded input then holds its
/// declared columns, and `plan_graph`, when there is one, to the rewritten
/// steps of each rule. A plan the search finds nothing better for is left
/// as it is.
///
/// # Errors
///
/// Returns an internal error when the plan cannot be scored, searched, or
/// rewritten (see [`selection::select`] and [`rewrite::rewrite_program`]),
/// or the selected layouts leave an arrangement no step takes (see
/// [`untaken_arrangement`]). After an error from the rewrite or later, the
/// plan and the graph are rewritten and must not be used.
pub(super) fn optimize_layouts(
    plan: &mut [StratumPlanner],
    program: &Program,
    input_layouts: &mut BTreeMap<u64, Vec<TransformationArgument>>,
    plan_graph: &mut Option<PlanGraph>,
) -> Result<(), PlanError> {
    let assignment = selection::select(plan, program)?;
    if assignment.is_empty() {
        return Ok(());
    }
    rewrite::rewrite_program(plan, program, input_layouts, &assignment, plan_graph)?;
    match untaken_arrangement(plan) {
        Some(step) => Err(PlanError::internal(format!(
            "the selected layouts leave the arrangement of {} with no join or aggregate to \
             take it",
            step.output()
        ))),
        None => Ok(()),
    }
}

/// Where a collection is produced: outside every loop, where a
/// fingerprint names one collection, or inside the loop of one stratum,
/// which can produce a collection of its own under a fingerprint that is
/// also produced outside or in another loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ProducedIn {
    Outside,
    Loop { stratum: usize },
}

/// Returns a step of `plan` that arranges its output although no step
/// takes the arrangement. A join, an antijoin or an aggregate takes the
/// arrangement of each input; a map reads rows. A step in a loop reads the
/// loop's own producer of a fingerprint when it has one, and the one
/// outside otherwise, so a taker of one does not count for the other.
///
/// Every plan has a taker for each arrangement before its layouts are
/// rewritten. An assignment loses one by selecting, for every step input
/// that reads an output, another order than the output's own: each then
/// reads an adapter instead. The generated program would build the
/// arrangement for nothing, and does not compile with a binding it never
/// uses.
#[must_use]
fn untaken_arrangement(plan: &[StratumPlanner]) -> Option<&Transformation> {
    let mut scopes: Vec<(ProducedIn, Vec<&Transformation>)> = Vec::new();
    let strata = plan.iter().enumerate();
    for (stratum, planned) in strata {
        scopes.push((
            ProducedIn::Outside,
            planned.non_recursive_transformations().collect(),
        ));
        scopes.push((
            ProducedIn::Loop { stratum },
            planned.recursive_transformations().iter().collect(),
        ));
    }

    let mut taken = BTreeSet::new();
    for (scope, steps) in &scopes {
        let local: BTreeSet<u64> = match scope {
            ProducedIn::Outside => BTreeSet::new(),
            ProducedIn::Loop { .. } => steps
                .iter()
                .map(|step| step.output().fingerprint())
                .collect(),
        };
        let takers = steps.iter().filter(|step| !step.is_map());
        let taken_inputs = takers.flat_map(|step| step.input_fingerprints());
        for read in taken_inputs {
            let produced = if local.contains(&read) {
                *scope
            } else {
                ProducedIn::Outside
            };
            taken.insert((produced, read));
        }
    }

    scopes.iter().find_map(|(scope, steps)| {
        steps
            .iter()
            .copied()
            .filter(|step| step.need_arrange())
            .find(|step| !taken.contains(&(*scope, step.output().fingerprint())))
    })
}

#[cfg(test)]
mod tests {
    use super::assignment::LayoutAssignment;
    use super::assignment::LayoutLocation;
    use super::assignment::StepLocation;
    use super::assignment::StepScope;
    use super::column_order::ColumnOrder;
    use super::*;
    use crate::planner::Operation;
    use crate::test_harness::program_planner;

    /// The join reads the keyings of `L` and `R`, each of which it alone
    /// reads.
    const JOIN: &str = ".decl L(k:int32,l:int32,a:int32)\n.input L\n\
         .decl R(k:int32,l:int32,b:int32)\n.input R\n\
         .decl Out(a:int32,b:int32)\n.printsize Out\n\
         Out(a,b) :- L(k,l,a), R(k,l,b).";

    #[test]
    fn a_plan_as_planned_has_a_taker_for_every_arrangement() {
        let plan = program_planner(JOIN);

        assert!(untaken_arrangement(plan.strata()).is_none());
    }

    /// The loop's join reads a keying of `Arc` that is produced outside it.
    /// Given a copy of that keying of its own, the loop reads the copy, and
    /// nothing takes what the one outside arranges.
    #[test]
    fn a_taker_in_a_loop_counts_for_the_loops_own_producer_of_a_fingerprint() {
        let mut plan = program_planner(
            ".decl Arc(x:int32,y:int32)\n.input Arc\n\
             .decl Tc(x:int32,y:int32)\n.printsize Tc\n\
             Tc(x,y) :- Arc(x,y).\nTc(x,z) :- Tc(x,y), Arc(y,z).",
        )
        .into_strata();
        assert!(untaken_arrangement(&plan).is_none());
        let looped = plan.iter().position(StratumPlanner::is_recursive).unwrap();
        let read_in_loop: BTreeSet<u64> = plan[looped]
            .recursive_transformations()
            .iter()
            .flat_map(Transformation::input_fingerprints)
            .collect();
        let keying = plan
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations)
            .find(|step| step.need_arrange() && read_in_loop.contains(&step.output().fingerprint()))
            .unwrap()
            .clone();
        plan[looped]
            .recursive_transformations_mut()
            .insert(0, keying.clone());

        let untaken = untaken_arrangement(&plan).unwrap();

        assert_eq!(
            untaken.output().fingerprint(),
            keying.output().fingerprint()
        );
        let outside = plan
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations)
            .any(|step| std::ptr::eq(step, untaken));
        assert!(outside, "the copy in the loop is the one the join takes");
    }

    /// Both inputs of the join select a key order their keyings do not
    /// have, so the join reads two adapters and nothing takes what the
    /// keyings arrange.
    #[test]
    fn an_output_no_reader_selects_the_order_of_has_an_untaken_arrangement() {
        let program = flowlog_parser::test_harness::program(JOIN);
        let mut graph = None;
        let mut plan = crate::planner::ProgramPlanner::before_layout_search(&program, &mut graph)
            .unwrap()
            .into_strata();
        let join = plan[0]
            .non_recursive_transformations()
            .position(|step| step.operation().is_join())
            .unwrap();
        let mut assignment = LayoutAssignment::default();
        for input in [0, 1] {
            assignment.layouts.insert(
                LayoutLocation::TransformationInput {
                    step: StepLocation {
                        stratum: 0,
                        scope: StepScope::Static,
                        index: join,
                    },
                    input,
                },
                ColumnOrder::try_new(vec![1, 0], vec![0]).unwrap(),
            );
        }
        let mut input_layouts = BTreeMap::new();

        rewrite::rewrite_program(
            &mut plan,
            &program,
            &mut input_layouts,
            &assignment,
            &mut graph,
        )
        .unwrap();

        let untaken = untaken_arrangement(&plan).unwrap();
        assert_eq!(untaken.operation(), Operation::RowToKv);
    }
}
