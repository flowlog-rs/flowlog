//! Local consolidation after the layout rewrite. Maps read their producer's
//! stream even when a join reads an arrangement of that same collection.
//! Arrival order estimates locality within a buffer. No reader relies on it
//! for correctness.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_parser::Mutability;

use super::row_order::SortedRows;
use super::row_order::join_order;
use super::row_order::merged_copies;
use super::row_order::projected_rows;
use crate::planner::ArithmeticArgument;
use crate::planner::Collection;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::Range;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;

type Streams = HashMap<u64, SortedRows<()>>;

/// Selects which steps combine updates in their output buffers, in the
/// final column orders and join directions. A loop sees the streams that
/// enter it and starts each feedback variable in its collapse layout.
///
/// # Errors
///
/// Returns an internal error when a projection reads a missing column.
pub(super) fn plan(plan: &mut [StratumPlanner]) -> Result<(), PlanError> {
    let mut streams = Streams::new();
    for stratum in plan {
        let fixed = stratum.non_recursive_static_transformations_mut();
        plan_steps(fixed, &mut streams)?;
        let changing = stratum.non_recursive_non_static_transformations_mut();
        plan_steps(changing, &mut streams)?;

        // The same fingerprint can name a different producer inside a
        // loop. Only entering collections carry their order into it.
        let mut local = stratum
            .recursion_enter_collections()
            .iter()
            .filter_map(|input| {
                let fp = input.fingerprint();
                streams.get(&fp).map(|order| (fp, order.clone()))
            })
            .collect();
        plan_steps(stratum.recursive_transformations_mut(), &mut local)?;

        let mut exports = HashSet::new();
        for binding in stratum.relation_bindings().values() {
            let collapse = binding.collapse();
            let output = binding.output();
            let fp = output.fingerprint();
            if collapse.fingerprint() == fp {
                streams.remove(&fp);
                continue;
            }
            let flow = binding.flow();
            let export = Projection::map(flow, collapse.arity(), None, collapse.mutability())
                .ok_or_else(|| {
                    PlanError::internal(format!("invalid export projection for {output}"))
                })?;
            if export.consolidate {
                exports.insert(fp);
            }
            streams.insert(fp, export.rows);
        }
        stratum.set_consolidated_exports(exports);
    }
    Ok(())
}

/// Carries each output's arrival order to its map readers in this scope.
/// A join starts a fresh scan over its inputs in their arranged order.
fn plan_steps(steps: &mut [Transformation], streams: &mut Streams) -> Result<(), PlanError> {
    for step in steps {
        let (left, _) = step.inputs();
        let flow = step.flow();
        let fp = step.output().fingerprint();
        let projection = match step.operation() {
            Operation::RowToRow | Operation::RowToKv | Operation::KvToRow | Operation::KvToKv => {
                let input = streams.get(&left.fingerprint());
                Projection::map(flow, left.arity(), input, left.mutability())
            }
            Operation::JoinToRow | Operation::JoinToKv => Projection::join(step),
            Operation::AntiJoinToRow
            | Operation::AntiJoinToKv
            | Operation::AggregateToRow
            | Operation::AggregateToKv => {
                step.set_consolidate_output(false);
                streams.remove(&fp);
                continue;
            }
        }
        .ok_or_else(|| {
            PlanError::internal(format!("projection of {step} reads a missing column"))
        })?;

        // A range lookup can walk either side first. Until that choice is
        // known, leave its readers on the physical layout estimate.
        if step.operation().is_join()
            && left.arity().0 == 0
            && Range::of(flow.compares(), |_, _| true).is_some()
        {
            streams.remove(&fp);
        } else {
            streams.insert(fp, projection.rows);
        }
        step.set_consolidate_output(projection.consolidate);
    }
    Ok(())
}

impl SortedRows<()> {
    /// Independent columns in physical order at a fresh scan boundary.
    fn physical(width: usize, start: usize) -> Self {
        let coordinates = start..start + width;
        Self {
            coordinates: coordinates.clone().map(Some).collect(),
            sorted_by: coordinates.collect(),
            origins: vec![None; width],
        }
    }

    /// A join sees an arrangement in key and value order, with copies merged.
    fn arranged(input: &Collection, start: usize) -> Self {
        let (keys, values) = input.arity();
        let row = Self::physical(keys + values, start);
        let form = input.canonical();
        if (form.key().len(), form.value().len()) == (keys, values) {
            merged_copies(&row, form).unwrap_or(row)
        } else {
            row
        }
    }
}

/// The local decision and the resulting stream, before any arrangement.
#[derive(Debug)]
struct Projection {
    rows: SortedRows<()>,
    consolidate: bool,
}

impl Projection {
    fn map(
        flow: &TransformationFlow,
        arity: (usize, usize),
        input: Option<&SortedRows<()>>,
        mutability: Mutability,
    ) -> Option<Self> {
        let mut row = input
            .cloned()
            .unwrap_or_else(|| SortedRows::physical(arity.0 + arity.1, 0));
        let TransformationFlow::KVToKV { constraints, .. } = flow else {
            return None;
        };
        for (column, _) in constraints.constant_eq_constraints().iter() {
            let TransformationArgument::KV((key, index)) = *column else {
                return None;
            };
            let slot = if key { index } else { arity.0 + index };
            if let Some(coordinate) = *row.coordinates.get(slot)? {
                row.sorted_by.retain(|&other| other != coordinate);
                for copy in &mut row.coordinates {
                    if *copy == Some(coordinate) {
                        *copy = None;
                    }
                }
            }
        }
        let order = std::mem::take(&mut row.sorted_by);
        Self::project(flow, &[row], &[arity], order, mutability)
    }

    fn join(step: &Transformation) -> Option<Self> {
        let (left, right) = step.binary_input();
        let flow = step.flow();
        let mutability = step.output().mutability();
        let arities = [left.arity(), right.arity()];
        let (keys, values) = left.arity();
        let mut inputs = [
            SortedRows::arranged(left, 0),
            SortedRows::arranged(right, keys + values),
        ];
        // The layout rewrite has already exchanged the two sides if needed.
        let order = join_order(&mut inputs, &arities, [0, 1])?;
        Self::project(flow, &inputs, &arities, order, mutability)
    }

    fn project(
        flow: &TransformationFlow,
        inputs: &[SortedRows<()>],
        arities: &[(usize, usize)],
        mut order: Vec<usize>,
        mutability: Mutability,
    ) -> Option<Self> {
        let expressions = flow
            .key()
            .iter()
            .chain(flow.value().iter())
            .map(ArithmeticArgument::ungrouped);
        let mut next = inputs
            .iter()
            .flat_map(|row| &row.coordinates)
            .flatten()
            .max()
            .map_or(0, |i| i + 1);
        let mut rows = projected_rows(
            expressions,
            inputs,
            arities,
            /* keeps_right */ false,
            Vec::new(),
            &mut next,
        )?;
        // Only direct copies retain an input coordinate, including its aliases.
        let consolidate = match mutability {
            Mutability::Mutable => matches!(flow, TransformationFlow::JnToKV { .. }),
            Mutability::Static | Mutability::Append => order
                .last()
                .is_some_and(|&last| !rows.coordinates.contains(&Some(last))),
        };
        // A buffer sort visits the first copy of each output column.
        // Without it the stream keeps the order of the surviving inputs.
        if consolidate {
            order.clear();
            for &coordinate in rows.coordinates.iter().flatten() {
                if !order.contains(&coordinate) {
                    order.push(coordinate);
                }
            }
        } else {
            order.retain(|&coordinate| rows.coordinates.contains(&Some(coordinate)));
        }
        rows.sorted_by = order;
        Some(Self { rows, consolidate })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flowlog_common::compute_fp;
    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::planner::Constraints;
    use crate::planner::FactorArgument;
    use crate::planner::ProgramPlanner;
    use crate::planner::RelationBinding;
    use crate::test_harness::program_planner;

    /// A bare row column `KV((is_key, idx))`.
    fn col(is_key: bool, idx: usize) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((is_key, idx))),
            rest: Vec::new(),
        }
    }

    /// Planning can fuse away a map. Supply its final slots here to
    /// exercise projections independently of layout selection.
    // Cases: arity, key, value, fixed column, drops a varying suffix.
    #[rstest]
    #[case::reordered((0, 2), vec![], vec![col(false, 1), col(false, 0)], None, false)]
    #[case::repeated((0, 2), vec![], vec![col(false, 0), col(false, 0)], None, true)]
    #[case::repeated_suffix((0, 2), vec![], vec![col(false, 1), col(false, 1)], None, false)]
    #[case::repeated_full((0, 2), vec![], vec![col(false, 0), col(false, 0), col(false, 1)], None, false)]
    #[case::repeated_key((1, 2), vec![col(true, 0)], vec![col(false, 0), col(true, 0)], None, true)]
    #[case::gap((1, 2), vec![col(true, 0)], vec![col(false, 1)], None, false)]
    #[case::permuted_prefix((0, 3), vec![], vec![col(false, 1), col(false, 0)], None, true)]
    #[case::skipped_first((0, 3), vec![], vec![col(false, 1)], None, true)]
    #[case::fixed_tail((0, 3), vec![], vec![col(false, 1)], Some((false, 2)), false)]
    #[case::key_only((1, 1), vec![col(true, 0)], vec![], None, true)]
    #[case::new_key((1, 1), vec![col(false, 0)], vec![col(true, 0)], None, false)]
    #[case::fixed((0, 2), vec![col(false, 0)], vec![], Some((false, 1)), false)]
    fn a_map_drops_a_varying_suffix_regardless_of_output_order(
        #[case] arity: (usize, usize),
        #[case] keys: Vec<ArithmeticArgument>,
        #[case] values: Vec<ArithmeticArgument>,
        #[case] fixed: Option<(bool, usize)>,
        #[case] expected: bool,
    ) {
        let fixed = fixed
            .into_iter()
            .map(|field| {
                (
                    TransformationArgument::KV(field),
                    Constant::new(DataType::Int32, "7"),
                )
            })
            .collect();
        let flow = TransformationFlow::KVToKV {
            key: keys.into(),
            value: values.into(),
            constraints: Constraints::new(fixed, Vec::new()),
            compares: Vec::new(),
        };

        let result = Projection::map(&flow, arity, None, Mutability::Static).unwrap();
        assert_eq!(result.consolidate, expected);
    }

    fn projection(slots: &[usize]) -> TransformationFlow {
        TransformationFlow::KVToKV {
            key: Vec::new().into(),
            value: slots
                .iter()
                .map(|&i| col(false, i))
                .collect::<Vec<_>>()
                .into(),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        }
    }

    /// Layout search can eliminate a permutation before a map reads it.
    /// Supply the final layouts here to test both directions of a reorder.
    // Cases: first projection, next projection, local consolidation at each.
    #[rstest]
    #[case::keeps_scan_tail(&[2,0,1], &[0,1], [false,false])]
    #[case::drops_scan_tail(&[2,0,1], &[1,2], [false,true])]
    #[case::repeated_tail(&[2,0,2,1], &[1,2], [false,false])]
    #[case::drops_all_copies(&[2,0,2,1], &[1,3], [false,true])]
    #[case::repeated_after_sort(&[0,1,0], &[1], [true,false])]
    #[case::sorted_buffer(&[1,0], &[0], [true,true])]
    #[case::sorted_buffer_keeps_tail(&[1,0], &[1], [true,false])]
    fn maps_follow_the_scan_until_a_buffer_sort(
        #[case] first: &[usize],
        #[case] second: &[usize],
        #[case] expected: [bool; 2],
    ) {
        let before = Projection::map(&projection(first), (0, 3), None, Mutability::Append).unwrap();
        let after = Projection::map(
            &projection(second),
            (0, first.len()),
            Some(&before.rows),
            Mutability::Append,
        )
        .unwrap();
        assert_eq!([before.consolidate, after.consolidate], expected);
    }

    /// The first join walks (k, a, b) and also builds ((a, b), k) for
    /// the join with T. The other heads read the stream directly.
    #[test]
    fn maps_read_the_shared_join_in_scan_order_even_when_it_is_arranged() {
        let source = program(
            ".decl R(k:int32,a:int32)\n.input R\n\
             .decl S(k:int32,b:int32)\n.input S\n\
             .decl T(a:int32,b:int32,d:int32)\n.input T\n\
             .decl Full(k:int32,a:int32,b:int32,d:int32)\n.output Full\n\
             .decl AB(a:int32,b:int32)\n.output AB\n\
             .decl KA(k:int32,a:int32)\n.output KA\n\
             .decl KB(k:int32,b:int32)\n.output KB\n\
             Full(k,a,b,d) :- R(k,a), S(k,b), T(a,b,d).\n.plan (1, 2, 3)\n\
             AB(a,b) :- R(k,a), S(k,b).\n\
             KA(k,a) :- R(k,a), S(k,_).\n\
             KB(k,b) :- R(k,_), S(k,b).",
        );
        let plan = ProgramPlanner::from_program(&source, &mut None).unwrap();
        let stratum = &plan.strata()[0];
        let steps = stratum.non_recursive_transformations();
        let join = steps
            .clone()
            .find(|step| step.operation() == Operation::JoinToKv)
            .unwrap();
        let decisions = ["ab", "ka", "kb"].map(|name| {
            let binding = &stratum.relation_bindings()[&compute_fp(name)];
            let head = binding.input_contributors()[0].fingerprint();
            let map = steps
                .clone()
                .find(|step| step.output().fingerprint() == head)
                .unwrap();
            assert_eq!(map.unary_input().fingerprint(), join.output().fingerprint());
            map.consolidate_output()
        });
        assert_eq!(decisions, [false, true, false]);
    }

    #[test]
    fn a_fixed_copy_exposes_the_preceding_scan_column() {
        let first =
            Projection::map(&projection(&[2, 1, 0, 2]), (0, 3), None, Mutability::Static).unwrap();
        let mut second = projection(&[1]);
        let TransformationFlow::KVToKV { constraints, .. } = &mut second else {
            unreachable!()
        };
        *constraints = Constraints::new(
            vec![(
                TransformationArgument::KV((false, 0)),
                Constant::new(DataType::Int32, "7"),
            )],
            Vec::new(),
        );

        let result =
            Projection::map(&second, (0, 4), Some(&first.rows), Mutability::Static).unwrap();
        assert!(!result.consolidate);
    }

    const SINGLE_MAP: &str = ".decl R(x:int32,y:int32)\n.input R\n\
                               .decl S(x:int32)\n.output S\nS(x) :- R(x,y).";

    #[test]
    fn an_unchanged_layout_still_selects_consolidation_without_renaming_the_step() {
        let before = program_planner(SINGLE_MAP);
        let after = ProgramPlanner::from_program(&program(SINGLE_MAP), &mut None).unwrap();
        let original = &before.strata()[0].non_recursive_static_transformations()[0];
        let step = &after.strata()[0].non_recursive_static_transformations()[0];
        assert!(!original.consolidate_output());
        assert!(step.consolidate_output());
        assert_eq!(step.content_fingerprint(), original.content_fingerprint());
        assert_eq!(step.output().fingerprint(), original.output().fingerprint());
    }

    #[test]
    fn a_join_uses_the_inner_side_selected_by_layout_search() {
        fn join(plan: &ProgramPlanner) -> &Transformation {
            plan.strata()[0]
                .non_recursive_transformations()
                .find(|step| step.operation().is_join())
                .unwrap()
        }

        let source = program(
            ".decl L(k:int32,j:int32,a:int32)\n.input L\n\
             .decl R(k:int32,j:int32,b:int32)\n.input R\n\
             .decl O(k:int32,j:int32,b:int32)\n.output O\n\
             O(k,j,b) :- L(k,j,a), R(k,j,b), a > b.",
        );
        let before = ProgramPlanner::before_layout_search(&source, &mut None).unwrap();
        let after = ProgramPlanner::from_program(&source, &mut None).unwrap();
        let original = join(&before);
        let selected = join(&after);
        assert_eq!(
            selected.binary_input().0.fingerprint(),
            original.binary_input().1.fingerprint()
        );
        assert!(selected.consolidate_output());
    }

    /// A loop can use an outer fingerprint for feedback. Supply the final
    /// maps directly so sharing cannot fold away the first permutation.
    // Cases: enters from outside, local map consolidates.
    #[rstest]
    #[case::entered(true, false)]
    #[case::feedback(false, true)]
    fn only_entering_streams_carry_the_outer_scan_into_the_loop(
        #[case] enters: bool,
        #[case] expected: bool,
    ) {
        let setup = program_planner(
            ".decl R(a:int32,b:int32,c:int32)\n.input R\n\
             .decl S(a:int32,b:int32)\n.output S\nS(a,b) :- R(a,b,c).",
        );
        let step = &setup.strata()[0].non_recursive_static_transformations()[0];
        let input = Arc::clone(step.unary_input());
        let permuted = Arc::new(input.renamed(compute_fp("permuted")));
        let mut stratum = StratumPlanner::default();
        stratum.non_recursive_static_transformations_mut().push(
            Transformation::map(
                Operation::RowToRow,
                input,
                Arc::clone(&permuted),
                projection(&[2, 0, 1]),
            )
            .unwrap(),
        );
        if enters {
            stratum
                .recursion_enter_collections_mut()
                .push(Arc::clone(&permuted));
        } else {
            stratum
                .recursion_feedback_collections_mut()
                .push(Arc::clone(&permuted));
        }
        let inner = step.rebuilt(
            permuted,
            None,
            Arc::clone(step.output()),
            projection(&[0, 1]),
        );
        stratum.recursive_transformations_mut().push(inner);

        plan(std::slice::from_mut(&mut stratum)).unwrap();
        assert_eq!(
            stratum.recursive_transformations()[0].consolidate_output(),
            expected
        );
    }

    /// The planner currently produces identity exports. Give a binding a
    /// wider collapse to exercise the export map independently.
    #[test]
    fn a_binding_export_records_its_own_decision() {
        let mut strata = program_planner(SINGLE_MAP).into_strata();
        let fp = compute_fp("s");
        let stratum = &mut strata[0];
        let input = Arc::clone(stratum.non_recursive_static_transformations()[0].unary_input());
        let RelationBinding::Dedup {
            input_contributors,
            collapse,
            flow,
            ..
        } = stratum.relation_bindings_mut().get_mut(&fp).unwrap()
        else {
            unreachable!()
        };
        *input_contributors = vec![Arc::clone(&input)];
        *collapse = input;
        *flow = projection(&[0]);
        plan(&mut strata).unwrap();
        let binding = &strata[0].relation_bindings()[&fp];
        assert!(strata[0].consolidate_export(binding));
    }
}
