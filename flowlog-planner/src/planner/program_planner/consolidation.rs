//! Local consolidation after the layout rewrite. Maps read their producer's
//! stream even when a join reads an arrangement of that same collection.
//! Arrival order estimates locality within a buffer. No reader relies on it
//! for correctness.

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::slice;

use flowlog_parser::Mutability;

use super::row_order::SortedRows;
use super::row_order::join_order;
use super::row_order::projected_rows;
use crate::planner::ArithmeticArgument;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::Range;
use crate::planner::Side;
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
/// Returns an internal error if a projection cannot read its inputs or
/// the two sides of a join cannot share a key.
pub(super) fn plan(plan: &mut [StratumPlanner]) -> Result<(), PlanError> {
    let mut streams = Streams::new();
    for stratum in plan {
        let fixed = stratum.non_recursive_static_transformations_mut();
        plan_steps(fixed, &mut streams)?;
        let changing = stratum.non_recursive_non_static_transformations_mut();
        plan_steps(changing, &mut streams)?;

        // The same fingerprint can name a different producer inside a
        // loop. Only entering collections carry their order into it.
        let mut local: Streams = stratum
            .recursion_enter_collections()
            .iter()
            .filter_map(|input| {
                let fp = input.fingerprint();
                streams.get(&fp).map(|order| (fp, order.clone()))
            })
            .collect();
        plan_steps(stratum.recursive_transformations_mut(), &mut local)?;

        let mut exports = HashSet::new();
        let bindings = stratum.relation_bindings().values();
        for binding in bindings {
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
                    PlanError::internal(format!(
                        "export of {output} cannot project {flow} from {collapse}"
                    ))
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
///
/// # Errors
///
/// Returns an internal error for incompatible join keys or a projection
/// that cannot read its inputs.
fn plan_steps(steps: &mut [Transformation], streams: &mut Streams) -> Result<(), PlanError> {
    for step in steps {
        let (left, _) = step.inputs();
        let flow = step.flow();
        let fp = step.output().fingerprint();
        let projection = match step.operation() {
            Operation::RowToRow | Operation::RowToKv | Operation::KvToRow | Operation::KvToKv => {
                let input = streams.get(&left.fingerprint());
                Projection::map(flow, left.arity(), input, left.mutability()).ok_or_else(|| {
                    PlanError::internal(format!("cannot project {flow} from {left}"))
                })?
            }
            Operation::JoinToRow | Operation::JoinToKv => Projection::join(step)?,
            Operation::AntiJoinToRow
            | Operation::AntiJoinToKv
            | Operation::AggregateToRow
            | Operation::AggregateToKv => {
                step.set_consolidate_output(false);
                streams.remove(&fp);
                continue;
            }
        };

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

/// The projected stream carries its order to every map that reads it.
#[derive(Debug)]
struct Projection {
    rows: SortedRows<()>,
    consolidate: bool,
}

impl Projection {
    /// Returns the order after the map, or `None` for a non-map flow
    /// or a reference to a missing column.
    #[must_use]
    fn map(
        flow: &TransformationFlow,
        arity: (usize, usize),
        input: Option<&SortedRows<()>>,
        mutability: Mutability,
    ) -> Option<Self> {
        let TransformationFlow::KVToKV { constraints, .. } = flow else {
            return None;
        };
        // A filter fixing a column affects only this reader. Other maps
        // can still observe that column varying on the shared stream.
        let mut row = match input {
            Some(row) => Cow::Borrowed(row),
            None => Cow::Owned(SortedRows::physical(arity.0 + arity.1, 0)),
        };
        let fixed = constraints.constant_eq_constraints().as_slice();
        for &(column, _) in fixed {
            let TransformationArgument::KV((key, index)) = column else {
                return None;
            };
            let slot = if key {
                index
            } else {
                arity.0.checked_add(index)?
            };
            if let Some(coordinate) = *row.coordinates.get(slot)? {
                let row = row.to_mut();
                row.sorted_by.retain(|&other| other != coordinate);
                for copy in &mut row.coordinates {
                    if *copy == Some(coordinate) {
                        *copy = None;
                    }
                }
            }
        }
        Self::project(
            flow,
            slice::from_ref(row.as_ref()),
            &[arity],
            &row.sorted_by,
            mutability,
        )
    }

    /// Returns the order of the matching pairs after projection.
    ///
    /// # Errors
    ///
    /// Returns an internal error if the join lacks two compatible inputs
    /// or projects a missing column.
    fn join(step: &Transformation) -> Result<Self, PlanError> {
        let (left, Some(right)) = step.inputs() else {
            return Err(PlanError::internal(format!(
                "join requires two inputs for {step}"
            )));
        };
        let arities = [left.arity(), right.arity()];
        let (keys, values) = left.arity();
        let mut inputs = [
            SortedRows::arranged(left, 0),
            SortedRows::arranged(right, keys + values),
        ];
        // The layout rewrite has already exchanged the two sides if needed.
        let order = join_order(&mut inputs, &arities, Side::Left).ok_or_else(|| {
            PlanError::internal(format!(
                "join requires equal key widths, got {keys} for {left} and {} for {right}",
                right.arity().0
            ))
        })?;
        let flow = step.flow();
        Self::project(flow, &inputs, &arities, &order, step.output().mutability()).ok_or_else(
            || PlanError::internal(format!("cannot project {flow} from {left} and {right}")),
        )
    }

    /// Returns the order within each output buffer, or `None` if the
    /// projection reads a missing slot.
    #[must_use]
    fn project(
        flow: &TransformationFlow,
        inputs: &[SortedRows<()>],
        arities: &[(usize, usize)],
        order: &[usize],
        mutability: Mutability,
    ) -> Option<Self> {
        let expressions = flow
            .key()
            .iter()
            .chain(flow.value().iter())
            .map(ArithmeticArgument::ungrouped);
        let mut next: usize = inputs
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
        // Dropping the fastest varying column can put equal outputs next
        // to each other. Sorting a buffer can then save work downstream.
        // A computation may still distinguish them, so the sort can cost
        // more than it saves. Signed joins also combine cancelling updates.
        let consolidate = match mutability {
            Mutability::Mutable => matches!(flow, TransformationFlow::JnToKV { .. }),
            Mutability::Static | Mutability::Append => order
                .last()
                .is_some_and(|&last| !rows.coordinates.contains(&Some(last))),
        };
        // A sort follows output slots. Without a sort only the surviving
        // input coordinates have a known order, even after a permutation.
        rows.sorted_by.clear();
        if consolidate {
            let slots = rows.coordinates.iter().flatten();
            for &coordinate in slots {
                if !rows.sorted_by.contains(&coordinate) {
                    rows.sorted_by.push(coordinate);
                }
            }
        } else {
            let kept = order
                .iter()
                .filter(|&&coordinate| rows.coordinates.contains(&Some(coordinate)));
            rows.sorted_by.extend(kept.copied());
        }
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

    fn key(index: usize) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((true, index))),
            rest: Vec::new(),
        }
    }

    fn value(index: usize) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((false, index))),
            rest: Vec::new(),
        }
    }

    /// Planning can fuse away a map. Supply its final slots here to
    /// exercise projections independently of layout selection.
    // Cases: arity, key, value, fixed column, drops a varying suffix.
    #[rstest]
    #[case::reordered((0, 2), vec![], vec![value(1), value(0)], None, false)]
    #[case::repeated((0, 2), vec![], vec![value(0), value(0)], None, true)]
    #[case::repeated_suffix((0, 2), vec![], vec![value(1), value(1)], None, false)]
    #[case::repeated_full((0, 2), vec![], vec![value(0), value(0), value(1)], None, false)]
    #[case::repeated_key((1, 2), vec![key(0)], vec![value(0), key(0)], None, true)]
    #[case::gap((1, 2), vec![key(0)], vec![value(1)], None, false)]
    #[case::permuted_prefix((0, 3), vec![], vec![value(1), value(0)], None, true)]
    #[case::skipped_first((0, 3), vec![], vec![value(1)], None, true)]
    #[case::fixed_tail((0, 3), vec![], vec![value(1)], Some((false, 2)), false)]
    #[case::key_only((1, 1), vec![key(0)], vec![], None, true)]
    #[case::new_key((1, 1), vec![value(0)], vec![key(0)], None, false)]
    #[case::fixed((0, 2), vec![value(0)], vec![], Some((false, 1)), false)]
    fn a_map_drops_a_varying_suffix_regardless_of_output_order(
        #[case] arity: (usize, usize),
        #[case] keys: Vec<ArithmeticArgument>,
        #[case] values: Vec<ArithmeticArgument>,
        #[case] fixed: Option<(bool, usize)>,
        #[case] expected: bool,
    ) {
        let fixed: Vec<_> = fixed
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
        let values: Vec<_> = slots.iter().copied().map(value).collect();
        TransformationFlow::KVToKV {
            key: Vec::new().into(),
            value: values.into(),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        }
    }

    /// Layout search can eliminate a permutation before a map reads it.
    /// Supply the final layouts here to test both directions of a reorder.
    // Cases: first projection, next projection, local consolidation at each.
    #[rstest]
    #[case::keeps_scan_tail(&[2, 0, 1], &[0, 1], [false, false])]
    #[case::drops_scan_tail(&[2, 0, 1], &[1, 2], [false, true])]
    #[case::repeated_tail(&[2, 0, 2, 1], &[1, 2], [false, false])]
    #[case::drops_all_copies(&[2, 0, 2, 1], &[1, 3], [false, true])]
    #[case::repeated_after_sort(&[0, 1, 0], &[1], [true, false])]
    #[case::sorted_buffer(&[1, 0], &[0], [true, true])]
    #[case::sorted_buffer_keeps_tail(&[1, 0], &[1], [true, false])]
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

    // Cases: rule, consolidate the join output.
    #[rstest]
    #[case::lost("O(a,b) :- L(k,j,a), R(k,j,b).", false)]
    #[case::repeated("O(k,k,a,b) :- L(k,j,a), R(k,j,b).", false)]
    #[case::permuted("O(j,k,a,b) :- L(k,j,a), R(k,j,b).", false)]
    #[case::key_only("O(k,j,a) :- L(k,j,a), S(k,j).", false)]
    #[case::product("O(k,j,a,b,x,y) :- L(k,j,a), R(b,x,y).", false)]
    #[case::sum("O(k,j,a+b) :- L(k,j,a), R(k,j,b).", true)]
    #[case::sum_drops_tail("O(k,j,a+1) :- L(k,j,a), R(k,j,b), a > b.", true)]
    #[case::outer_swapped("O(k,j,b) :- L(k,j,a), R(k,j,b), a > b.", true)]
    #[case::gap("O(k,a) :- L(k,j,a), R(k,j,b), a > b.", true)]
    #[case::keys_reordered("O(j,k,a) :- L(k,j,a), R(k,j,b), a > b.", true)]
    #[case::full("O(k,j,a,b) :- L(k,j,a), R(k,j,b).", false)]
    #[case::repeated_prefix("O(k,k) :- L(k,j,a), R(k,j,b), a > b.", true)]
    #[case::prefix_key("O(k,j) :- L(k,j,a), R(k,j,b), a > b.", true)]
    #[case::signed_full("O(k,j,a,b) :- M(k,j,a), R(k,j,b).", true)]
    #[case::semijoin("O(a) :- L(k,j,a), S(k,j).", false)]
    #[case::semijoin_prefix("O(k,j) :- L(k,j,a), S(k,j).", true)]
    #[case::recursive_semijoin("O(k,j,a) :- L(k,j,a).\nO(j,k,a) :- O(k,j,a), S(k,j).", false)]
    #[case::recursive_signed("O(k,j,a) :- M(k,j,a).\nO(j,a,b) :- O(k,j,a), R(k,j,b).", true)]
    #[case::mutable("O(a,b) :- M(k,j,a), R(k,j,b).", true)]
    fn join_consolidation_follows_the_final_projection(#[case] rule: &str, #[case] expected: bool) {
        let arity = rule.split_once(" :-").unwrap().0.split(',').count();
        let fields: Vec<_> = (0..arity).map(|i| format!("x{i}: int32")).collect();
        let fields = fields.join(", ");
        let source = format!(
            ".decl L(k:int32,j:int32,a:int32)\n.input L\n\
             .decl R(k:int32,j:int32,b:int32)\n.input R\n\
             .decl S(k:int32,j:int32)\n.input S\n\
             .decl M(k:int32,j:int32,a:int32) mutable\n.input M(IO=\"command\")\n\
             .decl O({fields})\n.output O\n{rule}\n"
        );

        let plan = ProgramPlanner::from_program(&program(&source), &mut None).unwrap();
        let decisions: Vec<_> = plan
            .strata()
            .iter()
            .flat_map(|stratum| {
                stratum
                    .non_recursive_transformations()
                    .chain(stratum.recursive_transformations())
            })
            .filter(|step| step.operation().is_join())
            .map(Transformation::consolidate_output)
            .collect();
        assert_eq!(decisions, [expected]);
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

    /// A fused map would hide the alias that only one reader fixes.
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
        let sibling = Projection::map(
            &projection(&[1]),
            (0, 4),
            Some(&first.rows),
            Mutability::Static,
        )
        .unwrap();
        assert!(sibling.consolidate);
    }

    const SINGLE_MAP: &str = ".decl R(x:int32,y:int32)\n.input R\n\
                               .decl S(x:int32)\n.output S\nS(x) :- R(x,y).";

    /// A valid program cannot reference a column outside its input.
    #[test]
    fn a_missing_map_column_is_an_internal_error() {
        let mut strata = program_planner(SINGLE_MAP).into_strata();
        let step = &mut strata[0].non_recursive_static_transformations_mut()[0];
        *step = step.rebuilt(
            Arc::clone(step.unary_input()),
            None,
            Arc::clone(step.output()),
            projection(&[2]),
        );

        let error = plan(&mut strata).unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("V2"), "{error}");
    }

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

    /// Construct mismatched inputs directly. A valid join has equal key
    /// widths, including zero for a Cartesian product.
    #[test]
    fn incompatible_join_keys_report_both_widths() {
        let mut strata = program_planner(
            ".decl L(k:int32,a:int32)\n.input L\n\
             .decl R(k:int32,b:int32)\n.input R\n\
             .decl O(a:int32,b:int32)\n.output O\n\
             O(a,b) :- L(k,a), R(k,b).",
        )
        .into_strata();
        let step = strata[0]
            .non_recursive_static_transformations_mut()
            .iter_mut()
            .find(|step| step.operation().is_join())
            .unwrap();
        let (left, right) = step.binary_input();
        *step = step.rebuilt(
            Arc::clone(left),
            Some(Arc::new(right.unkeyed())),
            Arc::clone(step.output()),
            step.flow().clone(),
        );

        let error = plan(&mut strata).unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        let message = error.to_string();
        assert!(
            message.contains("got 1 for") && message.contains("and 0 for"),
            "{message}"
        );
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

    /// A wider collapse makes the export drop a column that an identity
    /// binding keeps. Layout search can remove that export map.
    #[test]
    fn an_export_consolidates_only_when_it_drops_a_varying_suffix() {
        let mut strata = program_planner(SINGLE_MAP).into_strata();
        let fp = compute_fp("s");
        plan(&mut strata).unwrap();
        let stratum = &mut strata[0];
        assert!(!stratum.consolidate_export(&stratum.relation_bindings()[&fp]));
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
