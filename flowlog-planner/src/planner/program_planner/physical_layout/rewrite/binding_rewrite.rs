//! Binding collapse layouts, exports, and adaptation of direct seeds.

use std::collections::HashMap;
use std::sync::Arc;

use flowlog_common::compute_fp;

use super::LayoutPermutation;
use super::expression_rewrite;
use crate::planner::ArithmeticArgument;
use crate::planner::Collection;
use crate::planner::Constraints;
use crate::planner::FactorArgument;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::RelationBinding;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;

/// Rewrites the collapse and export while retaining the original input
/// references.
/// Inputs must be reconnected before the binding is installed in the plan.
/// A choice's comparison order must stay unchanged. A lattice's merge column
/// follows its original column through the permutation.
pub(super) fn rewrite(
    mut binding: RelationBinding,
    permutation: &LayoutPermutation,
    stratum: usize,
    relation: u64,
) -> Result<RelationBinding, PlanError> {
    let old_collapse = binding.collapse();
    let identity = LayoutPermutation::identity(old_collapse.arity());
    if matches!(binding, RelationBinding::Choice { .. }) && *permutation != identity {
        return Err(PlanError::internal(format!(
            "choice binding {relation:#018x} must retain its comparison order"
        )));
    }
    let mut new_collapse = old_collapse.permuted(permutation.key(), permutation.value())?;
    let exports_collapse = old_collapse == binding.output();
    if !exports_collapse && *permutation != identity {
        new_collapse = new_collapse.renamed(compute_fp((
            "arity_order_collapse",
            stratum,
            relation,
            permutation,
        )));
    }
    if let RelationBinding::Lattice { merge_index, .. } = &mut binding {
        *merge_index = permutation.remap_slot(/* is_key */ false, *merge_index)?;
    }
    match &mut binding {
        RelationBinding::Dedup {
            collapse,
            flow,
            output,
            ..
        }
        | RelationBinding::Lattice {
            collapse,
            flow,
            output,
            ..
        }
        | RelationBinding::Choice {
            collapse,
            flow,
            output,
            ..
        } => {
            *collapse = Arc::new(new_collapse);
            if exports_collapse {
                *output = Arc::clone(collapse);
            } else {
                let remap = |argument| match argument {
                    TransformationArgument::KV((is_key, index)) => Ok(TransformationArgument::KV(
                        (is_key, permutation.remap_slot(is_key, index)?),
                    )),
                    TransformationArgument::Jn(_) => Err(PlanError::internal(format!(
                        "binding {relation:#018x} export reads a join slot {argument}"
                    ))),
                };
                expression_rewrite::kv_flow(
                    flow,
                    &LayoutPermutation::identity(output.arity()),
                    &remap,
                )?;
            }
        }
    }
    Ok(binding)
}

/// Adapts a seed only when its actual declared-column positions differ from
/// the target collapse. The returned map belongs outside any recursive loop.
pub(super) fn adapt_seed(
    seed: Arc<Collection>,
    target: &Collection,
) -> Result<Option<Transformation>, PlanError> {
    let (keys, arity) = target.arity();
    if keys != 0 {
        return Err(PlanError::internal(format!(
            "binding collapse must hold rows, got {target}"
        )));
    }
    let source_slots = seed.relation_layout(arity).ok_or_else(|| {
        PlanError::internal(format!(
            "seed {seed} does not hold its {arity} relation columns"
        ))
    })?;
    let target_slots = target.relation_layout(arity).ok_or_else(|| {
        PlanError::internal(format!(
            "collapse {target} does not hold its {arity} relation columns"
        ))
    })?;
    if source_slots == target_slots {
        return Ok(None);
    }
    let mut columns = vec![0; arity];
    let target_positions = target_slots.iter().enumerate();
    for (column, slot) in target_positions {
        let TransformationArgument::KV((false, index)) = slot else {
            return Err(PlanError::internal(format!(
                "binding collapse {target} contains a non-row slot {slot}"
            )));
        };
        columns[*index] = column;
    }
    let values = columns
        .iter()
        .map(|&column| ArithmeticArgument {
            init: FactorArgument::Var(source_slots[column]),
            rest: Vec::new(),
        })
        .collect();
    let output = Arc::new(Collection::new(
        0,
        "layout_seed".to_owned(),
        target.kv_layout().clone(),
        target.canonical().clone(),
        seed.mutability(),
    ));
    let operation = if seed.arity().0 == 0 {
        Operation::RowToRow
    } else {
        Operation::KvToRow
    };
    let map = Transformation::map(
        operation,
        seed,
        output,
        TransformationFlow::KVToKV {
            key: Arc::new(Vec::new()),
            value: Arc::new(values),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        },
    )?;
    Ok(Some(map.fingerprinted(&HashMap::new())))
}

#[cfg(test)]
mod tests {
    use flowlog_parser::Mutability;
    use flowlog_parser::test_harness::program;

    use super::*;

    #[test]
    fn a_reordered_collapse_preserves_its_exported_columns() {
        let program = program(".decl R(a: int32, b: symbol, c: int64)\n.input R\n.output R\n");
        let declaration = &program.relations()[0];
        let output = Arc::new(Collection::from_relation(declaration, Mutability::Static));
        let collapse = Arc::new(
            output
                .permuted(&[], &[2, 0, 1])
                .unwrap()
                .renamed(compute_fp("R collapse")),
        );
        let input = Arc::clone(&collapse);
        let original = RelationBinding::Dedup {
            input_seed: Some(Arc::clone(&collapse)),
            input_contributors: vec![Arc::clone(&collapse)],
            collapse,
            flow: TransformationFlow::KVToKV {
                key: Arc::new(Vec::new()),
                value: Arc::new(
                    [1, 2, 0]
                        .map(|index| ArithmeticArgument {
                            init: FactorArgument::Var(TransformationArgument::KV((false, index))),
                            rest: Vec::new(),
                        })
                        .to_vec(),
                ),
                constraints: Constraints::new(Vec::new(), Vec::new()),
                compares: Vec::new(),
            },
            output: Arc::clone(&output),
        };
        let rewritten = rewrite(
            original,
            &LayoutPermutation::try_new(vec![], vec![2, 1, 0]).unwrap(),
            0,
            declaration.fingerprint(),
        )
        .unwrap();

        assert_eq!(
            rewritten
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["V1", "V0", "V2"],
        );
        assert_eq!(
            rewritten.collapse().relation_layout(3).unwrap(),
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0)),
                TransformationArgument::KV((false, 2)),
            ],
        );
        assert!(Arc::ptr_eq(rewritten.output(), &output));
        assert_eq!(rewritten.input_seed(), Some(input.as_ref()));
        assert_eq!(rewritten.input_contributors(), std::slice::from_ref(&input));
    }
}
