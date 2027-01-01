//! Binding collapse layouts, exports, and adaptation of seeds.

use std::collections::HashMap;
use std::sync::Arc;

use flowlog_common::compute_fp;

use super::expression;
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
use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
use crate::planner::program_planner::physical_layout::column_order::shown_columns;

/// Rewrites the collapse and export while retaining the original input
/// references.
///
/// `stratum` and `relation` name the binding. A reordered collapse that is
/// not the export is renamed from them, so the same order selected in two
/// bindings names two collections.
///
/// Inputs must be reconnected before the binding is installed in the plan.
/// When collapse and output are shared, the exported layout changes too and
/// its readers must be remapped. Semilattice and choice bindings track their
/// merge column and domain columns through the column order. A choice
/// keeps, of the rows of one key, the least by its other columns in the
/// order the row holds them, so those keep their relative order: exchanging
/// two of them could keep another row.
///
/// # Errors
///
/// Returns an internal error if the column order disagrees with the collapse
/// layout, cannot remap an export, merge, or domain column, or exchanges
/// two columns a choice compares.
pub(super) fn rewrite(
    mut binding: RelationBinding,
    order: &ColumnOrder,
    stratum: usize,
    relation: u64,
) -> Result<RelationBinding, PlanError> {
    let old_collapse = binding.collapse();
    let identity = ColumnOrder::identity(old_collapse.arity());
    let mut new_collapse = order.apply(old_collapse)?;
    let exports_collapse = Arc::ptr_eq(old_collapse, binding.output());
    if !exports_collapse && *order != identity {
        new_collapse = new_collapse.renamed(compute_fp((
            "physical_layout_collapse",
            stratum,
            relation,
            old_collapse.fingerprint(),
            order,
        )));
    }
    match &mut binding {
        RelationBinding::Dedup { .. } => {}
        RelationBinding::Semilattice { merge_index, .. } => {
            *merge_index = order.remap_slot(/* is_key */ false, *merge_index)?;
        }
        RelationBinding::Choice { domain, .. } => {
            let compared = order.value().iter().filter(|slot| !domain.contains(slot));
            if !compared.is_sorted() {
                return Err(PlanError::internal(format!(
                    "choice binding {relation:#018x} compares the columns outside its domain \
                     {} in row order, which the column order {} changes",
                    shown_columns(domain),
                    shown_columns(order.value()),
                )));
            }
            for slot in domain.iter_mut() {
                *slot = order.remap_slot(/* is_key */ false, *slot)?;
            }
            // Choice merge consumes key fields in physical row order.
            domain.sort_unstable();
        }
    }
    match &mut binding {
        RelationBinding::Dedup {
            collapse,
            flow,
            output,
            ..
        }
        | RelationBinding::Semilattice {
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
                        (is_key, order.remap_slot(is_key, index)?),
                    )),
                    TransformationArgument::Jn(_) => Err(PlanError::internal(format!(
                        "binding {relation:#018x} export reads a join slot {argument}"
                    ))),
                };
                expression::kv_flow(flow, &ColumnOrder::identity(output.arity()), &remap)?;
            }
        }
    }
    Ok(binding)
}

/// Adapts a seed to the collapse's row layout while preserving its mutability.
/// Returns `Ok(None)` if the seed already has the target column positions.
/// The returned map belongs outside any recursive loop.
///
/// # Errors
///
/// Returns an internal error if the collapse has key columns or either
/// collection fails to hold each declared column of the target arity once.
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
    let values: Vec<ArithmeticArgument> = columns
        .iter()
        .map(|&column| ArithmeticArgument {
            init: FactorArgument::Var(source_slots[column]),
            rest: Vec::new(),
        })
        .collect();
    let output = Arc::new(Collection::new(
        // A placeholder: `fingerprinted` below names the output by its step.
        0,
        "layout_seed".to_owned(),
        target.kv_layout().clone(),
        target.canonical().clone(),
        seed.mutability(),
    ));
    let (seed_keys, _) = seed.arity();
    let operation = if seed_keys == 0 {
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
    use flowlog_parser::Semilattice;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::planner::KeyValueLayout;
    use crate::test_harness::shown;

    fn declared_row(mutability: Mutability) -> Arc<Collection> {
        let program = program(".decl R(a: int32, b: symbol, c: int64)\n.input R\n.output R\n");
        Arc::new(Collection::from_relation(
            &program.relations()[0],
            mutability,
        ))
    }

    fn row_export(order: &[usize]) -> TransformationFlow {
        let value: Vec<ArithmeticArgument> = order
            .iter()
            .map(|&index| ArithmeticArgument {
                init: FactorArgument::Var(TransformationArgument::KV((false, index))),
                rest: Vec::new(),
            })
            .collect();
        TransformationFlow::KVToKV {
            key: Arc::new(Vec::new()),
            value: Arc::new(value),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        }
    }

    fn collection_in_layout(
        row: &Collection,
        key_order: &[usize],
        value_order: &[usize],
    ) -> Arc<Collection> {
        let columns = row.kv_layout().value();
        let select = |order: &[usize]| order.iter().map(|&index| columns[index].clone()).collect();
        let key: Vec<_> = select(key_order);
        let value: Vec<_> = select(value_order);
        let canonical = row
            .canonical()
            .with_output_columns(key.clone(), value.clone());
        Arc::new(Collection::new(
            row.fingerprint(),
            "R".to_string(),
            KeyValueLayout::new(key, value),
            canonical,
            row.mutability(),
        ))
    }

    /// A binding whose collapse holds the columns of its output in another
    /// order, under a fingerprint of its own.
    fn binding_with_a_distinct_collapse() -> RelationBinding {
        let output = declared_row(Mutability::Static);
        let collapse = Arc::new(
            ColumnOrder::try_new(vec![], vec![2, 0, 1])
                .unwrap()
                .apply(&output)
                .unwrap()
                .renamed(compute_fp("R collapse")),
        );
        RelationBinding::Dedup {
            input_seed: Some(Arc::clone(&collapse)),
            input_contributors: vec![Arc::clone(&collapse)],
            collapse,
            flow: row_export(&[1, 2, 0]),
            output,
        }
    }

    /// `original` rewritten, as the binding of its own output in stratum 0,
    /// to the columns of its collapse reversed.
    fn reordered(original: RelationBinding) -> RelationBinding {
        let relation = original.output().fingerprint();
        let order = ColumnOrder::try_new(vec![], vec![2, 1, 0]).unwrap();
        rewrite(original, &order, 0, relation).unwrap()
    }

    #[test]
    fn a_reordered_collapse_preserves_its_exported_columns() {
        let rewritten = reordered(binding_with_a_distinct_collapse());

        assert_eq!(shown(rewritten.flow().value()), ["V1", "V0", "V2"],);
        assert_eq!(
            rewritten.collapse().relation_layout(3).unwrap(),
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 0)),
                TransformationArgument::KV((false, 2)),
            ],
        );
    }

    #[test]
    fn a_reordered_distinct_collapse_leaves_the_exported_collection_as_it_was() {
        let original = binding_with_a_distinct_collapse();
        let output = Arc::clone(original.output());

        let rewritten = reordered(original);

        assert!(Arc::ptr_eq(rewritten.output(), &output));
    }

    #[test]
    fn a_reordered_collapse_retains_its_original_input_references() {
        let original = binding_with_a_distinct_collapse();
        let input = Arc::clone(original.collapse());

        let rewritten = reordered(original);

        assert_eq!(rewritten.input_seed(), Some(input.as_ref()));
        assert_eq!(rewritten.input_contributors(), std::slice::from_ref(&input));
    }

    #[test]
    fn a_collapse_equal_to_the_export_but_not_shared_keeps_the_export() {
        let output = declared_row(Mutability::Static);
        let relation = output.fingerprint();
        let original = RelationBinding::Dedup {
            input_seed: None,
            input_contributors: Vec::new(),
            collapse: Arc::new(output.as_ref().clone()),
            flow: row_export(&[0, 1, 2]),
            output: Arc::clone(&output),
        };
        let order = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();

        let rewritten = rewrite(original, &order, 0, relation).unwrap();

        assert!(Arc::ptr_eq(rewritten.output(), &output));
        assert_eq!(rewritten.flow(), &row_export(&[1, 2, 0]));
    }

    #[test]
    fn a_column_order_of_another_arity_is_rejected() {
        let original = binding_with_a_distinct_collapse();
        let relation = original.output().fingerprint();
        let order = ColumnOrder::identity((0, 2));

        let error = rewrite(original, &order, 0, relation).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("cannot reorder"));
    }

    #[test]
    fn repeating_a_column_order_gives_distinct_collapse_fingerprints() {
        let original = binding_with_a_distinct_collapse();
        let original_fingerprint = original.collapse().fingerprint();
        let relation = original.output().fingerprint();
        let order = ColumnOrder::try_new(vec![], vec![1, 2, 0]).unwrap();
        let once = rewrite(original, &order, 0, relation).unwrap();
        let first_collapse = Arc::clone(once.collapse());
        let twice = rewrite(once, &order, 0, relation).unwrap();

        assert_ne!(first_collapse.kv_layout(), twice.collapse().kv_layout());
        assert_ne!(original_fingerprint, first_collapse.fingerprint());
        assert_ne!(first_collapse.fingerprint(), twice.collapse().fingerprint());
    }

    /// A semilattice binding of `R` whose collapse is its output, merging on
    /// the last column, with the columns reordered to `(c, a, b)`.
    fn reordered_shared_semilattice() -> (RelationBinding, u64) {
        let output = declared_row(Mutability::Static);
        let relation = output.fingerprint();
        let original = RelationBinding::Semilattice {
            input_seed: None,
            input_contributors: Vec::new(),
            merge_index: 2,
            semilattice: Semilattice::Min,
            collapse: Arc::clone(&output),
            flow: row_export(&[0, 1, 2]),
            output,
        };
        let order = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();
        (rewrite(original, &order, 0, relation).unwrap(), relation)
    }

    #[test]
    fn a_shared_collapse_stays_the_export_in_the_new_layout() {
        let (rewritten, relation) = reordered_shared_semilattice();

        let output = rewritten.output();
        assert!(Arc::ptr_eq(rewritten.collapse(), output));
        assert_eq!(output.fingerprint(), relation);
        assert_eq!(
            output.relation_layout(3).unwrap(),
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 2)),
                TransformationArgument::KV((false, 0)),
            ],
        );
    }

    #[test]
    fn a_semilattice_merge_column_follows_the_column_order() {
        let (rewritten, _) = reordered_shared_semilattice();

        let RelationBinding::Semilattice { merge_index, .. } = rewritten else {
            panic!("rewrite must preserve the semilattice binding");
        };
        assert_eq!(merge_index, 0);
    }

    #[test]
    fn an_identity_rewrite_preserves_a_distinct_collapse_and_its_export() {
        let original = binding_with_a_distinct_collapse();
        let collapse = Arc::clone(original.collapse());
        let output = Arc::clone(original.output());
        let order = ColumnOrder::identity((0, 3));
        let rewritten = rewrite(original, &order, 0, output.fingerprint()).unwrap();

        assert_eq!(rewritten.collapse().fingerprint(), collapse.fingerprint());
        assert_eq!(rewritten.collapse().kv_layout(), collapse.kv_layout());
        assert_eq!(rewritten.flow(), &row_export(&[1, 2, 0]));
        assert!(Arc::ptr_eq(rewritten.output(), &output));
    }

    #[test]
    fn an_identity_rewrite_leaves_a_choice_binding_as_it_was() {
        let output = declared_row(Mutability::Static);
        let relation = output.fingerprint();
        let original = RelationBinding::Choice {
            input_seed: None,
            input_contributors: Vec::new(),
            domain: vec![0],
            collapse: Arc::clone(&output),
            flow: row_export(&[0, 1, 2]),
            output: Arc::clone(&output),
        };
        let order = ColumnOrder::identity((0, 3));
        let rewritten = rewrite(original, &order, 0, relation).unwrap();

        assert_eq!(rewritten.collapse().fingerprint(), relation);
        assert_eq!(rewritten.collapse().kv_layout(), output.kv_layout());
        assert_eq!(rewritten.output().fingerprint(), relation);
        assert!(Arc::ptr_eq(rewritten.collapse(), rewritten.output()));
        assert_eq!(rewritten.flow(), &row_export(&[0, 1, 2]));
        let RelationBinding::Choice { domain, .. } = rewritten else {
            panic!("rewrite must preserve the choice binding");
        };
        assert_eq!(domain, [0]);
    }

    #[test]
    fn a_choice_domain_follows_the_column_order_and_stays_sorted() {
        let program = program(
            ".decl R(k: int32, a: symbol, l: int64, b: int32) choice-domain (k, l)\n\
             .input R\n.output R\n",
        );
        let output = Arc::new(Collection::from_relation(
            &program.relations()[0],
            Mutability::Static,
        ));
        let relation = output.fingerprint();
        let original = RelationBinding::Choice {
            input_seed: None,
            input_contributors: Vec::new(),
            domain: vec![0, 2],
            collapse: Arc::clone(&output),
            flow: row_export(&[0, 1, 2, 3]),
            output,
        };
        let order = ColumnOrder::try_new(vec![], vec![2, 0, 1, 3]).unwrap();
        let rewritten = rewrite(original, &order, 0, relation).unwrap();
        let RelationBinding::Choice {
            collapse, domain, ..
        } = rewritten
        else {
            panic!("rewrite must preserve the choice binding");
        };

        assert_eq!(domain, [0, 1]);
        assert_eq!(
            collapse.relation_layout(4).unwrap(),
            [
                TransformationArgument::KV((false, 1)),
                TransformationArgument::KV((false, 2)),
                TransformationArgument::KV((false, 0)),
                TransformationArgument::KV((false, 3)),
            ],
        );
    }

    /// With domain `a`, the rows `(7, 1, 100)` and `(7, 2, 0)` keep the
    /// first as declared and the second once `b` and `c` are exchanged.
    #[test]
    fn a_choice_rejects_an_order_that_exchanges_the_columns_it_compares() {
        let output = declared_row(Mutability::Static);
        let relation = output.fingerprint();
        let original = RelationBinding::Choice {
            input_seed: None,
            input_contributors: Vec::new(),
            domain: vec![0],
            collapse: Arc::clone(&output),
            flow: row_export(&[0, 1, 2]),
            output,
        };
        let order = ColumnOrder::try_new(vec![], vec![0, 2, 1]).unwrap();

        let error = rewrite(original, &order, 0, relation).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains("outside its domain [0] in row order, which the column order [0, 2, 1]")
        );
    }

    #[test]
    fn a_seed_already_in_the_collapse_layout_needs_no_adapter() {
        let seed = declared_row(Mutability::Append);
        let target = declared_row(Mutability::Mutable);

        assert!(adapt_seed(seed, &target).unwrap().is_none());
    }

    // Cases: seed key order, seed value order, operation, output values.
    #[rstest]
    #[case::rows(&[], &[0, 1, 2], Operation::RowToRow, ["V2", "V0", "V1"])]
    #[case::keyed(&[1], &[0, 2], Operation::KvToRow, ["V1", "V0", "K0"])]
    fn a_seed_adapter_maps_the_seed_into_the_collapse_layout(
        #[case] key_order: &[usize],
        #[case] value_order: &[usize],
        #[case] operation: Operation,
        #[case] expected: [&str; 3],
    ) {
        let seed = collection_in_layout(&declared_row(Mutability::Append), key_order, value_order);
        let target = ColumnOrder::try_new(vec![], vec![2, 0, 1])
            .unwrap()
            .apply(&declared_row(Mutability::Mutable))
            .unwrap();
        let map = adapt_seed(seed, &target).unwrap().unwrap();

        assert_eq!(map.operation(), operation);
        assert_eq!(shown(map.flow().value()), expected,);
        assert_eq!(map.output().kv_layout(), target.kv_layout());
    }

    #[test]
    fn a_seed_adapter_keeps_the_seeds_mutability() {
        let seed = collection_in_layout(&declared_row(Mutability::Append), &[], &[0, 1, 2]);
        let target = ColumnOrder::try_new(vec![], vec![2, 0, 1])
            .unwrap()
            .apply(&declared_row(Mutability::Mutable))
            .unwrap();

        let map = adapt_seed(seed, &target).unwrap().unwrap();

        assert_eq!(map.output().mutability(), Mutability::Append);
    }

    // Cases: seed value order, collapse key order, collapse value order,
    // what the error names, what it says of it.
    #[rstest]
    #[case::keyed_collapse(&[0, 1, 2], &[1], &[0, 2], "binding collapse ", "must hold rows")]
    #[case::invalid_seed(
        &[0, 0, 2],
        &[],
        &[0, 1, 2],
        ": seed ",
        "does not hold its 3 relation columns"
    )]
    #[case::invalid_collapse(
        &[0, 1, 2],
        &[],
        &[0, 0, 2],
        ": collapse ",
        "does not hold its 3 relation columns"
    )]
    fn a_seed_adapter_rejects_invalid_layouts(
        #[case] seed_order: &[usize],
        #[case] target_keys: &[usize],
        #[case] target_values: &[usize],
        #[case] subject: &str,
        #[case] expected: &str,
    ) {
        let row = declared_row(Mutability::Static);
        let seed = collection_in_layout(&row, &[], seed_order);
        let target = collection_in_layout(&row, target_keys, target_values);
        let error = adapt_seed(seed, &target).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains(subject));
        assert!(error.to_string().contains(expected));
    }
}
