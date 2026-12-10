//! Single-operator rewrites over native plan metadata and expression slots.

use std::sync::Arc;

use super::LayoutPermutation;
use super::expression_rewrite;
use crate::planner::Collection;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;

/// A reader's new collection reference and the old slots it now contains.
/// Reader-local argument signatures remain local when its producer is renamed.
///
/// The replacement must refer to a producer that emits the declared column
/// order in the representation the reader expects. A layout with no key
/// columns can describe either rows or an arrangement keyed by the empty
/// tuple. A relation can keep its fingerprint across a layout change when
/// its producer and readers agree on the new order.
#[derive(Clone, Debug)]
pub(in crate::planner::arity_order) struct InputRewrite {
    collection: Arc<Collection>,
    permutation: LayoutPermutation,
}

impl InputRewrite {
    /// Requires the correspondence to cover every new input slot exactly once.
    pub(in crate::planner::arity_order) fn try_new(
        collection: Arc<Collection>,
        permutation: LayoutPermutation,
    ) -> Result<Self, PlanError> {
        if collection.arity() != permutation.arity() {
            return Err(PlanError::internal(format!(
                "input {collection} has arity {:?}, but its slot permutation has {:?}",
                collection.arity(),
                permutation.arity(),
            )));
        }
        Ok(Self {
            collection,
            permutation,
        })
    }

    #[must_use]
    pub(in crate::planner::arity_order) fn collection(&self) -> &Arc<Collection> {
        &self.collection
    }

    #[must_use]
    pub(super) fn permutation(&self) -> &LayoutPermutation {
        &self.permutation
    }
}

/// Ordinary joins can exchange sides; antijoins and aggregates cannot.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::planner::arity_order) enum JoinOrientation {
    #[default]
    Original,
    Swapped,
}

/// Rewrites an operator atomically, preserving its operation and query body.
/// Inputs follow the original side order even when the join is to be swapped.
/// Output expressions, filters, metadata, and content identity change together.
///
/// # Errors
///
/// Returns an internal error for an incompatible shape, a replacement input
/// that changes mutability or disagrees with its permutation, mismatched key
/// orders, an unsupported side exchange, or an expression referring to an
/// absent slot.
pub(in crate::planner::arity_order) fn rewrite(
    original: &Transformation,
    left: &InputRewrite,
    right: Option<&InputRewrite>,
    output: &LayoutPermutation,
    orientation: JoinOrientation,
) -> Result<Transformation, PlanError> {
    validate(original, left, right, output, orientation)?;
    let remap = |argument| match argument {
        TransformationArgument::KV((is_key, index)) => Ok(TransformationArgument::KV((
            is_key,
            left.permutation.remap_slot(is_key, index)?,
        ))),
        TransformationArgument::Jn((is_left, is_key, index)) => {
            let input = if is_left {
                left
            } else {
                right.ok_or_else(|| {
                    PlanError::internal("join expression reads an absent right input")
                })?
            };
            Ok(TransformationArgument::Jn((
                if orientation == JoinOrientation::Swapped {
                    !is_left
                } else {
                    is_left
                },
                is_key,
                input.permutation.remap_slot(is_key, index)?,
            )))
        }
    };
    let mut flow = original.flow().clone();
    match &mut flow {
        TransformationFlow::KVToKV { .. } => {
            expression_rewrite::kv_flow(&mut flow, output, &remap)?;
        }
        TransformationFlow::JnToKV {
            key,
            value,
            compares,
        } => expression_rewrite::output(key, value, compares, output, &remap)?,
        TransformationFlow::Aggregate {
            target,
            key,
            value,
            compares,
            ..
        } => {
            if let Some(slot) = target {
                *slot = remap(*slot)?;
            }
            // Aggregate outputs read the answer row, whose sole value is the
            // aggregate result, rather than the matches input's value slots.
            let remap_answer = |argument| match argument {
                TransformationArgument::KV((true, index)) => Ok(TransformationArgument::KV((
                    true,
                    left.permutation.remap_slot(/* is_key */ true, index)?,
                ))),
                TransformationArgument::KV((false, 0)) => Ok(argument),
                TransformationArgument::KV((false, _)) | TransformationArgument::Jn(_) => Err(
                    PlanError::internal(format!("invalid aggregate answer slot {argument}")),
                ),
            };
            expression_rewrite::output(key, value, compares, output, &remap_answer)?;
        }
    }
    let output = Arc::new(original.output().permuted(output.key(), output.value())?);
    let mut new_left = Arc::clone(&left.collection);
    let mut new_right = right.map(|input| Arc::clone(&input.collection));
    if orientation == JoinOrientation::Swapped {
        let Some(new_right) = &mut new_right else {
            return Err(PlanError::internal("cannot swap a unary transformation"));
        };
        std::mem::swap(&mut new_left, new_right);
    }
    Ok(original.rebuilt(new_left, new_right, output, flow))
}

/// Checks input compatibility and join key orders before remapping slots.
fn validate(
    original: &Transformation,
    left: &InputRewrite,
    right: Option<&InputRewrite>,
    output: &LayoutPermutation,
    orientation: JoinOrientation,
) -> Result<(), PlanError> {
    let (old_left, old_right) = original.inputs();
    let expected_inputs = (old_left.arity(), old_right.map(|input| input.arity()));
    let supplied_inputs = (
        left.permutation.arity(),
        right.map(|input| input.permutation.arity()),
    );
    let flow_arity = (original.flow().key().len(), original.flow().value().len());
    if expected_inputs != supplied_inputs
        || original.output().arity() != output.arity()
        || original.output().arity() != flow_arity
    {
        return Err(PlanError::internal(format!(
            "layout rewrite of {original} expects input arities {expected_inputs:?} and output \
             arity {:?} (flow {flow_arity:?}), but got input permutations {supplied_inputs:?} \
             and output permutation {:?}",
            original.output().arity(),
            output.arity(),
        )));
    }
    let inputs = std::iter::once((old_left, left)).chain(old_right.zip(right));
    for (original_input, rewritten_input) in inputs {
        let expected = original_input.permuted(
            rewritten_input.permutation.key(),
            rewritten_input.permutation.value(),
        )?;
        if rewritten_input.collection.canonical() != expected.canonical() {
            return Err(PlanError::internal(format!(
                "layout rewrite input {} has canonical form {}, but its declared permutation \
                 requires {}",
                rewritten_input.collection,
                rewritten_input.collection.canonical(),
                expected.canonical(),
            )));
        }
        if rewritten_input.collection.kv_layout() != expected.kv_layout() {
            return Err(PlanError::internal(format!(
                "layout rewrite input {} has physical layout {}, but its declared permutation \
                 requires {}",
                rewritten_input.collection,
                rewritten_input.collection.kv_layout(),
                expected.kv_layout(),
            )));
        }
        let actual_mutability = rewritten_input.collection.mutability();
        let expected_mutability = original_input.mutability();
        if actual_mutability != expected_mutability {
            return Err(PlanError::internal(format!(
                "layout rewrite input {} has mutability {actual_mutability}, expected \
                 {expected_mutability}",
                rewritten_input.collection,
            )));
        }
    }
    let is_join = match original.operation() {
        Operation::JoinToRow | Operation::JoinToKv => true,
        Operation::RowToRow
        | Operation::RowToKv
        | Operation::KvToRow
        | Operation::KvToKv
        | Operation::AntiJoinToRow
        | Operation::AntiJoinToKv
        | Operation::AggregateToRow
        | Operation::AggregateToKv => false,
    };
    if orientation == JoinOrientation::Swapped && !is_join {
        return Err(PlanError::internal(format!(
            "{} cannot exchange its inputs",
            original.operation(),
        )));
    }
    if let Some(right) = right
        && left.permutation.key() != right.permutation.key()
    {
        return Err(PlanError::internal(format!(
            "{} key permutations disagree: {:?} and {:?}",
            original.operation(),
            left.permutation.key(),
            right.permutation.key(),
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use flowlog_common::compute_fp;
    use flowlog_parser::AggregationOperator;
    use flowlog_parser::ArithmeticOperator;
    use flowlog_parser::ComparisonOperator;
    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
    use flowlog_parser::Mutability;

    use super::*;
    use crate::catalog::ArithmeticPos;
    use crate::catalog::AtomArgumentSignature;
    use crate::catalog::AtomSignature;
    use crate::catalog::ComparisonExprPos;
    use crate::catalog::FactorPos;
    use crate::catalog::JoinPredicates;
    use crate::catalog::KvPredicates;
    use crate::planner::KeyValueLayout;
    use crate::planner::TransformationInfo;

    fn column(atom: usize, column: usize) -> ArithmeticPos {
        ArithmeticPos::from_var_signature(AtomArgumentSignature::new(
            AtomSignature::new(/* is_positive */ true, atom),
            column,
        ))
    }

    fn arranged(name: &str, produced: &mut HashMap<u64, Arc<Collection>>) -> Arc<Collection> {
        let columns = [column(0, 0), column(0, 1), column(0, 2)];
        let info = TransformationInfo::kv_to_kv(
            compute_fp(name),
            name.to_string(),
            format!("arranged {name}"),
            /* is_row_input */ true,
            KeyValueLayout::new(Vec::new(), columns.to_vec()),
            KeyValueLayout::new(columns[..1].to_vec(), columns[1..].to_vec()),
            KvPredicates::default(),
        );
        let transformation =
            Transformation::from_info(&info, produced, &|_| Some(Mutability::Static))
                .expect("arranges a relation");
        Arc::clone(transformation.output())
    }

    #[test]
    fn projection_uses_inverse_input_slots_without_restoring_dropped_columns() {
        let columns = [column(0, 0), column(0, 1), column(0, 2)];
        let info = TransformationInfo::kv_to_kv(
            compute_fp("R"),
            "R".to_string(),
            "projected R".to_string(),
            /* is_row_input */ true,
            KeyValueLayout::new(Vec::new(), columns.to_vec()),
            KeyValueLayout::new(Vec::new(), vec![columns[2].clone(), columns[0].clone()]),
            KvPredicates::default(),
        );
        let original =
            Transformation::from_info(&info, &mut HashMap::new(), &|_| Some(Mutability::Static))
                .unwrap();
        let permutation = LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap();
        let input = InputRewrite::try_new(
            Arc::new(original.unary_input().permuted(&[], &[2, 0, 1]).unwrap()),
            permutation,
        )
        .unwrap();
        let rewritten = rewrite(
            &original,
            &input,
            None,
            &LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap(),
            JoinOrientation::Original,
        )
        .unwrap();
        assert_eq!(
            rewritten
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["V1", "V0"],
        );
        assert_eq!(rewritten.output().arity(), (0, 2));
        assert_eq!(
            rewritten.output().kv_layout().value(),
            [columns[0].clone(), columns[2].clone()]
        );
        assert!(
            rewritten
                .output()
                .canonical()
                .same_body(original.output().canonical())
        );
        assert_eq!(
            rewritten.output().fingerprint(),
            rewritten.content_fingerprint()
        );
        assert_ne!(
            rewritten.output().fingerprint(),
            original.output().fingerprint()
        );
    }

    #[test]
    fn rejects_matching_canonical_form_with_unpermuted_physical_columns() {
        let columns = [column(0, 0), column(0, 1), column(0, 2)];
        let input_layout = KeyValueLayout::new(Vec::new(), columns.to_vec());
        let info = TransformationInfo::kv_to_kv(
            compute_fp("R"),
            "R".to_string(),
            "projected R".to_string(),
            /* is_row_input */ true,
            input_layout.clone(),
            KeyValueLayout::new(Vec::new(), vec![columns[0].clone()]),
            KvPredicates::default(),
        );
        let original =
            Transformation::from_info(&info, &mut HashMap::new(), &|_| Some(Mutability::Static))
                .unwrap();
        let old_input = original.unary_input();
        let permutation = LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap();
        let expected = old_input
            .permuted(permutation.key(), permutation.value())
            .unwrap();
        let replacement = Collection::new(
            old_input.fingerprint(),
            "replacement R".to_string(),
            input_layout,
            expected.canonical().clone(),
            Mutability::Static,
        );
        let input = InputRewrite::try_new(Arc::new(replacement), permutation).unwrap();

        let error = rewrite(
            &original,
            &input,
            None,
            &LayoutPermutation::identity((0, 1)),
            JoinOrientation::Original,
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("has physical layout"));
    }

    #[test]
    fn rejects_replacement_with_different_mutability() {
        let layout = KeyValueLayout::new(Vec::new(), vec![column(0, 0)]);
        let info = TransformationInfo::kv_to_kv(
            compute_fp("R"),
            "R".to_string(),
            "R copy".to_string(),
            /* is_row_input */ true,
            layout.clone(),
            layout,
            KvPredicates::default(),
        );
        let original =
            Transformation::from_info(&info, &mut HashMap::new(), &|_| Some(Mutability::Static))
                .unwrap();
        let old_input = original.unary_input();
        let replacement = Collection::new(
            old_input.fingerprint(),
            "R".to_string(),
            old_input.kv_layout().clone(),
            old_input.canonical().clone(),
            Mutability::Mutable,
        );
        let input =
            InputRewrite::try_new(Arc::new(replacement), LayoutPermutation::identity((0, 1)))
                .unwrap();

        let error = rewrite(
            &original,
            &input,
            None,
            &LayoutPermutation::identity((0, 1)),
            JoinOrientation::Original,
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        let message = error.to_string();
        assert!(message.contains("has mutability mutable, expected static"));
    }

    #[test]
    fn filters_follow_input_slots_when_the_output_projects_columns_away() {
        let signatures = [0, 1, 2].map(|index| {
            AtomArgumentSignature::new(AtomSignature::new(/* is_positive */ true, 0), index)
        });
        let columns = signatures.map(ArithmeticPos::from_var_signature);
        let predicates = KvPredicates {
            const_eq: vec![(signatures[1], Constant::new(DataType::Int32, "7"))],
            var_eq: vec![(signatures[1], signatures[2])],
            compare_exprs: vec![ComparisonExprPos::from_parts(
                ArithmeticPos::new(
                    FactorPos::Group(Box::new(ArithmeticPos::new(
                        FactorPos::Var(signatures[0]),
                        vec![(ArithmeticOperator::Plus, FactorPos::Var(signatures[1]))],
                    ))),
                    vec![(ArithmeticOperator::Multiply, FactorPos::Var(signatures[2]))],
                ),
                ComparisonOperator::GreaterThan,
                columns[1].clone(),
            )],
        };
        let info = TransformationInfo::kv_to_kv(
            compute_fp("R"),
            "R".to_string(),
            "filtered projection of R".to_string(),
            /* is_row_input */ true,
            KeyValueLayout::new(Vec::new(), columns.to_vec()),
            KeyValueLayout::new(Vec::new(), vec![columns[0].clone()]),
            predicates,
        );
        let original =
            Transformation::from_info(&info, &mut HashMap::new(), &|_| Some(Mutability::Static))
                .unwrap();
        let input = InputRewrite::try_new(
            Arc::new(original.unary_input().permuted(&[], &[2, 0, 1]).unwrap()),
            LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap(),
        )
        .unwrap();
        let rewritten = rewrite(
            &original,
            &input,
            None,
            &LayoutPermutation::identity((0, 1)),
            JoinOrientation::Original,
        )
        .unwrap();
        let TransformationFlow::KVToKV {
            value,
            constraints,
            compares,
            ..
        } = rewritten.flow()
        else {
            panic!("a filtered projection must retain its KVToKV flow");
        };

        assert_eq!(
            constraints.constant_eq_constraints().as_slice(),
            [(
                TransformationArgument::KV((false, 2)),
                Constant::new(DataType::Int32, "7")
            )],
        );
        assert_eq!(
            constraints.variable_eq_constraints().as_slice(),
            [(
                TransformationArgument::KV((false, 2)),
                TransformationArgument::KV((false, 0))
            )],
        );
        assert_eq!(
            compares.iter().map(ToString::to_string).collect::<Vec<_>>(),
            ["(V1 + V2) * V0 > V2"],
        );
        assert_eq!(
            value.iter().map(ToString::to_string).collect::<Vec<_>>(),
            ["V1"],
        );
        assert_eq!(rewritten.output().arity(), (0, 1));
        assert_eq!(rewritten.output().kv_layout().value(), [columns[0].clone()]);
    }

    #[test]
    fn swapping_a_join_preserves_values_and_rehashes_the_final_step() {
        let mut produced = HashMap::new();
        let left = arranged("R", &mut produced);
        let right = arranged("S", &mut produced);
        let info = TransformationInfo::join_to_kv(
            left.fingerprint(),
            "R".to_string(),
            right.fingerprint(),
            "S".to_string(),
            "R join S".to_string(),
            KeyValueLayout::new(vec![column(0, 0)], vec![column(0, 1), column(0, 2)]),
            KeyValueLayout::new(vec![column(1, 0)], vec![column(1, 1), column(1, 2)]),
            KeyValueLayout::new(vec![], vec![column(0, 1), column(1, 2)]),
            JoinPredicates::default(),
        );
        let original =
            Transformation::from_info(&info, &mut produced, &|_| Some(Mutability::Static)).unwrap();
        let (old_left, old_right) = original.binary_input();
        let left = InputRewrite::try_new(
            Arc::new(old_left.permuted(&[0], &[1, 0]).unwrap()),
            LayoutPermutation::try_new(vec![0], vec![1, 0]).unwrap(),
        )
        .unwrap();
        let right =
            InputRewrite::try_new(Arc::clone(old_right), LayoutPermutation::identity((1, 2)))
                .unwrap();
        let rewritten = rewrite(
            &original,
            &left,
            Some(&right),
            &LayoutPermutation::identity((0, 2)),
            JoinOrientation::Swapped,
        )
        .unwrap();
        assert_eq!(
            rewritten.binary_input().0.fingerprint(),
            old_right.fingerprint()
        );
        assert_eq!(
            rewritten
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["RV1", "LV1"],
        );
        assert_eq!(
            rewritten.output().canonical(),
            original.output().canonical()
        );
        assert_eq!(
            rewritten.output().fingerprint(),
            rewritten.content_fingerprint()
        );
    }

    #[test]
    fn aggregation_remaps_matches_but_keeps_the_answer_in_value_zero() {
        let mut produced = HashMap::new();
        let matches = arranged("R", &mut produced);
        let answer = AtomArgumentSignature::new(AtomSignature::new(/* is_positive */ true, 0), 3);
        let info = TransformationInfo::aggregate_to_kv(
            matches.fingerprint(),
            "matches".to_string(),
            None,
            "sum".to_string(),
            KeyValueLayout::new(vec![column(0, 0)], vec![column(0, 1), column(0, 2)]),
            KeyValueLayout::new(
                vec![column(0, 0)],
                vec![ArithmeticPos::from_var_signature(answer)],
            ),
            AggregationOperator::Sum,
            Some(AtomArgumentSignature::new(
                AtomSignature::new(/* is_positive */ true, 0),
                1,
            )),
            DataType::Int32,
            answer,
            JoinPredicates::default(),
        );
        let original =
            Transformation::from_info(&info, &mut produced, &|_| Some(Mutability::Static)).unwrap();
        let input = InputRewrite::try_new(
            Arc::new(original.unary_input().permuted(&[0], &[1, 0]).unwrap()),
            LayoutPermutation::try_new(vec![0], vec![1, 0]).unwrap(),
        )
        .unwrap();
        let rewritten = rewrite(
            &original,
            &input,
            None,
            &LayoutPermutation::identity((1, 1)),
            JoinOrientation::Original,
        )
        .unwrap();
        let TransformationFlow::Aggregate { target, value, .. } = rewritten.flow() else {
            panic!("aggregate rewrite must retain its aggregate flow");
        };
        assert_eq!(*target, Some(TransformationArgument::KV((false, 1))));
        assert_eq!(value[0].to_string(), "V0");
    }

    #[test]
    fn a_unary_operator_cannot_exchange_its_inputs() {
        let mut produced = HashMap::new();
        arranged("R", &mut produced);
        let info = TransformationInfo::kv_to_kv(
            compute_fp("R"),
            "R".to_string(),
            "R copy".to_string(),
            /* is_row_input */ true,
            KeyValueLayout::new(vec![], vec![column(0, 0)]),
            KeyValueLayout::new(vec![], vec![column(0, 0)]),
            KvPredicates::default(),
        );
        let original =
            Transformation::from_info(&info, &mut produced, &|_| Some(Mutability::Static)).unwrap();
        let input = InputRewrite::try_new(
            Arc::clone(original.unary_input()),
            LayoutPermutation::identity((0, 1)),
        )
        .unwrap();
        let error = rewrite(
            &original,
            &input,
            None,
            &LayoutPermutation::identity((0, 1)),
            JoinOrientation::Swapped,
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("cannot exchange its inputs"));
    }
}
