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

/// The collection a step reads in place of one of its inputs, with the
/// permutation that lists the original input's positions in the
/// replacement's column order.
///
/// The replacement must be the original input reordered by that permutation,
/// at the same mutability, and its producer must emit that order in the
/// representation the reader expects: a layout with no key columns describes
/// rows and an arrangement keyed by the empty tuple alike. The fingerprint is
/// not compared, because a relation whose producer and readers all adopt the
/// new order keeps the one it had.
#[derive(Clone, Debug)]
pub(in crate::planner::program_planner::physical_layout) struct InputRewrite {
    collection: Arc<Collection>,
    permutation: LayoutPermutation,
}

impl InputRewrite {
    /// Pairs a replacement input with the permutation that produced it.
    ///
    /// # Errors
    ///
    /// Returns an internal error when their arities differ.
    pub(in crate::planner::program_planner::physical_layout) fn try_new(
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
    pub(in crate::planner::program_planner::physical_layout) fn collection(
        &self,
    ) -> &Arc<Collection> {
        &self.collection
    }

    #[must_use]
    pub(super) fn permutation(&self) -> &LayoutPermutation {
        &self.permutation
    }
}

/// Whether a rewritten step reads its inputs on the sides it had. Only an
/// ordinary join can exchange them; an antijoin, an aggregate, or a unary
/// step cannot.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::planner::program_planner::physical_layout) enum JoinOrientation {
    #[default]
    Original,
    Swapped,
}

/// Returns `original` reading the replacement inputs and emitting its
/// output columns in `output`'s order, with the same operation and query
/// body. `left` and `right` are given on the original's sides even when
/// `orientation` exchanges them. Output expressions, filters, output
/// metadata, and the content fingerprint change together; `original` is
/// left as it was.
///
/// # Errors
///
/// Returns an internal error for an incompatible shape, a replacement input
/// that changes mutability or disagrees with its permutation, mismatched key
/// orders, an unsupported side exchange, or an expression referring to an
/// absent slot.
pub(in crate::planner::program_planner::physical_layout) fn rewrite(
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
    let new_output = Arc::new(output.apply(original.output())?);
    let mut new_left = Arc::clone(&left.collection);
    let mut new_right = right.map(|input| Arc::clone(&input.collection));
    if orientation == JoinOrientation::Swapped {
        let Some(new_right) = &mut new_right else {
            return Err(PlanError::internal("cannot swap a unary transformation"));
        };
        std::mem::swap(&mut new_left, new_right);
    }
    Ok(original.rebuilt(new_left, new_right, new_output, flow))
}

/// Checks everything [`rewrite`] requires of its arguments except the slots
/// the flow reads.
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
    if expected_inputs != supplied_inputs {
        return Err(PlanError::internal(format!(
            "layout rewrite of {original} reads inputs of arity {expected_inputs:?}, but their \
             permutations have arity {supplied_inputs:?}",
        )));
    }
    let output_arity = original.output().arity();
    if output_arity != output.arity() {
        return Err(PlanError::internal(format!(
            "layout rewrite of {original} has output arity {output_arity:?}, but its output \
             permutation has arity {:?}",
            output.arity(),
        )));
    }
    let flow_arity = (original.flow().key().len(), original.flow().value().len());
    if output_arity != flow_arity {
        return Err(PlanError::internal(format!(
            "layout rewrite of {original} has output arity {output_arity:?}, but its flow emits \
             {flow_arity:?}",
        )));
    }
    let inputs = std::iter::once((old_left, left)).chain(old_right.zip(right));
    for (original_input, rewritten_input) in inputs {
        let expected = rewritten_input.permutation.apply(original_input)?;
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
    use rstest::rstest;

    use super::*;
    use crate::catalog::ArithmeticPos;
    use crate::catalog::AtomArgumentSignature;
    use crate::catalog::AtomSignature;
    use crate::catalog::ComparisonExprPos;
    use crate::catalog::FactorPos;
    use crate::catalog::JoinPredicates;
    use crate::catalog::KvPredicates;
    use crate::planner::CanonicalForm;
    use crate::planner::KeyValueLayout;
    use crate::planner::TransformationInfo;

    fn column(atom: usize, column: usize) -> ArithmeticPos {
        ArithmeticPos::from_var_signature(AtomArgumentSignature::new(
            AtomSignature::new(/* is_positive */ true, atom),
            column,
        ))
    }

    fn step(
        info: &TransformationInfo,
        produced: &mut HashMap<u64, Arc<Collection>>,
    ) -> Transformation {
        Transformation::from_info(info, produced, &|_| Some(Mutability::Static)).unwrap()
    }

    /// Three-column relation `name` arranged with its first `key_count`
    /// columns as the key.
    fn arranged(
        name: &str,
        key_count: usize,
        produced: &mut HashMap<u64, Arc<Collection>>,
    ) -> Arc<Collection> {
        let columns = [column(0, 0), column(0, 1), column(0, 2)];
        let info = TransformationInfo::kv_to_kv(
            compute_fp(name),
            name.to_string(),
            format!("arranged {name}"),
            /* is_row_input */ true,
            KeyValueLayout::new(Vec::new(), columns.to_vec()),
            KeyValueLayout::new(columns[..key_count].to_vec(), columns[key_count..].to_vec()),
            KvPredicates::default(),
        );
        Arc::clone(step(&info, produced).output())
    }

    /// A step over the rows of three-column relation `R` that emits the
    /// columns `output` as rows and keeps the rows passing `predicates`.
    fn row_step(output: &[usize], predicates: KvPredicates) -> Transformation {
        let columns = [column(0, 0), column(0, 1), column(0, 2)];
        let info = TransformationInfo::kv_to_kv(
            compute_fp("R"),
            "R".to_string(),
            "step over R".to_string(),
            /* is_row_input */ true,
            KeyValueLayout::new(Vec::new(), columns.to_vec()),
            KeyValueLayout::new(
                Vec::new(),
                output.iter().map(|&index| columns[index].clone()).collect(),
            ),
            predicates,
        );
        step(&info, &mut HashMap::new())
    }

    /// `R join S` on their first `key_count` columns, emitting as rows the
    /// second column of `R` and the third of `S`.
    fn join_step(key_count: usize) -> Transformation {
        let mut produced = HashMap::new();
        let left = arranged("R", key_count, &mut produced);
        let right = arranged("S", key_count, &mut produced);
        let side = |atom: usize| {
            let columns = [column(atom, 0), column(atom, 1), column(atom, 2)];
            KeyValueLayout::new(columns[..key_count].to_vec(), columns[key_count..].to_vec())
        };
        let info = TransformationInfo::join_to_kv(
            left.fingerprint(),
            "R".to_string(),
            right.fingerprint(),
            "S".to_string(),
            "R join S".to_string(),
            side(0),
            side(1),
            KeyValueLayout::new(vec![], vec![column(0, 1), column(1, 2)]),
            JoinPredicates::default(),
        );
        step(&info, &mut produced)
    }

    /// The rows of `S` whose first column no row of `N` holds.
    fn antijoin_step() -> Transformation {
        let mut produced = HashMap::new();
        let negated_info = TransformationInfo::kv_to_kv(
            compute_fp("N"),
            "N".to_string(),
            "keys of N".to_string(),
            /* is_row_input */ true,
            KeyValueLayout::new(Vec::new(), vec![column(0, 0)]),
            KeyValueLayout::new(vec![column(0, 0)], Vec::new()),
            KvPredicates::default(),
        );
        let negated = Arc::clone(step(&negated_info, &mut produced).output());
        let kept = arranged("S", 1, &mut produced);
        let kept_layout = KeyValueLayout::new(vec![column(1, 0)], vec![column(1, 1), column(1, 2)]);
        let info = TransformationInfo::anti_join_to_kv(
            negated.fingerprint(),
            "N".to_string(),
            kept.fingerprint(),
            "S".to_string(),
            "S antijoin N".to_string(),
            KeyValueLayout::new(vec![column(0, 0)], Vec::new()),
            kept_layout.clone(),
            kept_layout,
        );
        step(&info, &mut produced)
    }

    /// The sum of the second column of `R` for each value of its first.
    fn aggregate_step() -> Transformation {
        let mut produced = HashMap::new();
        let matches = arranged("R", 1, &mut produced);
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
        step(&info, &mut produced)
    }

    /// `input` with its columns in the given orders, as a replacement for
    /// it.
    fn reordered(input: &Collection, key: Vec<usize>, value: Vec<usize>) -> InputRewrite {
        let permutation = LayoutPermutation::try_new(key, value).unwrap();
        let collection = Arc::new(permutation.apply(input).unwrap());
        InputRewrite::try_new(collection, permutation).unwrap()
    }

    fn unchanged(input: &Arc<Collection>) -> InputRewrite {
        InputRewrite::try_new(
            Arc::clone(input),
            LayoutPermutation::identity(input.arity()),
        )
        .unwrap()
    }

    fn rendered<T: ToString>(expressions: &[T]) -> Vec<String> {
        expressions.iter().map(ToString::to_string).collect()
    }

    /// A projection of `R` to its third and first columns, and the same step
    /// reading `R` reordered and emitting its two columns exchanged.
    fn reordered_projection() -> (Transformation, Transformation) {
        let original = row_step(&[2, 0], KvPredicates::default());
        let input = reordered(original.unary_input(), vec![], vec![2, 0, 1]);
        let rewritten = rewrite(
            &original,
            &input,
            None,
            &LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap(),
            JoinOrientation::Original,
        )
        .unwrap();
        (original, rewritten)
    }

    #[test]
    fn projection_uses_inverse_input_slots_without_restoring_dropped_columns() {
        let (_, rewritten) = reordered_projection();
        assert_eq!(rendered(rewritten.flow().value()), ["V1", "V0"]);
        assert_eq!(
            rewritten.output().kv_layout().value(),
            [column(0, 0), column(0, 2)]
        );
    }

    #[test]
    fn a_rewrite_keeps_the_query_body() {
        let (original, rewritten) = reordered_projection();
        assert!(
            rewritten
                .output()
                .canonical()
                .same_body(original.output().canonical())
        );
    }

    #[test]
    fn a_rewritten_output_carries_its_new_content_fingerprint() {
        let (original, rewritten) = reordered_projection();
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
        let original = row_step(&[0], KvPredicates::default());
        let old_input = original.unary_input();
        let permutation = LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap();
        let replacement = old_input.with_columns(
            old_input.kv_layout().clone(),
            permutation.apply(old_input).unwrap().canonical().clone(),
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
    fn rejects_replacement_computing_another_query() {
        let original = row_step(&[0], KvPredicates::default());
        let old_input = original.unary_input();
        let replacement = old_input.with_columns(
            old_input.kv_layout().clone(),
            CanonicalForm::relation("S", 3),
        );
        let input =
            InputRewrite::try_new(Arc::new(replacement), LayoutPermutation::identity((0, 3)))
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
        assert!(error.to_string().contains("has canonical form"));
    }

    #[test]
    fn rejects_replacement_with_different_mutability() {
        let original = row_step(&[0], KvPredicates::default());
        let old_input = original.unary_input();
        let replacement = Collection::new(
            old_input.fingerprint(),
            "R".to_string(),
            old_input.kv_layout().clone(),
            old_input.canonical().clone(),
            Mutability::Mutable,
        );
        let input =
            InputRewrite::try_new(Arc::new(replacement), LayoutPermutation::identity((0, 3)))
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
    fn rejects_an_input_of_another_arity() {
        let original = row_step(&[0], KvPredicates::default());
        let keyed = join_step(1);
        let (other_input, _) = keyed.binary_input();

        let error = rewrite(
            &original,
            &unchanged(other_input),
            None,
            &LayoutPermutation::identity((0, 1)),
            JoinOrientation::Original,
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains("but their permutations have arity")
        );
    }

    #[test]
    fn rejects_an_output_permutation_of_another_arity() {
        let original = row_step(&[0], KvPredicates::default());

        let error = rewrite(
            &original,
            &unchanged(original.unary_input()),
            None,
            &LayoutPermutation::identity((0, 2)),
            JoinOrientation::Original,
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains("but its output permutation has arity")
        );
    }

    #[test]
    fn input_rewrite_rejects_a_permutation_of_another_arity() {
        let original = row_step(&[0], KvPredicates::default());

        let error = InputRewrite::try_new(
            Arc::clone(original.unary_input()),
            LayoutPermutation::identity((0, 2)),
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("but its slot permutation has"));
    }

    #[test]
    fn filters_follow_input_slots_when_the_output_projects_columns_away() {
        let signatures = [0, 1, 2].map(|index| {
            AtomArgumentSignature::new(AtomSignature::new(/* is_positive */ true, 0), index)
        });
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
                column(0, 1),
            )],
        };
        let original = row_step(&[0], predicates);
        let input = reordered(original.unary_input(), vec![], vec![2, 0, 1]);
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
        assert_eq!(rendered(compares), ["(V1 + V2) * V0 > V2"]);
        assert_eq!(rendered(value), ["V1"]);
        assert_eq!(rewritten.output().kv_layout().value(), [column(0, 0)]);
    }

    #[test]
    fn swapping_a_join_exchanges_its_inputs_and_the_sides_its_slots_name() {
        let original = join_step(1);
        let (old_left, old_right) = original.binary_input();
        let rewritten = rewrite(
            &original,
            &reordered(old_left, vec![0], vec![1, 0]),
            Some(&unchanged(old_right)),
            &LayoutPermutation::identity((0, 2)),
            JoinOrientation::Swapped,
        )
        .unwrap();
        assert_eq!(
            rewritten.binary_input().0.fingerprint(),
            old_right.fingerprint()
        );
        assert_eq!(rendered(rewritten.flow().value()), ["RV1", "LV1"]);
        assert_eq!(
            rewritten.output().canonical(),
            original.output().canonical()
        );
    }

    #[test]
    fn a_join_reads_each_side_through_that_sides_permutation() {
        let original = join_step(1);
        let (old_left, old_right) = original.binary_input();
        let rewritten = rewrite(
            &original,
            &unchanged(old_left),
            Some(&reordered(old_right, vec![0], vec![1, 0])),
            &LayoutPermutation::identity((0, 2)),
            JoinOrientation::Original,
        )
        .unwrap();
        assert_eq!(rendered(rewritten.flow().value()), ["LV0", "RV0"]);
    }

    #[test]
    fn a_join_follows_a_key_order_both_inputs_adopt() {
        let original = join_step(2);
        let (old_left, old_right) = original.binary_input();
        let rewritten = rewrite(
            &original,
            &reordered(old_left, vec![1, 0], vec![0]),
            Some(&reordered(old_right, vec![1, 0], vec![0])),
            &LayoutPermutation::identity((0, 2)),
            JoinOrientation::Original,
        )
        .unwrap();
        assert_eq!(rendered(rewritten.flow().value()), ["LK0", "RV0"]);
    }

    #[test]
    fn an_antijoin_follows_its_kept_inputs_value_order() {
        let original = antijoin_step();
        let (negated, kept) = original.binary_input();
        let rewritten = rewrite(
            &original,
            &unchanged(negated),
            Some(&reordered(kept, vec![0], vec![1, 0])),
            &LayoutPermutation::identity((1, 2)),
            JoinOrientation::Original,
        )
        .unwrap();
        assert_eq!(rendered(rewritten.flow().value()), ["RV1", "RV0"]);
    }

    #[test]
    fn join_inputs_must_reorder_their_keys_alike() {
        let original = join_step(2);
        let (old_left, old_right) = original.binary_input();

        let error = rewrite(
            &original,
            &reordered(old_left, vec![1, 0], vec![0]),
            Some(&unchanged(old_right)),
            &LayoutPermutation::identity((0, 2)),
            JoinOrientation::Original,
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("key permutations disagree"));
    }

    #[test]
    fn aggregation_remaps_matches_but_keeps_the_answer_in_value_zero() {
        let original = aggregate_step();
        let rewritten = rewrite(
            &original,
            &reordered(original.unary_input(), vec![0], vec![1, 0]),
            None,
            &LayoutPermutation::identity((1, 1)),
            JoinOrientation::Original,
        )
        .unwrap();
        let TransformationFlow::Aggregate { target, value, .. } = rewritten.flow() else {
            panic!("aggregate rewrite must retain its aggregate flow");
        };
        assert_eq!(*target, Some(TransformationArgument::KV((false, 1))));
        assert_eq!(rendered(value), ["V0"]);
    }

    #[rstest]
    #[case::unary(row_step(&[0], KvPredicates::default()))]
    #[case::antijoin(antijoin_step())]
    #[case::aggregate(aggregate_step())]
    fn only_an_ordinary_join_can_exchange_its_inputs(#[case] original: Transformation) {
        let (left, right) = original.inputs();
        let right = right.map(unchanged);

        let error = rewrite(
            &original,
            &unchanged(left),
            right.as_ref(),
            &LayoutPermutation::identity(original.output().arity()),
            JoinOrientation::Swapped,
        )
        .unwrap_err();
        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("cannot exchange its inputs"));
    }
}
