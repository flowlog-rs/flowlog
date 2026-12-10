//! Input-slot substitution through expressions, filters, and equality tests.

use std::sync::Arc;

use super::LayoutPermutation;
use crate::planner::ArithmeticArgument;
use crate::planner::ComparisonExprArgument;
use crate::planner::Constraints;
use crate::planner::FactorArgument;
use crate::planner::PlanError;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;

/// Rewrites a `KVToKV` flow's output expressions, filters, and equality
/// constraints to read the slots `remap` gives, with the outputs in
/// `permutation`'s order.
///
/// # Errors
///
/// Returns an internal error for another flow variant, an output arity
/// that differs from `permutation`'s, or a slot `remap` rejects.
pub(super) fn kv_flow(
    flow: &mut TransformationFlow,
    permutation: &LayoutPermutation,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<(), PlanError> {
    match flow {
        TransformationFlow::KVToKV {
            key,
            value,
            constraints: equalities,
            compares,
        } => {
            if (key.len(), value.len()) != permutation.arity() {
                return Err(PlanError::internal(format!(
                    "unary flow has output arity {:?}, but its slot permutation has {:?}",
                    (key.len(), value.len()),
                    permutation.arity(),
                )));
            }
            *equalities = constraints(equalities, remap)?;
            output(key, value, compares, permutation, remap)
        }
        TransformationFlow::JnToKV { .. } | TransformationFlow::Aggregate { .. } => Err(
            PlanError::internal("unary layout rewrite requires a KVToKV flow"),
        ),
    }
}

/// Reorders the output expressions within their blocks by `permutation` and
/// makes them and the filters read the slots `remap` gives. The outputs stay
/// the ones the original carried: a column it projected away is not restored.
///
/// # Errors
///
/// Returns an internal error for a slot `remap` rejects.
pub(super) fn output(
    key: &mut Arc<Vec<ArithmeticArgument>>,
    value: &mut Arc<Vec<ArithmeticArgument>>,
    comparisons: &mut [ComparisonExprArgument],
    permutation: &LayoutPermutation,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<(), PlanError> {
    let reorder = |expressions: &[ArithmeticArgument], order: &[usize]| {
        order
            .iter()
            .map(|&index| {
                let mut expression = expressions[index].clone();
                arithmetic(&mut expression, remap)?;
                Ok(expression)
            })
            .collect::<Result<Vec<_>, PlanError>>()
    };
    *key = Arc::new(reorder(key, permutation.key())?);
    *value = Arc::new(reorder(value, permutation.value())?);
    for comparison in comparisons {
        let mut left = comparison.left().clone();
        let mut right = comparison.right().clone();
        arithmetic(&mut left, remap)?;
        arithmetic(&mut right, remap)?;
        *comparison = comparison.with_operands(left, right);
    }
    Ok(())
}

/// Returns `original` with every slot of its constant and variable
/// equalities replaced by the one `remap` gives.
fn constraints(
    original: &Constraints,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<Constraints, PlanError> {
    let constants = original
        .constant_eq_constraints()
        .iter()
        .map(|(slot, constant)| Ok((remap(*slot)?, constant.clone())))
        .collect::<Result<Vec<_>, PlanError>>()?;
    let variables = original
        .variable_eq_constraints()
        .iter()
        .map(|(left, right)| Ok((remap(*left)?, remap(*right)?)))
        .collect::<Result<Vec<_>, PlanError>>()?;
    Ok(Constraints::new(constants, variables))
}

/// Replaces every slot `expression` reads, at any depth, with the one
/// `remap` gives; operators and constants stay.
fn arithmetic(
    expression: &mut ArithmeticArgument,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<(), PlanError> {
    factor(&mut expression.init, remap)?;
    for (_, operand) in &mut expression.rest {
        factor(operand, remap)?;
    }
    Ok(())
}

/// Replaces every slot `expression` reads, descending into call arguments,
/// tuple fields, groups, and tuple projections.
fn factor(
    expression: &mut FactorArgument,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<(), PlanError> {
    match expression {
        FactorArgument::Var(slot) => *slot = remap(*slot)?,
        FactorArgument::Const(_) => {}
        FactorArgument::FnCall { args, .. }
        | FactorArgument::Builtin { args, .. }
        | FactorArgument::Tuple { fields: args } => {
            for argument in args {
                arithmetic(argument, remap)?;
            }
        }
        FactorArgument::Group(inner) | FactorArgument::TupleProj { tuple: inner, .. } => {
            arithmetic(inner, remap)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use flowlog_parser::ArithmeticOperator;
    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
    use rstest::rstest;

    use super::*;

    fn bare(init: FactorArgument) -> ArithmeticArgument {
        ArithmeticArgument {
            init,
            rest: Vec::new(),
        }
    }

    fn slot(index: usize) -> ArithmeticArgument {
        bare(FactorArgument::Var(TransformationArgument::KV((
            false, index,
        ))))
    }

    fn call(args: Vec<ArithmeticArgument>) -> FactorArgument {
        FactorArgument::FnCall {
            name: "f".to_string(),
            args,
        }
    }

    /// Calls, tuples, and tuple projections reach a rewrite only through a
    /// whole planned rule, so the traversal is pinned on `arithmetic` itself.
    // Cases: expression, the same expression with each slot ten higher.
    #[rstest]
    #[case::operand(
        ArithmeticArgument {
            init: slot(0).init,
            rest: vec![(ArithmeticOperator::Plus, slot(1).init)],
        },
        ArithmeticArgument {
            init: slot(10).init,
            rest: vec![(ArithmeticOperator::Plus, slot(11).init)],
        }
    )]
    #[case::call(bare(call(vec![slot(0), slot(1)])), bare(call(vec![slot(10), slot(11)])))]
    #[case::tuple(
        bare(FactorArgument::Tuple { fields: vec![slot(2)] }),
        bare(FactorArgument::Tuple { fields: vec![slot(12)] })
    )]
    #[case::tuple_projection(
        bare(FactorArgument::TupleProj { tuple: Box::new(slot(3)), index: 1 }),
        bare(FactorArgument::TupleProj { tuple: Box::new(slot(13)), index: 1 })
    )]
    #[case::group(
        bare(FactorArgument::Group(Box::new(slot(4)))),
        bare(FactorArgument::Group(Box::new(slot(14))))
    )]
    #[case::call_inside_a_tuple(
        bare(FactorArgument::Tuple { fields: vec![bare(call(vec![slot(5)]))] }),
        bare(FactorArgument::Tuple { fields: vec![bare(call(vec![slot(15)]))] })
    )]
    #[case::constant(
        bare(FactorArgument::Const(Constant::new(DataType::Int32, "7"))),
        bare(FactorArgument::Const(Constant::new(DataType::Int32, "7")))
    )]
    fn arithmetic_remaps_every_slot_at_any_depth(
        #[case] mut expression: ArithmeticArgument,
        #[case] expected: ArithmeticArgument,
    ) {
        let raise = |argument| match argument {
            TransformationArgument::KV((is_key, index)) => {
                Ok(TransformationArgument::KV((is_key, index + 10)))
            }
            TransformationArgument::Jn(_) => Err(PlanError::internal("no join slot is read")),
        };

        arithmetic(&mut expression, &raise).unwrap();

        assert_eq!(expression, expected);
    }

    #[test]
    fn arithmetic_reports_a_slot_the_remap_rejects() {
        let reject = |argument| Err(PlanError::internal(format!("no slot {argument}")));
        let mut expression = bare(call(vec![slot(0)]));

        let error = arithmetic(&mut expression, &reject).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("no slot V0"));
    }
}
