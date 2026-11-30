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

/// Rewrites a KVToKV flow's expressions and equality constraints together.
/// Returns an internal error for another flow variant or changed output arity.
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

/// Reorders output expressions within their blocks and substitutes every input
/// reference, including nested expressions and filters. Projection retains only
/// the expressions the original output carried.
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

/// Substitutes the slots read by constant and variable equality constraints.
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

/// Preserves arithmetic operations while substituting every referenced slot.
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

/// Includes calls and tuple expressions in the same slot substitution.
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
