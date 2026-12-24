//! Input-slot substitution through expressions, filters, and equality tests.

use std::sync::Arc;

use crate::planner::ArithmeticArgument;
use crate::planner::ComparisonExprArgument;
use crate::planner::Constraints;
use crate::planner::FactorArgument;
use crate::planner::PlanError;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;
use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
use crate::planner::program_planner::physical_layout::column_order::shown_arity;

/// Rewrites a `KVToKV` flow's output expressions, filters, and equality
/// constraints to read the slots `remap` gives, with the outputs in
/// the order `order` gives.
///
/// # Errors
///
/// Returns an internal error for another flow variant, an output arity
/// that differs from `order`'s, or a slot `remap` rejects.
pub(super) fn kv_flow(
    flow: &mut TransformationFlow,
    order: &ColumnOrder,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<(), PlanError> {
    match flow {
        TransformationFlow::KVToKV {
            key,
            value,
            constraints: equalities,
            compares,
        } => {
            *equalities = constraints(equalities, remap)?;
            output(key, value, compares, order, remap)
        }
        TransformationFlow::JnToKV { .. } | TransformationFlow::Aggregate { .. } => {
            Err(PlanError::internal(format!(
                "unary layout rewrite requires a KVToKV flow, got {flow}"
            )))
        }
    }
}

/// Reorders the output expressions within their blocks by `order` and
/// makes them and the filters read the slots `remap` gives. The outputs stay
/// the ones the original carried: a column it projected away is not restored.
///
/// # Errors
///
/// Returns an internal error for outputs of another arity than `order`'s,
/// or a slot `remap` rejects.
pub(super) fn output(
    key: &mut Arc<Vec<ArithmeticArgument>>,
    value: &mut Arc<Vec<ArithmeticArgument>>,
    comparisons: &mut [ComparisonExprArgument],
    order: &ColumnOrder,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<(), PlanError> {
    let arity = (key.len(), value.len());
    if arity != order.arity() {
        return Err(PlanError::internal(format!(
            "output has arity {}, but its column order has arity {}",
            shown_arity(arity),
            shown_arity(order.arity()),
        )));
    }
    // The arities agree, so every position of `order` is in bounds.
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
    *key = Arc::new(reorder(key, order.key())?);
    *value = Arc::new(reorder(value, order.value())?);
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
///
/// # Errors
///
/// Returns the error `remap` gives for a slot it rejects.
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
///
/// # Errors
///
/// Returns the error `remap` gives for a slot it rejects.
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

/// As [`arithmetic`], for one operand.
///
/// # Errors
///
/// Returns the error `remap` gives for a slot it rejects.
fn factor(
    expression: &mut FactorArgument,
    remap: &impl Fn(TransformationArgument) -> Result<TransformationArgument, PlanError>,
) -> Result<(), PlanError> {
    match expression {
        FactorArgument::Var(slot) => *slot = remap(*slot)?,
        FactorArgument::Const(_) => {}
        FactorArgument::FnCall { args, .. }
        | FactorArgument::Builtin { args, .. }
        | FactorArgument::Variant { args, .. }
        | FactorArgument::Tuple { fields: args } => {
            for argument in args {
                arithmetic(argument, remap)?;
            }
        }
        FactorArgument::Group(inner)
        | FactorArgument::TupleProj { tuple: inner, .. }
        | FactorArgument::VariantRead { value: inner, .. } => {
            arithmetic(inner, remap)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use flowlog_parser::AdtType;
    use flowlog_parser::ArithmeticOperator;
    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
    use flowlog_parser::VariantPart;
    use flowlog_parser::test_harness::program;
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

    /// Returns the algebraic data type `Val`. Only a parsed program holds
    /// one, so it is read off a column.
    fn val() -> Arc<AdtType> {
        let program = program(
            ".type Val = Top {} | Cst { n: int32 }\n.decl R(v: Val)\nR($Top()).\n.output R\n",
        );
        let DataType::Adt(adt) = program.relations()[0].data_type().remove(0) else {
            panic!("`R`'s column is an algebraic data type");
        };
        adt
    }

    /// Returns the variant expression `$Cst(...)` of `args`.
    fn variant(args: Vec<ArithmeticArgument>) -> FactorArgument {
        FactorArgument::Variant {
            adt: val(),
            name: "Cst".to_string(),
            args,
        }
    }

    /// Returns the read of `value`'s field as a `Cst`.
    fn variant_read(value: ArithmeticArgument) -> FactorArgument {
        FactorArgument::VariantRead {
            value: Box::new(value),
            adt: val(),
            name: "Cst".to_string(),
            part: VariantPart::Field(0),
        }
    }

    /// Calls, variants and their reads, tuples, and tuple projections reach
    /// a rewrite only through a whole planned rule, so the traversal is
    /// pinned on `arithmetic` itself.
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
    #[case::variant(bare(variant(vec![slot(6)])), bare(variant(vec![slot(16)])))]
    #[case::variant_read(bare(variant_read(slot(7))), bare(variant_read(slot(17))))]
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

    #[test]
    fn kv_flow_rejects_a_flow_that_is_not_kv_to_kv() {
        let mut flow = TransformationFlow::JnToKV {
            key: Arc::new(Vec::new()),
            value: Arc::new(vec![slot(0)]),
            compares: Vec::new(),
        };
        let keep = |argument: TransformationArgument| Ok(argument);

        let error = kv_flow(&mut flow, &ColumnOrder::identity((0, 1)), &keep).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("requires a KVToKV flow"));
    }

    #[test]
    fn output_rejects_a_column_order_of_another_arity() {
        let mut key = Arc::new(Vec::new());
        let mut value = Arc::new(vec![slot(0)]);
        let keep = |argument: TransformationArgument| Ok(argument);

        let error = output(
            &mut key,
            &mut value,
            &mut [],
            &ColumnOrder::identity((0, 2)),
            &keep,
        )
        .unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains("output has arity (0, 1), but its column order has arity (0, 2)")
        );
    }
}
