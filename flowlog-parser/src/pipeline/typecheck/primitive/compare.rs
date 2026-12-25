//! Check and pin the operands of a body comparison.

use crate::ComparisonExpr;
use crate::ComparisonOperator;
use crate::DataType;
use crate::ParseError;
use crate::pipeline::typecheck::env::UdfSigs;
use crate::pipeline::typecheck::primitive::Bindings;
use crate::pipeline::typecheck::primitive::expr::infer_expr;
use crate::pipeline::typecheck::primitive::expr::pin_expr;

/// Checks a body comparison's operand types and pins their literals to the
/// shared concrete type. `match` / `contains` require string operands;
/// ordering operators require an ordered type; a value comparison requires the
/// two sides to unify.
pub(super) fn check_and_pin_comparison(
    comparison: &mut ComparisonExpr,
    bindings: &Bindings,
    udfs: &UdfSigs,
) -> Result<(), ParseError> {
    let left = infer_expr(comparison.left(), bindings, udfs)?;
    let right = infer_expr(comparison.right(), bindings, udfs)?;
    let op = comparison.operator().clone();
    let span = comparison.span();

    // String constraints (`match`/`contains`) take two string operands and
    // produce a bool. The operands are still pinned: a computed operand such
    // as `substr(s, i, i + 1)` carries integer literals of its own.
    if op.is_string_constraint() {
        let operand_kinds = [&left, &right].into_iter().flatten();
        for kind in operand_kinds {
            if !matches!(kind, DataType::String) {
                return Err(ParseError::ComparisonOpNotAllowed {
                    span,
                    op,
                    ty: kind.defaulted(),
                });
            }
        }
        pin_expr(comparison.left_mut(), &DataType::String, bindings, udfs)?;
        pin_expr(comparison.right_mut(), &DataType::String, bindings, udfs)?;
        return Ok(());
    }

    if let (Some(left), Some(right)) = (&left, &right)
        && left.merge(right).is_none()
    {
        return Err(ParseError::ComparisonTypeMismatch {
            span,
            op,
            left: left.defaulted(),
            right: right.defaulted(),
        });
    }

    // Ordering comparisons additionally require an ordered type.
    if !matches!(op, ComparisonOperator::Equal | ComparisonOperator::NotEqual)
        && let Some(kind) = left.as_ref().or(right.as_ref())
        && !kind.defaulted().is_ordered()
    {
        return Err(ParseError::ComparisonOpNotAllowed {
            span,
            op,
            ty: kind.defaulted(),
        });
    }

    // Pin: both sides unify to the same concrete type. Fall back to the
    // family's representative width when both sides are polymorphic.
    let target = match (&left, &right) {
        (Some(left), Some(right)) => left.merge(right).map(|kind| kind.defaulted()),
        (Some(kind), None) | (None, Some(kind)) => Some(kind.defaulted()),
        (None, None) => None,
    };
    if let Some(target) = target {
        pin_expr(comparison.left_mut(), &target, bindings, udfs)?;
        pin_expr(comparison.right_mut(), &target, bindings, udfs)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::Constant;
    use crate::DataType;
    use crate::Factor;
    use crate::ParseError;
    use crate::Predicate;
    use crate::assert_err;
    use crate::test_harness::checked;

    /// Returns a program whose one rule compares two columns of type `ty`
    /// with `<`.
    fn less_than_over(ty: &str) -> String {
        format!(
            ".decl Item(x: {ty}, y: {ty})\n\
             .decl Out(x: {ty})\n\
             .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
             .output Out\n\
             Out(x) :- Item(x, y), x < y.\n"
        )
    }

    // Cases: operand type.
    #[rstest]
    #[case("int64")]
    #[case("f64")]
    #[case("symbol")]
    fn an_ordering_comparison_takes_an_ordered_type(#[case] ty: &str) {
        checked(&less_than_over(ty)).expect("`<` orders numbers and strings");
    }

    /// A tuple, the other unordered type, cannot be a column of an input
    /// and is rejected before this check; `is_ordered` covers it.
    #[test]
    fn an_ordering_comparison_rejects_an_unordered_type() {
        assert_err!(
            checked(&less_than_over("bool")),
            ParseError::ComparisonOpNotAllowed {
                ty: DataType::Bool,
                ..
            }
        );
    }

    /// Comparison operand literal: `x > 100` with `x: int16` must pin `100` to
    /// `Int16(100)`, exercising the pin-target selection after the two sides
    /// unify.
    #[test]
    fn comparison_literal_pinned_to_variable_type() {
        let src = "\
            .decl Item(x: int16)\n\
            .decl Big(x: int16)\n\
            .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
            .output Big\n\
            Big(x) :- Item(x), x > 100.\n";
        let program = checked(src).expect("type-check should succeed");
        let rule = &program.rules()[0];
        let cmp = match &rule.rhs()[1] {
            Predicate::Compare(c) => c,
            other => panic!("expected comparison, got {other:?}"),
        };
        match cmp.right().init() {
            Factor::Const(c) => assert_eq!(c, &Constant::new(DataType::Int16, "100")),
            other => panic!("expected Const, got {other:?}"),
        }
    }

    /// A literal field of a written tuple takes the width of the field it
    /// faces, or under a cast the one the cast's target declares, and not a
    /// default one.
    // Cases: written tuple.
    #[rstest]
    #[case::bare("(1, x)")]
    #[case::under_a_cast("as((1, x), Pair)")]
    fn a_literal_tuple_field_is_pinned_to_the_field_it_faces(#[case] written: &str) {
        let src = format!(
            ".type Pair = (a: int64, b: int32)\n\
             .decl Item(x: int32)\n\
             .decl P(p: Pair)\n\
             .decl Out(x: int32)\n\
             .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
             .output Out\n\
             Out(x) :- P(p), Item(x), p != {written}.\n\
             P((2, x)) :- Item(x).\n"
        );
        let program = checked(&src).expect("the tuples agree field by field");
        let cmp = match &program.rules()[0].rhs()[2] {
            Predicate::Compare(c) => c,
            other => panic!("expected comparison, got {other:?}"),
        };
        let tuple = match cmp.right().init() {
            Factor::Cast(cast) => cast.inner(),
            bare => bare,
        };
        match tuple {
            Factor::Tuple(fields) => assert_eq!(
                fields[0].init(),
                &Factor::Const(Constant::new(DataType::Int64, "1"))
            ),
            other => panic!("expected tuple, got {other:?}"),
        }
    }

    /// A string constraint pins the literals inside its operands as any
    /// other comparison does: the `1` in `substr(s, i, i + 1)` becomes an
    /// `int32`. Left polymorphic, it would reach codegen as an internal
    /// error.
    #[test]
    fn string_constraint_operand_literal_pinned() {
        let src = "\
            .decl Item(s: string, i: int32)\n\
            .decl Out(s: string)\n\
            .input Item(IO=\"file\", filename=\"Item.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(s) :- Item(s, i), contains(\"a\", substr(s, i, i + 1)).\n";
        let program = checked(src).expect("type-check should succeed");
        let rule = &program.rules()[0];
        let cmp = match &rule.rhs()[1] {
            Predicate::Compare(c) => c,
            other => panic!("expected comparison, got {other:?}"),
        };
        let end = match cmp.right().init() {
            Factor::Builtin(call) => &call.args()[2],
            other => panic!("expected substr call, got {other:?}"),
        };
        match &end.rest()[0].1 {
            Factor::Const(c) => assert_eq!(c, &Constant::new(DataType::Int32, "1")),
            other => panic!("expected Const, got {other:?}"),
        }
    }
}
