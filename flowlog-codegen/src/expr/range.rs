//! Ranges: [`Range::of`] reads a join's comparisons as a range lookup,
//! where each pair of one side, the rows, bounds an expression over the
//! other side's values, the point, from below, from above, or both.

use flowlog_parser::ArithmeticOperator;
use flowlog_parser::ComparisonOperator;
use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::ComparisonExprArgument;
use flowlog_planner::planner::FactorArgument;
use flowlog_planner::planner::TransformationArgument;

use crate::operator::Side;

/// One end of a range: the rows' expression the point is compared with,
/// and whether a point equal to it is inside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct End<'a> {
    pub(crate) expr: &'a ArithmeticArgument,
    pub(crate) inclusive: bool,
}

/// The range of `point`, an expression over the values of the `points`
/// side, that each pair of the other side matches. At least one end is
/// bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Range<'a> {
    pub(crate) points: Side,
    pub(crate) point: &'a ArithmeticArgument,
    pub(crate) lower: Option<End<'a>>,
    pub(crate) upper: Option<End<'a>>,
}

impl<'a> Range<'a> {
    /// Returns the range `compares` hold a point of an `allowed` side in:
    /// one bounded at both ends when there is one, else the first bounded
    /// at one. A comparison counts when it orders an expression over one
    /// side's values against an expression over the other's, both of
    /// which [`is_eager`]; the first comparison to bound an end of a
    /// point names that end, and any further one stays a filter, as every
    /// comparison does.
    #[must_use]
    pub(crate) fn of(
        compares: &'a [ComparisonExprArgument],
        allowed: impl Fn(Side) -> bool,
    ) -> Option<Self> {
        let mut ranges: Vec<Range<'a>> = Vec::new();
        for compare in compares {
            let Some(order) = Order::of(compare.operator()) else {
                continue;
            };
            let (left, right) = (compare.left(), compare.right());
            if !is_eager(left) || !is_eager(right) {
                continue;
            }
            let (Some(left_side), Some(right_side)) = (side(left), side(right)) else {
                continue;
            };
            if left_side == right_side {
                continue;
            }
            // `left < right` bounds `left` from above and `right` from
            // below, so each comparison has two readings.
            let (smaller, larger) = if order.left_is_smaller {
                ((left, left_side), (right, right_side))
            } else {
                ((right, right_side), (left, left_side))
            };
            let readings = [
                (smaller, larger.0, /* upper */ true),
                (larger, smaller.0, /* upper */ false),
            ];
            for ((point, points), expr, upper) in readings {
                if !allowed(points) {
                    continue;
                }
                let end = Some(End {
                    expr,
                    inclusive: order.inclusive,
                });
                let known = ranges
                    .iter()
                    .position(|range| range.points == points && range.point == point);
                let index = known.unwrap_or_else(|| {
                    ranges.push(Range {
                        points,
                        point,
                        lower: None,
                        upper: None,
                    });
                    ranges.len() - 1
                });
                let slot = if upper {
                    &mut ranges[index].upper
                } else {
                    &mut ranges[index].lower
                };
                if slot.is_none() {
                    *slot = end;
                }
            }
        }
        let closed = ranges
            .iter()
            .find(|range| range.lower.is_some() && range.upper.is_some());
        closed.or_else(|| ranges.first()).copied()
    }
}

/// How an ordering comparison orders its operands.
struct Order {
    /// Whether the left operand is the one that must not exceed the other.
    left_is_smaller: bool,
    /// Whether equal operands satisfy the comparison.
    inclusive: bool,
}

impl Order {
    /// Returns the order `operator` asks of its operands, and `None` when
    /// it is not an ordering.
    #[must_use]
    fn of(operator: &ComparisonOperator) -> Option<Self> {
        let (left_is_smaller, inclusive) = match operator {
            ComparisonOperator::LessThan => (true, false),
            ComparisonOperator::LessEqualThan => (true, true),
            ComparisonOperator::GreaterThan => (false, false),
            ComparisonOperator::GreaterEqualThan => (false, true),
            ComparisonOperator::Equal
            | ComparisonOperator::NotEqual
            | ComparisonOperator::Match { .. }
            | ComparisonOperator::Contains { .. } => return None,
        };
        Some(Self {
            left_is_smaller,
            inclusive,
        })
    }
}

/// Returns `true` if `expr` can be evaluated ahead of the comparisons it
/// stands in, for a value they may never pair: it cannot fail, and calls
/// nothing.
// A range's ends are evaluated for each row and its point for each value,
// where the join evaluates a comparison's operands only for a pair, and
// only once the comparisons before it hold. So `x != 0, y < 10 / x` must
// not divide for the row `x = 0`. Division and remainder panic on a zero
// divisor; the other operators wrap. A call may fail too, or cost what
// the comparisons before it were there to spare.
#[must_use]
fn is_eager(expr: &ArithmeticArgument) -> bool {
    let total = |operator: &ArithmeticOperator| match operator {
        ArithmeticOperator::Divide | ArithmeticOperator::Modulo => false,
        ArithmeticOperator::Plus
        | ArithmeticOperator::Minus
        | ArithmeticOperator::Multiply
        | ArithmeticOperator::Power
        | ArithmeticOperator::BitAnd
        | ArithmeticOperator::BitOr
        | ArithmeticOperator::BitXor
        | ArithmeticOperator::ShiftLeft
        | ArithmeticOperator::ShiftRight
        | ArithmeticOperator::ShiftRightUnsigned => true,
    };
    let eager = |factor: &FactorArgument| match factor {
        FactorArgument::Var(_) | FactorArgument::Const(_) => true,
        FactorArgument::Group(inner) => is_eager(inner),
        FactorArgument::FnCall { .. }
        | FactorArgument::Builtin { .. }
        | FactorArgument::Tuple { .. }
        | FactorArgument::TupleProj { .. } => false,
    };
    let mut rest = expr.rest().iter();
    eager(expr.init()) && rest.all(|(operator, factor)| total(operator) && eager(factor))
}

/// Returns the side whose values `expr` reads, and `None` when it reads
/// both sides, the key, or no column at all.
#[must_use]
fn side(expr: &ArithmeticArgument) -> Option<Side> {
    let mut sides = expr
        .transformation_arguments()
        .into_iter()
        .map(|argument| match argument {
            TransformationArgument::Jn((true, false, _)) => Some(Side::Left),
            TransformationArgument::Jn((false, false, _)) => Some(Side::Right),
            TransformationArgument::Jn((_, true, _)) | TransformationArgument::KV(_) => None,
        });
    let first = sides.next()??;
    sides.all(|side| side == Some(first)).then_some(first)
}

#[cfg(test)]
mod tests {
    use flowlog_planner::planner::ProgramPlanner;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;

    /// Returns the range that `Out(a0, b0) :- A(a0, a1, a2), B(b0, b1),
    /// <conditions>.` holds a point of an `allowed` side in, as `side point
    /// in interval`, where `A` is the join's left side. Only the planner
    /// builds the comparisons [`Range::of`] reads, so the rule is planned.
    fn range_of(conditions: &str, allowed: &[Side]) -> Option<String> {
        let source = format!(
            ".decl A(a0: int32, a1: int32, a2: int32)\n.input A\n\
             .decl B(b0: int32, b1: int32)\n.input B\n\
             .decl Out(x: int32, y: int32)\n.output Out\n\
             Out(a0, b0) :- A(a0, a1, a2), B(b0, b1), {conditions}.\n"
        );
        let codegen = codegen(&source);
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let steps = plan
            .strata()
            .iter()
            .flat_map(|stratum| stratum.non_recursive_static_transformations());
        let compares = steps
            .map(|step| step.flow().compares())
            .find(|compares| !compares.is_empty())
            .expect("the join carries the conditions");
        let range = Range::of(compares, |side| allowed.contains(&side))?;
        let lower = match range.lower {
            None => "(..".to_owned(),
            Some(End { expr, inclusive }) => format!("{}{expr}", if inclusive { '[' } else { '(' }),
        };
        let upper = match range.upper {
            None => "..)".to_owned(),
            Some(End { expr, inclusive }) => format!("{expr}{}", if inclusive { ']' } else { ')' }),
        };
        Some(format!(
            "{:?} {} in {lower}, {upper}",
            range.points, range.point
        ))
    }

    const BOTH: &[Side] = &[Side::Left, Side::Right];

    // Cases: conditions, allowed sides, range.
    #[rstest]
    #[case::both_ends("a1 <= b0, b0 < a2", BOTH, "Right RV0 in [LV1, LV2)")]
    #[case::both_ends_in_either_order("b0 < a2, a1 <= b0", BOTH, "Right RV0 in [LV1, LV2)")]
    #[case::both_ends_before_an_earlier_single(
        "a0 > b1, a1 <= b0, b0 < a2",
        BOTH,
        "Right RV0 in [LV1, LV2)"
    )]
    #[case::one_end("a0 > b1", BOTH, "Right RV1 in (.., LV0)")]
    #[case::the_allowed_side("a0 > b1", &[Side::Left], "Left LV0 in (RV1, ..)")]
    #[case::computed_operands("a1 + 1 <= b0 * 2", BOTH, "Left LV1 + 1 in (.., RV0 * 2]")]
    fn comparisons_between_the_sides_bound_a_point(
        #[case] conditions: &str,
        #[case] allowed: &[Side],
        #[case] expected: &str,
    ) {
        assert_eq!(range_of(conditions, allowed).as_deref(), Some(expected));
    }

    // Cases: conditions, allowed sides.
    #[rstest]
    #[case::not_an_ordering("a0 != b0", BOTH)]
    #[case::operands_that_mix_the_sides("a0 + b0 < a1 * b1", BOTH)]
    #[case::a_bound_that_divides("b0 < 10 / a0", BOTH)]
    #[case::a_point_that_takes_a_remainder("b0 % 2 < a0", BOTH)]
    #[case::a_grouped_division("b0 < (a1 / a0) + 1", BOTH)]
    #[case::no_allowed_side("a0 > b1", &[])]
    fn other_comparisons_bound_no_point(#[case] conditions: &str, #[case] allowed: &[Side]) {
        assert_eq!(range_of(conditions, allowed), None);
    }
}
