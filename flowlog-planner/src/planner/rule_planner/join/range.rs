//! Ranges: [`Range::of`] reads a join's comparisons as a range lookup,
//! where each pair of one side, the rows, bounds a value column of the
//! other side, the point, from below, from above, or both.

use flowlog_parser::ArithmeticOperator;
use flowlog_parser::ComparisonOperator;

use crate::planner::ArithmeticArgument;
use crate::planner::ComparisonExprArgument;
use crate::planner::FactorArgument;
use crate::planner::TransformationArgument;

/// A side of a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Left,
    Right,
}

impl Side {
    /// Returns the other side.
    #[must_use]
    pub fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

/// One end of a range: the rows' expression the point is compared with,
/// and whether a point equal to it is inside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct End<'compares> {
    pub expr: &'compares ArithmeticArgument,
    pub inclusive: bool,
}

/// The range of the `point`th value column of the `points` side that
/// each pair of the other side matches. At least one end is bounded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range<'compares> {
    pub points: Side,
    pub point: usize,
    pub lower: Option<End<'compares>>,
    pub upper: Option<End<'compares>>,
}

impl<'compares> Range<'compares> {
    /// Returns the range `compares` hold a point in, among the points
    /// `allowed` admits, each a side and one of its value columns: one
    /// bounded at both ends when there is one, else the first bounded at
    /// one. A comparison counts when it orders a value column of one
    /// side against an expression over the other side's values that can
    /// be evaluated ahead of the join's other comparisons: one that cannot
    /// fail and calls nothing. No comparison counts from the first one
    /// with an operand that can fail or calls something. The first
    /// comparison to bound an end of a point names that end, and any
    /// further one stays a filter, as every comparison does.
    // The caller says which points it can seek by, so that a point it
    // cannot, as a float, does not hide one it can behind it.
    #[must_use]
    pub fn of(
        compares: &'compares [ComparisonExprArgument],
        allowed: impl Fn(Side, usize) -> bool,
    ) -> Option<Self> {
        let mut ranges: Vec<Range<'compares>> = Vec::new();
        for compare in compares {
            // The join evaluates a comparison only for a pair every one
            // before it holds for, and a range drops pairs before any is
            // evaluated. So in `10 / x < y, y < z` a range from `y < z`
            // would spare `x = 0` a division the join fails on.
            if !is_eager(compare.left()) || !is_eager(compare.right()) {
                break;
            }
            let Some(order) = Order::of(compare.operator()) else {
                continue;
            };
            let (smaller, larger) = if order.left_is_smaller {
                (compare.left(), compare.right())
            } else {
                (compare.right(), compare.left())
            };
            // `smaller < larger` bounds `smaller` from above and `larger`
            // from below, so each comparison has two readings.
            let readings = [
                (smaller, larger, /* upper */ true),
                (larger, smaller, /* upper */ false),
            ];
            for (point, expr, upper) in readings {
                let Some((points, point)) = column(point) else {
                    continue;
                };
                if !allowed(points, point) || side(expr) != Some(points.other()) {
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
/// stands in, for a row they may never pair: it cannot fail, and calls
/// nothing.
// A range's ends are evaluated for each row, where the join evaluates a
// comparison's operands only for a pair, and only once the comparisons
// before it hold. So `x != 0, y < 10 / x` must not divide for the row
// `x = 0`. Division and remainder panic on a zero divisor; the other
// operators wrap. A call may fail too, or cost what the comparisons
// before it were there to spare. A field read out of a variant panics on
// a value of another variant, which the test before it drops.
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
        | FactorArgument::Variant { .. }
        | FactorArgument::VariantRead { .. }
        | FactorArgument::Tuple { .. }
        | FactorArgument::TupleProj { .. } => false,
    };
    let mut rest = expr.rest().iter();
    eager(expr.init()) && rest.all(|(operator, factor)| total(operator) && eager(factor))
}

/// Returns the side and the value column `expr` is, and `None` when it is
/// anything but one value column.
// A point is a column its side stores, never an expression over one. A
// range lookup seeks its bounds in the order an arrangement keeps a
// side's values in, which only the stored columns decide. Reading all of
// a side's values and sorting them by a computed point would admit one,
// at a read of the whole side for every group of rows, which a loop pays
// each round. So a comparison whose point is computed bounds no point:
// `x <= limit - 2` bounds none of `limit`'s side, and where that side is
// the only settled one the join pairs every row with every value.
// Turning the comparison around, to bound the stored `limit` by `x + 2`,
// would change it: arithmetic wraps, so the two differ wherever one of
// them overflows, as `limit - 2` does for an unsigned `limit` under 2.
//
// TODO: let a computed point bound a range by storing it as a leading
// value column of its side, the way a join on a computed key stores its
// key as a shadow column, so that the comparison reads a stored column.
#[must_use]
fn column(expr: &ArithmeticArgument) -> Option<(Side, usize)> {
    let (FactorArgument::Var(argument), []) = (expr.init(), expr.rest()) else {
        return None;
    };
    match *argument {
        TransformationArgument::Jn((true, false, column)) => Some((Side::Left, column)),
        TransformationArgument::Jn((false, false, column)) => Some((Side::Right, column)),
        TransformationArgument::Jn((_, true, _)) | TransformationArgument::KV(_) => None,
    }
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
    use std::collections::HashMap;

    use rstest::rstest;

    use super::*;
    use crate::optimizer::Optimizer;
    use crate::planner::TransformationInfo;
    use crate::test_harness::rule_planner;

    /// Returns the range that `Out(a0, b0) :- A(a0, a1, a2), B(b0, b1),
    /// <conditions>.` holds a point in, among the points `allowed` admits,
    /// as `side point in interval`, where `A` is the join's left side. A
    /// join carries its comparisons once its rule is fused, which here
    /// leaves each side's columns in their declared order.
    fn range_of(conditions: &str, allowed: impl Fn(Side, usize) -> bool) -> Option<String> {
        let source = format!(
            ".decl A(a0: int32, a1: int32, a2: int32)\n.input A\n\
             .decl B(b0: int32, b1: int32)\n.input B\n\
             .decl Out(x: int32, y: int32)\n.output Out\n\
             Out(a0, b0) :- A(a0, a1, a2), B(b0, b1), {conditions}.\n"
        );
        let (mut planner, mut catalog) = rule_planner(&source);
        planner
            .plan_body(&mut catalog, &mut Optimizer::new())
            .expect("the body plans");
        planner
            .fuse(catalog.original_atom_fingerprints(), &HashMap::new())
            .expect("the plan fuses");
        let join = planner
            .transformation_infos()
            .iter()
            .find(|info| matches!(info, TransformationInfo::JoinToKV { .. }))
            .expect("the rule joins its two atoms");
        let flow = join.flow();
        let range = Range::of(flow.compares(), allowed)?;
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
    #[case::both_ends("a1 <= b0, b0 < a2", BOTH, "Right 0 in [LV1, LV2)")]
    #[case::both_ends_in_either_order("b0 < a2, a1 <= b0", BOTH, "Right 0 in [LV1, LV2)")]
    #[case::both_ends_before_an_earlier_single(
        "a0 > b1, a1 <= b0, b0 < a2",
        BOTH,
        "Right 0 in [LV1, LV2)"
    )]
    #[case::one_end("a0 > b1", BOTH, "Right 1 in (.., LV0)")]
    #[case::the_allowed_side("a0 > b1", &[Side::Left], "Left 0 in (RV1, ..)")]
    #[case::a_computed_bound("a1 + 1 <= b0", BOTH, "Right 0 in [LV1 + 1, ..)")]
    #[case::before_a_comparison_that_divides("b0 < a2, 10 / a0 < b0", BOTH, "Right 0 in (.., LV1)")]
    fn comparisons_between_the_sides_bound_a_point(
        #[case] conditions: &str,
        #[case] allowed: &[Side],
        #[case] expected: &str,
    ) {
        let range = range_of(conditions, |side, _| allowed.contains(&side));

        assert_eq!(range.as_deref(), Some(expected));
    }

    // Cases: conditions, allowed sides.
    #[rstest]
    #[case::not_an_ordering("a0 != b0", BOTH)]
    #[case::a_bound_that_mixes_the_sides("b0 < a1 + b1", BOTH)]
    #[case::a_computed_point("a1 - 2 >= b0", &[Side::Left])]
    #[case::a_bound_that_divides("b0 < 10 / a0", &[Side::Right])]
    #[case::a_bound_that_takes_a_remainder("a0 < b0 % 2", &[Side::Left])]
    #[case::a_grouped_division("b0 < (a1 / a0) + 1", &[Side::Right])]
    #[case::after_a_comparison_that_divides("10 / a0 < b0, b0 < a2", BOTH)]
    #[case::after_an_unordered_comparison_that_divides("10 / a0 != b1, b0 < a2", BOTH)]
    #[case::no_allowed_side("a0 > b1", &[])]
    fn other_comparisons_bound_no_point(#[case] conditions: &str, #[case] allowed: &[Side]) {
        let range = range_of(conditions, |side, _| allowed.contains(&side));

        assert_eq!(range, None);
    }

    /// `a0 < b0` comes first and bounds `b0`, and `a1 < b1` bounds `b1`:
    /// a caller that cannot seek by one of them is given the other.
    // Cases: the column of `B` that is not allowed, range.
    #[rstest]
    #[case::the_first_point(0, "Right 1 in (LV1, ..)")]
    #[case::a_later_point(1, "Right 0 in (LV0, ..)")]
    fn a_point_not_allowed_leaves_the_range_to_another(
        #[case] refused: usize,
        #[case] expected: &str,
    ) {
        let allowed = |side, column| side == Side::Right && column != refused;

        let range = range_of("a0 < b0, a1 < b1", allowed);

        assert_eq!(range.as_deref(), Some(expected));
    }
}
