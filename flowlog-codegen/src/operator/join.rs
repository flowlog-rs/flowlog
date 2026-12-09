//! Joins: the operators over two arrangements, a join on their keys or an
//! antijoin keeping what the filter side lacks, and the pieces only they
//! assemble. A join with a streamed input looks its pairs up in the other
//! input's arrangement instead, and so does a join on no key whose
//! comparisons hold a settled input's values in a range, which looks up
//! only the values inside. A join's output is rows or keyed as its
//! [`Operator`] says; a keyed output is arranged for the joins that read
//! it.

use std::collections::HashMap;

use flowlog_parser::DataType;
use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::Collection;
use flowlog_planner::planner::ComparisonExprArgument;
use flowlog_planner::planner::FactorArgument;
use flowlog_planner::planner::TransformationFlow;
use flowlog_profiler::PlanGraph;
use flowlog_profiler::with_plan_graph;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::quote;

use super::Operator;
use super::Side;
use super::arranged_input;
use super::keyed_output;
use super::register_arrangement;
use crate::Codegen;
use crate::CodegenError;
use crate::expr::param::join_params;
use crate::expr::param::kv_params;
use crate::expr::range::End;
use crate::expr::range::Range;
use crate::ident::arrangement_ident;
use crate::ident::find_local_ident;
use crate::ty::data::KvTypes;
use crate::ty::data::row_is_copy;
use crate::ty::time::time_order;

impl Codegen {
    /// Returns the join of the arrangements of `left` and `right` on their
    /// keys into `output` by `flow`, as rows or keyed as `operator` says,
    /// and the arrangement of a keyed output.
    ///
    /// An input `operator` has looked up is streamed, not arranged: the
    /// join instead looks each of its pairs up in the other input's
    /// arrangement, as of the pair's time, and emits each key's pairs in
    /// the order the join would. The analysis that streams it guarantees
    /// the other input is settled: every update at the loop's least time,
    /// which every pair sees, so the lookup finds all that the join would.
    ///
    /// A join on no key whose comparisons hold a settled input's values in
    /// a range looks each pair of the other input up in that range, where
    /// the join would pair it with every value; see
    /// [`Codegen::join_range`]. The pairs are read as they are streamed,
    /// or out of their arrangement.
    pub(super) fn gen_join(
        &mut self,
        operator: Operator<'_>,
        (left, right): (&Collection, &Collection),
        output: &Collection,
        flow: &TransformationFlow,
        arranged_map: &mut HashMap<u64, Ident>,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let local = operator.local_fp_to_ident;
        let looked_up = operator.looked_up;
        let (l, r) = match looked_up {
            None => arranged_inputs(local, arranged_map, left, right)?,
            Some(Side::Left) => (
                find_local_ident(local, left.fingerprint()),
                arranged_input(local, arranged_map, right)?,
            ),
            Some(Side::Right) => (
                arranged_input(local, arranged_map, left)?,
                find_local_ident(local, right.fingerprint()),
            ),
        };
        let out = find_local_ident(local, output.fingerprint());
        let Operator {
            name,
            literal,
            arrange,
            settled,
            si,
            ..
        } = operator;

        let (jn_k, jn_lv, jn_rv) = join_params(flow.key(), flow.value(), flow.compares());
        let left_type = self.find_global_type(left.fingerprint())?.clone();
        let right_type = self.find_global_type(right.fingerprint())?.clone();
        let value = self.join_projection(flow.value(), si, &left_type, &right_type)?;
        let out_expr = if arrange.is_some() {
            let key = self.join_projection(flow.key(), si, &left_type, &right_type)?;
            keyed_output(output, key, value)
        } else {
            value
        };
        let pred = self.join_compare_predicate(flow.compares(), si, &left_type, &right_type)?;
        let body = join_body_tokens(pred, out_expr);

        // Every update of a settled input is visible to every pair of the
        // other: outside a loop a static collection is settled, and inside
        // one only those the loop's analysis found so.
        let is_settled = |side| {
            let input = match side {
                Side::Left => left,
                Side::Right => right,
            };
            match settled {
                Some(settled) => settled.contains(&input.fingerprint()),
                None => input.mutability().is_static(),
            }
        };
        let (key_arity, _) = left.arity();
        let range = if key_arity == 0 {
            self.join_range(flow.compares(), is_settled, si, &left_type, &right_type)?
        } else {
            None
        };
        // A range lookup's rows are the pairs of the side without the
        // points, streamed when that side is the one looked up.
        let range = range.map(|range| {
            let rows = match range.points {
                Side::Left => Side::Right,
                Side::Right => Side::Left,
            };
            (range, looked_up == Some(rows))
        });

        with_plan_graph(plan_graph, |plan_graph| {
            let inputs = vec![l.to_string(), r.to_string()];
            let fp = output.fingerprint();
            let arranged = arrange.is_some().then(|| output.is_k_only());
            let variable = match arranged {
                Some(_) => arrangement_ident(&out).to_string(),
                None => out.to_string(),
            };
            match (&range, arranged) {
                (Some((_, streamed)), arranged) => plan_graph.range_lookup_operator(
                    name, inputs, variable, fp, /* copied */ !streamed, arranged,
                ),
                (None, Some(key_only)) => {
                    plan_graph.map_join_arrange_operator(name, inputs, variable, fp, key_only);
                }
                (None, None) => plan_graph.map_join_operator(name, inputs, variable, fp),
            }
        });

        let arrange_stmt = register_arrangement(arranged_map, output, &out, arrange.as_deref());
        // A lookup hands its closure the streamed pair's value before the
        // arranged one's, whichever side of the join each is on, and emits
        // a key's pairs in the join's order, its left input's outer, so the
        // steps reading them meet the order a join would give them. A range
        // lookup emits them row by row.
        let step = match range {
            Some((
                RangeLookup {
                    points: Side::Right,
                    point,
                    bounds,
                },
                streamed,
            )) => {
                let rows = range_rows(&l, streamed, &left_type.1, si);
                quote! {
                    ::flowlog_runtime::operators::lookup_range(
                        #rows,
                        #r.clone(),
                        #literal,
                        ::flowlog_runtime::operators::New,
                        |rv| #point,
                        |lv| #bounds,
                        |#jn_k, #jn_lv, #jn_rv| { #body },
                    )
                }
            }
            Some((
                RangeLookup {
                    points: Side::Left,
                    point,
                    bounds,
                },
                streamed,
            )) => {
                let rows = range_rows(&r, streamed, &right_type.1, si);
                quote! {
                    ::flowlog_runtime::operators::lookup_range(
                        #rows,
                        #l.clone(),
                        #literal,
                        ::flowlog_runtime::operators::New,
                        |lv| #point,
                        |rv| #bounds,
                        |#jn_k, #jn_rv, #jn_lv| { #body },
                    )
                }
            }
            None => match looked_up {
                None => quote! {
                    ::flowlog_runtime::operators::join(
                        #l.clone(),
                        #r.clone(),
                        #literal,
                        |#jn_k, #jn_lv, #jn_rv| { #body },
                    )
                },
                Some(Side::Left) => quote! {
                    ::flowlog_runtime::operators::lookup(
                        #l.clone(),
                        #r.clone(),
                        #literal,
                        ::flowlog_runtime::operators::New,
                        ::flowlog_runtime::operators::Outer::Rows,
                        |#jn_k, #jn_lv, #jn_rv| { #body },
                    )
                },
                Some(Side::Right) => quote! {
                    ::flowlog_runtime::operators::lookup(
                        #r.clone(),
                        #l.clone(),
                        #literal,
                        ::flowlog_runtime::operators::New,
                        ::flowlog_runtime::operators::Outer::Values,
                        |#jn_k, #jn_rv, #jn_lv| { #body },
                    )
                },
            },
        };
        Ok(quote! {
            let #out = #step;
            #arrange_stmt
        })
    }

    /// Returns the range lookup that stands for a join on no key filtered
    /// by `compares`, and `None` when no side that `is_settled` has an
    /// integer expression that the comparisons bound.
    ///
    /// The lookup answers a pair with the points inside its bounds, in time
    /// that grows with them, where the join pairs it with every value of
    /// the other side and lets the comparisons drop most. It is the whole
    /// join only when every update of the points' side is visible to every
    /// pair, which `is_settled` must guarantee of a side it admits.
    // Integers only: their order is the comparison's. An interned string
    // orders by its key but compares by its text, and the other types wait
    // for a program that needs them.
    //
    // TODO: stream the pairs' keying when only range lookups read it, as
    // a loop streams a variable's; until then the arrangement the join
    // read is still built, and the pairs are copied out of it.
    fn join_range(
        &mut self,
        compares: &[ComparisonExprArgument],
        is_settled: impl Fn(Side) -> bool,
        string_intern: bool,
        left_type: &KvTypes,
        right_type: &KvTypes,
    ) -> Result<Option<RangeLookup>, CodegenError> {
        let Some(range) = Range::of(compares, is_settled) else {
            return Ok(None);
        };
        let point_type = self.infer_expr_type(range.point, left_type, Some(right_type))?;
        if !point_type.is_integer() {
            return Ok(None);
        }
        // Each expression lands where its context delimits it, a closure's
        // body or a call's argument, so a group keeps no parentheses there.
        let point = ungrouped(range.point);
        let point = self.join_arithmetic(point, string_intern, left_type, right_type)?;
        let mut bound = |end: Option<End<'_>>| -> Result<TokenStream, CodegenError> {
            let Some(End { expr, inclusive }) = end else {
                return Ok(quote! { ::std::ops::Bound::Unbounded });
            };
            let expr = ungrouped(expr);
            let expr = self.join_arithmetic(expr, string_intern, left_type, right_type)?;
            Ok(if inclusive {
                quote! { ::std::ops::Bound::Included(#expr) }
            } else {
                quote! { ::std::ops::Bound::Excluded(#expr) }
            })
        };
        let (lower, upper) = (bound(range.lower)?, bound(range.upper)?);
        Ok(Some(RangeLookup {
            points: range.points,
            point,
            bounds: quote! { (#lower, #upper) },
        }))
    }

    /// Returns the antijoin keeping the pairs of the `right` arrangement
    /// whose key the key-only `left` arrangement lacks, into `output` by
    /// `flow`, as rows or keyed as `operator` says, and the arrangement of
    /// a keyed output.
    pub(super) fn gen_antijoin(
        &mut self,
        operator: Operator<'_>,
        (left, right): (&Collection, &Collection),
        output: &Collection,
        flow: &TransformationFlow,
        arranged_map: &mut HashMap<u64, Ident>,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let (l, r) = arranged_inputs(operator.local_fp_to_ident, arranged_map, left, right)?;
        let out = find_local_ident(operator.local_fp_to_ident, output.fingerprint());
        let Operator {
            name,
            literal,
            arrange,
            loop_time,
            si,
            ..
        } = operator;
        let order = time_order(loop_time);

        with_plan_graph(plan_graph, |plan_graph| {
            let inputs = vec![l.to_string(), r.to_string()];
            let fp = output.fingerprint();
            let filter = left.mutability();
            if arrange.is_some() {
                let arr = arrangement_ident(&out).to_string();
                let k_only = output.is_k_only();
                plan_graph.anti_join_arrange_operator(name, inputs, arr, fp, k_only, filter, order);
            } else {
                plan_graph.anti_join_operator(name, inputs, out.to_string(), fp, filter, order);
            }
        });

        // The closure sees the surviving right side's `(k, v)`; the left
        // side only filters by key.
        let (anti_k, anti_v) = kv_params(flow.key(), flow.value(), flow.compares(), None);
        let input_type = self.find_global_type(right.fingerprint())?.clone();
        let value = self.kv_projection(flow.value(), si, &input_type)?;
        let out_expr = if arrange.is_some() {
            keyed_output(
                output,
                self.kv_projection(flow.key(), si, &input_type)?,
                value,
            )
        } else {
            value
        };

        let arrange_stmt = register_arrangement(arranged_map, output, &out, arrange.as_deref());
        Ok(quote! {
            let #out = ::flowlog_runtime::operators::antijoin(
                #l.clone(),
                #r.clone(),
                #literal,
                |( #anti_k, #anti_v )| #out_expr,
            );
            #arrange_stmt
        })
    }
}

/// The closures of a range lookup, each reading its side's value as `lv`
/// or `rv`.
struct RangeLookup {
    /// The side whose values hold the point.
    points: Side,
    /// The point of a value of that side.
    point: TokenStream,
    /// The `(lower, upper)` bounds a pair of the other side gives the
    /// point.
    bounds: TokenStream,
}

/// Returns the pairs a range lookup reads as its rows from `input`: a
/// collection when `streamed`, else an arrangement on no key, whose
/// pairs are copied out, their values of the types `values`.
fn range_rows(
    input: &Ident,
    streamed: bool,
    values: &[DataType],
    string_intern: bool,
) -> TokenStream {
    if streamed {
        return quote! { #input.clone() };
    }
    let value = if row_is_copy(values, string_intern) {
        quote! { *value }
    } else {
        quote! { value.clone() }
    };
    quote! { #input.clone().as_collection(|&(), value| ((), #value)) }
}

/// Returns the expression `expr` groups, when it is a group alone, else
/// `expr`.
#[must_use]
fn ungrouped(mut expr: &ArithmeticArgument) -> &ArithmeticArgument {
    while let (FactorArgument::Group(inner), []) = (expr.init(), expr.rest()) {
        expr = inner;
    }
    expr
}

/// Returns the arrangements of a join's `left` and `right` inputs, or an
/// internal error when either is not arranged yet.
fn arranged_inputs(
    local_fp_to_ident: &HashMap<u64, Ident>,
    arranged_map: &HashMap<u64, Ident>,
    left: &Collection,
    right: &Collection,
) -> Result<(Ident, Ident), CodegenError> {
    Ok((
        arranged_input(local_fp_to_ident, arranged_map, left)?,
        arranged_input(local_fp_to_ident, arranged_map, right)?,
    ))
}

/// Returns the body of a join closure that yields `out`, only when `pred`
/// holds if there is one. With no predicate the body is a bare `Some`, as
/// the join operator expects an `Option`, not an iterator.
fn join_body_tokens(pred: Option<TokenStream>, out: TokenStream) -> TokenStream {
    match pred {
        Some(pred) => quote! { if #pred { Some( #out ) } else { None } },
        None => quote! { Some( #out ) },
    }
}

#[cfg(test)]
mod tests {
    use flowlog_planner::planner::ProgramPlanner;
    use flowlog_profiler::PlanGraph;
    use rstest::rstest;

    use crate::test_harness::codegen;

    /// Declares a mutable graph and a mutable set of blocked nodes, and
    /// reaches every edge's target; each case adds one more rule, which
    /// loops if it reads `Reach`.
    const PROGRAM: &str = ".decl Edge(x: int32, y: int32) mutable\n\
                           .input Edge(IO=\"command\")\n\
                           .decl Blocked(x: int32) mutable\n\
                           .input Blocked(IO=\"command\")\n\
                           .decl Reach(x: int32)\n.output Reach\n\
                           Reach(y) :- Edge(x, y).\n";

    /// An antijoin whose filter grows dedups what it keeps at its time's
    /// order: in a mutable loop the order is partial, which costs one more
    /// operator than the total order outside a loop. An antijoin whose
    /// output a later join reads also arranges it, here key-only, for two
    /// more.
    // Cases: rule, operators of its only antijoin.
    #[rstest]
    #[case::in_a_mutable_loop("Reach(y) :- Reach(x), Edge(x, y), !Blocked(y).", 10)]
    #[case::outside_a_loop("Reach(y) :- Edge(x, y), !Blocked(y).", 9)]
    #[case::arranged_in_a_mutable_loop(
        "Reach(z) :- Reach(y), Edge(x, y), !Blocked(x), Edge(y, z).",
        12
    )]
    #[case::arranged_outside_a_loop("Reach(z) :- Edge(x, y), !Blocked(x), Edge(y, z).", 11)]
    fn an_antijoin_dedups_at_its_times_order(#[case] rule: &str, #[case] expected: usize) {
        let mut codegen = codegen(&format!("{PROGRAM}{rule}\n"));
        let mut plan_graph = Some(PlanGraph::new(/* incremental */ true));
        let planner =
            ProgramPlanner::from_program(&codegen.program, &mut plan_graph).expect("plans");
        codegen
            .generate(&planner, &mut plan_graph)
            .expect("generates");
        let antijoins: Vec<usize> = plan_graph
            .expect("recorded")
            .nodes()
            .iter()
            .filter(|node| node.name.starts_with("AntiJoin"))
            .map(|node| node.operators.len())
            .collect();

        assert_eq!(antijoins, [expected]);
    }

    /// Declares static blocks and addresses, and a mutable copy of each.
    const RANGES: &str = ".decl Block(beg: int32, end: int32)\n.input Block\n\
                          .decl Addr(a: int32)\n.input Addr\n\
                          .decl Span(beg: int32, end: int32) mutable\n\
                          .input Span(IO=\"command\")\n\
                          .decl Live(a: int32) mutable\n\
                          .input Live(IO=\"command\")\n\
                          .decl Out(x: int32, y: int32)\n.output Out\n";

    /// A join on no key becomes a range lookup when its comparisons order
    /// one side's values against a settled side's: a static relation, or
    /// in a loop one that enters it. It stays a join when neither side is
    /// settled, when it has a key, and when no comparison orders the sides.
    // Cases: rules, range lookups in the dataflow.
    #[rstest]
    #[case::static_sides("Out(beg, a) :- Block(beg, end), Addr(a), beg <= a, a < end.", 1)]
    #[case::one_end("Out(beg, a) :- Block(beg, _), Addr(a), a > beg + 2.", 1)]
    #[case::mutable_rows("Out(beg, a) :- Span(beg, end), Addr(a), beg <= a, a < end.", 1)]
    #[case::a_loops_rows(
        "Out(beg, end) :- Block(beg, end), beg = 1.\n\
         Out(beg2, end2) :- Out(beg, end), Block(beg2, end2), beg < beg2, beg2 <= end.",
        1
    )]
    #[case::mutable_sides("Out(beg, a) :- Span(beg, end), Live(a), beg <= a, a < end.", 0)]
    #[case::keyed("Out(end, end2) :- Block(beg, end), Block(beg, end2), end < end2.", 0)]
    #[case::unordered("Out(beg, a) :- Block(beg, _), Addr(a), beg != a.", 0)]
    fn a_join_on_no_key_looks_up_the_range_its_comparisons_bound(
        #[case] rules: &str,
        #[case] expected: usize,
    ) {
        let mut codegen = codegen(&format!("{RANGES}{rules}\n"));
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();
        let lookups = dataflow.matches(":: operators :: lookup_range").count();

        assert_eq!(lookups, expected, "{dataflow}");
    }

    /// A range lookup's rows leave their arrangement copied, not cloned,
    /// when their columns are `Copy`, and a grouped point is a closure's
    /// body without its parentheses: generated code is built with warnings
    /// denied.
    #[test]
    fn a_range_lookup_copies_its_rows_and_ungroups_its_point() {
        let rules = "Out(beg, a) :- Block(beg, _), Addr(a), a > (beg + 2).";
        let mut codegen = codegen(&format!("{RANGES}{rules}\n"));
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let dataflow = codegen
            .generate(&planner, &mut None)
            .expect("generates")
            .dataflow
            .to_string();

        assert!(
            dataflow.contains(". as_collection (| & () , value | (() , * value))"),
            "{dataflow}"
        );
        assert!(
            dataflow.contains("| lv | :: flowlog_runtime :: arith :: add (lv . 0 , 2i32) ,"),
            "{dataflow}"
        );
    }
}
