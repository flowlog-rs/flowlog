//! Joins: the operators over two arrangements, a join on their keys or an
//! antijoin keeping what the filter side lacks, and the pieces only they
//! assemble. A join with a streamed input looks its pairs up in the other
//! input's arrangement instead, and so does a join on no key whose
//! comparisons hold a settled input's values in a range, which looks up
//! only the values inside. A join's output is rows or keyed as its
//! [`Operator`] says; a keyed output is arranged for the joins that read
//! it.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use flowlog_parser::AdtType;
use flowlog_parser::DataType;
use flowlog_parser::Mutability;
use flowlog_planner::planner::Collection;
use flowlog_planner::planner::ComparisonExprArgument;
use flowlog_planner::planner::End;
use flowlog_planner::planner::Range;
use flowlog_planner::planner::Side;
use flowlog_planner::planner::TransformationFlow;
use flowlog_profiler::OutputForm;
use flowlog_profiler::PlanGraph;
use flowlog_profiler::with_plan_graph;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::quote;

use super::Operator;
use super::arranged_input;
use super::keyed_output;
use super::projected_width;
use super::register_arrangement;
use super::ungrouped;
use crate::Codegen;
use crate::CodegenError;
use crate::expr::param::join_params;
use crate::expr::param::kv_params;
use crate::ident::arrangement_ident;
use crate::ident::find_local_ident;
use crate::ty::data::KvTypes;
use crate::ty::data::least_column_tokens;
use crate::ty::data::row_is_copy;
use crate::ty::data::row_tokens;
use crate::ty::data::user_column_tokens;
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

        let consolidate = match output.mutability() {
            Mutability::Mutable => true,
            Mutability::Static | Mutability::Append => {
                let keys = if arrange.is_some() {
                    flow.key().as_slice()
                } else {
                    &[]
                };
                let (shared, outer) = left.arity();
                let width = shared + outer + right.arity().1;
                projected_width(keys, flow.value(), left.arity()) < width
            }
        };
        let (join_fn, lookup_fn) = if consolidate {
            (quote!(join), quote!(lookup_consolidated))
        } else {
            (quote!(join_unconsolidated), quote!(lookup))
        };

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
            let streamed = looked_up == Some(range.points.other());
            (range, streamed)
        });

        with_plan_graph(plan_graph, |plan_graph| {
            let inputs = vec![l.to_string(), r.to_string()];
            let fp = output.fingerprint();
            let (variable, form) = match arrange.as_deref() {
                Some(_) => (arrangement_ident(&out).to_string(), OutputForm::Arrangement),
                None => (out.to_string(), OutputForm::Collection),
            };
            match (&range, form) {
                (Some((_, streamed)), form) => plan_graph.range_lookup_operator(
                    name, inputs, variable, fp, /* copied */ !streamed, form,
                ),
                (None, OutputForm::Arrangement) => {
                    plan_graph.map_join_arrange_operator(name, inputs, variable, fp)
                }
                (None, OutputForm::Collection) => {
                    plan_graph.map_join_operator(name, inputs, variable, fp)
                }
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
                    bounds,
                },
                streamed,
            )) => {
                let rows = range_rows(self.program.adts(), &l, streamed, &left_type.1, si);
                quote! {
                    ::flowlog_runtime::operators::lookup_range(
                        #rows,
                        #r.clone(),
                        #literal,
                        ::flowlog_runtime::operators::New,
                        |lv| #bounds,
                        |#jn_k, #jn_lv, #jn_rv| { #body },
                    )
                }
            }
            Some((
                RangeLookup {
                    points: Side::Left,
                    bounds,
                },
                streamed,
            )) => {
                let rows = range_rows(self.program.adts(), &r, streamed, &right_type.1, si);
                quote! {
                    ::flowlog_runtime::operators::lookup_range(
                        #rows,
                        #l.clone(),
                        #literal,
                        ::flowlog_runtime::operators::New,
                        |rv| #bounds,
                        |#jn_k, #jn_rv, #jn_lv| { #body },
                    )
                }
            }
            None => match looked_up {
                None => quote! {
                    ::flowlog_runtime::operators::#join_fn(
                        #l.clone(),
                        #r.clone(),
                        #literal,
                        |#jn_k, #jn_lv, #jn_rv| { #body },
                    )
                },
                Some(Side::Left) => quote! {
                    ::flowlog_runtime::operators::#lookup_fn(
                        #l.clone(),
                        #r.clone(),
                        #literal,
                        ::flowlog_runtime::operators::New,
                        ::flowlog_runtime::operators::Outer::Rows,
                        |#jn_k, #jn_lv, #jn_rv| { #body },
                    )
                },
                Some(Side::Right) => quote! {
                    ::flowlog_runtime::operators::#lookup_fn(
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
    /// by `compares`, and `None` when there is none to emit: the
    /// comparisons bound no column ([`Range::of`]) that a lookup can seek
    /// by. Such a column is the first of the values of a side that
    /// `is_settled`, an integer, and beside no column whose least value
    /// is not written ([`least_column_tokens`]).
    ///
    /// The lookup answers a pair with the values within its bounds, in time
    /// that grows with them, where the join pairs it with every value of
    /// the other side and lets the comparisons drop most. It is the whole
    /// join only when every update of the points' side is visible to every
    /// pair, which `is_settled` must guarantee of a side it admits.
    ///
    /// An arrangement keeps a key's values in their own order, their
    /// first column before any other, and the planner puts a range's
    /// point first. So a bound on the point is a bound on the values, at
    /// the least value with that point, whose other columns are each
    /// their type's least: over values `(end, beg)`, `end >= 5` is
    /// `(end, beg) >= (5, i32::MIN)`. The bounds may admit a value the
    /// comparisons reject, which the join's filter still drops.
    // A cursor seeks a whole value, never one column of it, so the lookup
    // is given whole values to seek, each other column at its least.
    // Keying the arrangement by the point instead would seek the point
    // alone, with no least to write, but keys are spread over the workers
    // by their hash, so a row would have to look its range up on every
    // worker.
    //
    // Integers only: their order is the comparison's, and each has a next
    // one. An interned string orders by its key but compares by its text,
    // and the other types wait for a program that needs them.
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
        // A side's first value, when it is an integer, and the least of
        // each value beside it, when every one is written.
        let leading = |side| {
            let (_, values) = match side {
                Side::Left => left_type,
                Side::Right => right_type,
            };
            let (point_type, rest) = values.split_first()?;
            if !point_type.is_integer() {
                return None;
            }
            let beside: Option<Vec<TokenStream>> = rest
                .iter()
                .map(|column| least_column_tokens(column, string_intern))
                .collect();
            Some((point_type, beside?))
        };
        // A point the planner did not put first has values out of its
        // order, and stays with the join. Each point is judged alone, so
        // that one no lookup can seek by leaves the range to another, on
        // either side.
        let seekable = |side, column| column == 0 && is_settled(side) && leading(side).is_some();
        let Some(range) = Range::of(compares, seekable) else {
            return Ok(None);
        };
        let Some((point_type, beside)) = leading(range.points) else {
            return Ok(None);
        };
        let integer = user_column_tokens(point_type);
        let least_at =
            |point: TokenStream| row_tokens(std::iter::once(point).chain(beside.clone()));
        // Each expression lands as a call's argument or a row's field,
        // which delimits it, so a group keeps no parentheses there.
        let mut end_tokens = |end: End<'_>| {
            self.join_arithmetic(ungrouped(end.expr), string_intern, left_type, right_type)
        };
        // A point after an excluded lower end is at least the next one,
        // and the greatest integer, which has none, bounds itself: no
        // point is after it, and the filter drops those equal to it.
        let lower = match range.lower {
            None => quote! { ::std::ops::Bound::Unbounded },
            Some(end) => {
                let expr = end_tokens(end)?;
                let point = if end.inclusive {
                    expr
                } else {
                    quote! { #integer::saturating_add(#expr, 1) }
                };
                let value = least_at(point);
                quote! { ::std::ops::Bound::Included(#value) }
            }
        };
        // A point up to an included upper end is before the next one,
        // and every point is up to the greatest integer.
        let upper = match range.upper {
            None => quote! { ::std::ops::Bound::Unbounded },
            Some(end) => {
                let expr = end_tokens(end)?;
                if end.inclusive {
                    let value = least_at(quote! { point });
                    quote! {
                        match #integer::checked_add(#expr, 1) {
                            Some(point) => ::std::ops::Bound::Excluded(#value),
                            None => ::std::ops::Bound::Unbounded,
                        }
                    }
                } else {
                    let value = least_at(expr);
                    quote! { ::std::ops::Bound::Excluded(#value) }
                }
            }
        };
        Ok(Some(RangeLookup {
            points: range.points,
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
                plan_graph.anti_join_arrange_operator(name, inputs, arr, fp, filter, order);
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

/// A range lookup's side and closure body.
struct RangeLookup {
    /// The side whose values hold the point.
    points: Side,
    /// The `(lower, upper)` bounds a pair of the other side, read as `lv`
    /// or `rv`, gives the values of that side.
    bounds: TokenStream,
}

/// Returns the pairs a range lookup reads as its rows from `input`: a
/// collection when `streamed`, else an arrangement on no key, whose
/// pairs are copied out, their values of the types `values`. `adt_decls`
/// holds the declarations of the algebraic data types among them.
#[must_use]
fn range_rows(
    adt_decls: &BTreeMap<Arc<str>, Arc<AdtType>>,
    input: &Ident,
    streamed: bool,
    values: &[DataType],
    string_intern: bool,
) -> TokenStream {
    if streamed {
        return quote! { #input.clone() };
    }
    let value = if row_is_copy(adt_decls, values, string_intern) {
        quote! { *value }
    } else {
        quote! { value.clone() }
    };
    quote! { #input.clone().as_collection(|&(), value| ((), #value)) }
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
    /// order: in a mutable loop the order is partial, which costs two more
    /// operators than the total order outside a loop. An antijoin whose
    /// output a later join reads also arranges it, here key-only, for one
    /// more.
    // Cases: rule, operators of its only antijoin.
    #[rstest]
    #[case::in_a_mutable_loop("Reach(y) :- Reach(x), Edge(x, y), !Blocked(y).", 10)]
    #[case::outside_a_loop("Reach(y) :- Edge(x, y), !Blocked(y).", 8)]
    #[case::arranged_in_a_mutable_loop(
        "Reach(z) :- Reach(y), Edge(x, y), !Blocked(x), Edge(y, z).",
        11
    )]
    #[case::arranged_outside_a_loop("Reach(z) :- Edge(x, y), !Blocked(x), Edge(y, z).", 9)]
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

    // Cases: rule, generated operator.
    #[rstest]
    #[case::lost("O(a,b) :- L(k,j,a), R(k,j,b).", "join_unconsolidated")]
    #[case::partial("O(k,a,b) :- L(k,j,a), R(k,j,b).", "join_unconsolidated")]
    #[case::repeated("O(k,k,a,b) :- L(k,j,a), R(k,j,b).", "join_unconsolidated")]
    #[case::permuted("O(j,k,a,b) :- L(k,j,a), R(k,j,b).", "join_unconsolidated")]
    #[case::key_only("O(k,j,a) :- L(k,j,a), S(k,j).", "join_unconsolidated")]
    #[case::product("O(k,j,a,b,x,y) :- L(k,j,a), R(b,x,y).", "join_unconsolidated")]
    #[case::filter("O(k,j,a) :- L(k,j,a), R(k,j,b), a > b.", "join")]
    #[case::sum("O(k,j,a+b) :- L(k,j,a), R(k,j,b).", "join")]
    #[case::sum_drops_tail("O(k,j,a+1) :- L(k,j,a), R(k,j,b), a > b.", "join")]
    #[case::outer_swapped("O(k,j,b) :- L(k,j,a), R(k,j,b), a > b.", "join")]
    #[case::gap("O(k,a) :- L(k,j,a), R(k,j,b), a > b.", "join")]
    #[case::keys_reordered("O(j,k,a) :- L(k,j,a), R(k,j,b), a > b.", "join")]
    #[case::full("O(k,j,a,b) :- L(k,j,a), R(k,j,b).", "join_unconsolidated")]
    #[case::repeated_prefix("O(k,k) :- L(k,j,a), R(k,j,b), a > b.", "join")]
    #[case::prefix_key("O(k,j) :- L(k,j,a), R(k,j,b), a > b.", "join")]
    #[case::signed_full("O(k,j,a,b) :- M(k,j,a), R(k,j,b).", "join")]
    #[case::semijoin("O(a) :- L(k,j,a), S(k,j).", "join_unconsolidated")]
    #[case::semijoin_prefix("O(k,j) :- L(k,j,a), S(k,j).", "join")]
    #[case::lookup_semijoin("O(k,j,a) :- L(k,j,a).\nO(j,k,a) :- O(k,j,a), S(k,j).", "lookup")]
    #[case::lookup_signed(
        "O(k,j,a) :- M(k,j,a).\nO(j,a,b) :- O(k,j,a), R(k,j,b).",
        "lookup_consolidated"
    )]
    #[case::lookup_prefix(
        "O(k,j,a) :- L(k,j,a).\nO(k,j,a) :- O(j,k,a), R(k,j,b), a > b.",
        "lookup_consolidated"
    )]
    #[case::mutable("O(a,b) :- M(k,j,a), R(k,j,b).", "join")]
    #[case::lookup("O(k,j,a) :- L(k,j,a).\nO(j,a,b) :- O(k,j,a), R(k,j,b).", "lookup")]
    fn joins_and_point_lookups_share_output_consolidation(
        #[case] rule: &str,
        #[case] operator: &str,
    ) {
        let arity = rule.split_once(" :-").unwrap().0.split(',').count();
        let fields = (0..arity)
            .map(|i| format!("x{i}: int32"))
            .collect::<Vec<_>>()
            .join(", ");
        let program = format!(
            ".decl L(k:int32,j:int32,a:int32)\n.input L\n\
             .decl R(k:int32,j:int32,b:int32)\n.input R\n\
             .decl S(k:int32,j:int32)\n.input S\n\
             .decl M(k:int32,j:int32,a:int32) mutable\n.input M(IO=\"command\")\n\
             .decl O({fields})\n.output O\n{rule}\n"
        );
        let generated = dataflow_of(&program);
        let call = format!(":: operators :: {operator} (");
        assert!(generated.contains(&call), "{generated}");
    }

    /// A join on no key becomes a range lookup when its comparisons order
    /// one side's values against a settled side's: a static relation, or
    /// in a loop one that enters it. A point that is no integer, or that
    /// has a column beside it with no least value written, leaves the
    /// lookup to another point, on either side. It stays a join when
    /// neither side is settled, when it has a key, when no comparison
    /// orders the sides, when the only ones that do come after one that
    /// can fail, and when no point can be sought by.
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
    #[case::after_a_comparison_that_divides(
        "Out(beg, a) :- Block(beg, end), Addr(a), 10 / beg < a, a < end.",
        0
    )]
    #[case::a_float_point(
        ".decl Low(beg: int32, lo: f32)\n.input Low\n\
         .decl Heat(t: f32)\n.input Heat\n\
         Out(beg, beg) :- Low(beg, lo), Heat(t), lo <= t.",
        0
    )]
    #[case::an_integer_point_after_a_float_one(
        ".decl Low(lo: f32, beg: int32)\n.input Low\n\
         .decl Heat(t: f32, a: int32)\n.input Heat\n\
         Out(beg, a) :- Low(lo, beg), Heat(t, a), lo <= t, beg < a.",
        1
    )]
    #[case::an_adt_beside_one_sides_point(
        ".type Sign = Neg {} | Pos {}\n\
         .decl Signed(a: int32, s: Sign)\nSigned(a, $Pos()) :- Addr(a).\n\
         .decl Marked(beg: int32, s: Sign)\n.output Marked\n\
         Marked(beg, s) :- Block(beg, end), Signed(a, s), beg <= a, a < end.",
        1
    )]
    #[case::an_adt_beside_the_only_settled_point(
        ".type Sign = Neg {} | Pos {}\n\
         .decl Signed(a: int32, s: Sign)\nSigned(a, $Pos()) :- Addr(a).\n\
         .decl Marked(beg: int32, s: Sign)\n.output Marked\n\
         Marked(beg, s) :- Span(beg, end), Signed(a, s), beg <= a, a < end.",
        0
    )]
    fn a_join_on_no_key_looks_up_the_range_its_comparisons_bound(
        #[case] rules: &str,
        #[case] expected: usize,
    ) {
        let dataflow = dataflow_of(rules);
        let lookups = dataflow.matches(":: operators :: lookup_range").count();

        assert_eq!(lookups, expected, "{dataflow}");
    }

    /// Generated code is built with warnings denied, and cloning a `Copy`
    /// row raises one.
    // Cases: rules, how a row leaves its arrangement.
    #[rstest]
    #[case::copy_rows("Out(beg, a) :- Block(beg, _), Addr(a), a > beg + 2.", "* value")]
    #[case::other_rows(
        ".decl Named(beg: int32, end: int32, name: string)\n.input Named\n\
         .decl Hit(name: string, a: int32)\n.output Hit\n\
         Hit(name, a) :- Named(beg, end, name), Addr(a), beg <= a, a < end.",
        "value . clone ()"
    )]
    #[case::rows_of_an_adt_that_holds_a_string(
        ".type Tag = Named { name: string } | Anon {}\n\
         .decl Tagged(beg: int32, end: int32, tag: Tag)\n\
         Tagged(beg, end, $Anon()) :- Block(beg, end).\n\
         .decl Hit(tag: Tag, a: int32)\n.output Hit\n\
         Hit(tag, a) :- Tagged(beg, end, tag), Addr(a), beg <= a, a < end.",
        "value . clone ()"
    )]
    fn a_range_lookup_copies_copy_rows_and_clones_the_others(
        #[case] rules: &str,
        #[case] row: &str,
    ) {
        let dataflow = dataflow_of(rules);
        let rows = format!(". as_collection (| & () , value | (() , {row}))");

        assert!(dataflow.contains(&rows), "{dataflow}");
    }

    /// Parentheses around a call's whole argument raise a warning, and
    /// generated code is built with warnings denied.
    #[test]
    fn a_range_lookup_ungroups_its_ends() {
        let dataflow = dataflow_of("Out(beg, a) :- Block(beg, _), Addr(a), a > (beg + 2).");

        assert!(
            dataflow.contains(
                "saturating_add (:: flowlog_runtime :: arith :: add (lv . 0 , 2i32) , 1)"
            ),
            "{dataflow}"
        );
    }

    /// The plan holds `Block` as `(end, beg)`, so `end` is the first of its
    /// values, which the lookup bounds by the least value at each end's
    /// point: the one after an excluded lower end, and the one after an
    /// included upper end.
    #[test]
    fn a_range_lookup_bounds_the_values_at_their_leading_point() {
        let dataflow =
            dataflow_of("Out(beg, end) :- Addr(a), Block(beg, end), a < end, end <= a + 8.");

        assert!(
            dataflow.contains("\"Arrange: V:(V0, V1) <- Block\""),
            "{dataflow}"
        );
        let lower = ":: std :: ops :: Bound :: Included ((i32 :: saturating_add (rv . 0 , 1) , \
                     i32 :: MIN))";
        assert!(dataflow.contains(lower), "{dataflow}");
        let upper = "match i32 :: checked_add (:: flowlog_runtime :: arith :: add (rv . 0 , 8i32) , \
                     1) { Some (point) => :: std :: ops :: Bound :: Excluded ((point , i32 :: MIN)) , \
                     None => :: std :: ops :: Bound :: Unbounded , }";
        assert!(dataflow.contains(upper), "{dataflow}");
    }

    /// Returns the dataflow generated for [`RANGES`] with `rules`.
    fn dataflow_of(rules: &str) -> String {
        let mut codegen = codegen(&format!("{RANGES}{rules}\n"));
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let generated = codegen.generate(&planner, &mut None).expect("generates");
        generated.dataflow.to_string()
    }
}
