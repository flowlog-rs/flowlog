//! Maps: the operators over one collection, a filter, a projection, an
//! arrangement of rows by key, or a key-value map, and the pieces only
//! they assemble. A map's output is rows or keyed as its [`Operator`]
//! says; a keyed output is arranged for the joins that read it.

use std::collections::HashMap;

use flowlog_parser::Mutability;
use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::Collection;
use flowlog_planner::planner::FactorArgument;
use flowlog_planner::planner::TransformationArgument;
use flowlog_planner::planner::TransformationFlow;
use flowlog_profiler::PlanGraph;
use flowlog_profiler::with_plan_graph;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::quote;

use super::Operator;
use super::input_position;
use super::keyed_output;
use super::projected_width;
use super::register_arrangement;
use crate::Codegen;
use crate::CodegenError;
use crate::expr::constraint::kv_constraint_predicate;
use crate::expr::constraint::row_constraint_predicate;
use crate::expr::param::kv_params;
use crate::expr::param::row_params;
use crate::ident::arrangement_ident;
use crate::ident::find_local_ident;
use crate::internal_tuple_tokens;
use crate::row_is_copy;
use crate::ty::data::KvTypes;

impl Codegen {
    /// Returns the operator filtering and projecting the rows of `input` into
    /// `output` by `flow`: an alias, a filter or a rewrite in place when the
    /// flow allows, else a map.
    pub(super) fn gen_row_to_row(
        &mut self,
        operator: Operator<'_>,
        input: &Collection,
        output: &Collection,
        flow: &TransformationFlow,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let inp = find_local_ident(operator.local_fp_to_ident, input.fingerprint());
        let out = find_local_ident(operator.local_fp_to_ident, output.fingerprint());
        let Operator {
            name, literal, si, ..
        } = operator;

        let input_arity = input.arity().1;
        let input_type = self.find_global_type(input.fingerprint())?.clone();
        let row_types = &input_type.1;
        let row_ty = internal_tuple_tokens(row_types, si);

        // The cheapest operator that fits, in-place forms first: an
        // identity projection with no predicate aliases the input
        // (no operator); an identity with a predicate filters the
        // input's rows in place; a rewrite that keeps every column's
        // type overwrites the rows in place; anything else rebuilds
        // each row with a map. In-place forms need a `Copy` row, as
        // fields are copied out through `*row`; the in-place rewrite
        // also needs the projection to keep every column's type, so
        // `*row = <projection>` typechecks.
        let identity_projection = is_identity_row_projection(flow.value(), input_arity);
        let has_predicate = !flow.compares().is_empty() || !flow.constraints().is_empty();
        let row_copy = row_is_copy(self.program.adts(), row_types, si);
        let is_alias = identity_projection && !has_predicate;
        let is_filter = identity_projection && has_predicate && row_copy;
        let type_preserving = !identity_projection
            && row_copy
            && self.row_projection_preserves_type(flow.value(), &input_type)?;

        // The row closure names only the columns the chosen form
        // reads; an alias or a filter emits no projection.
        let projected: &[ArithmeticArgument] = if is_alias || is_filter {
            &[]
        } else {
            flow.value()
        };
        let (row_pat, row_fields) = row_params(
            input_arity,
            flow.key(),
            projected,
            flow.compares(),
            flow.constraints(),
        );
        let out_val = self.row_projection(flow.value(), &row_fields, si, &input_type)?;
        let pred = self.row_predicate(flow, &row_fields, si, &input_type)?;

        with_plan_graph(plan_graph, |plan_graph| {
            if is_alias {
                // An arrangement sharing held as rows, with every
                // column kept: no operator is emitted, but a 0-op
                // alias node still lets downstream references to
                // this fingerprint resolve in the profiler model.
                plan_graph.identity_alias_operator(
                    name,
                    vec![inp.to_string()],
                    out.to_string(),
                    output.fingerprint(),
                );
            } else {
                plan_graph.map_join_operator(
                    name,
                    vec![inp.to_string()],
                    out.to_string(),
                    output.fingerprint(),
                );
            }
        });

        let (map, in_place) = map_operators(input, flow);
        match pred {
            None if is_alias => Ok(quote! { let #out = #inp.clone(); }),
            Some(p) if is_filter => Ok(quote! {
                let #out = ::flowlog_runtime::operators::filter(
                    #inp.clone(),
                    #literal,
                    |&#row_pat: &#row_ty, _, _| #p,
                );
            }),
            None if type_preserving => Ok(quote! {
                let #out = ::flowlog_runtime::operators::#in_place(
                    #inp.clone(),
                    #literal,
                    |row: &mut #row_ty, _, _| {
                        let #row_pat = *row;
                        *row = #out_val;
                    },
                );
            }),
            pred => {
                let body = flat_map_body_tokens(pred, out_val);
                Ok(quote! {
                    let #out = ::flowlog_runtime::operators::#map(
                        #inp.clone(),
                        #literal,
                        |#row_pat: #row_ty, t, d| { #body },
                    );
                })
            }
        }
    }

    /// Returns the operator keying the rows of `input` into `output` by
    /// `flow`, and the arrangement, unless `operator` has none: the pairs
    /// are then streamed, a key-only one as `(key, ())`, the pair a lookup
    /// reads.
    pub(super) fn gen_row_to_kv(
        &mut self,
        operator: Operator<'_>,
        input: &Collection,
        output: &Collection,
        flow: &TransformationFlow,
        arranged_map: &mut HashMap<u64, Ident>,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let inp = find_local_ident(operator.local_fp_to_ident, input.fingerprint());
        let out = find_local_ident(operator.local_fp_to_ident, output.fingerprint());
        let Operator {
            name,
            literal,
            arrange,
            si,
            ..
        } = operator;

        let input_arity = input.arity().1;
        let (row_pat, row_fields) = row_params(
            input_arity,
            flow.key(),
            flow.value(),
            flow.compares(),
            flow.constraints(),
        );
        let input_type = self.find_global_type(input.fingerprint())?.clone();
        let row_ty = internal_tuple_tokens(&input_type.1, si);
        let key = self.row_projection(flow.key(), &row_fields, si, &input_type)?;
        let value = self.row_projection(flow.value(), &row_fields, si, &input_type)?;
        let out_expr = if arrange.is_some() {
            keyed_output(output, key, value)
        } else {
            quote! { ( #key, #value ) }
        };
        let pred = self.row_predicate(flow, &row_fields, si, &input_type)?;

        // An identity projection into a key-only arrangement aliases
        // the input, which the arrangement then reads directly.
        let is_identity = pred.is_none()
            && arrange.is_some()
            && output.is_k_only()
            && flow.value().is_empty()
            && is_identity_row_projection(flow.key(), input_arity);

        with_plan_graph(plan_graph, |plan_graph| {
            let inputs = vec![inp.to_string()];
            let arr = arrangement_ident(&out).to_string();
            let fp = output.fingerprint();
            if arrange.is_none() {
                plan_graph.map_join_operator(name, inputs, out.to_string(), fp);
            } else if is_identity {
                plan_graph.arrange_operator(name, inputs, arr, fp);
            } else {
                plan_graph.map_join_arrange_operator(name, inputs, arr, fp);
            }
        });

        let (map, _) = map_operators(input, flow);
        let map_stmt = if is_identity {
            quote! { let #out = #inp.clone(); }
        } else {
            let body = flat_map_body_tokens(pred, out_expr);
            quote! {
                let #out = ::flowlog_runtime::operators::#map(
                    #inp.clone(),
                    #literal,
                    |#row_pat: #row_ty, t, d| { #body },
                );
            }
        };
        let arrange_stmt = register_arrangement(arranged_map, output, &out, arrange.as_deref());
        Ok(quote! {
            #map_stmt
            #arrange_stmt
        })
    }

    /// Returns the operator mapping the keyed `input` into `output` by
    /// `flow`, as rows or keyed as `operator` says, and the arrangement of
    /// a keyed output.
    pub(super) fn gen_kv_map(
        &mut self,
        operator: Operator<'_>,
        input: &Collection,
        output: &Collection,
        flow: &TransformationFlow,
        arranged_map: &mut HashMap<u64, Ident>,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let inp = find_local_ident(operator.local_fp_to_ident, input.fingerprint());
        let out = find_local_ident(operator.local_fp_to_ident, output.fingerprint());
        let Operator {
            name,
            literal,
            arrange,
            si,
            ..
        } = operator;

        let input_type = self.find_global_type(input.fingerprint())?.clone();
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
        let pred = self.kv_predicate(flow, si, &input_type)?;

        with_plan_graph(plan_graph, |plan_graph| {
            let inputs = vec![inp.to_string()];
            let fp = output.fingerprint();
            if arrange.is_some() {
                let arr = arrangement_ident(&out).to_string();
                plan_graph.map_join_arrange_operator(name, inputs, arr, fp);
            } else {
                plan_graph.map_join_operator(name, inputs, out.to_string(), fp);
            }
        });

        let (map, _) = map_operators(input, flow);
        let closure_param = kv_closure_param(input, flow);
        let body = flat_map_body_tokens(pred, out_expr);
        let arrange_stmt = register_arrangement(arranged_map, output, &out, arrange.as_deref());
        Ok(quote! {
            let #out = ::flowlog_runtime::operators::#map(
                #inp.clone(),
                #literal,
                #closure_param { #body },
            );
            #arrange_stmt
        })
    }

    /// Returns a step's filter over rows, `fields` naming the columns
    /// `flow` reads: its constraints and comparisons joined with `&&`, or
    /// `None` when it has neither.
    fn row_predicate(
        &mut self,
        flow: &TransformationFlow,
        fields: &[Ident],
        si: bool,
        input_type: &KvTypes,
    ) -> Result<Option<TokenStream>, CodegenError> {
        let constraint = row_constraint_predicate(flow.constraints(), fields, si)?;
        let compare = self.row_compare_predicate(flow.compares(), fields, si, input_type)?;
        Ok(combine_predicates(constraint, compare))
    }

    /// Returns a step's filter over key-value pairs: its constraints and
    /// comparisons joined with `&&`, or `None` when it has neither.
    fn kv_predicate(
        &mut self,
        flow: &TransformationFlow,
        si: bool,
        input_type: &KvTypes,
    ) -> Result<Option<TokenStream>, CodegenError> {
        let constraint = kv_constraint_predicate(flow.constraints(), si)?;
        let compare = self.kv_compare_predicate(flow.compares(), si, input_type)?;
        Ok(combine_predicates(constraint, compare))
    }
}

/// Returns the parameter list of a map over the key-value `input`: the key
/// alone when the input is key-only, else `(key, value)`, then the time and
/// weight.
fn kv_closure_param(input: &Collection, flow: &TransformationFlow) -> TokenStream {
    let (k, v) = kv_params(
        flow.key(),
        flow.value(),
        flow.compares(),
        Some(flow.constraints()),
    );
    if input.is_k_only() {
        quote! { |#k, t, d| }
    } else {
        quote! { |( #k, #v ), t, d| }
    }
}

/// Returns the body of an `operators::map` closure that yields `out`,
/// only when `pred` holds if there is one.
///
/// A projection rewrites the row only, so it hands back the `t` and `d` its
/// closure was given: the row keeps the time and weight it arrived with.
/// With no predicate the body is `std::iter::once`, as the operator expects
/// an iterator.
pub(super) fn flat_map_body_tokens(pred: Option<TokenStream>, out: TokenStream) -> TokenStream {
    match pred {
        Some(pred) => quote! { if #pred { Some(( #out, t, d )) } else { None } },
        None => quote! { std::iter::once(( #out, t, d )) },
    }
}

/// Returns the predicates joined as `constraint && compare`, or the one
/// there is, or `None` when there is neither. The constraint goes first so
/// that `&&` skips a comparison such as `a / b > 1` on a row the atom's
/// constants rule out, where `b` may be zero.
fn combine_predicates(
    constraint: Option<TokenStream>,
    compare: Option<TokenStream>,
) -> Option<TokenStream> {
    match (constraint, compare) {
        (Some(constraint), Some(compare)) => Some(quote! { (#constraint) && (#compare) }),
        (Some(one), None) | (None, Some(one)) => Some(one),
        (None, None) => None,
    }
}

/// Selects local consolidation when a presence projection leaves
/// a varying column in the suffix missing from the output.
fn map_operators(input: &Collection, flow: &TransformationFlow) -> (TokenStream, TokenStream) {
    let presence = matches!(input.mutability(), Mutability::Static | Mutability::Append);
    if presence && drops_varying_suffix(input.arity(), flow) {
        (quote!(map_consolidated), quote!(map_in_place_consolidated))
    } else {
        (quote!(map), quote!(map_in_place))
    }
}

/// Dropping only columns fixed by a constant equality cannot make
/// distinct input rows equal.
fn drops_varying_suffix(arity: (usize, usize), flow: &TransformationFlow) -> bool {
    let width = projected_width(flow.key(), flow.value(), arity);
    let fixed = flow.constraints().constant_eq_constraints();
    (width..arity.0 + arity.1).any(|i| {
        !fixed
            .iter()
            .any(|(column, _)| input_position(*column, arity) == i)
    })
}

/// Returns `true` if `args` reproduce each of the input row's `row_arity`
/// columns once, in order, as a bare variable: no arithmetic, cast,
/// constant, reordering, or dropped or added column.
#[must_use]
fn is_identity_row_projection(args: &[ArithmeticArgument], row_arity: usize) -> bool {
    args.len() == row_arity
        && args.iter().enumerate().all(|(idx, arg)| {
            arg.rest().is_empty()
                && matches!(
                    arg.init(),
                    FactorArgument::Var(TransformationArgument::KV((_, i))) if *i == idx,
                )
        })
}

#[cfg(test)]
mod tests {
    use flowlog_parser::ArithmeticOperator;
    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
    use flowlog_planner::planner::Constraints;
    use rstest::rstest;

    use super::*;

    /// A bare row column `KV((is_key, idx))`.
    fn col(is_key: bool, idx: usize) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((is_key, idx))),
            rest: Vec::new(),
        }
    }

    // Cases: input arity, projected keys, projected values, fixed column, drops a varying suffix.
    #[rstest]
    #[case::reordered((0, 2), vec![], vec![col(false, 1), col(false, 0)], None, false)]
    #[case::repeated((0, 2), vec![], vec![col(false, 0), col(false, 0)], None, true)]
    #[case::repeated_suffix((0, 2), vec![], vec![col(false, 1), col(false, 1)], None, false)]
    #[case::repeated_full((0, 2), vec![], vec![col(false, 0), col(false, 0), col(false, 1)], None, false)]
    #[case::repeated_key((1, 2), vec![col(true, 0)], vec![col(false, 0), col(true, 0)], None, true)]
    #[case::gap((1, 2), vec![col(true, 0)], vec![col(false, 1)], None, false)]
    #[case::permuted_prefix((0, 3), vec![], vec![col(false, 1), col(false, 0)], None, true)]
    #[case::skipped_first((0, 3), vec![], vec![col(false, 1)], None, true)]
    #[case::fixed_tail((0, 3), vec![], vec![col(false, 1)], Some((false, 2)), false)]
    #[case::key_only((1, 1), vec![col(true, 0)], vec![], None, true)]
    #[case::new_key((1, 1), vec![col(false, 0)], vec![col(true, 0)], None, false)]
    #[case::fixed((0, 2), vec![col(false, 0)], vec![], Some((false, 1)), false)]
    fn a_map_drops_a_varying_suffix_regardless_of_output_order(
        #[case] arity: (usize, usize),
        #[case] keys: Vec<ArithmeticArgument>,
        #[case] values: Vec<ArithmeticArgument>,
        #[case] fixed: Option<(bool, usize)>,
        #[case] expected: bool,
    ) {
        let fixed = fixed
            .into_iter()
            .map(|field| {
                (
                    TransformationArgument::KV(field),
                    Constant::new(DataType::Int32, "7"),
                )
            })
            .collect();
        let flow = TransformationFlow::KVToKV {
            key: keys.into(),
            value: values.into(),
            constraints: Constraints::new(fixed, Vec::new()),
            compares: Vec::new(),
        };

        assert_eq!(drops_varying_suffix(arity, &flow), expected);
    }

    /// A row column is addressed by position, so its key flag never matters.
    // Cases: projected columns, row arity, identity.
    #[rstest]
    #[case::every_column_in_order(vec![col(false, 0), col(false, 1), col(false, 2)], 3, true)]
    #[case::one_column(vec![col(false, 0)], 1, true)]
    #[case::no_column(vec![], 0, true)]
    #[case::key_flag_ignored(vec![col(true, 0), col(false, 1)], 2, true)]
    #[case::reordered(vec![col(false, 1), col(false, 0)], 2, false)]
    #[case::duplicated(vec![col(false, 0), col(false, 0)], 2, false)]
    #[case::fewer_columns(vec![col(false, 0)], 2, false)]
    #[case::more_columns(vec![col(false, 0), col(false, 1)], 1, false)]
    fn an_identity_projection_reproduces_every_column_in_order(
        #[case] args: Vec<ArithmeticArgument>,
        #[case] row_arity: usize,
        #[case] expected: bool,
    ) {
        assert_eq!(is_identity_row_projection(&args, row_arity), expected);
    }

    #[test]
    fn an_arithmetic_column_is_not_identity() {
        let sum = ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((false, 0))),
            rest: vec![(
                ArithmeticOperator::Plus,
                FactorArgument::Var(TransformationArgument::KV((false, 1))),
            )],
        };
        assert!(!is_identity_row_projection(&[sum], 1));
    }

    /// Two predicates join with `&&`, the constraint first; one stands
    /// alone, and none is none.
    // Cases: constraint, compare, joined.
    #[rstest]
    #[case::both(Some(quote! { b }), Some(quote! { a }), Some("(b) && (a)"))]
    #[case::constraint_only(Some(quote! { b }), None, Some("b"))]
    #[case::compare_only(None, Some(quote! { a }), Some("a"))]
    #[case::neither(None, None, None)]
    fn predicates_join_with_and_skipping_absent_ones(
        #[case] constraint: Option<TokenStream>,
        #[case] compare: Option<TokenStream>,
        #[case] joined: Option<&str>,
    ) {
        assert_eq!(
            combine_predicates(constraint, compare).map(|p| p.to_string()),
            joined.map(str::to_string)
        );
    }
}
