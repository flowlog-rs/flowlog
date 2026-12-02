//! Maps: the operators over one collection, a filter, a projection, an
//! arrangement of rows by key, or a key-value map, and the pieces only
//! they assemble. A map's output is rows or keyed as its [`Operator`]
//! says; a keyed output is arranged for the joins that read it.

use std::collections::HashMap;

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
use super::keyed_output;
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
        let row_copy = row_is_copy(row_types, si);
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
                let #out = ::flowlog_runtime::operators::map_in_place(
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
                    let #out = ::flowlog_runtime::operators::map(
                        #inp.clone(),
                        #literal,
                        |#row_pat: #row_ty, t, d| { #body },
                    );
                })
            }
        }
    }

    /// Returns the operator mapping rows into keyed `output` by `flow`,
    /// with an arrangement only when `operator` requests one.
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
        let out_expr = keyed_output(
            output,
            self.row_projection(flow.key(), &row_fields, si, &input_type)?,
            self.row_projection(flow.value(), &row_fields, si, &input_type)?,
        );
        let pred = self.row_predicate(flow, &row_fields, si, &input_type)?;

        // The key-only representation is the row itself, so an identity
        // projection needs no runtime map even before it is arranged.
        let is_identity = pred.is_none()
            && output.is_k_only()
            && flow.value().is_empty()
            && is_identity_row_projection(flow.key(), input_arity);

        with_plan_graph(plan_graph, |plan_graph| {
            let inputs = vec![inp.to_string()];
            let fp = output.fingerprint();
            if arrange.is_some() && is_identity {
                let arr = self.arrangement_profile_name(output.fingerprint());
                plan_graph.arrange_operator(name, inputs, arr, fp, output.is_k_only());
            } else if arrange.is_some() {
                let arr = self.arrangement_profile_name(output.fingerprint());
                plan_graph.map_join_arrange_operator(name, inputs, arr, fp, output.is_k_only());
            } else if is_identity {
                plan_graph.identity_alias_operator(name, inputs, out.to_string(), fp);
            } else {
                plan_graph.map_join_operator(name, inputs, out.to_string(), fp);
            }
        });

        let map_stmt = if is_identity {
            quote! { let #out = #inp.clone(); }
        } else {
            let body = flat_map_body_tokens(pred, out_expr);
            quote! {
                let #out = ::flowlog_runtime::operators::map(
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
    /// `flow`, as rows or keyed as `operator` says. Private keyed inputs
    /// materialize or reuse the arrangement their consumer reads.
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
            keyed,
            arrange,
            private_input,
            si,
            ..
        } = operator;

        if private_input
            && keyed
            && input.arity() == output.arity()
            && flow.compares().is_empty()
            && flow.constraints().is_empty()
            && is_identity_kv_projection(flow, input.arity())
        {
            let (input_arrangement, tokens) = match arranged_map.get(&input.fingerprint()) {
                Some(arrangement) => (arrangement.clone(), TokenStream::new()),
                None => {
                    let arrangement = arrangement_ident(&inp);
                    let label = format!("Arrange: {input}");
                    let tokens = register_arrangement(arranged_map, input, &inp, Some(&label));
                    with_plan_graph(plan_graph, |plan_graph| {
                        plan_graph.arrange_operator(
                            label,
                            vec![inp.to_string()],
                            self.arrangement_profile_name(input.fingerprint()),
                            input.fingerprint(),
                            input.is_k_only(),
                        );
                    });
                    (arrangement, tokens)
                }
            };
            with_plan_graph(plan_graph, |plan_graph| {
                plan_graph.identity_alias_operator(
                    name,
                    vec![self.arrangement_profile_name(input.fingerprint())],
                    self.arrangement_profile_name(output.fingerprint()),
                    output.fingerprint(),
                );
            });
            arranged_map.insert(output.fingerprint(), input_arrangement);
            return Ok(tokens);
        }

        let input_type = self.find_global_type(input.fingerprint())?.clone();
        let value = self.kv_projection(flow.value(), si, &input_type)?;
        let out_expr = if keyed {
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
                let arr = self.arrangement_profile_name(output.fingerprint());
                plan_graph.map_join_arrange_operator(name, inputs, arr, fp, output.is_k_only());
            } else {
                plan_graph.map_join_operator(name, inputs, out.to_string(), fp);
            }
        });

        let closure_param = kv_closure_param(input, flow);
        let body = flat_map_body_tokens(pred, out_expr);
        let arrange_stmt = register_arrangement(arranged_map, output, &out, arrange.as_deref());
        Ok(quote! {
            let #out = ::flowlog_runtime::operators::map(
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

/// Returns `true` if the flow keeps every input key and value column in
/// its original slot, without an expression around the column.
fn is_identity_kv_projection(flow: &TransformationFlow, arity: (usize, usize)) -> bool {
    let identity_columns = |args: &[ArithmeticArgument], is_key: bool, count: usize| {
        args.len() == count
            && args.iter().enumerate().all(|(index, arg)| {
                arg.rest().is_empty()
                    && matches!(
                        arg.init(),
                        FactorArgument::Var(TransformationArgument::KV((key, column)))
                            if *key == is_key && *column == index
                    )
            })
    };
    identity_columns(flow.key(), true, arity.0) && identity_columns(flow.value(), false, arity.1)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flowlog_parser::ArithmeticOperator;
    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
    use flowlog_planner::planner::Constraints;
    use flowlog_planner::planner::Operation;
    use flowlog_planner::planner::ProgramPlanner;
    use flowlog_planner::planner::Transformation;
    use proc_macro2::Span;
    use quote::format_ident;
    use rstest::rstest;
    use syn::LitStr;

    use super::*;
    use crate::test_harness::codegen;

    const KEY_VALUE_INPUTS: &str = "
        .decl A(x: int32, z: int32)
        .input A
        .decl B(z: int32, y: int32)
        .input B
        .decl C(x: int32, y: int32)
        .output C
        C(x, y) :- A(x, z), B(z, y).
    ";

    const KEY_ONLY_INPUTS: &str = "
        .decl A(x: int32)
        .input A
        .decl B(x: int32)
        .input B
        .decl C(x: int32)
        .output C
        C(x) :- A(x), B(x).
    ";

    const EMPTY_KEY_INPUTS: &str = "
        .decl A(x: int32)
        .input A
        .decl B(y: int32)
        .input B
        .decl C(x: int32, y: int32)
        .output C
        C(x, y) :- A(x), B(y).
    ";

    struct KeyedInputs {
        codegen: Codegen,
        input: Collection,
        output: Collection,
    }

    /// Collection construction belongs to the planner; two join inputs
    /// supply distinct fingerprints with the same key-value shape.
    fn keyed_inputs(source: &str) -> KeyedInputs {
        let mut codegen = codegen(source);
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).unwrap();
        let mut projections = plan
            .strata()
            .iter()
            .flat_map(|stratum| stratum.non_recursive_transformations())
            .filter(|step| step.operation() == Operation::RowToKv);
        let input = projections.next().unwrap().output().as_ref().clone();
        let output = projections.next().unwrap().output().as_ref().clone();
        let (keys, values) = input.arity();
        codegen.global_fp_to_type.insert(
            input.fingerprint(),
            (vec![DataType::Int32; keys], vec![DataType::Int32; values]),
        );
        KeyedInputs {
            codegen,
            input,
            output,
        }
    }

    // Cases: source, key arity, value arity.
    #[rstest]
    #[case::key_value(KEY_VALUE_INPUTS, 1, 1)]
    #[case::key_only(KEY_ONLY_INPUTS, 1, 0)]
    #[case::empty_key(EMPTY_KEY_INPUTS, 0, 1)]
    fn a_private_identity_kv_input_reuses_its_arrangement_without_runtime_operators(
        #[case] source: &str,
        #[case] keys: usize,
        #[case] values: usize,
    ) {
        let KeyedInputs {
            mut codegen,
            input,
            output,
        } = keyed_inputs(source);
        assert_eq!(input.arity(), (keys, values));
        assert_eq!(output.arity(), (keys, values));
        let local = HashMap::from([
            (input.fingerprint(), format_ident!("entered_input_arr")),
            (output.fingerprint(), format_ident!("output")),
        ]);
        let mut arranged =
            HashMap::from([(input.fingerprint(), format_ident!("entered_input_arr"))]);
        let flow = TransformationFlow::KVToKV {
            key: Arc::new((0..keys).map(|column| col(true, column)).collect()),
            value: Arc::new((0..values).map(|column| col(false, column)).collect()),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        };
        let mut graph = Some(PlanGraph::new(false));
        graph.as_mut().unwrap().arrange_operator(
            "input".into(),
            Vec::new(),
            codegen.arrangement_profile_name(input.fingerprint()),
            input.fingerprint(),
            input.is_k_only(),
        );
        let tokens = codegen
            .gen_kv_map(
                Operator {
                    name: "private input".into(),
                    literal: LitStr::new("private input", Span::call_site()),
                    keyed: true,
                    arrange: Some("arrangement".into()),
                    recursive: false,
                    private_input: true,
                    si: false,
                    local_fp_to_ident: &local,
                },
                &input,
                &output,
                &flow,
                &mut arranged,
                &mut graph,
            )
            .unwrap();
        assert!(tokens.is_empty(), "{tokens}");
        assert_eq!(
            arranged.get(&output.fingerprint()),
            Some(&format_ident!("entered_input_arr"))
        );
        let graph = graph.as_mut().unwrap();
        graph.map_join_operator(
            "reader".into(),
            vec![codegen.arrangement_profile_name(output.fingerprint())],
            "result".into(),
            99,
        );
        assert_eq!(graph.nodes()[1].parents, vec![0]);
        assert!(graph.nodes()[1].operators.is_empty());
        assert_eq!(graph.nodes()[2].parents, vec![1]);
    }

    #[test]
    fn private_identity_inputs_build_one_shared_arrangement() {
        let mut codegen = codegen(
            ".decl A(x:int32,z:int32)\n.input A\n\
             .decl B(z:int32,y:int32)\n.input B\n\
             .decl C(x:int32,y:int32)\n.output C\n\
             .decl D(x:int32,y:int32)\n.output D\n\
             C(x,y) :- A(x,z), B(z,y).\n\
             D(x,y) :- A(x,z), B(y,z).\n",
        );
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).unwrap();
        let mut by_input: HashMap<u64, Vec<&Transformation>> = HashMap::new();
        let steps = plan
            .strata()
            .iter()
            .flat_map(|stratum| stratum.non_recursive_transformations());
        for step in steps {
            if step.is_private_input() && step.operation() == Operation::KvToKv {
                by_input
                    .entry(step.unary_input().fingerprint())
                    .or_default()
                    .push(step);
            }
        }
        let aliases = by_input
            .values()
            .find(|aliases| aliases.len() == 2)
            .unwrap();
        let input = aliases[0].unary_input();
        let local = HashMap::from([
            (input.fingerprint(), format_ident!("shared")),
            (aliases[0].output().fingerprint(), format_ident!("first")),
            (aliases[1].output().fingerprint(), format_ident!("second")),
        ]);
        let mut arranged = HashMap::new();
        let mut graph = Some(PlanGraph::new(false));
        graph.as_mut().unwrap().identity_alias_operator(
            "source".into(),
            Vec::new(),
            "shared".into(),
            input.fingerprint(),
        );
        for (index, alias) in aliases.iter().enumerate() {
            let tokens = codegen
                .gen_kv_map(
                    Operator {
                        name: "private input".into(),
                        literal: LitStr::new("private input", Span::call_site()),
                        keyed: true,
                        arrange: Some("arrangement".into()),
                        recursive: false,
                        private_input: true,
                        si: false,
                        local_fp_to_ident: &local,
                    },
                    input,
                    alias.output(),
                    alias.flow(),
                    &mut arranged,
                    &mut graph,
                )
                .unwrap();
            assert_eq!(tokens.is_empty(), index != 0, "{tokens}");
            assert_eq!(
                arranged.get(&alias.output().fingerprint()),
                Some(&format_ident!("shared_arr"))
            );
        }
        let graph = graph.as_mut().unwrap();
        for alias in aliases {
            graph.map_join_operator(
                "reader".into(),
                vec![codegen.arrangement_profile_name(alias.output().fingerprint())],
                "result".into(),
                99,
            );
        }
        assert_eq!(graph.nodes()[1].parents, vec![0]);
        assert_eq!(graph.nodes()[2].parents, vec![1]);
        assert_eq!(graph.nodes()[3].parents, vec![1]);
        assert_eq!(graph.nodes()[4].parents, vec![2]);
        assert_eq!(graph.nodes()[5].parents, vec![3]);
        assert_eq!(graph.nodes()[1].operators.len(), 1);
        assert!(graph.nodes()[2].operators.is_empty());
        assert!(graph.nodes()[3].operators.is_empty());
    }

    // Cases: private input, swap key and value, filter.
    #[rstest]
    #[case::ordinary_identity(false, false, false)]
    #[case::different_projection(true, true, false)]
    #[case::filtered_identity(true, false, true)]
    fn kv_maps_arrange_only_the_consumer_input(
        #[case] private_input: bool,
        #[case] swap: bool,
        #[case] filtered: bool,
    ) {
        let KeyedInputs {
            mut codegen,
            input,
            output,
        } = keyed_inputs(KEY_VALUE_INPUTS);
        let local = HashMap::from([
            (input.fingerprint(), format_ident!("input")),
            (output.fingerprint(), format_ident!("output")),
        ]);
        let flow = TransformationFlow::KVToKV {
            key: Arc::new(vec![col(!swap, 0)]),
            value: Arc::new(vec![col(swap, 0)]),
            constraints: Constraints::new(
                if filtered {
                    vec![(
                        TransformationArgument::KV((true, 0)),
                        Constant::new(DataType::Int32, "7"),
                    )]
                } else {
                    Vec::new()
                },
                Vec::new(),
            ),
            compares: Vec::new(),
        };
        let mut arranged = HashMap::new();
        let mut graph = Some(PlanGraph::new(false));
        let tokens = codegen
            .gen_kv_map(
                Operator {
                    name: "map".into(),
                    literal: LitStr::new("map", Span::call_site()),
                    keyed: true,
                    arrange: private_input.then(|| "arrangement".into()),
                    recursive: false,
                    private_input,
                    si: false,
                    local_fp_to_ident: &local,
                },
                &input,
                &output,
                &flow,
                &mut arranged,
                &mut graph,
            )
            .unwrap()
            .to_string();
        assert!(tokens.contains(":: operators :: map ("), "{tokens}");
        assert_eq!(
            tokens.contains(":: operators :: arrange ("),
            private_input,
            "{tokens}"
        );
        assert!(!arranged.contains_key(&input.fingerprint()));
        assert_eq!(arranged.contains_key(&output.fingerprint()), private_input);
        assert_eq!(
            graph.unwrap().nodes()[0].operators.len(),
            1 + usize::from(private_input)
        );
    }

    // Cases: source, key arity, value arity, arrangement steps.
    #[rstest]
    #[case::key_value(KEY_VALUE_INPUTS, 1, 1, 1)]
    #[case::key_only(KEY_ONLY_INPUTS, 1, 0, 2)]
    #[case::empty_key(EMPTY_KEY_INPUTS, 0, 1, 1)]
    fn a_private_identity_kv_input_materializes_an_uncached_source(
        #[case] source: &str,
        #[case] keys: usize,
        #[case] values: usize,
        #[case] steps: usize,
    ) {
        let KeyedInputs {
            mut codegen,
            input,
            output,
        } = keyed_inputs(source);
        let local = HashMap::from([
            (input.fingerprint(), format_ident!("input")),
            (output.fingerprint(), format_ident!("output")),
        ]);
        let flow = TransformationFlow::KVToKV {
            key: Arc::new((0..keys).map(|column| col(true, column)).collect()),
            value: Arc::new((0..values).map(|column| col(false, column)).collect()),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        };
        let mut arranged = HashMap::new();
        let mut graph = Some(PlanGraph::new(false));
        let tokens = codegen
            .gen_kv_map(
                Operator {
                    name: "private input".into(),
                    literal: LitStr::new("private input", Span::call_site()),
                    keyed: true,
                    arrange: Some("arrangement".into()),
                    recursive: false,
                    private_input: true,
                    si: false,
                    local_fp_to_ident: &local,
                },
                &input,
                &output,
                &flow,
                &mut arranged,
                &mut graph,
            )
            .unwrap()
            .to_string();
        assert!(tokens.contains("let input_arr ="), "{tokens}");
        assert!(!tokens.contains(":: operators :: map ("), "{tokens}");
        assert_eq!(arranged[&input.fingerprint()], format_ident!("input_arr"));
        assert_eq!(arranged[&output.fingerprint()], format_ident!("input_arr"));
        assert_eq!(graph.unwrap().nodes()[0].operators.len(), steps);
    }

    #[test]
    fn a_reordered_consumer_leaves_the_source_unarranged() {
        let mut codegen = codegen(
            ".decl A(x:int32,y:int32)\n.input A\n\
             .decl B(x:int32,y:int32)\n.input B\n\
             .decl C(x:int32,y:int32)\n.output C\n\
             C(x,y) :- A(x,y), B(x,y).\n",
        );
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).unwrap();
        let stratum = &plan.strata()[0];
        let mut projections = stratum
            .non_recursive_transformations()
            .filter(|step| step.operation() == Operation::RowToKv);
        let producer = projections.next().unwrap();
        let source = producer.output();
        let consumer = projections.next().unwrap().output();
        assert_eq!(source.arity(), (2, 0));
        let local = HashMap::from([
            (producer.unary_input().fingerprint(), format_ident!("rows")),
            (source.fingerprint(), format_ident!("source")),
            (consumer.fingerprint(), format_ident!("consumer")),
        ]);
        let mut arranged = HashMap::new();
        let mut graph = Some(PlanGraph::new(false));
        let producer_tokens = codegen
            .gen_operator(&local, producer, &mut arranged, stratum, &mut graph)
            .unwrap();
        assert!(arranged.is_empty(), "{producer_tokens}");
        let flow = TransformationFlow::KVToKV {
            key: Arc::new(vec![col(true, 1), col(true, 0)]),
            value: Arc::new(Vec::new()),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        };
        let consumer_tokens = codegen
            .gen_kv_map(
                Operator {
                    name: "private input".into(),
                    literal: LitStr::new("private input", Span::call_site()),
                    keyed: true,
                    arrange: Some("arrangement".into()),
                    recursive: false,
                    private_input: true,
                    si: false,
                    local_fp_to_ident: &local,
                },
                source,
                consumer,
                &flow,
                &mut arranged,
                &mut graph,
            )
            .unwrap();
        let tokens = quote! { #producer_tokens #consumer_tokens }.to_string();
        assert!(!tokens.contains("source_arr"), "{tokens}");
        assert!(tokens.contains("let consumer_arr ="), "{tokens}");
        assert!(tokens.contains("((k . 1 , k . 0)"), "{tokens}");
        assert!(!arranged.contains_key(&source.fingerprint()));
        assert_eq!(graph.unwrap().nodes()[1].operators.len(), 3);
    }

    /// A bare row column `KV((is_key, idx))`.
    fn col(is_key: bool, idx: usize) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((is_key, idx))),
            rest: Vec::new(),
        }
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
