//! Operators: [`Codegen::gen_operator`] lowers one planned step to
//! the runtime operator that computes it, dispatching on the step's shape
//! to [`map`] for a map, filter or arrangement, [`join`] for a join or an
//! antijoin, and [`aggregate`] for the reduce of an aggregate's matches;
//! [`union`] unions a relation's heads, [`lattice`] merges a lattice
//! relation's, and [`choice`] keeps one row per key of a choice domain.
//! The closures' pieces come from [`expr`](crate::expr), and the strata
//! order the operators.

use std::collections::HashMap;

use flowlog_planner::planner::Collection;
use flowlog_planner::planner::Operation;
use flowlog_planner::planner::StratumPlanner;
use flowlog_planner::planner::Transformation;
use flowlog_profiler::PlanGraph;
use flowlog_profiler::try_with_plan_graph;
use proc_macro2::Ident;
use proc_macro2::Span;
use proc_macro2::TokenStream;
use quote::quote;
use syn::LitStr;

use crate::Codegen;
use crate::CodegenError;
use crate::ident::arrangement_ident;
use crate::ident::find_local_ident;
use crate::ty::time::LoopTime;

mod aggregate;
mod choice;
mod join;
mod lattice;
mod map;
mod union;

/// A planned step's operator as its emitter sees it: its names, where it
/// runs, and the bindings in scope.
struct Operator<'a> {
    /// The operator's name.
    name: String,
    /// The name as the literal the dataflow passes the operator.
    literal: LitStr,
    /// Whether the output holds keys and values rather than rows.
    keyed: bool,
    /// The name of the output's arrangement when a reader needs one.
    arrange: Option<String>,
    /// The inner time of the loop the step runs in, or `None` outside any
    /// loop, where the step runs at its outer time.
    loop_time: Option<LoopTime>,
    /// Whether string columns are interned.
    si: bool,
    /// The binding of every collection in scope: the global ones outside
    /// a loop, the loop's own inside one.
    local_fp_to_ident: &'a HashMap<u64, Ident>,
}

impl Codegen {
    /// Returns the operator that computes `transformation`, followed by its
    /// output's arrangement when a reader needs one.
    ///
    /// `local_fp_to_ident` names every collection in scope: the global
    /// bindings outside a loop, the loop's own inside one. `arranged_map`
    /// holds the arrangements built so far for joins to read.
    /// `loop_time` is the inner time of the loop the step runs in, `None`
    /// outside one. Also records the output's types and mutability by
    /// fingerprint, and its profiler node.
    pub(crate) fn gen_operator(
        &mut self,
        local_fp_to_ident: &HashMap<u64, Ident>,
        transformation: &Transformation,
        arranged_map: &mut HashMap<u64, Ident>,
        stratum: &StratumPlanner,
        loop_time: Option<LoopTime>,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        // `atom_fps` decides *which* inputs are named atoms; the label
        // text comes from `display_name` (the user's spelling).
        let atom_fps = stratum.atom_fps();
        let edb_names = transformation
            .input_fingerprints()
            .into_iter()
            .filter(|fp| atom_fps.contains(fp))
            .map(|fp| self.display_name(fp))
            .collect::<Vec<_>>();
        let edb_suffix = if edb_names.is_empty() {
            String::new()
        } else {
            format!(" <- {}", edb_names.join(", "))
        };
        let name = format!(
            "{}: {}{}",
            transformation.profile_operation_name(),
            transformation.flow(),
            edb_suffix,
        );
        let keyed = transformation.need_arrange();
        let output_fp = transformation.output().fingerprint();
        let arrange = keyed
            && if loop_time.is_some() {
                stratum
                    .recursive_transformations()
                    .iter()
                    .filter(|step| !step.is_map())
                    .any(|step| {
                        let (left, right) = step.inputs();
                        left.fingerprint() == output_fp
                            || right.is_some_and(|input| input.fingerprint() == output_fp)
                    })
            } else {
                self.arranged_inputs.contains(&output_fp)
            };
        let operator = Operator {
            literal: LitStr::new(&name, Span::call_site()),
            keyed,
            arrange: arrange.then(|| format!("Arrange: {}", transformation.output())),
            name,
            loop_time,
            si: self.config.str_intern_enabled(),
            local_fp_to_ident,
        };

        // Cache the planner's value for this collection by fingerprint:
        // unions and outputs downstream know their parts only by fingerprint.
        self.global_fp_to_mutability
            .insert(output_fp, transformation.output().mutability());
        let inputs = transformation.input_fingerprints();
        self.record_output_type(
            inputs[0],
            inputs.get(1).copied(),
            output_fp,
            transformation.flow(),
        )?;

        let (left, right) = transformation.inputs();
        let (output, flow) = (transformation.output(), transformation.flow());
        match (transformation.operation(), right) {
            (Operation::RowToRow, None) => {
                self.gen_row_to_row(operator, left, output, flow, plan_graph)
            }
            (Operation::RowToKv, None) => {
                self.gen_row_to_kv(operator, left, output, flow, arranged_map, plan_graph)
            }
            (Operation::KvToRow | Operation::KvToKv, None) => {
                self.gen_kv_map(operator, left, output, flow, arranged_map, plan_graph)
            }
            (Operation::JoinToRow | Operation::JoinToKv, Some(right)) => self.gen_join(
                operator,
                (left, right),
                output,
                flow,
                arranged_map,
                plan_graph,
            ),
            (Operation::AntiJoinToRow | Operation::AntiJoinToKv, Some(right)) => self.gen_antijoin(
                operator,
                (left, right),
                output,
                flow,
                arranged_map,
                plan_graph,
            ),
            (Operation::AggregateToRow | Operation::AggregateToKv, groups) => self.gen_aggregate(
                operator,
                (left, groups.map(|groups| groups.as_ref())),
                output,
                flow,
                arranged_map,
                plan_graph,
            ),
            (
                operation @ (Operation::RowToRow
                | Operation::RowToKv
                | Operation::KvToRow
                | Operation::KvToKv),
                Some(_),
            )
            | (
                operation @ (Operation::JoinToRow
                | Operation::JoinToKv
                | Operation::AntiJoinToRow
                | Operation::AntiJoinToKv),
                None,
            ) => Err(CodegenError::internal(format!(
                "{output} is produced by {operation}, which does not read {} inputs",
                1 + usize::from(right.is_some())
            ))),
        }
    }
}

// =============================================================================
// Shared pieces
// =============================================================================

/// Returns the statement arranging the keyed `output`, bound as the
/// [`arrangement_ident`] of `collection` under `name`: by itself when it is
/// key-only, else by key. Records the arrangement in `arranged_map` for the
/// joins that read it, and registers the collection as another name for the
/// arrangement's recorded profiler node. Returns nothing without `name`.
///
/// # Errors
///
/// Returns an internal error if the arrangement's profiler node is missing.
fn register_arrangement(
    arranged_map: &mut HashMap<u64, Ident>,
    output: &Collection,
    collection: &Ident,
    name: Option<&str>,
    plan_graph: &mut Option<PlanGraph>,
) -> Result<TokenStream, CodegenError> {
    let Some(name) = name else {
        return Ok(quote! {});
    };
    let arrangement = arrangement_ident(collection);
    try_with_plan_graph(plan_graph, |graph| {
        graph.alias_output(collection.to_string(), &arrangement.to_string())
    })
    .map_err(|error| {
        CodegenError::internal(format!(
            "recording collection `{collection}` for arrangement `{arrangement}`: {error}"
        ))
    })?;
    arranged_map.insert(output.fingerprint(), arrangement.clone());
    let arrange = if output.is_k_only() {
        quote! { arrange_self }
    } else {
        quote! { arrange }
    };
    Ok(quote! {
        let #arrangement = ::flowlog_runtime::operators::#arrange(#collection.clone(), #name);
    })
}

/// Returns the arrangement of `input`, or an internal error when it is
/// not arranged yet: the planner orders every arrangement before the
/// steps that read it.
fn arranged_input(
    local_fp_to_ident: &HashMap<u64, Ident>,
    arranged_map: &HashMap<u64, Ident>,
    input: &Collection,
) -> Result<Ident, CodegenError> {
    let fingerprint = input.fingerprint();
    arranged_map.get(&fingerprint).cloned().ok_or_else(|| {
        let base = find_local_ident(local_fp_to_ident, fingerprint);
        CodegenError::internal(format!(
            "collection `{base}` (fingerprint 0x{fingerprint:016x}) must be arranged before use"
        ))
    })
}

/// Returns a keyed output's tuple: the key alone when `output` is key-only,
/// else `(key, value)`.
fn keyed_output(output: &Collection, key: TokenStream, value: TokenStream) -> TokenStream {
    if output.is_k_only() {
        quote! { #key }
    } else {
        quote! { ( #key, #value ) }
    }
}
