//! Operators: [`Codegen::gen_operator`] lowers one planned step to
//! the runtime operator that computes it, dispatching on the step's shape
//! to [`map`] for a map, filter or arrangement, [`join`] for a join or an
//! antijoin, and [`aggregate`] for the reduce of an aggregate's matches;
//! [`union`] unions a relation's heads, [`lattice`] merges a lattice
//! relation's, and [`choice`] keeps one row per key of a choice domain.
//! The closures' pieces come from [`expr`](crate::expr), and the strata
//! order the operators.

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::Collection;
use flowlog_planner::planner::FactorArgument;
use flowlog_planner::planner::Operation;
use flowlog_planner::planner::Side;
use flowlog_planner::planner::StratumPlanner;
use flowlog_planner::planner::Transformation;
use flowlog_planner::planner::TransformationArgument;
use flowlog_profiler::PlanGraph;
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
    /// The name of the output's arrangement when the output is keyed, and
    /// `None` when it is rows, or a keying of rows that is streamed. The
    /// name is the collection's, which other steps share by fingerprint,
    /// not the step's.
    arrange: Option<String>,
    /// The input a join looks up in its other input's arrangement, as its
    /// pairs are streamed; `None` for a join of two arrangements, and for
    /// every other step.
    looked_up: Option<Side>,
    /// The inner time of the loop the step runs in, or `None` outside any
    /// loop, where the step runs at its outer time.
    loop_time: Option<LoopTime>,
    /// The settled arrangements of the loop the step runs in, or `None`
    /// outside any loop, where every static collection is settled.
    settled: Option<&'a HashSet<u64>>,
    /// Whether string columns are interned.
    si: bool,
    /// The binding of every collection in scope: the global ones outside
    /// a loop, the loop's own inside one.
    local_fp_to_ident: &'a HashMap<u64, Ident>,
}

/// A loop as the steps of its bodies see it.
pub(crate) struct Loop {
    /// The loop's inner time.
    pub(crate) time: LoopTime,
    /// The arrangements entering the loop that are settled: static, so
    /// every update of one sits at the loop's least time, which every
    /// time in the loop sees.
    pub(crate) settled: HashSet<u64>,
    /// The keyings of rows among the bodies' outputs that are streamed
    /// rather than arranged: every step reading one joins it with a
    /// settled arrangement, so looks up its pairs there instead.
    pub(crate) streamed: HashSet<u64>,
}

impl Codegen {
    /// Returns the operator that computes `transformation`, followed by its
    /// output's arrangement when the output is keyed and not streamed.
    ///
    /// `local_fp_to_ident` names every collection in scope: the global
    /// bindings outside a loop, the loop's own inside one. `arranged_map`
    /// holds the arrangement of every keyed collection built so far; a join
    /// reads its inputs from it and an arranged output is added to it.
    /// `in_loop` is the loop the step runs in, `None` outside one. Also
    /// records the output's types and mutability by fingerprint, and its
    /// profiler node.
    pub(crate) fn gen_operator(
        &mut self,
        local_fp_to_ident: &HashMap<u64, Ident>,
        transformation: &Transformation,
        arranged_map: &mut HashMap<u64, Ident>,
        stratum: &StratumPlanner,
        in_loop: Option<&Loop>,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let (left, right) = transformation.inputs();
        let (output, flow) = (transformation.output(), transformation.flow());
        let operation = transformation.operation();
        let streams = |collection: &Collection| {
            let fp = collection.fingerprint();
            in_loop.is_some_and(|in_loop| in_loop.streamed.contains(&fp))
        };
        // The input a join looks up in its other input's arrangement. The
        // other one is settled, so never streamed too.
        let looked_up = if !operation.is_join() {
            None
        } else if streams(left) {
            Some(Side::Left)
        } else if right.is_some_and(|right| streams(right)) {
            Some(Side::Right)
        } else {
            None
        };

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
        // The profile names what runs: a join that looks up runs a lookup,
        // and keying rows that are streamed runs a map, arranging nothing.
        let label = if looked_up.is_some() {
            "Lookup"
        } else if streams(output) {
            "Map"
        } else {
            transformation.profile_operation_name()
        };
        let name = format!("{label}: {flow}{edb_suffix}");
        let arranges = transformation.need_arrange() && !streams(output);
        let operator = Operator {
            literal: LitStr::new(&name, Span::call_site()),
            arrange: arranges.then(|| format!("Arrange: {output}")),
            looked_up,
            name,
            loop_time: in_loop.map(|in_loop| in_loop.time),
            settled: in_loop.map(|in_loop| &in_loop.settled),
            si: self.config.str_intern_enabled(),
            local_fp_to_ident,
        };

        // Cache the planner's value for this collection by fingerprint:
        // unions and outputs downstream know their parts only by fingerprint.
        let output_fp = output.fingerprint();
        self.global_fp_to_mutability
            .insert(output_fp, output.mutability());
        let inputs = transformation.input_fingerprints();
        self.record_output_type(inputs[0], inputs.get(1).copied(), output_fp, flow)?;

        match (operation, right) {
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
/// joins that read it. Returns nothing for an output that is not
/// arranged, which has no `name`.
fn register_arrangement(
    arranged_map: &mut HashMap<u64, Ident>,
    output: &Collection,
    collection: &Ident,
    name: Option<&str>,
) -> TokenStream {
    let Some(name) = name else {
        return quote! {};
    };
    let arrangement = arrangement_ident(collection);
    arranged_map.insert(output.fingerprint(), arrangement.clone());
    let arrange = if output.is_k_only() {
        quote! { arrange_self }
    } else {
        quote! { arrange }
    };
    quote! {
        let #arrangement = ::flowlog_runtime::operators::#arrange(#collection.clone(), #name);
    }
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

/// Returns the expression `expr` groups, when it is a group alone, else
/// `expr`.
#[must_use]
fn ungrouped(mut expr: &ArithmeticArgument) -> &ArithmeticArgument {
    while let (FactorArgument::Group(inner), []) = (expr.init(), expr.rest()) {
        expr = inner;
    }
    expr
}

/// Returns the start of the suffix missing from the output in physical
/// input order. A computed value does not directly reproduce its operands.
fn projected_width(
    keys: &[ArithmeticArgument],
    values: &[ArithmeticArgument],
    left_arity: (usize, usize),
) -> usize {
    keys.iter()
        .chain(values)
        .filter_map(|expr| {
            let expr = ungrouped(expr);
            let (FactorArgument::Var(arg), []) = (expr.init(), expr.rest()) else {
                return None;
            };
            Some(input_position(*arg, left_arity) + 1)
        })
        .max()
        .unwrap_or(0)
}

/// Returns the physical position of a column in a map or matching pair.
fn input_position(column: TransformationArgument, (keys, values): (usize, usize)) -> usize {
    match column {
        TransformationArgument::KV((true, i)) | TransformationArgument::Jn((_, true, i)) => i,
        TransformationArgument::KV((false, i)) | TransformationArgument::Jn((true, false, i)) => {
            keys + i
        }
        TransformationArgument::Jn((false, false, i)) => keys + values + i,
    }
}
