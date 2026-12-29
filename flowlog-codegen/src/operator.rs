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

use flowlog_planner::planner::Collection;
use flowlog_planner::planner::Operation;
use flowlog_planner::planner::Side;
use flowlog_planner::planner::StratumPlanner;
use flowlog_planner::planner::Transformation;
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

/// The representation passed between a loop's steps without an arrangement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Streamed {
    Rows,
    References,
}

/// How a streamed input and the settled arrangement are joined.
#[derive(Clone, Copy, Debug)]
enum Lookup {
    Rows,
    Transpose,
    Reference,
    Expand,
}

/// A planned step's operator as its emitter sees it: its names, where it
/// runs, and the bindings in scope.
struct Operator<'a> {
    /// The operator's name.
    name: String,
    /// The name as the literal the dataflow passes the operator.
    literal: LitStr,
    /// The name of the output's arrangement when the output is keyed, and
    /// `None` when it is rows or a streamed collection. The
    /// name is the collection's, which other steps share by fingerprint,
    /// not the step's.
    arrange: Option<String>,
    /// The input a join looks up in its other input's arrangement, as its
    /// pairs are streamed; `None` for a join of two arrangements, and for
    /// every other step.
    looked_up: Option<(Side, Lookup)>,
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
    /// Outputs whose readers all join them with settled arrangements.
    pub(crate) streamed: HashMap<u64, Streamed>,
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
        let stream = |collection: &Collection| {
            in_loop.and_then(|scope| scope.streamed.get(&collection.fingerprint()).copied())
        };
        let streamed = stream(output);
        let lookup = |side, kind| {
            let merge = self
                .leaf_joins
                .get(&output.fingerprint())
                .is_some_and(|join| join.merge);
            let kind = match kind {
                Streamed::References if streamed == Some(Streamed::References) => Lookup::Reference,
                Streamed::References => Lookup::Expand,
                Streamed::Rows if streamed == Some(Streamed::References) => Lookup::Reference,
                Streamed::Rows if merge => Lookup::Transpose,
                Streamed::Rows
                    if self
                        .leaf_joins
                        .get(&output.fingerprint())
                        .is_some_and(|plan| self.attachments.contains_key(&plan.arrangement)) =>
                {
                    Lookup::Expand
                }
                Streamed::Rows => Lookup::Rows,
            };
            (side, kind)
        };
        // At most one input is streamed. The other must be settled.
        let looked_up = if !operation.is_join() {
            None
        } else if let Some(kind) = stream(left) {
            Some(lookup(Side::Left, kind))
        } else {
            right
                .and_then(|right| stream(right))
                .map(|kind| lookup(Side::Right, kind))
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
        // The profile should name the physical operator.
        let label = match looked_up {
            Some((_, Lookup::Reference)) => "ReferenceJoin",
            Some((_, Lookup::Expand)) => "ExpandJoin",
            Some((_, Lookup::Transpose)) => "TransposeExpand",
            Some((_, Lookup::Rows)) => "Lookup",
            None if self.attachments.contains_key(&output.fingerprint()) => "Attach",
            None if streamed.is_some() => "Map",
            None => transformation.profile_operation_name(),
        };
        let name = format!("{label}: {flow}{edb_suffix}");
        let arranges = transformation.need_arrange() && streamed.is_none();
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

impl Codegen {
    /// Returns the statement arranging the keyed `output`, bound as the
    /// [`arrangement_ident`] of `collection` under `name`: by itself when it is
    /// key-only, else by key. Records the arrangement in `arranged_map` for the
    /// joins that read it. Returns nothing for an output that is not
    /// arranged, which has no `name`.
    fn register_arrangement(
        &self,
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
        } else if self.leaf_sources.contains(&output.fingerprint()) {
            quote! { arrange_leaf }
        } else {
            quote! { arrange }
        };
        quote! {
            let #arrangement = ::flowlog_runtime::operators::#arrange(#collection.clone(), #name);
        }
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
