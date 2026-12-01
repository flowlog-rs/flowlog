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

/// A planned step's operator as its emitter sees it: its names, where it
/// runs, and the bindings in scope.
struct Operator<'a> {
    /// The operator's name.
    name: String,
    /// The name as the literal the dataflow passes the operator.
    literal: LitStr,
    /// How the step hands its output on.
    shape: Shape,
    /// The inner time of the loop the step runs in, or `None` outside any
    /// loop, where the step runs at its outer time.
    loop_time: Option<LoopTime>,
    /// Whether string columns are interned.
    si: bool,
    /// The binding of every collection in scope: the global ones outside
    /// a loop, the loop's own inside one.
    local_fp_to_ident: &'a HashMap<u64, Ident>,
    /// The keyed collections in scope that are streamed, so a join reading
    /// one looks it up in its other input. Empty outside a loop.
    streamed: &'a HashSet<u64>,
}

/// How a step hands its output to the steps that read it.
enum Shape {
    /// As rows.
    Rows,
    /// As key-value pairs, arranged under the name for the steps that read
    /// them by key. The name is the collection's, which other steps share
    /// by fingerprint, not the step's.
    Arranged(String),
    /// As key-value pairs that are never arranged: every step reading them
    /// looks each pair up in its other input. A key-only pair is
    /// `(key, ())`, the pair a lookup reads.
    Streamed,
}

impl Shape {
    /// Returns `true` unless the output is rows.
    fn is_keyed(&self) -> bool {
        !matches!(self, Self::Rows)
    }

    /// Returns `true` if the output is arranged.
    fn is_arranged(&self) -> bool {
        matches!(self, Self::Arranged(_))
    }
}

/// A loop as the steps of its bodies see it.
pub(crate) struct Loop {
    /// The loop's inner time.
    pub(crate) time: LoopTime,
    /// The keyed outputs of the bodies that are streamed rather than
    /// arranged: every step reading one joins it with a settled
    /// arrangement, so looks up its pairs there instead.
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
        let no_loop = HashSet::new();
        let streamed = in_loop.map_or(&no_loop, |in_loop| &in_loop.streamed);
        let (left, right) = transformation.inputs();
        let (output, flow) = (transformation.output(), transformation.flow());
        let operation = transformation.operation();
        let looks_up = matches!(operation, Operation::JoinToRow | Operation::JoinToKv)
            && transformation
                .input_fingerprints()
                .iter()
                .any(|fp| streamed.contains(fp));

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
        let shape = if !transformation.need_arrange() {
            Shape::Rows
        } else if streamed.contains(&output.fingerprint()) {
            Shape::Streamed
        } else {
            Shape::Arranged(format!("Arrange: {output}"))
        };
        // The profile names what runs: a lookup is a join's operator, but
        // its own one, and keying rows that are streamed arranges nothing.
        let label = match (operation, &shape) {
            _ if looks_up => "Lookup",
            (Operation::RowToKv, Shape::Streamed) => "Map",
            _ => transformation.profile_operation_name(),
        };
        let name = format!("{label}: {flow}{edb_suffix}");
        let operator = Operator {
            literal: LitStr::new(&name, Span::call_site()),
            shape,
            name,
            loop_time: in_loop.map(|in_loop| in_loop.time),
            si: self.config.str_intern_enabled(),
            local_fp_to_ident,
            streamed,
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

/// Returns the statement arranging the keyed `output` when `shape` says it
/// is arranged, bound as the [`arrangement_ident`] of `collection` under
/// the shape's name: by itself when it is key-only, else by key. Records
/// the arrangement in `arranged_map` for the joins that read it. Returns
/// nothing for an output that is rows or streamed.
fn register_arrangement(
    arranged_map: &mut HashMap<u64, Ident>,
    output: &Collection,
    collection: &Ident,
    shape: &Shape,
) -> TokenStream {
    let Shape::Arranged(name) = shape else {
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

/// Returns a keyed output's pair as `shape` hands it on: the key alone for
/// a key-only arrangement, which arranges it by itself, else
/// `(key, value)`, whose value a key-only output has empty.
fn keyed_output(
    shape: &Shape,
    output: &Collection,
    key: TokenStream,
    value: TokenStream,
) -> TokenStream {
    if shape.is_arranged() && output.is_k_only() {
        quote! { #key }
    } else {
        quote! { ( #key, #value ) }
    }
}
