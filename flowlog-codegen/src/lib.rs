//! The shared codegen core. Turns a parsed FlowLog program plus a
//! stratified execution plan into a [`Skeleton`] that each frontend
//! (library mode in `flowlog-build`, binary mode in `flowlog-compiler`)
//! assembles into its own final Rust source.
//!
//! [`Codegen`] itself, the state every pass reads and extends, lives here.
//! The modules follow where their output lands in the generated engine:
//!
//! - `skeleton`: the [`Skeleton`] itself, and the order it is filled in.
//! - `scope`: the dataflow's two scopes, the static part's and the
//!   non-static part's, each with its inputs, strata and inspectors.
//! - `io`: the program's boundary, from relation declarations and input
//!   collections to the emitters its outputs publish through.
//! - `stratum`: the dataflow's strata, the static part of each and then
//!   the non-static part, each non-recursive or recursive.
//! - `rule`: a rule's head and body steps, shared by both kinds of stratum.
//! - `expr`: the expressions inside operator closures.
//! - `ty`: the `(Data, Diff, Time)` types every collection carries.
//! - `adt`: the enum of each algebraic data type the program declares,
//!   which a frontend includes as its `adt` module.
//! - `ident`, `error`, `profiling`: binding idents, codegen errors, and the
//!   profiler's side of the engine.
//! - `lite`: a batch program's dataflow rewritten for a lite engine, onto
//!   the runtime's lite operators.

mod adt;
mod error;
mod expr;
mod ident;
mod io;
mod lite;
mod operator;
mod profiling;
mod scope;
mod skeleton;
mod stratum;
#[cfg(test)]
mod test_harness;
mod ty;

use std::collections::HashMap;

pub use adt::gen_adt_types;
pub use error::CodegenError;
pub(crate) use expr::term::constant::const_to_token;
use flowlog_common::Config;
use flowlog_common::Lite;
use flowlog_parser::DataType;
use flowlog_parser::Mutability;
use flowlog_parser::Program;
use flowlog_planner::planner::ProgramPlanner;
use flowlog_profiler::PlanGraph;
pub use ident::input_field_ident;
pub use ident::input_handle_ident;
pub(crate) use ident::local_emitter_ident;
pub use ident::output_emitter_ident;
pub use ident::relation_marker_ident;
pub use io::gen_relations;
use proc_macro2::Ident;
pub use skeleton::Skeleton;
use ty::data::Strings;
pub(crate) use ty::data::internal_tuple_tokens;
pub(crate) use ty::data::row_is_copy;
pub(crate) use ty::data::row_tokens;
pub(crate) use ty::data::tuple_tokens;
pub use ty::data::user_tuple_tokens;
pub use ty::diff::weight_tokens;

pub struct Codegen {
    pub(crate) config: Config,
    pub(crate) program: Program,

    /// Fingerprint -> binding-ident map, stable across strata: local
    /// recursion strata may introduce new identifiers that refer back to
    /// these. Idents are synthetic; see [`crate::ident`] for the scheme.
    pub(crate) global_fp_to_ident: HashMap<u64, Ident>,
    /// Fingerprint -> `(key_types, value_types)`. Seeded in `generate` from
    /// the parsed program, each input as the plan loads it, and extended
    /// there with inferred output types.
    pub(crate) global_fp_to_type: HashMap<u64, (Vec<DataType>, Vec<DataType>)>,

    /// Outer-scope arrangement cache: fingerprint -> `*_arr` ident. Persists
    /// across strata so a later stratum can reuse an arrangement built by an
    /// earlier stratum's prelude. Reset at the start of every `generate`.
    pub(crate) outer_fp_to_arrangement: HashMap<u64, Ident>,

    /// Fingerprint -> mutability of each emitted collection, a relation's
    /// incomplete bindings among them: each binding of a relation has its own
    /// entry, and a relation's is its last binding's. Seeded from the
    /// inputs' declarations in `generate`.
    pub(crate) global_fp_to_mutability: HashMap<u64, Mutability>,

    /// Fingerprint of each incomplete binding ([`crate::ident`] says what one
    /// is) -> its relation's. Seeded from the plan in `generate`.
    pub(crate) incomplete_fp_to_relation: HashMap<u64, u64>,

    /// Relation -> fingerprint of the incomplete binding it is loaded as, for
    /// each input that rules add to. Seeded from the plan in `generate`.
    pub(crate) incomplete_inputs: HashMap<u64, u64>,

    /// Whether the pass running generates for a lite engine, and so
    /// [`Skeleton::lite`]: the dataflow's own scope binds
    /// `flowlog_runtime::lite::Scope` and its collections, and the
    /// frontend computes them where it splices the dataflow, with no timely
    /// worker.
    pub(crate) lite: bool,
}

impl Codegen {
    pub fn new(config: Config, program: Program) -> Self {
        Self {
            config,
            program,
            global_fp_to_ident: HashMap::new(),
            global_fp_to_type: HashMap::new(),
            outer_fp_to_arrangement: HashMap::new(),
            global_fp_to_mutability: HashMap::new(),
            incomplete_fp_to_relation: HashMap::new(),
            incomplete_inputs: HashMap::new(),
            lite: false,
        }
    }

    /// Run every code-generation pass and return the resulting [`Skeleton`].
    ///
    /// Every table is reseeded from the program and `program_planner`
    /// first, so running twice over the same planner yields the same
    /// skeleton.
    ///
    /// The config's [`Lite`] picks the engine, and [`Skeleton::lite`] tells
    /// which it is: a dataflow, unless a lite engine is preferred and can
    /// run the program, or is required. A lite engine required of a program
    /// it cannot run is a [`CodegenError::LiteUnsupported`].
    pub fn generate(
        &mut self,
        program_planner: &ProgramPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Skeleton, CodegenError> {
        match self.config.lite() {
            Lite::Off => self.generate_pass(false, program_planner, plan_graph),
            Lite::Required => self.generate_lite(program_planner, plan_graph),
            Lite::Preferred => match self.generate_lite(program_planner, plan_graph) {
                Err(CodegenError::LiteUnsupported(_)) => {
                    self.generate_pass(false, program_planner, plan_graph)
                }
                generated => generated,
            },
        }
    }

    /// Returns the skeleton of the program's lite engine, or why a lite
    /// engine cannot run it: its inputs change across epochs, it is
    /// profiled, or its dataflow uses an operator the lite runtime lacks.
    fn generate_lite(
        &mut self,
        program_planner: &ProgramPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Skeleton, CodegenError> {
        if self.program.is_incremental() {
            let reason = "an input is `append` or `mutable`".to_string();
            return Err(CodegenError::LiteUnsupported(reason));
        }
        if self.config.profiling_enabled() || plan_graph.is_some() {
            return Err(CodegenError::LiteUnsupported("it is profiled".to_string()));
        }
        let skeleton = self.generate_pass(true, program_planner, plan_graph)?;
        Ok(Skeleton {
            dataflow: lite::rewrite(&skeleton.dataflow)?,
            ..skeleton
        })
    }

    /// One pass of [`Self::generate`], for a lite engine if `lite` holds
    /// and a dataflow otherwise.
    fn generate_pass(
        &mut self,
        lite: bool,
        program_planner: &ProgramPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Skeleton, CodegenError> {
        self.lite = lite;
        self.seed_global_types();
        self.seed_global_idents();
        self.seed_incomplete_bindings(program_planner);
        self.seed_input_types(program_planner)?;
        self.outer_fp_to_arrangement.clear();
        self.global_fp_to_mutability = self
            .program
            .edbs()
            .into_iter()
            .map(|rel| {
                let loaded = self.loaded_fingerprint(rel.fingerprint());
                (loaded, rel.input_mutability())
            })
            .collect();
        self.gen_skeleton(program_planner.strata(), plan_graph)
    }

    /// How the engine being generated holds its strings.
    pub(crate) fn strings(&self) -> Strings {
        Strings::new(self.config.str_intern_enabled(), self.lite)
    }
}
