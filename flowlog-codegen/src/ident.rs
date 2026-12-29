//! Ident lookup for relation fingerprints.
//!
//! "Global" idents are stable across strata (one entry per EDB/IDB and
//! one per incomplete binding of one, below), while "local" idents belong to
//! a recursion scope: collections that entered the scope get a fresh
//! binding inside it.
//!
//! Global binding idents are *synthetic*: `rel_<N>_<name>`, where `<N>` is
//! the relation's declaration index. The `rel_<N>` prefix alone makes the
//! ident unique and keyword-proof no matter what the relation is called:
//! a relation may be named `type`, `crate_`, or anything else the grammar
//! accepts, with no escaping or collision handling. The name suffix is
//! purely cosmetic, kept (after sanitization) so generated code stays
//! greppable against the source program.
//!
//! That ident binds all of the relation's rows. A relation that is loaded
//! and derived, or derived by more than one stratum, holds part of its
//! rows after each binding but the last; such an incomplete binding has a
//! fingerprint of its own, and binds as the relation's ident with `_input`
//! or `_stratum_<index>` appended, for what is loaded and for what the
//! stratum at that index leaves.
//!
//! An intermediate collection, one no relation declares, binds as
//! `t_<fp>` ([`intermediate_ident`]), and the unit, the one-row collection
//! a body without rows reads, as `unit` ([`unit_ident`]).
//!
//! Human-facing output (profiler labels, diagnostics) never shows a
//! relation's binding ident; it goes through [`Codegen::display_name`],
//! which resolves the fingerprint, an incomplete binding's too, back to the
//! declaration and uses the user's original spelling
//! ([`Relation::raw_name`]).
//!
//! [`Relation::raw_name`]: flowlog_parser::Relation::raw_name

use std::collections::HashMap;

use flowlog_parser::Atom;
use flowlog_planner::planner::ProgramPlanner;
use proc_macro2::Ident;
use quote::format_ident;

use crate::Codegen;

// =============================================================================
// Naming scheme
// =============================================================================

/// Returns the synthetic binding ident for the `index`-th declared relation.
///
/// The name suffix is sanitized to ASCII alphanumerics and underscores: the
/// inliner's middle-dot separator, U+00B7, and any other exotic character
/// become `_`. Lossy sanitization is harmless: uniqueness comes from
/// `index`, never from the suffix.
fn binding_ident(index: usize, name: &str) -> Ident {
    let sanitized: String = name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    format_ident!("rel_{}_{}", index, sanitized)
}

/// Returns the binding ident of the intermediate collection `fp`.
pub(crate) fn intermediate_ident(fp: u64) -> Ident {
    format_ident!("t_{}", fp)
}

/// Returns the binding ident of the unit. No other binding in the dataflow
/// scope can take it: each one either derives from a relation's (`rel_`) or
/// an intermediate's (`t_`) ident with a prefix or suffix, or is a fixed
/// name other than `unit`.
pub(crate) fn unit_ident() -> Ident {
    format_ident!("unit")
}

/// Returns the ident `<collection>_arr` of the arrangement of the keyed
/// collection bound as `collection`. The plan graph names the arrangement
/// by it too: a step that reads the arrangement links to the step that
/// built it by this name, and silently loses the edge under any other.
pub(crate) fn arrangement_ident(collection: &Ident) -> Ident {
    format_ident!("{collection}_arr")
}

/// The binding that gives references to an entered arrangement its identity.
pub(crate) fn index_ident(entered: &Ident) -> Ident {
    format_ident!("{entered}_index")
}

/// Returns the ident of the input `name`'s handle, `h<name>`: the input
/// session the dataflow returns and the `Inputs` constructor takes.
pub fn input_handle_ident(name: &str) -> Ident {
    format_ident!("h{}", name)
}

/// Returns the `Inputs` field `in_<name>` that holds the input `name`'s
/// loader. The prefix keeps a relation named like a Rust keyword a valid
/// field.
pub fn input_field_ident(name: &str) -> Ident {
    format_ident!("in_{}", name)
}

/// Returns the marker type `Rel<name>` that implements the runtime
/// `Relation` for `name`.
pub fn relation_marker_ident(name: &str) -> Ident {
    format_ident!("Rel{}", name)
}

/// Returns the ident `emitter_<name>` of the output `name`'s emitter, the
/// shared collector the host reads the output from.
pub fn output_emitter_ident(name: &str) -> Ident {
    format_ident!("emitter_{}", name)
}

/// Returns the ident `local_emitter_<name>` of the worker-local half of the
/// output `name`'s emitter (the runtime's `Worker`), which the inspectors
/// record into.
pub(crate) fn local_emitter_ident(name: &str) -> Ident {
    format_ident!("local_emitter_{}", name)
}

// =============================================================================
// Global idents
// =============================================================================

impl Codegen {
    /// Seeds the global `fingerprint -> binding ident` map from every
    /// declared relation (EDB + IDB). Declaration order makes `<N>`
    /// deterministic, keeping generated code stable across runs.
    pub(super) fn seed_global_idents(&mut self) {
        self.global_fp_to_ident = self
            .program
            .relations()
            .iter()
            .enumerate()
            .map(|(index, rel)| (rel.fingerprint(), binding_ident(index, rel.name())))
            .collect();
    }

    /// Records each incomplete binding `program_planner` plans: its relation
    /// and its binding ident (see the module docs). Requires the relations'
    /// idents seeded.
    pub(super) fn seed_incomplete_bindings(&mut self, program_planner: &ProgramPlanner) {
        self.incomplete_fp_to_relation.clear();
        self.incomplete_inputs.clear();
        for rel in self.program.edbs() {
            let relation = rel.fingerprint();
            let loaded = program_planner.input_fingerprint(relation);
            if let Some(incomplete) = loaded.filter(|&loaded| loaded != relation) {
                let ident = format_ident!("{}_input", self.find_global_ident(relation));
                self.global_fp_to_ident.insert(incomplete, ident);
                self.incomplete_fp_to_relation.insert(incomplete, relation);
                self.incomplete_inputs.insert(relation, incomplete);
            }
        }
        let strata = program_planner.strata().iter().enumerate();
        for (index, stratum) in strata {
            for (relation, binding) in stratum.incomplete_relation_bindings() {
                let incomplete = binding.output().fingerprint();
                let ident = format_ident!("{}_stratum_{}", self.find_global_ident(relation), index);
                self.global_fp_to_ident.insert(incomplete, ident);
                self.incomplete_fp_to_relation.insert(incomplete, relation);
            }
        }
    }

    /// Returns the fingerprint of the collection the input `relation` is
    /// loaded as: an incomplete binding's when rules add to what is loaded,
    /// and the relation's own otherwise.
    #[must_use]
    pub(super) fn loaded_fingerprint(&self, relation: u64) -> u64 {
        self.incomplete_inputs
            .get(&relation)
            .copied()
            .unwrap_or(relation)
    }

    /// Returns the relation that a binding leaving its rows under `output`
    /// binds: an incomplete binding's relation, and otherwise `output`, a
    /// relation's own fingerprint.
    #[must_use]
    pub(super) fn bound_relation(&self, output: u64) -> u64 {
        self.incomplete_fp_to_relation
            .get(&output)
            .copied()
            .unwrap_or(output)
    }

    /// Returns the global ident of fingerprint `fp`: its relation's binding,
    /// an incomplete binding's, or [`intermediate_ident`] for a collection no
    /// relation declares.
    pub(super) fn find_global_ident(&self, fp: u64) -> Ident {
        self.global_fp_to_ident
            .get(&fp)
            .cloned()
            .unwrap_or_else(|| intermediate_ident(fp))
    }

    /// Returns the ident that collection `fp` enters a nested scope as, a
    /// loop or an incremental engine's `Epoch` scope: its arrangement when
    /// the outer cache holds one, so the scope never rebuilds it, and its
    /// rows otherwise.
    ///
    /// One ident serves every reader in the scope, because a collection
    /// read from outside its scope has one binding they read. A relation
    /// has only rows: its binding's output is its collapse, never keyed.
    /// A keyed collection has rows too, but only maps read them, and a map
    /// is in the scope of what it reads.
    #[must_use]
    pub(super) fn find_entering_ident(&self, fp: u64) -> Ident {
        self.outer_fp_to_arrangement
            .get(&fp)
            .cloned()
            .unwrap_or_else(|| self.find_global_ident(fp))
    }
}

// =============================================================================
// Local idents
// =============================================================================

/// Returns the ident of fingerprint `fp` in a scope whose bindings are
/// `local_fp_to_ident`: its entry there, or [`intermediate_ident`] for a
/// collection the scope does not rebind.
pub(crate) fn find_local_ident(local_fp_to_ident: &HashMap<u64, Ident>, fp: u64) -> Ident {
    local_fp_to_ident
        .get(&fp)
        .cloned()
        .unwrap_or_else(|| intermediate_ident(fp))
}

// =============================================================================
// Display names
// =============================================================================

impl Codegen {
    /// Returns the human-facing name of fingerprint `fp` (profiler labels,
    /// diagnostics): the declared relation's original spelling
    /// ([`Relation::raw_name`](flowlog_parser::Relation::raw_name)), for
    /// each of its incomplete bindings as for all of its rows, the unit's
    /// name ([`Atom::UNIT_NAME`]), or the binding ident's text for an
    /// intermediate collection.
    pub(super) fn display_name(&self, fp: u64) -> String {
        if fp == Atom::unit_fingerprint() {
            return Atom::UNIT_NAME.to_string();
        }
        self.program
            .relation_by_fingerprint(self.bound_relation(fp))
            .map(|rel| rel.raw_name().to_string())
            .unwrap_or_else(|| self.find_global_ident(fp).to_string())
    }
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use quote::quote;
    use syn::Block;
    use syn::parse2;

    use super::*;
    use crate::test_harness::codegen;

    /// Keyword-named relations get ordinary, valid bindings: the `rel_<N>`
    /// prefix means no name can produce a keyword ident.
    #[test]
    fn keyword_names_are_harmless() {
        for (i, kw) in ["type", "match", "crate", "self", "Self", "super"]
            .iter()
            .enumerate()
        {
            let id = binding_ident(i, kw);
            let ts = quote! { { let #id = 1; let _ = #id; } };
            parse2::<Block>(ts).unwrap_or_else(|e| {
                panic!("keyword {kw:?} -> `{id}` is not a usable binding: {e}")
            });
        }
        assert_eq!(binding_ident(0, "type").to_string(), "rel_0_type");
    }

    /// Uniqueness comes from the index alone: even *identical* names get
    /// distinct bindings, so the colliding pairs of per-name escaping
    /// (`crate` vs `crate_`) are trivially safe.
    #[test]
    fn identical_names_distinct_by_index() {
        assert_ne!(
            binding_ident(3, "edge").to_string(),
            binding_ident(4, "edge").to_string()
        );
        assert_eq!(binding_ident(1, "crate_").to_string(), "rel_1_crate_");
    }

    /// Non-ASCII characters (the inliner's U+00B7 separator) sanitize to `_`,
    /// keeping generated code ASCII.
    #[test]
    fn inliner_separator_is_sanitized() {
        assert_eq!(
            binding_ident(2, "c\u{b7}holdsat").to_string(),
            "rel_2_c_holdsat"
        );
    }

    /// A scope's own binding wins; a collection it does not rebind keeps its
    /// intermediate ident.
    #[test]
    fn a_local_lookup_falls_back_to_the_intermediate_ident() {
        let local = HashMap::from([(7, format_ident!("in_rel_0_edge"))]);
        assert_eq!(find_local_ident(&local, 7).to_string(), "in_rel_0_edge");
        assert_eq!(find_local_ident(&local, 8).to_string(), "t_8");
    }

    /// A relation displays as its source spelling, never its binding; an
    /// intermediate collection displays as its ident.
    #[test]
    fn display_names_use_the_source_spelling_of_a_relation() {
        let codegen = codegen(".decl Edge(x: int32)\n.input Edge\n.output Edge\n");
        let edge = codegen.program.relations()[0].fingerprint();

        assert_eq!(codegen.find_global_ident(edge).to_string(), "rel_0_edge");
        assert_eq!(codegen.display_name(edge), "Edge");
        assert_eq!(codegen.display_name(9), "t_9");
    }

    /// The unit displays as its name, which no declared relation's can be,
    /// not as its binding ident.
    #[test]
    fn the_unit_displays_as_its_name() {
        let codegen = codegen(".decl Edge(x: int32)\n.input Edge\n.output Edge\n");

        assert_eq!(codegen.display_name(Atom::unit_fingerprint()), "@unit");
    }

    /// Returns a code generator over a program that binds `R` three
    /// times, then the fingerprint `R` is loaded as and the one its first
    /// stratum leaves it under. `Aux` holds `R`'s second rule back to a
    /// second stratum, which leaves all of `R`.
    fn bound_three_times() -> (Codegen, u64, u64) {
        let codegen = codegen(
            ".decl E(x: int32)\n.input E\n\
             .decl Aux(x: int32)\n\
             .decl R(x: int32)\n.input R\n.output R\n\
             Aux(x) :- E(x).\nR(x) :- E(x).\nR(x) :- Aux(x).\n",
        );
        let plan = ProgramPlanner::from_program(&codegen.program, &mut None).expect("plans");
        let r = compute_fp("r");
        let loaded = plan.input_fingerprint(r).expect("R is loaded");
        let left = plan.strata()[0].relation_bindings()[&r].output();
        (codegen, loaded, left.fingerprint())
    }

    #[test]
    fn an_incomplete_binding_binds_as_its_relations_ident_with_its_source_appended() {
        let (codegen, loaded, left) = bound_three_times();
        let idents = [loaded, left, compute_fp("r")].map(|fp| codegen.find_global_ident(fp));

        assert_eq!(
            idents.map(|ident| ident.to_string()),
            ["rel_2_r_input", "rel_2_r_stratum_0", "rel_2_r"]
        );
    }

    #[test]
    fn an_incomplete_binding_displays_as_its_relation() {
        let (codegen, loaded, left) = bound_three_times();

        assert_eq!(codegen.display_name(loaded), "R");
        assert_eq!(codegen.display_name(left), "R");
    }

    /// `R` has rules and `E` has none, so its plan loads `R` as an incomplete
    /// binding and `E` as itself.
    #[test]
    fn an_input_resolves_to_the_fingerprint_its_plan_loads_it_as() {
        let (codegen, loaded, _) = bound_three_times();
        let (r, e) = (compute_fp("r"), compute_fp("e"));

        assert_eq!(
            [r, e].map(|relation| codegen.loaded_fingerprint(relation)),
            [loaded, e]
        );
    }

    #[test]
    fn each_binding_of_a_relation_resolves_to_that_relation() {
        let (codegen, loaded, left) = bound_three_times();
        let r = compute_fp("r");

        assert_eq!(
            [loaded, left, r].map(|fp| codegen.bound_relation(fp)),
            [r, r, r]
        );
    }
}
