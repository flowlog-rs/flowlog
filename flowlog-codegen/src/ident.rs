//! Ident lookup for relation fingerprints.
//!
//! "Global" idents are stable across strata (one entry per EDB/IDB), while
//! "local" idents belong to a recursion scope: collections that entered
//! the scope get a fresh binding inside it.
//!
//! Global binding idents are *synthetic*: `rel_<N>_<name>`, where `<N>` is
//! the relation's declaration index. The `rel_<N>` prefix alone makes the
//! ident unique and keyword-proof no matter what the relation is called:
//! a relation may be named `type`, `crate_`, or anything else the grammar
//! accepts, with no escaping or collision handling. The name suffix is
//! purely cosmetic, kept (after sanitization) so generated code stays
//! greppable against the source program.
//!
//! An intermediate collection, one no relation declares, binds as
//! `t_<fp>` ([`intermediate_ident`]), and the unit, the one-row collection
//! a body without rows reads, as `unit` ([`unit_ident`]).
//!
//! Human-facing output (profiler labels, diagnostics) never shows a
//! relation's binding ident; it goes through [`Codegen::display_name`],
//! which resolves the fingerprint back to the declaration and uses the
//! user's original spelling ([`Relation::raw_name`]).
//!
//! [`Relation::raw_name`]: flowlog_parser::Relation::raw_name

use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_parser::Atom;
use flowlog_planner::planner::Transformation;
use proc_macro2::Ident;
use quote::format_ident;

use crate::Codegen;

/// The representations read by transformations within a nested scope.
pub(super) struct ScopeReaders {
    rows: HashSet<u64>,
    arrangements: HashSet<u64>,
}

impl ScopeReaders {
    pub(super) fn from_steps<'a>(steps: impl IntoIterator<Item = &'a Transformation>) -> Self {
        let mut readers = Self {
            rows: HashSet::new(),
            arrangements: HashSet::new(),
        };
        for step in steps {
            let inputs = if step.is_map() {
                &mut readers.rows
            } else {
                &mut readers.arrangements
            };
            inputs.extend(step.input_fingerprints());
        }
        readers
    }
}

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

    /// Returns the global ident of fingerprint `fp`: its relation's binding,
    /// or [`intermediate_ident`] for a collection no relation declares.
    pub(super) fn find_global_ident(&self, fp: u64) -> Ident {
        self.global_fp_to_ident
            .get(&fp)
            .cloned()
            .unwrap_or_else(|| intermediate_ident(fp))
    }

    /// Returns the row and arrangement bindings read in the nested scope.
    /// A collection without an arrangement enters as rows, including binding
    /// seeds and contributors that transformations do not read.
    pub(super) fn entering_sources(
        &self,
        fp: u64,
        readers: &ScopeReaders,
    ) -> (Option<Ident>, Option<&Ident>) {
        let available = self.outer_fp_to_arrangement.get(&fp);
        let rows =
            (available.is_none() || readers.rows.contains(&fp)).then(|| self.find_global_ident(fp));
        let arrangement = available.filter(|_| readers.arrangements.contains(&fp));
        (rows, arrangement)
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
    /// ([`Relation::raw_name`](flowlog_parser::Relation::raw_name)), the
    /// unit's name ([`Atom::UNIT_NAME`]), or the binding ident's text for
    /// an intermediate collection.
    pub(super) fn display_name(&self, fp: u64) -> String {
        if fp == Atom::unit_fingerprint() {
            return Atom::UNIT_NAME.to_string();
        }
        self.program
            .relation_by_fingerprint(fp)
            .map(|rel| rel.raw_name().to_string())
            .unwrap_or_else(|| self.find_global_ident(fp).to_string())
    }
}

#[cfg(test)]
mod tests {
    use quote::quote;
    use syn::Block;
    use syn::parse2;

    use super::*;

    #[test]
    fn mixed_readers_enter_both_the_rows_and_the_arrangement() {
        let mut codegen = crate::test_harness::codegen(".decl R(a:int32)\n.input R\n.output R\n");
        let fingerprint = 42;
        let collection = intermediate_ident(fingerprint);
        let arrangement = arrangement_ident(&collection);
        codegen
            .outer_fp_to_arrangement
            .insert(fingerprint, arrangement.clone());
        let readers = ScopeReaders {
            rows: HashSet::from([fingerprint]),
            arrangements: HashSet::from([fingerprint]),
        };

        assert_eq!(
            codegen.entering_sources(fingerprint, &readers),
            (Some(collection), Some(&arrangement)),
        );
    }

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
}
