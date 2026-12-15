//! Inputs: each EDB's `(handle, collection)` pair inside the dataflow scope
//! and the handles the dataflow returns to its driver, as an [`Input`]; the
//! unit, the one-row collection a body without rows reads; and the `Inputs`
//! container of the loaders the driver feeds those handles through.

use flowlog_parser::Atom;
use flowlog_parser::Mutability;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use flowlog_planner::planner::StratumPlanner;
use flowlog_profiler::PlanGraph;
use flowlog_profiler::with_plan_graph;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::quote;

use crate::Codegen;
use crate::ident::unit_ident;
use crate::input_field_ident;
use crate::input_handle_ident;
use crate::relation_marker_ident;
use crate::ty::diff::weight_tokens;
use crate::ty::time::OuterTime;

/// Returns the `Inputs` container: one loader field per input, the
/// constructor that wraps each input session in its loader, and the
/// lifecycle methods, each forwarding to the loaders it applies to.
///
/// Each loader carries its relation's declared weight and the time of the
/// scope its input session is in: `time::Once` for a static input, which
/// the dataflow's own scope reads, `time::Epoch` for one that can change.
/// Every lifecycle method past the inline facts drives the loaders of one
/// kind. A static input is loaded once: the driver ends it with
/// `close_static` before the first advance. A dynamic input, append or
/// mutable, advances each epoch and closes with `close_dynamic` when the
/// driver quits; the epoch methods exist only when some input is dynamic,
/// since only a transaction driver calls them.
///
/// The constructor takes the input sessions, then the `peers`, `index`,
/// and `uses_ord` every loader is built with; a program without an input
/// has no loader to build, so its constructor takes nothing.
pub(super) fn gen_inputs_container(program: &Program) -> TokenStream {
    let mut fields = Vec::new();
    let mut parameters = Vec::new();
    let mut initializers = Vec::new();
    let mut inline = Vec::new();
    let mut advance = Vec::new();
    let mut flush = Vec::new();
    let mut close_static = Vec::new();
    let mut close_dynamic = Vec::new();
    for relation in program.edbs() {
        let marker = relation_marker_ident(relation.name());
        let field = input_field_ident(relation.name());
        let handle = input_handle_ident(relation.name());
        let mutability = relation.input_mutability();
        let time = OuterTime::from_mutability(mutability).time_tokens();
        let weight = weight_tokens(mutability);
        fields.push(quote! {
            pub #field: ::flowlog_runtime::io::input::Loader<#marker, #time, #weight>
        });
        parameters.push(quote! {
            #handle: ::flowlog_runtime::differential_dataflow::input::InputSession<#time, <#marker as ::flowlog_runtime::io::Relation>::Loaded, #weight>
        });
        initializers.push(quote! {
            #field: ::flowlog_runtime::io::input::Loader::new(#handle, peers, index, uses_ord)?
        });
        inline.push(quote! { self.#field.inline_facts(::flowlog_runtime::diff::Weight::one()); });
        match mutability {
            Mutability::Static => close_static.push(quote! { self.#field.close(); }),
            Mutability::Append | Mutability::Mutable => {
                advance.push(quote! { self.#field.advance_to(t); });
                flush.push(quote! { self.#field.flush(); });
                close_dynamic.push(quote! { self.#field.close(); });
            }
        }
    }

    // The epoch methods belong to the transaction driver, which exists only
    // when some input is dynamic; a single-run driver never calls them.
    let epoch = OuterTime::Epoch.time_tokens();
    let epoch_methods = (!advance.is_empty()).then(|| {
        quote! {
            pub fn advance_dynamic_to(&mut self, t: #epoch) { #(#advance)* }
            pub fn flush_dynamic(&mut self) { #(#flush)* }
            pub fn close_dynamic(&mut self) { #(#close_dynamic)* }
        }
    });

    let coordinates = program.has_inputs().then(|| {
        quote! {
            peers: usize,
            index: usize,
            uses_ord: bool,
        }
    });

    // Worker helpers need the whole set of differently typed loaders. A
    // container keeps their parameter lists independent of relation count,
    // at the cost of thin forwarding methods in generated code.
    quote! {
        pub(crate) struct Inputs {
            #(#fields,)*
        }

        impl Inputs {
            pub fn new(
                #(#parameters,)*
                #coordinates
            ) -> Result<Self, ::flowlog_runtime::RuntimeError> {
                Ok(Self { #(#initializers,)* })
            }

            pub fn apply_inline_all(&mut self) { #(#inline)* }
            pub fn close_static(&mut self) { #(#close_static)* }
            #epoch_methods
        }
    }
}

/// The inputs' fragments at one outer time, both inside the skeleton's
/// `dataflow`.
#[derive(Debug, Default)]
pub(crate) struct Input {
    /// Each EDB's `(handle, collection)` pair, holding the row its relation
    /// is loaded as at the weight of its declared mutability, read as a
    /// set so a repeated fact cannot raise a multiplicity. They call the
    /// `Input` trait, which the skeleton imports once for both scopes.
    /// Empty when no EDB is at the outer time.
    pub declarations: TokenStream,
    /// Each EDB's handle, in declaration order: the dataflow returns them
    /// to its driver, which feeds them through the `Inputs` container.
    pub handles: Vec<Ident>,
}

impl Codegen {
    /// Returns the fragments of the inputs at `outer_time`: the static
    /// inputs at `Once`, the inputs that can change at `Epoch`.
    pub(crate) fn gen_input(
        &mut self,
        outer_time: OuterTime,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Input {
        let edbs: Vec<&Relation> = self
            .program
            .edbs()
            .into_iter()
            .filter(|rel| OuterTime::from_mutability(rel.input_mutability()) == outer_time)
            .collect();
        if edbs.is_empty() {
            return Input::default();
        }

        with_plan_graph(plan_graph, |plan_graph| {
            plan_graph.update_input_block();
        });

        if self.lite {
            return self.gen_lite_input(&edbs);
        }

        let mut handles = Vec::with_capacity(edbs.len());
        let declarations = edbs.iter().map(|rel| {
            let handle = input_handle_ident(rel.name());
            handles.push(handle.clone());
            // The collection binding comes from the global ident map,
            // never re-derived from the name, so it always matches the
            // ident every downstream flow resolves via fingerprint.
            let coll = self.find_global_ident(self.loaded_fingerprint(rel.fingerprint()));

            with_plan_graph(plan_graph, |plan_graph| {
                plan_graph.input_edb_operator(rel.raw_name().to_string(), coll.to_string());
                plan_graph.input_dedup_operator(
                    rel.raw_name().to_string(),
                    coll.to_string(),
                    coll.to_string(),
                    rel.input_mutability(),
                );
            });

            let marker = relation_marker_ident(rel.name());
            let weight = weight_tokens(rel.input_mutability());

            quote! {
                let (#handle, #coll) = scope
                    .new_collection::<<#marker as ::flowlog_runtime::io::Relation>::Loaded, #weight>();
                let #coll = ::flowlog_runtime::operators::input_dedup(#coll);
            }
        });
        let declarations = quote! { #(#declarations)* };
        Input {
            declarations,
            handles,
        }
    }

    /// Returns the lite inputs of `edbs`: each one's collection, loaded
    /// from the staged rows its handle ident names, and bound as the
    /// dataflow's is. Every input's rows load before any input's inline
    /// facts, as the dataflow's loaders load them, so strings intern in the
    /// same order.
    fn gen_lite_input(&self, edbs: &[&Relation]) -> Input {
        let mut handles = Vec::with_capacity(edbs.len());
        let mut rows = Vec::with_capacity(edbs.len());
        let mut sets = Vec::with_capacity(edbs.len());
        for rel in edbs {
            let handle = input_handle_ident(rel.name());
            let coll = self.find_global_ident(self.loaded_fingerprint(rel.fingerprint()));
            let marker = relation_marker_ident(rel.name());
            rows.push(quote! {
                let #coll = ::flowlog_runtime::lite::input::<#marker, _>(#handle)
                    .expect("failed to load staged rows");
            });
            sets.push(quote! {
                let #coll = ::flowlog_runtime::lite::dedup(
                    ::flowlog_runtime::lite::with_facts::<#marker>(#coll),
                );
            });
            handles.push(handle);
        }
        Input {
            declarations: quote! { #(#rows)* #(#sets)* },
            handles,
        }
    }

    /// Returns the unit's binding when a stratum of `strata` reads it. Like
    /// an input's, the unit's ident, types, and mutability are recorded by
    /// fingerprint, and its node joins the profiler's input block, after
    /// the inputs' nodes.
    pub(crate) fn gen_unit(
        &mut self,
        strata: &[StratumPlanner],
        plan_graph: &mut Option<PlanGraph>,
    ) -> Option<TokenStream> {
        if !strata.iter().any(StratumPlanner::reads_unit) {
            return None;
        }
        let fp = Atom::unit_fingerprint();
        let unit = unit_ident();
        self.global_fp_to_ident.insert(fp, unit.clone());
        self.global_fp_to_type.insert(fp, (Vec::new(), Vec::new()));
        self.global_fp_to_mutability.insert(fp, Mutability::Static);

        with_plan_graph(plan_graph, |plan_graph| {
            plan_graph.update_input_block();
            plan_graph.input_edb_operator(self.display_name(fp), unit.to_string());
        });

        Some(quote! { let #unit = ::flowlog_runtime::operators::unit(scope); })
    }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;
    use crate::test_harness::rendered;

    /// Renders the `Inputs` container of `source`'s program.
    fn generate(source: &str) -> String {
        rendered(gen_inputs_container(&program(source)))
    }

    /// A static input declared between two that can change.
    const MIXED: &str = ".decl C(x: int32) mutable\n.input C\n.decl B(x: int32)\n.input B\n.decl A(x: int32) append\n.input A\n.output A\n.output B\n.output C\n";

    /// Each collection carries its relation's declared weight, is read as a
    /// set, and is declared in the scope of its outer time: a static input
    /// in the dataflow's own, one that can change in the `Epoch` scope.
    // Cases: mutability, outer time, weight.
    #[rstest]
    #[case::static_input("", OuterTime::Once, quote! { ::flowlog_runtime::diff::Static })]
    #[case::append_input(" append", OuterTime::Epoch, quote! { ::flowlog_runtime::diff::Append })]
    #[case::mutable_input(" mutable", OuterTime::Epoch, quote! { ::flowlog_runtime::diff::Mutable })]
    fn an_input_declares_a_set_collection_at_its_weight(
        #[case] mutability: &str,
        #[case] outer_time: OuterTime,
        #[case] weight: TokenStream,
    ) {
        let mut codegen = codegen(&format!(
            ".decl A(x: int32){mutability}\n.input A\n.output A\n"
        ));
        let expected = quote! {
            let (ha, rel_0_a) = scope
                .new_collection::<<Rela as ::flowlog_runtime::io::Relation>::Loaded, #weight>();
            let rel_0_a = ::flowlog_runtime::operators::input_dedup(rel_0_a);
        };
        assert_eq!(
            codegen
                .gen_input(outer_time, &mut None)
                .declarations
                .to_string(),
            expected.to_string()
        );
    }

    /// `A` is loaded and derived, so what is loaded is not all of `A` and
    /// binds apart from it; `B`, which no rule derives, binds as itself.
    #[test]
    fn an_input_that_rules_add_to_binds_as_its_incomplete_binding() {
        let mut codegen = codegen(
            ".decl A(x: int32)\n.input A\n.output A\n\
             .decl B(x: int32)\n.input B\nA(x) :- B(x).\n",
        );
        let weight = quote! { ::flowlog_runtime::diff::Static };
        let expected = quote! {
            let (ha, rel_0_a_input) = scope
                .new_collection::<<Rela as ::flowlog_runtime::io::Relation>::Loaded, #weight>();
            let rel_0_a_input = ::flowlog_runtime::operators::input_dedup(rel_0_a_input);
            let (hb, rel_1_b) = scope
                .new_collection::<<Relb as ::flowlog_runtime::io::Relation>::Loaded, #weight>();
            let rel_1_b = ::flowlog_runtime::operators::input_dedup(rel_1_b);
        };
        assert_eq!(
            codegen
                .gen_input(OuterTime::Once, &mut None)
                .declarations
                .to_string(),
            expected.to_string()
        );
    }

    /// A lite input loads its handle's staged rows, then its inline facts,
    /// as a set, under the dataflow's binding: `A`, which rules add to,
    /// binds apart from it.
    #[test]
    fn a_lite_input_loads_its_staged_rows_under_its_binding() {
        let mut codegen = codegen(
            ".decl A(x: int32)\n.input A\n.output A\n\
             .decl B(x: int32)\n.input B\nA(x) :- B(x).\n",
        );
        codegen.lite = true;
        let expected = quote! {
            let rel_0_a_input = ::flowlog_runtime::lite::input::<Rela, _>(ha)
                .expect("failed to load staged rows");
            let rel_1_b = ::flowlog_runtime::lite::input::<Relb, _>(hb)
                .expect("failed to load staged rows");
            let rel_0_a_input = ::flowlog_runtime::lite::dedup(
                ::flowlog_runtime::lite::with_facts::<Rela>(rel_0_a_input),
            );
            let rel_1_b = ::flowlog_runtime::lite::dedup(
                ::flowlog_runtime::lite::with_facts::<Relb>(rel_1_b),
            );
        };
        assert_eq!(
            codegen
                .gen_input(OuterTime::Once, &mut None)
                .declarations
                .to_string(),
            expected.to_string()
        );
    }

    // Cases: program.
    #[rstest]
    #[case::no_input("")]
    #[case::static_input(".decl A(x: int32)\n.input A\n.output A\n")]
    fn no_input_at_the_outer_time_declares_nothing(#[case] source: &str) {
        let input = codegen(source).gen_input(OuterTime::Epoch, &mut None);
        assert!(input.declarations.is_empty());
        assert!(input.handles.is_empty());
    }

    // Cases: program, outer time, handles.
    #[rstest]
    #[case::one_input(".decl A(x: int32)\n.input A\n.output A", OuterTime::Once, &["ha"])]
    #[case::two_inputs(".decl B(x: int32)\n.input B\n.decl A(x: int32)\n.input A\n.output A\n.output B", OuterTime::Once, &["hb", "ha"])]
    #[case::static_of_mixed(MIXED, OuterTime::Once, &["hb"])]
    #[case::changing_of_mixed(MIXED, OuterTime::Epoch, &["hc", "ha"])]
    fn the_handles_are_every_input_at_the_outer_time_in_declaration_order(
        #[case] source: &str,
        #[case] outer_time: OuterTime,
        #[case] expected: &[&str],
    ) {
        let handles = codegen(source).gen_input(outer_time, &mut None).handles;
        let handles: Vec<String> = handles.iter().map(ToString::to_string).collect();
        assert_eq!(handles, expected);
    }

    /// A loader and its session carry the relation's declared weight and
    /// its outer time.
    // Cases: mutability, time, weight.
    #[rstest]
    #[case::undeclared(
        "",
        quote! { ::flowlog_runtime::time::Once },
        quote! { ::flowlog_runtime::diff::Static },
    )]
    #[case::static_input(
        " static",
        quote! { ::flowlog_runtime::time::Once },
        quote! { ::flowlog_runtime::diff::Static },
    )]
    #[case::append_input(
        " append",
        quote! { ::flowlog_runtime::time::Epoch },
        quote! { ::flowlog_runtime::diff::Append },
    )]
    #[case::mutable_input(
        " mutable",
        quote! { ::flowlog_runtime::time::Epoch },
        quote! { ::flowlog_runtime::diff::Mutable },
    )]
    fn input_fields_bind_runtime_loaders_to_their_sessions(
        #[case] mutability: &str,
        #[case] time: TokenStream,
        #[case] weight: TokenStream,
    ) {
        let generated = generate(&format!(
            ".decl Edge(id: int32){mutability}\n.input Edge\n.output Edge\n"
        ));
        for expected in [
            quote! { pub in_edge: ::flowlog_runtime::io::input::Loader<Reledge, #time, #weight> },
            quote! { hedge: ::flowlog_runtime::differential_dataflow::input::InputSession<#time, <Reledge as ::flowlog_runtime::io::Relation>::Loaded, #weight> },
            quote! { in_edge: ::flowlog_runtime::io::input::Loader::new(hedge, peers, index, uses_ord)? },
        ] {
            assert!(generated.contains(&expected.to_string()), "{generated}");
        }
    }

    /// Inline facts reach every input; the epoch methods and `close_dynamic`
    /// reach the append and mutable ones, and `close_static` only the
    /// static ones.
    #[test]
    fn lifecycle_methods_forward_to_the_inputs_of_their_mutability() {
        let generated = generate(
            r#"
            .decl Edge(id: int32) mutable
            .input Edge
            .decl Seen(id: int32) append
            .input Seen
            .decl Node(name: string)
            .input Node
            .decl Out(id: int32)
            Out(x) :- Edge(x), Seen(x), Node("a").
            .output Out
            "#,
        );
        for expected in [
            quote! {
                pub fn apply_inline_all(&mut self) {
                    self.in_edge.inline_facts(::flowlog_runtime::diff::Weight::one());
                    self.in_seen.inline_facts(::flowlog_runtime::diff::Weight::one());
                    self.in_node.inline_facts(::flowlog_runtime::diff::Weight::one());
                }
            },
            quote! {
                pub fn advance_dynamic_to(&mut self, t: ::flowlog_runtime::time::Epoch) {
                    self.in_edge.advance_to(t);
                    self.in_seen.advance_to(t);
                }
            },
            quote! {
                pub fn flush_dynamic(&mut self) {
                    self.in_edge.flush();
                    self.in_seen.flush();
                }
            },
            quote! {
                pub fn close_static(&mut self) {
                    self.in_node.close();
                }
            },
            quote! {
                pub fn close_dynamic(&mut self) {
                    self.in_edge.close();
                    self.in_seen.close();
                }
            },
        ] {
            assert!(generated.contains(&expected.to_string()), "{generated}");
        }
    }

    #[test]
    fn no_inputs_generate_an_empty_container_with_no_op_lifecycle_methods() {
        let generated = generate(".decl Z(x: int32)\n.output Z");
        for expected in [
            quote! { pub(crate) struct Inputs {} },
            quote! { Ok(Self {}) },
            quote! { pub fn apply_inline_all(&mut self) {} },
            quote! { pub fn close_static(&mut self) {} },
        ] {
            assert!(generated.contains(&expected.to_string()), "{generated}");
        }
    }

    /// Only a loader reads `peers`, `index`, and `uses_ord`, so a program
    /// without an input gets a constructor that takes none of them.
    // Cases: program, constructor.
    #[rstest]
    #[case::one_input(
        ".decl A(x: int32)\n.input A\n.output A\n",
        quote! {
            pub fn new(
                ha: ::flowlog_runtime::differential_dataflow::input::InputSession<::flowlog_runtime::time::Once, <Rela as ::flowlog_runtime::io::Relation>::Loaded, ::flowlog_runtime::diff::Static>,
                peers: usize,
                index: usize,
                uses_ord: bool,
            ) -> Result<Self, ::flowlog_runtime::RuntimeError>
        },
    )]
    #[case::no_input(
        ".decl A(x: int32)\n.output A\n",
        quote! { pub fn new() -> Result<Self, ::flowlog_runtime::RuntimeError> },
    )]
    fn the_constructor_takes_worker_coordinates_only_with_an_input(
        #[case] source: &str,
        #[case] constructor: TokenStream,
    ) {
        let generated = generate(source);
        assert!(generated.contains(&constructor.to_string()), "{generated}");
    }

    /// A single-run driver never advances or closes a dynamic input, so a
    /// program without one gets no epoch methods to leave unused.
    #[test]
    fn a_program_without_a_dynamic_input_has_no_epoch_methods() {
        let generated = generate(
            ".decl Node(name: string)\n.input Node\n.decl Out(name: string)\nOut(x) :- Node(x).\n.output Out\n",
        );
        assert!(generated.contains("fn close_static"), "{generated}");
        for absent in ["advance_dynamic_to", "flush_dynamic", "close_dynamic"] {
            assert!(!generated.contains(absent), "{generated}");
        }
    }
}
