//! A non-recursive stratum, its static part and its non-static part
//! apart: a part's prelude, then each of its relations' bindings, the
//! union of the relation's rule results with its earlier binding, merged
//! by its lattice column or its choice domain when it has one, outside any
//! loop, and mapped into the relation's own layout right where it
//! collapses.

use std::sync::Arc;

use flowlog_parser::Mutability;
use flowlog_planner::planner::RelationBinding;
use flowlog_planner::planner::StratumPlanner;
use flowlog_profiler::PlanGraph;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;

impl Codegen {
    /// Returns the static part of the non-recursive `stratum`: its static
    /// prelude, then the binding of every relation it leaves static.
    pub(super) fn gen_static_non_recursive(
        &mut self,
        stratum: &StratumPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let steps = stratum.non_recursive_static_transformations();
        let prelude = self.gen_prelude(stratum, steps, plan_graph)?;
        let bindings = self.gen_bindings(&stratum.static_relation_bindings(), plan_graph)?;
        Ok(quote! { #(#prelude)* #(#bindings)* })
    }

    /// Returns the non-static part of the non-recursive `stratum`: its
    /// non-static prelude, then the binding of every relation it leaves
    /// non-static.
    pub(super) fn gen_non_static_non_recursive(
        &mut self,
        stratum: &StratumPlanner,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<TokenStream, CodegenError> {
        let steps = stratum.non_recursive_non_static_transformations();
        let prelude = self.gen_prelude(stratum, steps, plan_graph)?;
        let bindings = self.gen_bindings(&stratum.non_static_relation_bindings(), plan_graph)?;
        Ok(quote! { #(#prelude)* #(#bindings)* })
    }

    /// Returns each of `bindings` outside any loop. The plan selects a
    /// binding's earlier seed and operation; each input keeps its recorded
    /// weight until the union lifts it.
    fn gen_bindings(
        &mut self,
        bindings: &[&RelationBinding],
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Vec<TokenStream>, CodegenError> {
        let mut flows = Vec::new();
        for binding in bindings {
            self.record_collapse_type(binding.output().fingerprint(), binding.collapse())?;
            // Rebinding must retain earlier inputs and results, at their
            // original weight until the union lifts them.
            let parts: Vec<(Ident, Mutability)> = binding
                .input_seed()
                .into_iter()
                .chain(binding.input_contributors().iter().map(Arc::as_ref))
                .map(|input| {
                    (
                        self.find_global_ident(input.fingerprint()),
                        input.mutability(),
                    )
                })
                .collect();
            let collapse_ident = self.find_global_ident(binding.collapse().fingerprint());
            let rows = self.gen_relation_binding(
                &parts,
                binding,
                &collapse_ident,
                /*recursive*/ false,
                plan_graph,
            )?;
            let export = self.gen_binding_export(binding, plan_graph)?;
            let output = binding.output();
            self.global_fp_to_mutability
                .insert(output.fingerprint(), output.mutability());
            flows.push(quote! {
                let #collapse_ident = #rows;
                #export
            });
        }
        Ok(flows)
    }
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use flowlog_parser::DataType;
    use flowlog_planner::planner::ArithmeticArgument;
    use flowlog_planner::planner::Constraints;
    use flowlog_planner::planner::FactorArgument;
    use flowlog_planner::planner::ProgramPlanner;
    use flowlog_planner::planner::TransformationArgument;
    use flowlog_planner::planner::TransformationFlow;

    use super::*;
    use crate::test_harness::codegen;

    /// Binding mutation belongs to the planner, so an existing reversed
    /// projection supplies the collapse while the export restores its input.
    #[test]
    fn a_nonrecursive_binding_registers_its_collapse_before_export() {
        let mut codegen = codegen(
            ".decl R(n:int32,label:symbol,amount:int64)\n.input R\n\
             .decl S(amount:int64,label:symbol,n:int32)\n.printsize S\n\
             S(amount,label,n) :- R(n,label,amount).",
        );
        let plan = ProgramPlanner::from_program_with_original_layouts(&codegen.program, &mut None)
            .unwrap();
        let relation = compute_fp("r");
        let projection = plan
            .strata()
            .iter()
            .flat_map(StratumPlanner::non_recursive_static_transformations)
            .find(|step| step.unary_input().fingerprint() == relation)
            .unwrap();
        let collapse = Arc::clone(projection.output());
        let binding = RelationBinding::Dedup {
            input_seed: None,
            input_contributors: vec![Arc::clone(&collapse)],
            collapse: Arc::clone(&collapse),
            flow: TransformationFlow::KVToKV {
                key: Arc::new(Vec::new()),
                value: Arc::new(
                    [2, 1, 0]
                        .into_iter()
                        .map(|index| ArithmeticArgument {
                            init: FactorArgument::Var(TransformationArgument::KV((false, index))),
                            rest: Vec::new(),
                        })
                        .collect(),
                ),
                constraints: Constraints::new(Vec::new(), Vec::new()),
                compares: Vec::new(),
            },
            output: Arc::clone(projection.unary_input()),
        };

        codegen.gen_bindings(&[&binding], &mut None).unwrap();

        assert_eq!(
            codegen.find_global_type(collapse.fingerprint()).unwrap(),
            &(
                Vec::new(),
                vec![DataType::Int64, DataType::String, DataType::Int32]
            ),
        );
        assert_eq!(
            codegen.find_global_type(relation).unwrap(),
            &(
                Vec::new(),
                vec![DataType::Int32, DataType::String, DataType::Int64]
            ),
        );
    }
}
