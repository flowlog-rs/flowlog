//! Partition descriptors emitted after the planner fixes physical layouts.

use flowlog_planner::planner::Partitioning;
use proc_macro2::TokenStream;
use quote::quote;
use syn::Index;

use crate::tuple_tokens;

/// Returns the planned route, or a full-key exchange for an absent route.
pub(crate) fn partition_tokens(partition: Option<&Partitioning>) -> TokenStream {
    let (hash, local) = match partition {
        Some(partition) => (projected_hash(partition.key_positions()), partition.local()),
        None => (
            quote! {
                |key| ::flowlog_runtime::differential_dataflow::hashable::Hashable::hashed(key)
            },
            false,
        ),
    };
    quote! { ::flowlog_runtime::operators::Partition::new(#hash, #local) }
}

/// Returns a hash closure borrowing physical fields in the supplied order.
fn projected_hash(positions: &[usize]) -> TokenStream {
    let fields = positions.iter().map(|&position| {
        let field = Index::from(position);
        quote! { &key.#field }
    });
    let tuple = tuple_tokens(fields);
    let key = if positions.is_empty() {
        quote! { _key }
    } else {
        quote! { key }
    };
    quote! {
        |#key| ::flowlog_runtime::differential_dataflow::hashable::Hashable::hashed(&#tuple)
    }
}

#[cfg(test)]
mod tests {
    use flowlog_planner::planner::PartitionPlan;
    use flowlog_planner::planner::ProgramPlanner;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;

    #[rstest]
    #[case::unit(vec![], quote! {
        |_key| ::flowlog_runtime::differential_dataflow::hashable::Hashable::hashed(&())
    })]
    #[case::single_field(vec![1], quote! {
        |key| ::flowlog_runtime::differential_dataflow::hashable::Hashable::hashed(&(&key.1,))
    })]
    #[case::reordered_fields(vec![2, 0], quote! {
        |key| ::flowlog_runtime::differential_dataflow::hashable::Hashable::hashed(&(&key.2, &key.0))
    })]
    fn hashes_borrow_physical_fields_in_partition_order(
        #[case] positions: Vec<usize>,
        #[case] expected: TokenStream,
    ) {
        assert_eq!(projected_hash(&positions).to_string(), expected.to_string());
    }

    #[test]
    fn absent_partition_metadata_uses_a_full_key_exchange() {
        let expected = quote! {
            ::flowlog_runtime::operators::Partition::new(
                |key| ::flowlog_runtime::differential_dataflow::hashable::Hashable::hashed(key),
                false
            )
        };
        assert_eq!(partition_tokens(None).to_string(), expected.to_string());
    }

    #[test]
    fn input_partitioning_follows_the_physical_row_permutation() {
        let mut codegen = codegen(".decl R(a: int32, b: int64)\n.input R\n.output R\n");
        let relation = codegen.program.edbs()[0].fingerprint();
        codegen.reordered_relations.insert(relation, vec![1, 0]);
        codegen.partition_plan = Some(PartitionPlan::default());
        let declarations = codegen.gen_input(&mut None).declarations;
        let expected = quote! {
            use ::flowlog_runtime::differential_dataflow::input::Input;
            let (hr, rel_0_r) = scope.new_collection::<(i32, i64), ::flowlog_runtime::diff::Static>();
            let rel_0_r = rel_0_r.map(|(x0, x1)| (x1, x0));
            let rel_0_r = ::flowlog_runtime::operators::flowlog_input_dedup_partitioned(
                rel_0_r,
                "Input dedup: R",
                ::flowlog_runtime::operators::Partition::new(
                    |key| ::flowlog_runtime::differential_dataflow::hashable::Hashable::hashed(key),
                    false
                ),
            );
        };
        assert_eq!(declarations.to_string(), expected.to_string());
    }

    #[test]
    fn generated_recursive_plans_route_inputs_arrangements_and_bindings() {
        let source = ".decl Arc(x: int32, y: int32)\n.input Arc\n\
            .decl Tc(x: int32, y: int32)\n\
            Tc(x,y) :- Arc(x,y).\n\
            Tc(x,y) :- Tc(x,z), Arc(z,y).\n.printsize Tc\n";
        let mut codegen = codegen(source);
        let planner = ProgramPlanner::from_program(&codegen.program, &mut None).unwrap();
        let dataflow = codegen
            .generate(&planner, &mut None)
            .unwrap()
            .dataflow
            .to_string();
        assert!(dataflow.contains("flowlog_input_dedup_partitioned"));
        assert!(dataflow.contains("flowlog_arrange_partitioned"));
        assert!(dataflow.contains("flowlog_dedup_partitioned"));
        assert!(!dataflow.contains("flowlog_input_dedup ("));
        assert!(!dataflow.contains("flowlog_dedup ("));
    }
}
