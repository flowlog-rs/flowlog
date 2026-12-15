//! The program's boundary. [`relation`] declares each relation, [`input`]
//! owns the inputs' loaders, collections, and handles, and [`output`] the
//! inspectors and emitters the outputs go through; [`gen_relations`] bundles
//! what a frontend includes as its relation module.

pub(crate) mod input;
pub(crate) mod output;
pub(crate) mod relation;

use flowlog_parser::Program;
use flowlog_parser::Relation;
use flowlog_planner::planner::ProgramPlanner;
use proc_macro2::TokenStream;
use quote::quote;

use crate::CodegenError;
use crate::io::input::gen_inputs_container;
use crate::io::relation::RelationLayouts;
use crate::io::relation::gen_relation_declaration;
use crate::ty::data::Strings;

/// Returns the relation module a frontend includes: a `Relation`
/// declaration for every input and output, each input loaded and each
/// output stored as `program_planner` lays it out, then the `Inputs`
/// container of the inputs' loaders, which feed a dataflow. When `lite`
/// holds, as [`Skeleton::lite`](crate::Skeleton::lite) does for a lite
/// engine, the inputs load without loaders and the module has no
/// container.
///
/// The generated code names one thing from its parent module, and only
/// when a declared relation holds an algebraic data type: `adt`, the
/// module of [`gen_adt_types`](crate::gen_adt_types). Each loader spells
/// the time of its own scope, and interned facts use the runtime's string
/// pool.
pub fn gen_relations(
    program: &Program,
    program_planner: &ProgramPlanner,
    string_intern: bool,
    lite: bool,
) -> Result<TokenStream, CodegenError> {
    let strings = Strings::new(string_intern, lite);
    let edbs = program.edbs();
    let outputs = program.idbs();
    let declared = edbs
        .iter()
        .copied()
        .chain(outputs.into_iter().filter(|output| {
            !edbs
                .iter()
                .any(|input| input.fingerprint() == output.fingerprint())
        }));
    let declared: Vec<&Relation> = declared.collect();
    // Imported only where a declaration names it: the generated crate
    // denies an unused import.
    let names_adt = declared.iter().any(|relation| relation.holds_adt());
    let adt_import = names_adt.then(|| quote! { use super::adt; });
    let declarations = declared
        .into_iter()
        .map(|relation| {
            let layouts = RelationLayouts {
                loaded: program_planner.input_layout(relation.fingerprint()),
                stored: program_planner.output_layout(relation.fingerprint()),
            };
            gen_relation_declaration(program, relation, layouts, strings)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let inputs = (!lite).then(|| gen_inputs_container(program));
    Ok(quote! {
        #adt_import
        #(#declarations)*
        #inputs
    })
}

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::rendered;

    /// Renders the relation module of `source`'s program.
    fn generate(source: &str) -> String {
        let program = program(source);
        let plan = ProgramPlanner::from_program(&program, &mut None).expect("plans");
        rendered(gen_relations(&program, &plan, false, false).expect("generate relations"))
    }

    #[test]
    fn a_relation_that_is_both_input_and_output_is_declared_once() {
        let generated = generate(".decl Edge(id: int32)\n.input Edge\n.output Edge\n");
        let declaration = quote! { impl ::flowlog_runtime::io::Relation for Reledge }.to_string();
        assert_eq!(generated.matches(&declaration).count(), 1, "{generated}");
    }

    /// Every loader spells the time of its own scope, so the module names
    /// nothing from its parent, whatever its inputs.
    // Cases: program.
    #[rstest]
    #[case::static_input(".decl A(x: int32)\n.input A\n.output A\n")]
    #[case::mutable_input(".decl A(x: int32) mutable\n.input A\n.output A\n")]
    fn a_relation_module_imports_nothing_from_its_parent(#[case] source: &str) {
        let generated = generate(source);
        assert!(!generated.contains("super"), "{generated}");
    }
}
