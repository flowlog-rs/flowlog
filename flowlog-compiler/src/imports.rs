//! The crate attributes and `use` statements emitted into the generated
//! binary's `main.rs`.
//!
//! All non-stdlib references must resolve against the dependencies declared
//! in [`Compiler::render_cargo_toml`](crate::Compiler::render_cargo_toml);
//! keep the two in sync.

use flowlog_common::Config;
use flowlog_parser::Program;
use proc_macro2::TokenStream;
use quote::quote;

pub(crate) fn gen_imports(config: &Config, program: &Program) -> TokenStream {
    let prof = config.profiling_enabled();
    let incremental = program.is_incremental();

    let mut out = Vec::<TokenStream>::new();

    // rustc follows a type through its fields when it checks that the
    // type is `Send`, checks its drop, and instantiates what prints it,
    // each to the depth of the crate's recursion limit, 128 by default.
    // A type held in an `Arc` costs four levels of the first walk, the
    // deepest: a cycle of 31 types needs a limit of 129. No walk passes
    // through more types than the program declares, so four levels a
    // type over the default hold every one.
    let adt_count = program.adts().len();
    let recursion_limit = (adt_count > 0).then(|| {
        let limit = (128 + 4 * adt_count).to_string();
        quote! { #![recursion_limit = #limit] }
    });

    out.push(quote! {
        #recursion_limit
        // Relation names may begin with `_` (DOOP's `_MethodLookup_*`), and
        // joined with their component prefix they synthesize binding idents
        // with consecutive underscores, which `non_snake_case` rejects.
        #![allow(non_snake_case)]
        // A comparison the program writes is emitted as written, also one
        // its column's type decides alone, such as `u >= 0` on a `uint64`,
        // which always holds.
        #![allow(unused_comparisons)]
        // Every other warning is a generator bug, and `-Dwarnings` keeps it
        // fatal (docs/dev/code.md rule 8).

        mod relation;
        use relation::*;
    });

    if incremental {
        out.push(quote! {
            use ::flowlog_runtime::shell::Shell;
            use ::flowlog_runtime::txn::{Broadcast, Phase};
        });
    }

    out.push(quote! { use std::time::Instant; });

    if incremental {
        out.push(quote! {
            use ::flowlog_runtime::timely::CommunicationConfig;
            use ::flowlog_runtime::timely::dataflow::operators::probe::Handle as ProbeHandle;
        });
    }

    // A profiled binary charges each heap block to the operator that
    // allocated it, which only the global allocator can observe.
    let global = if prof {
        quote! {
            static GLOBAL: ::flowlog_runtime::profile::ProfilingAlloc<MiMalloc> =
                ::flowlog_runtime::profile::ProfilingAlloc::new(MiMalloc);
        }
    } else {
        quote! { static GLOBAL: MiMalloc = MiMalloc; }
    };
    out.push(quote! {
        use mimalloc::MiMalloc;
        #[global_allocator]
        #global
    });

    if !program.adts().is_empty() {
        out.push(quote! { mod adt; });
    }

    if !program.udfs().is_empty() || !program.semilattices().is_empty() {
        out.push(quote! {
            #[allow(dead_code)]
            mod udf;
        });
    }

    quote! { #(#out)* }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;

    /// rustc's default limit holds a program without algebraic data types,
    /// and each type a program declares raises it by four levels.
    // Cases: the program's types, the limit its `main.rs` declares.
    #[rstest]
    #[case::no_type("", None)]
    #[case::one_type(".type Color = Red {} | Green {}\n", Some("132"))]
    #[case::two_types(
        ".type List = Nil {} | Cons { head: int32, tail: List }\n\
         .type Color = Red {} | Green {}\n",
        Some("136")
    )]
    fn the_recursion_limit_grows_with_the_types_a_program_declares(
        #[case] types: &str,
        #[case] limit: Option<&str>,
    ) {
        let source = format!("{types}.decl R(x: int32)\n.input R\n.output R\n");
        let imports = gen_imports(&Config::default(), &program(&source)).to_string();
        let declared = limit.map(|limit| quote! { #![recursion_limit = #limit] }.to_string());
        match declared {
            Some(declared) => assert!(imports.starts_with(&declared), "{imports}"),
            None => assert!(!imports.contains("recursion_limit"), "{imports}"),
        }
    }
}
