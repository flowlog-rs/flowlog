//! UDF calls: a `.extern fn` call as a call into the user's `udf` module,
//! with each argument converted to the declared parameter type.

use flowlog_parser::DataType;
use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::TransformationArgument;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;
use crate::expr::term::emit_string;
use crate::ty::data::Strings;

impl Codegen {
    /// Returns a call to `udf::<name>`, each argument passed as an owned
    /// value of its declared parameter type.
    ///
    /// A string argument becomes an owned `String`, and a string result is
    /// held as `strings` holds it again, so the user's function sees and
    /// returns plain strings either way.
    ///
    /// Returns an internal error when no `.extern fn` declares `name` or the
    /// call's argument count differs from the declaration's: the typechecker
    /// checks both.
    pub(super) fn fncall_to_token<F>(
        &mut self,
        name: &str,
        args: &[ArithmeticArgument],
        strings: Strings,
        resolve_var: &F,
    ) -> Result<TokenStream, CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<TokenStream, CodegenError>,
    {
        let udf = self
            .program
            .udfs()
            .iter()
            .find(|f| f.name() == name)
            .ok_or_else(|| CodegenError::internal(format!("UDF `{name}` not declared")))?;
        let param_types: Vec<DataType> =
            udf.params().iter().map(|p| p.data_type().clone()).collect();
        let returns_string = udf.ret_type() == DataType::String;
        if param_types.len() != args.len() {
            return Err(CodegenError::internal(format!(
                "UDF `{name}` takes {} arguments, got {}",
                param_types.len(),
                args.len()
            )));
        }

        let arg_tokens = args
            .iter()
            .zip(&param_types)
            .map(|(arg, ty)| {
                let token = self.arithmetic_to_argument(arg, strings, resolve_var)?;
                // `token` is already an owned value: a variable read copies
                // or clones its column.
                Ok(match (strings, ty) {
                    (Strings::Interned, DataType::String) => {
                        quote! { ::flowlog_runtime::intern::resolve(#token).to_string() }
                    }
                    (Strings::Shared, DataType::String) => quote! { String::from(#token) },
                    _ => token,
                })
            })
            .collect::<Result<Vec<_>, CodegenError>>()?;

        let fn_ident = format_ident!("{}", name);
        let call = quote! { udf::#fn_ident(#(#arg_tokens),*) };
        Ok(if returns_string {
            emit_string(call, strings)
        } else {
            call
        })
    }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::BuiltinOperator;
    use flowlog_planner::planner::FactorArgument;
    use flowlog_planner::planner::TransformationArgument::KV;
    use rstest::rstest;
    use syn::Index;

    use super::*;
    use crate::test_harness::codegen;

    /// The value column `v.<idx>`, as a whole argument.
    fn value(idx: usize) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Var(KV((false, idx))),
            rest: Vec::new(),
        }
    }

    // Cases: declaration, strings, call.
    #[rstest]
    #[case::numbers(
        ".extern fn f(a: int32, b: int32) -> int32",
        Strings::Owned,
        quote! { udf::f(v.0.clone(), v.1.clone()) }
    )]
    #[case::strings(
        ".extern fn f(a: string, b: int32) -> string",
        Strings::Owned,
        quote! { udf::f(v.0.clone(), v.1.clone()) }
    )]
    #[case::interned_strings(
        ".extern fn f(a: string, b: int32) -> string",
        Strings::Interned,
        quote! {
            ::flowlog_runtime::intern::intern(&udf::f(
                ::flowlog_runtime::intern::resolve(v.0.clone()).to_string(),
                v.1.clone()
            ))
        }
    )]
    #[case::shared_strings(
        ".extern fn f(a: string, b: int32) -> string",
        Strings::Shared,
        quote! {
            ::flowlog_runtime::lite::Text::from(udf::f(String::from(v.0.clone()), v.1.clone()))
        }
    )]
    #[case::interned_number_result(
        ".extern fn f(a: string, b: int32) -> int32",
        Strings::Interned,
        quote! {
            udf::f(
                ::flowlog_runtime::intern::resolve(v.0.clone()).to_string(),
                v.1.clone()
            )
        }
    )]
    fn a_udf_call_passes_and_returns_plain_values(
        #[case] declaration: &str,
        #[case] strings: Strings,
        #[case] expected: TokenStream,
    ) {
        let call = codegen(&format!(
            "{declaration}\n.decl R(x: int32)\n.input R\n.output R"
        ))
        .fncall_to_token("f", &[value(0), value(1)], strings, &|arg| match arg {
            KV((false, idx)) => {
                let i = Index::from(*idx);
                Ok(quote! { v.#i.clone() })
            }
            other => Err(CodegenError::internal(format!("unexpected {other:?}"))),
        })
        .expect("declared UDF");
        assert_eq!(call.to_string(), expected.to_string());
    }

    /// A cast passed to a UDF takes none of the parentheses it carries as
    /// an operand, which Rust's `unused_parens` lint rejects there.
    #[test]
    fn a_cast_argument_takes_no_parentheses() {
        let strlen = ArithmeticArgument {
            init: FactorArgument::Builtin {
                op: BuiltinOperator::Strlen,
                args: vec![value(0)],
            },
            rest: Vec::new(),
        };
        let call = codegen(
            ".extern fn f(a: int32, b: int32) -> int32\n.decl R(x: int32)\n.input R\n.output R",
        )
        .fncall_to_token("f", &[strlen, value(1)], Strings::Owned, &|arg| match arg {
            KV((false, idx)) => {
                let i = Index::from(*idx);
                Ok(quote! { v.#i.clone() })
            }
            other => Err(CodegenError::internal(format!("unexpected {other:?}"))),
        })
        .expect("declared UDF");
        assert_eq!(
            call.to_string(),
            quote! { udf::f(v.0.clone().as_str().chars().count() as i32, v.1.clone()) }.to_string()
        );
    }
}
