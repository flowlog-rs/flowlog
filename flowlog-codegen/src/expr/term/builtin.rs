//! Built-in functions: Souffle's intrinsics and FlowLog's string functions,
//! each lowered to its own Rust template.
//!
//! A built-in reads a string variable in place, where its closure binds
//! it, and a string built-in's result stays [`Text`] until it must be a
//! value: another built-in reads it in place and `cat` formats it, so
//! only a result kept as a value is copied into a `String` or interned.

use flowlog_parser::BuiltinOperator;
use flowlog_parser::DataType;
use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::FactorArgument;
use flowlog_planner::planner::TransformationArgument;
use proc_macro2::Literal;
use proc_macro2::TokenStream;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;
use crate::expr::term::Binding;
use crate::expr::term::as_str;

impl Codegen {
    /// Returns a built-in call's expression, each operator lowered to its own
    /// Rust template, inline or a call into `::flowlog_runtime`, rather than
    /// a call into `udf::`. A string result is interned when `string_intern`
    /// is set. A built-in that [`lowers_to_cast`] is returned without
    /// parentheses.
    pub(super) fn builtin_to_token<F>(
        &mut self,
        op: BuiltinOperator,
        args: &[ArithmeticArgument],
        string_intern: bool,
        resolve_var: &F,
    ) -> Result<TokenStream, CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<Binding, CodegenError>,
    {
        match op {
            BuiltinOperator::Strlen => {
                // Char count, not byte count: Souffle semantics.
                let [s] = self.str_operands(op, args, string_intern, resolve_var)?;
                Ok(quote! { #s.chars().count() as i32 })
            }
            BuiltinOperator::Ord => {
                // Typecheck requires `--str-intern` for `ord`, so the argument
                // is an interned symbol or a tuple of interned leaves. The
                // runtime's `ord` tells them apart by Rust type, which codegen
                // does not track for an operand.
                debug_assert!(string_intern);
                let [value] = operands(op, args)?;
                let value = self.arithmetic_to_token(value, string_intern, resolve_var)?;
                Ok(quote! { ::flowlog_runtime::intern::ord(#value) })
            }
            BuiltinOperator::ToNumber => {
                // 0 on parse failure keeps the function total; Souffle
                // leaves that case unspecified.
                let [s] = self.str_operands(op, args, string_intern, resolve_var)?;
                Ok(quote! { #s.parse::<i32>().unwrap_or(0) })
            }
            BuiltinOperator::IndexOf => {
                let [s, part] = self.str_operands(op, args, string_intern, resolve_var)?;
                Ok(quote! { ::flowlog_runtime::text::index_of(#s, #part) })
            }
            BuiltinOperator::Substr
            | BuiltinOperator::ToString
            | BuiltinOperator::Cat
            | BuiltinOperator::Lower
            | BuiltinOperator::Upper
            | BuiltinOperator::Trim => Ok(self
                .builtin_text(op, args, string_intern, resolve_var)?
                .into_value(string_intern)),
        }
    }

    /// Returns a string built-in's result as [`Text`], or an internal error
    /// for a built-in that returns no string.
    fn builtin_text<F>(
        &mut self,
        op: BuiltinOperator,
        args: &[ArithmeticArgument],
        string_intern: bool,
        resolve_var: &F,
    ) -> Result<Text, CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<Binding, CodegenError>,
    {
        match op {
            BuiltinOperator::Substr => {
                let [s, start, len] = operands(op, args)?;
                let s = self.str_operand(s, string_intern, resolve_var)?;
                // `skip(0)` is a no-op clippy denies.
                let skip = (index_literal(start) != Some(0))
                    .then(|| self.index_operand(start, string_intern, resolve_var))
                    .transpose()?
                    .map(|start| quote! { .skip(#start) });
                let len = self.index_operand(len, string_intern, resolve_var)?;
                Ok(Text::Owned(
                    quote! { #s.chars() #skip .take(#len).collect::<String>() },
                ))
            }
            BuiltinOperator::ToString => {
                let [n] = operands(op, args)?;
                let value = self.arithmetic_to_token(n, string_intern, resolve_var)?;
                // `.to_string()` would bind to an expression's last factor,
                // and does not lex after an integer literal; any other
                // factor is one term.
                let grouped = !n.rest.is_empty()
                    || matches!(&n.init, FactorArgument::Const(c) if c.ty().is_integer());
                let receiver = if grouped {
                    quote! { (#value) }
                } else {
                    value
                };
                Ok(Text::Owned(quote! { #receiver.to_string() }))
            }
            BuiltinOperator::Cat => {
                // `cat` formats its arguments, so they lower to display text
                // rather than values, and a nested `cat` contributes its
                // parts to the same `format!`.
                let mut parts = Vec::new();
                for arg in operands::<2>(op, args)? {
                    self.cat_parts(arg, string_intern, resolve_var, &mut parts)?;
                }
                let template = "{}".repeat(parts.len());
                Ok(Text::Owned(quote! { format!(#template, #(#parts),*) }))
            }
            BuiltinOperator::Lower => {
                let [s] = self.str_operands(op, args, string_intern, resolve_var)?;
                Ok(Text::Owned(quote! { #s.to_lowercase() }))
            }
            BuiltinOperator::Upper => {
                let [s] = self.str_operands(op, args, string_intern, resolve_var)?;
                Ok(Text::Owned(quote! { #s.to_uppercase() }))
            }
            BuiltinOperator::Trim => {
                let [s] = self.str_operands(op, args, string_intern, resolve_var)?;
                Ok(Text::Borrowed(quote! { #s.trim() }))
            }
            BuiltinOperator::Strlen
            | BuiltinOperator::Ord
            | BuiltinOperator::ToNumber
            | BuiltinOperator::IndexOf => Err(CodegenError::internal(format!(
                "{op} does not return a string"
            ))),
        }
    }

    /// Returns a string built-in's result as a `format!` argument, never a
    /// value made only to be displayed: `to_string`'s number as itself, any
    /// other's [`Text`] as it is. Typecheck makes every `cat` argument a
    /// string, so a built-in that returns no string is an internal error.
    pub(super) fn builtin_display<F>(
        &mut self,
        op: BuiltinOperator,
        args: &[ArithmeticArgument],
        string_intern: bool,
        resolve_var: &F,
    ) -> Result<TokenStream, CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<Binding, CodegenError>,
    {
        match op {
            BuiltinOperator::ToString => {
                let [n] = operands(op, args)?;
                self.arithmetic_to_token(n, string_intern, resolve_var)
            }
            BuiltinOperator::Strlen
            | BuiltinOperator::Substr
            | BuiltinOperator::Ord
            | BuiltinOperator::ToNumber
            | BuiltinOperator::Cat
            | BuiltinOperator::Lower
            | BuiltinOperator::Upper
            | BuiltinOperator::Trim
            | BuiltinOperator::IndexOf => Ok(self
                .builtin_text(op, args, string_intern, resolve_var)?
                .into_display()),
        }
    }

    /// Appends the display text of a `cat` argument to `parts`: a nested
    /// `cat`'s arguments one by one, any other factor as one part.
    fn cat_parts<F>(
        &mut self,
        arg: &ArithmeticArgument,
        string_intern: bool,
        resolve_var: &F,
        parts: &mut Vec<TokenStream>,
    ) -> Result<(), CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<Binding, CodegenError>,
    {
        // After typecheck each argument is a string and so a single factor:
        // only `cat` itself builds a compound string, and it is a factor.
        debug_assert!(
            arg.rest.is_empty(),
            "cat() arg is a single factor after typecheck"
        );
        match &arg.init {
            FactorArgument::Builtin {
                op: BuiltinOperator::Cat,
                args,
            } => {
                for inner in args {
                    self.cat_parts(inner, string_intern, resolve_var, parts)?;
                }
            }
            factor => {
                parts.push(self.factor_to_display_token(factor, string_intern, resolve_var)?)
            }
        }
        Ok(())
    }

    /// Returns `arg` as a `usize` index: an integer literal keeps its value
    /// with the suffix, anything else is cast whole, in one pair of
    /// parentheses.
    fn index_operand<F>(
        &mut self,
        arg: &ArithmeticArgument,
        string_intern: bool,
        resolve_var: &F,
    ) -> Result<TokenStream, CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<Binding, CodegenError>,
    {
        if let Some(index) = index_literal(arg) {
            let literal = Literal::usize_suffixed(index);
            return Ok(quote! { #literal });
        }
        // Lowered as an argument, a group or a `strlen` keeps none of the
        // parentheses it carries as an operand, so the pair around the
        // `as usize` is the only one: two trip clippy's `double_parens` in a
        // library crate.
        let value = self.arithmetic_to_argument(arg, string_intern, resolve_var)?;
        Ok(quote! { (#value) as usize })
    }

    /// Returns a built-in's `N` string arguments, each as
    /// [`Self::str_operand`] reads it.
    fn str_operands<F, const N: usize>(
        &mut self,
        op: BuiltinOperator,
        args: &[ArithmeticArgument],
        string_intern: bool,
        resolve_var: &F,
    ) -> Result<[TokenStream; N], CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<Binding, CodegenError>,
    {
        let args: &[ArithmeticArgument; N] = operands(op, args)?;
        let mut texts: [TokenStream; N] = std::array::from_fn(|_| TokenStream::new());
        let slots = texts.iter_mut().zip(args);
        for (text, arg) in slots {
            *text = self.str_operand(arg, string_intern, resolve_var)?;
        }
        Ok(texts)
    }

    /// Returns a string argument as a `&str` expression. A literal is read
    /// as itself, and a variable and a string built-in's [`Text`] in place,
    /// none made a value only to be read; any other string is a value,
    /// resolved when interned.
    fn str_operand<F>(
        &mut self,
        arg: &ArithmeticArgument,
        string_intern: bool,
        resolve_var: &F,
    ) -> Result<TokenStream, CodegenError>
    where
        F: Fn(&TransformationArgument) -> Result<Binding, CodegenError>,
    {
        debug_assert!(
            arg.rest.is_empty(),
            "typecheck makes a string argument a single factor"
        );
        match &arg.init {
            FactorArgument::Const(c) if c.ty() == &DataType::String => {
                let text = c.text();
                Ok(quote! { #text })
            }
            FactorArgument::Var(var) => Ok(as_str(&resolve_var(var)?.in_place(), string_intern)),
            FactorArgument::Builtin { op, args } => Ok(self
                .builtin_text(*op, args, string_intern, resolve_var)?
                .into_str()),
            FactorArgument::Const(_)
            | FactorArgument::FnCall { .. }
            | FactorArgument::Group(_)
            | FactorArgument::Tuple { .. }
            | FactorArgument::TupleProj { .. }
            | FactorArgument::Variant { .. }
            | FactorArgument::VariantRead { .. } => {
                let value = self.arithmetic_to_token(arg, string_intern, resolve_var)?;
                Ok(as_str(&value, string_intern))
            }
        }
    }
}

/// Returns `true` for a built-in that lowers to a cast, `x as i32`. As an
/// operand it needs parentheses: a method call binds tighter than `as`,
/// and a `<` after it opens generic arguments.
pub(super) fn lowers_to_cast(op: BuiltinOperator) -> bool {
    match op {
        BuiltinOperator::Strlen => true,
        BuiltinOperator::Ord
        | BuiltinOperator::Substr
        | BuiltinOperator::ToString
        | BuiltinOperator::ToNumber
        | BuiltinOperator::Cat
        | BuiltinOperator::Lower
        | BuiltinOperator::Upper
        | BuiltinOperator::Trim
        | BuiltinOperator::IndexOf => false,
    }
}

/// Returns `arg`'s value if it is a bare non-negative integer literal.
fn index_literal(arg: &ArithmeticArgument) -> Option<usize> {
    match &arg.init {
        FactorArgument::Const(c) if arg.rest.is_empty() => c.text().parse().ok(),
        _ => None,
    }
}

/// Returns a built-in's `N` operands, or an internal error when the call
/// does not have exactly `N`; the parser enforces each built-in's arity.
fn operands<const N: usize>(
    op: BuiltinOperator,
    operands: &[ArithmeticArgument],
) -> Result<&[ArithmeticArgument; N], CodegenError> {
    operands.try_into().map_err(|_| {
        CodegenError::internal(format!("{op} takes {N} arguments, got {}", operands.len()))
    })
}

/// A string built-in's result before it is a value: the `String` the
/// built-in makes, or the `&str` it borrows from its operand.
enum Text {
    Owned(TokenStream),
    Borrowed(TokenStream),
}

impl Text {
    /// Returns the text as a `&str` expression.
    fn into_str(self) -> TokenStream {
        match self {
            Text::Owned(owned) => quote! { #owned.as_str() },
            Text::Borrowed(borrowed) => borrowed,
        }
    }

    /// Returns the text as a `format!` argument, the `String` or `&str`
    /// itself.
    fn into_display(self) -> TokenStream {
        match self {
            Text::Owned(text) | Text::Borrowed(text) => text,
        }
    }

    /// Returns the text as a string value: interned when `string_intern` is
    /// set, otherwise a `String`, which borrowed text is copied into.
    fn into_value(self, string_intern: bool) -> TokenStream {
        match (self, string_intern) {
            (Text::Owned(owned), true) => quote! { ::flowlog_runtime::intern::intern(&#owned) },
            (Text::Owned(owned), false) => owned,
            (Text::Borrowed(borrowed), true) => {
                quote! { ::flowlog_runtime::intern::intern(#borrowed) }
            }
            (Text::Borrowed(borrowed), false) => quote! { #borrowed.to_string() },
        }
    }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::ArithmeticOperator;
    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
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

    /// The string literal `text`, as a whole argument.
    fn string_literal(text: &str) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Const(Constant::new(DataType::String, text)),
            rest: Vec::new(),
        }
    }

    /// A call of `op` on `arg`, as a whole argument.
    fn call(op: BuiltinOperator, arg: ArithmeticArgument) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Builtin {
                op,
                args: vec![arg],
            },
            rest: Vec::new(),
        }
    }

    fn lower(op: BuiltinOperator, args: &[ArithmeticArgument], string_intern: bool) -> String {
        codegen("")
            .builtin_to_token(op, args, string_intern, &|arg| match arg {
                KV((false, idx)) => {
                    let i = Index::from(*idx);
                    Ok(Binding {
                        tokens: quote! { v.#i },
                        is_copy: false,
                    })
                }
                other => Err(CodegenError::internal(format!("unexpected {other:?}"))),
            })
            .expect("built-in call")
            .to_string()
    }

    // Cases: built-in, string_intern, expression.
    #[rstest]
    #[case::strlen(
        BuiltinOperator::Strlen,
        false,
        quote! { v.0.as_str().chars().count() as i32 }
    )]
    #[case::interned_strlen(
        BuiltinOperator::Strlen,
        true,
        quote! { ::flowlog_runtime::intern::resolve(v.0).chars().count() as i32 }
    )]
    #[case::ord(
        BuiltinOperator::Ord,
        true,
        quote! { ::flowlog_runtime::intern::ord(v.0.clone()) }
    )]
    #[case::to_string(BuiltinOperator::ToString, false, quote! { v.0.clone().to_string() })]
    #[case::interned_to_string(
        BuiltinOperator::ToString,
        true,
        quote! { ::flowlog_runtime::intern::intern(&v.0.clone().to_string()) }
    )]
    #[case::to_number(
        BuiltinOperator::ToNumber,
        false,
        quote! { v.0.as_str().parse::<i32>().unwrap_or(0) }
    )]
    #[case::lower(
        BuiltinOperator::Lower,
        false,
        quote! { v.0.as_str().to_lowercase() }
    )]
    #[case::interned_upper(
        BuiltinOperator::Upper,
        true,
        quote! {
            ::flowlog_runtime::intern::intern(
                &::flowlog_runtime::intern::resolve(v.0).to_uppercase()
            )
        }
    )]
    #[case::trim(BuiltinOperator::Trim, false, quote! { v.0.as_str().trim().to_string() })]
    #[case::interned_trim(
        BuiltinOperator::Trim,
        true,
        quote! {
            ::flowlog_runtime::intern::intern(::flowlog_runtime::intern::resolve(v.0).trim())
        }
    )]
    fn a_unary_built_in_lowers_to_its_template(
        #[case] op: BuiltinOperator,
        #[case] string_intern: bool,
        #[case] expected: TokenStream,
    ) {
        assert_eq!(lower(op, &[value(0)], string_intern), expected.to_string());
    }

    /// `index_of` reads its text twice, to find the part and to count the
    /// characters before it, so it calls the runtime on both strings
    /// rather than lowering inline.
    #[test]
    fn index_of_calls_the_runtime_on_both_strings() {
        assert_eq!(
            lower(BuiltinOperator::IndexOf, &[value(0), value(1)], true),
            quote! {
                ::flowlog_runtime::text::index_of(
                    ::flowlog_runtime::intern::resolve(v.0),
                    ::flowlog_runtime::intern::resolve(v.1)
                )
            }
            .to_string()
        );
    }

    /// A string literal operand is read as itself, not made a value on
    /// every row.
    #[test]
    fn a_string_literal_operand_is_read_as_itself() {
        assert_eq!(
            lower(
                BuiltinOperator::IndexOf,
                &[value(0), string_literal("=")],
                true
            ),
            quote! {
                ::flowlog_runtime::text::index_of(
                    ::flowlog_runtime::intern::resolve(v.0),
                    "="
                )
            }
            .to_string()
        );
    }

    /// A built-in reads a nested string built-in's result in place, so only
    /// the outer result is a value: the inner one is neither copied nor
    /// interned only to be resolved.
    // Cases: outer built-in, inner built-in, string_intern, expression.
    #[rstest]
    #[case::lower_of_trim(
        BuiltinOperator::Lower,
        BuiltinOperator::Trim,
        false,
        quote! { v.0.as_str().trim().to_lowercase() }
    )]
    #[case::interned_lower_of_trim(
        BuiltinOperator::Lower,
        BuiltinOperator::Trim,
        true,
        quote! {
            ::flowlog_runtime::intern::intern(
                &::flowlog_runtime::intern::resolve(v.0).trim().to_lowercase()
            )
        }
    )]
    #[case::interned_strlen_of_upper(
        BuiltinOperator::Strlen,
        BuiltinOperator::Upper,
        true,
        quote! {
            ::flowlog_runtime::intern::resolve(v.0)
                .to_uppercase()
                .as_str()
                .chars()
                .count() as i32
        }
    )]
    fn a_nested_string_built_in_is_read_in_place(
        #[case] outer: BuiltinOperator,
        #[case] inner: BuiltinOperator,
        #[case] string_intern: bool,
        #[case] expected: TokenStream,
    ) {
        assert_eq!(
            lower(outer, &[call(inner, value(0))], string_intern),
            expected.to_string()
        );
    }

    #[test]
    fn substr_slices_by_character() {
        assert_eq!(
            lower(
                BuiltinOperator::Substr,
                &[value(0), value(1), value(2)],
                false
            ),
            quote! {
                v.0.as_str()
                    .chars()
                    .skip((v.1.clone()) as usize)
                    .take((v.2.clone()) as usize)
                    .collect::<String>()
            }
            .to_string()
        );
    }

    /// A literal index is a `usize` literal, a computed one a cast, and a
    /// zero start skips nothing.
    // Cases: start literal, lowering.
    #[rstest]
    #[case::zero_start(
        "0",
        quote! { v.0.as_str().chars().take(2usize).collect::<String>() }
    )]
    #[case::literal_start(
        "1",
        quote! { v.0.as_str().chars().skip(1usize).take(2usize).collect::<String>() }
    )]
    fn substr_literal_indices_need_no_cast(#[case] start: &str, #[case] expected: TokenStream) {
        let literal = |n: &str| ArithmeticArgument {
            init: FactorArgument::Const(Constant::new(DataType::Int32, n)),
            rest: Vec::new(),
        };
        assert_eq!(
            lower(
                BuiltinOperator::Substr,
                &[value(0), literal(start), literal("2")],
                false
            ),
            expected.to_string()
        );
    }

    /// A group or a `strlen` as an index converts to `usize` whole, in one
    /// pair of parentheses, not inside the pair it carries as an operand.
    // Cases: start, skip.
    #[rstest]
    #[case::cast(
        ArithmeticArgument {
            init: FactorArgument::Builtin {
                op: BuiltinOperator::Strlen,
                args: vec![value(1)],
            },
            rest: Vec::new(),
        },
        quote! { .skip((v.1.as_str().chars().count() as i32) as usize) }
    )]
    #[case::group(
        ArithmeticArgument {
            init: FactorArgument::Group(Box::new(ArithmeticArgument {
                init: FactorArgument::Var(KV((false, 1))),
                rest: vec![(ArithmeticOperator::BitAnd, FactorArgument::Var(KV((false, 2))))],
            })),
            rest: Vec::new(),
        },
        quote! { .skip((v.1.clone() & v.2.clone()) as usize) }
    )]
    fn a_compound_substr_index_is_cast_in_one_pair_of_parentheses(
        #[case] start: ArithmeticArgument,
        #[case] skip: TokenStream,
    ) {
        let lowered = lower(BuiltinOperator::Substr, &[value(0), start, value(2)], false);
        assert!(lowered.contains(&skip.to_string()), "{lowered}");
    }

    #[test]
    fn a_nested_cat_formats_in_one_call() {
        let inner = ArithmeticArgument {
            init: FactorArgument::Builtin {
                op: BuiltinOperator::Cat,
                args: vec![
                    ArithmeticArgument {
                        init: FactorArgument::Const(Constant::new(DataType::String, " ")),
                        rest: Vec::new(),
                    },
                    value(1),
                ],
            },
            rest: Vec::new(),
        };
        assert_eq!(
            lower(BuiltinOperator::Cat, &[value(0), inner], false),
            quote! { format!("{}{}{}", v.0, " ", v.1) }.to_string()
        );
    }

    /// `cat` formats both sides' text in one `format!` and interns the
    /// result.
    #[test]
    fn an_interned_cat_formats_text_and_interns_the_result() {
        let literal = ArithmeticArgument {
            init: FactorArgument::Const(Constant::new(DataType::String, "-")),
            rest: Vec::new(),
        };
        assert_eq!(
            lower(BuiltinOperator::Cat, &[value(0), literal], true),
            quote! {
                ::flowlog_runtime::intern::intern(&format!(
                    "{}{}",
                    ::flowlog_runtime::intern::resolve(v.0),
                    "-"
                ))
            }
            .to_string()
        );
    }

    /// Inside `cat`, a built-in's result is formatted as it is:
    /// `to_string`'s number, `trim`'s slice, and `upper`'s `String`, none
    /// copied or interned only to be resolved.
    // Cases: built-in, string_intern, expression.
    #[rstest]
    #[case::interned_to_string(
        BuiltinOperator::ToString,
        true,
        quote! { ::flowlog_runtime::intern::intern(&format!("{}{}", v.0.clone(), "!")) }
    )]
    #[case::trim(
        BuiltinOperator::Trim,
        false,
        quote! { format!("{}{}", v.0.as_str().trim(), "!") }
    )]
    #[case::interned_trim(
        BuiltinOperator::Trim,
        true,
        quote! {
            ::flowlog_runtime::intern::intern(&format!(
                "{}{}",
                ::flowlog_runtime::intern::resolve(v.0).trim(),
                "!"
            ))
        }
    )]
    #[case::interned_upper(
        BuiltinOperator::Upper,
        true,
        quote! {
            ::flowlog_runtime::intern::intern(&format!(
                "{}{}",
                ::flowlog_runtime::intern::resolve(v.0).to_uppercase(),
                "!"
            ))
        }
    )]
    fn a_cat_formats_a_built_in_result_as_it_is(
        #[case] op: BuiltinOperator,
        #[case] string_intern: bool,
        #[case] expected: TokenStream,
    ) {
        assert_eq!(
            lower(
                BuiltinOperator::Cat,
                &[call(op, value(0)), string_literal("!")],
                string_intern
            ),
            expected.to_string()
        );
    }
}
