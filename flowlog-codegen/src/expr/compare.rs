//! Comparison predicates: a rule's comparisons as the predicate a row,
//! key-value, or join closure filters on. One public function per closure
//! shape; all three share [`Codegen::comparison`], which lowers one
//! comparison, and the string constraints `match` and `contains` below it.

use flowlog_parser::AdtType;
use flowlog_parser::ComparisonOperator;
use flowlog_parser::DataType;
use flowlog_parser::VariantPart;
use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::ComparisonExprArgument;
use flowlog_planner::planner::FactorArgument;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;
use crate::adt::adt_is_variant_tokens;
use crate::expr::term::as_str;
use crate::expr::term::constant::bool_value;
use crate::ty::data::KvTypes;

impl Codegen {
    /// Returns a row closure's comparison predicate, or `None` when there is
    /// no comparison. Each variable reads from the row pattern's `fields`.
    pub(crate) fn row_compare_predicate(
        &mut self,
        comps: &[ComparisonExprArgument],
        fields: &[Ident],
        string_intern: bool,
        input_type: &KvTypes,
    ) -> Result<Option<TokenStream>, CodegenError> {
        self.compare_predicate(comps, string_intern, (input_type, None), |cg, arg| {
            cg.row_arithmetic(arg, fields, string_intern, input_type)
        })
    }

    /// Returns a key-value closure's comparison predicate, or `None` when
    /// there is no comparison. Each variable reads from the `(k, v)`
    /// parameters.
    pub(crate) fn kv_compare_predicate(
        &mut self,
        comps: &[ComparisonExprArgument],
        string_intern: bool,
        input_type: &KvTypes,
    ) -> Result<Option<TokenStream>, CodegenError> {
        self.compare_predicate(comps, string_intern, (input_type, None), |cg, arg| {
            cg.kv_arithmetic(arg, string_intern, input_type)
        })
    }

    /// Returns a join closure's comparison predicate, or `None` when there
    /// is no comparison. Each variable reads from the `(k, lv, rv)`
    /// parameters.
    pub(crate) fn join_compare_predicate(
        &mut self,
        comps: &[ComparisonExprArgument],
        string_intern: bool,
        left_type: &KvTypes,
        right_type: &KvTypes,
    ) -> Result<Option<TokenStream>, CodegenError> {
        self.compare_predicate(
            comps,
            string_intern,
            (left_type, Some(right_type)),
            |cg, arg| cg.join_arithmetic(arg, string_intern, left_type, right_type),
        )
    }

    /// Returns every comparison joined with `&&`, or `None` when there is
    /// none.
    fn compare_predicate(
        &mut self,
        comps: &[ComparisonExprArgument],
        string_intern: bool,
        types: (&KvTypes, Option<&KvTypes>),
        operand: impl Fn(&mut Self, &ArithmeticArgument) -> Result<TokenStream, CodegenError>,
    ) -> Result<Option<TokenStream>, CodegenError> {
        let mut parts = Vec::with_capacity(comps.len());
        for c in comps {
            // A comparison that reads a variant's field holds of no value
            // that is another variant, so it tests the variant first,
            // wherever the planner put the pattern's own test.
            let mut fields = Vec::new();
            field_reads(c.left(), &mut fields);
            field_reads(c.right(), &mut fields);
            for (value, adt, variant) in fields {
                let lowered = operand(self, value)?;
                // A macro's argument is one term.
                let value = if value.rest().is_empty() {
                    lowered
                } else {
                    quote! { (#lowered) }
                };
                let guard = adt_is_variant_tokens(adt, variant, &value);
                if !parts
                    .iter()
                    .any(|part: &TokenStream| part.to_string() == guard.to_string())
                {
                    parts.push(guard);
                }
            }
            parts.push(self.comparison(
                c.operator(),
                c.left(),
                c.right(),
                string_intern,
                types,
                &operand,
            )?);
        }
        Ok((!parts.is_empty()).then(|| quote! { #( #parts )&&* }))
    }

    /// Returns one comparison `left op right`. `operand` lowers each side;
    /// `types` are the input types (the left and, for a join, the right)
    /// its variables read.
    fn comparison(
        &mut self,
        op: &ComparisonOperator,
        left: &ArithmeticArgument,
        right: &ArithmeticArgument,
        string_intern: bool,
        (left_type, right_type): (&KvTypes, Option<&KvTypes>),
        operand: &impl Fn(&mut Self, &ArithmeticArgument) -> Result<TokenStream, CodegenError>,
    ) -> Result<TokenStream, CodegenError> {
        // A `bool` literal adds nothing to an equality: the other side is
        // the predicate, or its negation.
        if let Some((side, holds)) = bool_literal_operand(op, left, right) {
            let x = operand(self, side)?;
            return Ok(if holds {
                x
            } else {
                quote! { !#x }
            });
        }
        // Either side may be an arithmetic expression, so both lower through
        // the arithmetic builders, each variable read as an owned value;
        // constraint.rs compares bare bindings because its sides are only
        // variables and constants.
        let l = operand(self, left)?;
        let r = operand(self, right)?;
        let infix = match op {
            ComparisonOperator::Equal => quote! { == },
            ComparisonOperator::NotEqual => quote! { != },
            ComparisonOperator::GreaterThan => quote! { > },
            ComparisonOperator::GreaterEqualThan => quote! { >= },
            ComparisonOperator::LessThan => quote! { < },
            ComparisonOperator::LessEqualThan => quote! { <= },
            ComparisonOperator::Contains { negated } => {
                return Ok(contains_predicate(*negated, &l, &r, string_intern));
            }
            ComparisonOperator::Match { negated } => {
                return Ok(match_predicate(*negated, left, &l, &r, string_intern));
            }
        };
        // An interned string's key orders by insertion, not by text, so an
        // ordering between two strings compares their resolved text.
        // Equality on keys is exact and stays on the keys. Typecheck gives
        // both sides one type, so the left side's type is the comparison's.
        let resolve = string_intern
            && op.is_ordering()
            && self.infer_expr_type(left, left_type, right_type)? == DataType::String;
        Ok(if resolve {
            quote! {
                ::flowlog_runtime::intern::resolve(#l)
                    #infix ::flowlog_runtime::intern::resolve(#r)
            }
        } else {
            quote! { #l #infix #r }
        })
    }
}

/// Returns the side of an equality compared against a `bool` literal, and
/// whether the comparison holds when that side is `true`: `x == true` and
/// `x != false` keep `x`, `x == false` and `x != true` negate it. `None`
/// for any other comparison.
fn bool_literal_operand<'a>(
    op: &ComparisonOperator,
    left: &'a ArithmeticArgument,
    right: &'a ArithmeticArgument,
) -> Option<(&'a ArithmeticArgument, bool)> {
    let equal = match op {
        ComparisonOperator::Equal => true,
        ComparisonOperator::NotEqual => false,
        _ => return None,
    };
    match (bool_literal(left), bool_literal(right)) {
        (None, Some(value)) => Some((left, equal == value)),
        (Some(value), None) => Some((right, equal == value)),
        // Two literals never reach codegen: the fold stage evaluates them.
        _ => None,
    }
}

/// Returns a bare `bool` literal's value.
fn bool_literal(expr: &ArithmeticArgument) -> Option<bool> {
    match expr.init() {
        FactorArgument::Const(c) if expr.rest().is_empty() => bool_value(c),
        _ => None,
    }
}

/// Returns `contains`: `true` when the `haystack` string contains the
/// `needle` string, or the opposite when `negated`.
fn contains_predicate(
    negated: bool,
    needle: &TokenStream,
    haystack: &TokenStream,
    string_intern: bool,
) -> TokenStream {
    let neg = negation(negated);
    let needle = as_str(needle, string_intern);
    let haystack = as_str(haystack, string_intern);
    quote! { #neg #haystack.contains(#needle) }
}

/// Returns `match`: `true` when the `pattern` regular expression matches the
/// whole `haystack` string, or the opposite when `negated`. A pattern that
/// fails to compile matches nothing. `pattern_arg` is the pattern before
/// lowering; a string literal compiles once rather than on every row.
fn match_predicate(
    negated: bool,
    pattern_arg: &ArithmeticArgument,
    pattern: &TokenStream,
    haystack: &TokenStream,
    string_intern: bool,
) -> TokenStream {
    let neg = negation(negated);
    let haystack = as_str(haystack, string_intern);
    // FlowLog requires a full match, while regex searches by default.
    // Anchoring gives both literal and computed patterns the same
    // full-match semantics.
    if let FactorArgument::Const(c) = pattern_arg.init()
        && c.ty() == &DataType::String
        && pattern_arg.rest().is_empty()
    {
        let anchored = format!("^(?:{})$", c.text());
        quote! {{
            static RE: ::std::sync::LazyLock<
                Option<::flowlog_runtime::regex::Regex>,
            > = ::std::sync::LazyLock::new(|| {
                ::flowlog_runtime::regex::Regex::new(#anchored).ok()
            });
            #neg RE.as_ref().is_some_and(|re| re.is_match(#haystack))
        }}
    } else {
        let pattern = as_str(pattern, string_intern);
        quote! {
            #neg ::flowlog_runtime::regex::Regex::new(&format!("^(?:{})$", #pattern))
                .map_or(false, |re| re.is_match(#haystack))
        }
    }
}

/// Returns the prefix `!` when `negated`, otherwise nothing.
fn negation(negated: bool) -> TokenStream {
    // A prefix `!` rather than `!( ... )` around the whole predicate:
    // the predicate lands in an `if` condition, where the outer
    // parentheses would trip the `unused_parens` lint.
    if negated {
        quote! { ! }
    } else {
        quote! {}
    }
}

/// Appends each read of a variant's field in `expr`: the value read, its
/// type, and the variant. A read of a field of a field comes after the
/// read it is made of, whose test has to hold first.
fn field_reads<'a>(
    expr: &'a ArithmeticArgument,
    reads: &mut Vec<(&'a ArithmeticArgument, &'a AdtType, &'a str)>,
) {
    let rest = expr.rest().iter().map(|(_, factor)| factor);
    for factor in std::iter::once(expr.init()).chain(rest) {
        match factor {
            FactorArgument::Var(_) | FactorArgument::Const(_) => {}
            FactorArgument::FnCall { args: inner, .. }
            | FactorArgument::Builtin { args: inner, .. }
            | FactorArgument::Variant { fields: inner, .. }
            | FactorArgument::Tuple { fields: inner } => {
                for expr in inner {
                    field_reads(expr, reads);
                }
            }
            FactorArgument::Group(inner) | FactorArgument::TupleProj { tuple: inner, .. } => {
                field_reads(inner, reads);
            }
            FactorArgument::VariantRead {
                value,
                adt,
                variant,
                part,
            } => {
                field_reads(value, reads);
                match part {
                    VariantPart::Is => {}
                    VariantPart::Field(_) => reads.push((value, adt, variant)),
                }
            }
        }
    }
}

// Tests drive the private `Codegen::comparison`: a `ComparisonExprArgument`
// is built only inside flowlog-planner, so the public functions can be
// reached only with no comparison at all.
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flowlog_parser::Constant;
    use flowlog_planner::planner::TransformationArgument::KV;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;

    fn arg(init: FactorArgument) -> ArithmeticArgument {
        ArithmeticArgument {
            init,
            rest: Vec::new(),
        }
    }

    /// Lowers `v.0 op v.1` in a key-value closure whose two value columns
    /// have type `ty`.
    fn kv_comparison(
        op: ComparisonOperator,
        right: ArithmeticArgument,
        ty: DataType,
        string_intern: bool,
    ) -> String {
        let input_type: KvTypes = (Vec::new(), vec![ty.clone(), ty]);
        codegen("")
            .comparison(
                &op,
                &arg(FactorArgument::Var(KV((false, 0)))),
                &right,
                string_intern,
                (&input_type, None),
                &|cg, arg| cg.kv_arithmetic(arg, string_intern, &input_type),
            )
            .expect("kv comparison")
            .to_string()
    }

    /// A comparison tests the variant of each value it reads a field of,
    /// the value of an inner field's read after the read it is made of.
    #[test]
    fn a_comparison_finds_the_values_it_reads_fields_of() {
        let source = ".type Val = Top {} | Cst { n: int32 }\n\
                      .type Wrap = W { inner: Val }\n\
                      .decl R(x: int32)\nR(1).\n.output R\n";
        let program = codegen(source).program;
        let [val, wrap] = program.adts()[..] else {
            panic!("expected the two types");
        };
        let read = |value, adt: &AdtType, variant: &str, part| {
            arg(FactorArgument::VariantRead {
                value: Box::new(value),
                adt: Arc::new(adt.clone()),
                variant: variant.to_string(),
                part,
            })
        };
        let column = || arg(FactorArgument::Var(KV((false, 0))));
        let inner = read(column(), wrap, "W", VariantPart::Field(0));
        let number = read(inner.clone(), val, "Cst", VariantPart::Field(0));
        let test = read(column(), wrap, "W", VariantPart::Is);

        let mut reads = Vec::new();
        field_reads(&number, &mut reads);
        field_reads(&test, &mut reads);
        let found: Vec<(String, &str)> = reads
            .iter()
            .map(|(value, _, variant)| (value.to_string(), *variant))
            .collect();
        assert_eq!(
            found,
            [(column().to_string(), "W"), (inner.to_string(), "Cst")]
        );
    }

    /// A `bool` literal adds nothing to a comparison: the other side is
    /// the predicate, negated for `== false` and `!= true`.
    // Cases: operator, literal, predicate.
    #[rstest]
    #[case(ComparisonOperator::Equal, "True", quote! { v.0 })]
    #[case(ComparisonOperator::NotEqual, "False", quote! { v.0 })]
    #[case(ComparisonOperator::Equal, "False", quote! { !v.0 })]
    #[case(ComparisonOperator::NotEqual, "True", quote! { !v.0 })]
    fn a_comparison_with_a_bool_literal_is_the_other_side(
        #[case] op: ComparisonOperator,
        #[case] literal: &str,
        #[case] expected: TokenStream,
    ) {
        let right = arg(FactorArgument::Const(Constant::new(
            DataType::Bool,
            literal,
        )));
        assert_eq!(
            kv_comparison(op, right, DataType::Bool, false),
            expected.to_string()
        );
    }

    #[test]
    fn a_bool_literal_on_the_left_reads_the_right_side() {
        let input_type: KvTypes = (Vec::new(), vec![DataType::Bool, DataType::Bool]);
        let predicate = codegen("")
            .comparison(
                &ComparisonOperator::Equal,
                &arg(FactorArgument::Const(Constant::new(
                    DataType::Bool,
                    "False",
                ))),
                &arg(FactorArgument::Var(KV((false, 1)))),
                false,
                (&input_type, None),
                &|cg, arg| cg.kv_arithmetic(arg, false, &input_type),
            )
            .expect("kv comparison");
        assert_eq!(predicate.to_string(), quote! { !v.1 }.to_string());
    }

    #[test]
    fn no_comparison_is_no_predicate() {
        let input_type: KvTypes = (Vec::new(), Vec::new());
        let pred = codegen("")
            .kv_compare_predicate(&[], false, &input_type)
            .expect("nothing to lower");
        assert!(pred.is_none());
    }

    // Cases: operator, infix.
    #[rstest]
    #[case(ComparisonOperator::Equal, quote! { == })]
    #[case(ComparisonOperator::NotEqual, quote! { != })]
    #[case(ComparisonOperator::GreaterThan, quote! { > })]
    #[case(ComparisonOperator::GreaterEqualThan, quote! { >= })]
    #[case(ComparisonOperator::LessThan, quote! { < })]
    #[case(ComparisonOperator::LessEqualThan, quote! { <= })]
    fn a_numeric_comparison_is_its_infix_operator(
        #[case] op: ComparisonOperator,
        #[case] infix: TokenStream,
    ) {
        assert_eq!(
            kv_comparison(
                op,
                arg(FactorArgument::Var(KV((false, 1)))),
                DataType::Int32,
                false
            ),
            quote! { v.0 #infix v.1 }.to_string()
        );
    }

    /// Interned keys order by insertion, so only an ordering resolves them.
    // Cases: operator, expression.
    #[rstest]
    #[case(
        ComparisonOperator::LessThan,
        quote! {
            ::flowlog_runtime::intern::resolve(v.0)
                < ::flowlog_runtime::intern::resolve(v.1)
        }
    )]
    #[case(ComparisonOperator::Equal, quote! { v.0 == v.1 })]
    fn an_interned_string_ordering_compares_the_text(
        #[case] op: ComparisonOperator,
        #[case] expected: TokenStream,
    ) {
        assert_eq!(
            kv_comparison(
                op,
                arg(FactorArgument::Var(KV((false, 1)))),
                DataType::String,
                true
            ),
            expected.to_string()
        );
    }

    #[test]
    fn a_negated_contains_tests_the_right_side_for_the_left() {
        assert_eq!(
            kv_comparison(
                ComparisonOperator::Contains { negated: true },
                arg(FactorArgument::Var(KV((false, 1)))),
                DataType::String,
                false
            ),
            quote! {
                ! v.1.clone().as_str().contains(v.0.clone().as_str())
            }
            .to_string()
        );
    }

    /// A literal pattern compiles once, anchored, into a static.
    #[test]
    fn a_literal_match_pattern_compiles_once() {
        let input_type: KvTypes = (Vec::new(), vec![DataType::String]);
        let pattern = arg(FactorArgument::Const(Constant::new(
            DataType::String,
            "a.*",
        )));
        let tokens = codegen("")
            .comparison(
                &ComparisonOperator::Match { negated: false },
                &pattern,
                &arg(FactorArgument::Var(KV((false, 0)))),
                false,
                (&input_type, None),
                &|cg, arg| cg.kv_arithmetic(arg, false, &input_type),
            )
            .expect("match comparison");
        assert_eq!(
            tokens.to_string(),
            quote! {{
                static RE: ::std::sync::LazyLock<
                    Option<::flowlog_runtime::regex::Regex>,
                > = ::std::sync::LazyLock::new(|| {
                    ::flowlog_runtime::regex::Regex::new("^(?:a.*)$").ok()
                });
                RE.as_ref().is_some_and(|re| re.is_match(v.0.clone().as_str()))
            }}
            .to_string()
        );
    }

    /// A pattern read from a column compiles, anchored, on every row.
    #[test]
    fn a_computed_match_pattern_compiles_per_row() {
        assert_eq!(
            kv_comparison(
                ComparisonOperator::Match { negated: false },
                arg(FactorArgument::Var(KV((false, 1)))),
                DataType::String,
                false
            ),
            quote! {
                ::flowlog_runtime::regex::Regex::new(&format!("^(?:{})$", v.0.clone().as_str()))
                    .map_or(false, |re| re.is_match(v.1.clone().as_str()))
            }
            .to_string()
        );
    }
}
