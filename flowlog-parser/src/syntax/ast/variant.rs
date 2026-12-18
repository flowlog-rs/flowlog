//! Variant expressions for FlowLog Datalog programs.
//!
//! - [`VariantExpr`]: a variant of an algebraic data type applied to one
//!   argument per field (`$Cst(x + 1)`).
//! - [`lower_variant`]: lowers the grammar's `variant` rule, which also
//!   spells a variant without fields (`$Top()`); that one becomes a
//!   [`Constant`].

use std::fmt;
use std::sync::Arc;

use educe::Educe;
use flowlog_common::Span;

use super::Arithmetic;
use super::Constant;
use super::Factor;
use super::Variable;
use crate::AdtType;
use crate::DataType;
use crate::Node;
use crate::error::ParseError;
use crate::error::grammar_bug;

/// A variant applied to one argument per field, `$Cst(x + 1)`: builds the
/// value of its algebraic data type whose fields hold the arguments'
/// values. It has at least one argument: a variant without fields,
/// `$Top()`, is a [`Constant`].
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct VariantExpr {
    name: String,
    args: Vec<Arithmetic>,
    adt: Option<Arc<AdtType>>,
    #[educe(PartialEq(ignore), Hash(ignore))]
    span: Span,
}

impl VariantExpr {
    /// Source location this expression was parsed from.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }

    /// Variant name.
    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Argument expressions, in source order.
    #[must_use]
    #[inline]
    pub fn args(&self) -> &[Arithmetic] {
        &self.args
    }

    #[inline]
    pub(crate) fn args_mut(&mut self) -> &mut [Arithmetic] {
        &mut self.args
    }

    /// Variables appearing in the argument expressions.
    #[must_use]
    pub fn vars(&self) -> Vec<&Variable> {
        self.args.iter().flat_map(Arithmetic::vars).collect()
    }

    /// The algebraic data type that declares the variant.
    ///
    /// Returns an internal error before assembly: assembly resolves every
    /// variant or rejects the program.
    pub fn adt(&self) -> Result<&Arc<AdtType>, ParseError> {
        self.adt
            .as_ref()
            .ok_or_else(|| grammar_bug(format!("variant `{self}` was not resolved")))
    }

    #[inline]
    pub(crate) fn set_adt(&mut self, adt: Arc<AdtType>) {
        self.adt = Some(adt);
    }

    /// The type the variant declares for each field, in declaration order.
    /// A program whose names resolved gives one argument per field.
    ///
    /// Returns an internal error before assembly, as [`Self::adt`] does.
    pub fn field_types(&self) -> Result<&[DataType], ParseError> {
        let adt = self.adt()?;
        let declared = adt.variant(&self.name).ok_or_else(|| {
            grammar_bug(format!(
                "variant `{self}` was resolved to `{}`, which does not declare it",
                adt.name()
            ))
        })?;
        Ok(declared.fields())
    }
}

impl fmt::Display for VariantExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let args = self
            .args
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        write!(f, "${}({args})", self.name)
    }
}

/// Lowers a `variant` node: one with arguments to a [`VariantExpr`], and
/// one without, `$Top()`, to the constant that names the variant. Neither
/// has its type looked up yet.
pub(super) fn lower_variant(node: Node) -> Result<Factor, ParseError> {
    let span = node.span();
    let mut children = node.children();
    let name = children.next_any("variant name")?.text().to_string();
    let args: Vec<Arithmetic> = children.map(Node::lower).collect::<Result<_, _>>()?;
    Ok(if args.is_empty() {
        Factor::Const(Constant::new(DataType::VariantLit, name))
    } else {
        Factor::Variant(VariantExpr {
            name,
            args,
            adt: None,
            span,
        })
    })
}

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use rstest::rstest;

    use super::*;
    use crate::Rule;
    use crate::assert_err;
    use crate::test_harness::parse_pair;

    fn lower(src: &str) -> Factor {
        lower_variant(Node::new(parse_pair(Rule::variant, src), FileId::new(0))).unwrap()
    }

    // Cases: source, variant name, number of arguments.
    #[rstest]
    #[case("$Cst(1)", "Cst", 1)]
    #[case("$Pair(x + 1, \"a\")", "Pair", 2)]
    #[case("$W($Cst(n))", "W", 1)]
    fn a_variant_with_arguments_lowers_to_an_unresolved_expr(
        #[case] src: &str,
        #[case] name: &str,
        #[case] args: usize,
    ) {
        let Factor::Variant(expr) = lower(src) else {
            panic!("expected a variant expression for `{src}`");
        };
        assert_eq!((expr.name(), expr.args().len()), (name, args));
        assert_eq!(expr.to_string(), src);
        assert_eq!(&src[expr.span().range()], src);
        assert_err!(expr.adt(), ParseError::Internal(_));
    }

    #[rstest]
    #[case::tight("$Pos()")]
    #[case::spaced("$ Pos ( )")]
    fn a_variant_without_arguments_lowers_to_the_constant_naming_it(#[case] src: &str) {
        let expected = Constant::new(DataType::VariantLit, "Pos");
        assert_eq!(lower(src), Factor::Const(expected));
    }
}
