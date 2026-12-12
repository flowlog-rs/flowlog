//! Variant expressions: a value of an algebraic data type built from its
//! fields.
//!
//! - [`VariantExpr`]: `$Cst(x + 1)`, a variant applied to one value per
//!   field.
//! - [`lower_variant`]: lowers the grammar's one rule for a variant, which
//!   makes a variant without fields, `$Top()`, a [`Constant`] instead.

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

/// `$Variant(e0, e1, ...)`: the value of an algebraic data type whose
/// variant is `Variant` and whose fields are the values of `e0, e1, ...`,
/// of which there is at least one.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct VariantExpr {
    variant: String,
    fields: Vec<Arithmetic>,
    adt: Option<Arc<AdtType>>,
    #[educe(PartialEq(ignore), Hash(ignore))]
    span: Span,
}

impl VariantExpr {
    /// The variant's name as written.
    #[must_use]
    #[inline]
    pub fn variant(&self) -> &str {
        &self.variant
    }

    /// The value of each field, in source order.
    #[must_use]
    #[inline]
    pub fn fields(&self) -> &[Arithmetic] {
        &self.fields
    }

    #[inline]
    pub(crate) fn fields_mut(&mut self) -> &mut [Arithmetic] {
        &mut self.fields
    }

    /// The algebraic data type that declares the variant.
    ///
    /// # Errors
    ///
    /// Returns an internal error before assembly: assembly resolves every
    /// variant or rejects the program.
    pub fn adt(&self) -> Result<&Arc<AdtType>, ParseError> {
        self.adt
            .as_ref()
            .ok_or_else(|| grammar_bug(format!("variant `{self}` was not resolved")))
    }

    /// The type the variant declares for each field, in declaration
    /// order. Its length is the number of fields the variant has, which
    /// [`Self::fields`] matches once the program type-checks.
    ///
    /// # Errors
    ///
    /// Returns an internal error before assembly, as [`Self::adt`] does.
    pub fn field_types(&self) -> Result<&[DataType], ParseError> {
        let declared = self.adt()?.variant(&self.variant).ok_or_else(|| {
            grammar_bug(format!(
                "variant `{self}` was resolved to a type that does not declare it"
            ))
        })?;
        Ok(declared.fields())
    }

    #[inline]
    pub(crate) fn set_adt(&mut self, adt: Arc<AdtType>) {
        self.adt = Some(adt);
    }

    /// Source location this expression was parsed from.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }

    /// Variables in the fields, in order of appearance.
    #[must_use]
    pub fn vars(&self) -> Vec<&Variable> {
        self.fields.iter().flat_map(Arithmetic::vars).collect()
    }
}

impl fmt::Display for VariantExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let fields = self
            .fields
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        write!(f, "${}({fields})", self.variant)
    }
}

/// Lowers a `variant` node: a variant without fields to the constant that
/// names it, its type not yet looked up, and a variant with fields to a
/// [`VariantExpr`].
pub(super) fn lower_variant(node: Node) -> Result<Factor, ParseError> {
    let span = node.span();
    let mut children = node.children();
    let variant = children.next_any("variant name")?.text().to_string();
    let fields: Vec<Arithmetic> = children.map(Node::lower).collect::<Result<_, _>>()?;
    Ok(if fields.is_empty() {
        Factor::Const(Constant::new(DataType::VariantLit, variant))
    } else {
        Factor::Variant(VariantExpr {
            variant,
            fields,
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
    use crate::test_harness::parse_pair;

    fn variant(src: &str) -> Factor {
        lower_variant(Node::new(parse_pair(Rule::variant, src), FileId::new(0))).unwrap()
    }

    #[rstest]
    #[case("$Cst(1)", "Cst", 1)]
    #[case("$Pair(x + 1, \"a\")", "Pair", 2)]
    #[case("$W($Cst(n))", "W", 1)]
    fn a_variant_with_fields_lowers_to_an_unresolved_expr(
        #[case] src: &str,
        #[case] name: &str,
        #[case] fields: usize,
    ) {
        let Factor::Variant(expr) = variant(src) else {
            panic!("expected a variant expression for `{src}`");
        };
        assert_eq!((expr.variant(), expr.fields().len()), (name, fields));
        assert_eq!(expr.to_string(), src);
        assert!(expr.adt().is_err());
    }

    #[rstest]
    #[case::tight("$Pos()")]
    #[case::spaced("$ Pos ( )")]
    fn a_variant_without_fields_lowers_to_its_name_unresolved(#[case] src: &str) {
        let expected = Constant::new(DataType::VariantLit, "Pos");
        assert_eq!(variant(src), Factor::Const(expected));
    }
}
