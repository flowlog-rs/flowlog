//! Variant expressions for FlowLog Datalog programs.
//!
//! - [`VariantExpr`]: a variant of an algebraic data type applied to one
//!   argument per field (`$Cst(x + 1)`).
//! - [`VariantRead`]: what a pattern reads of a value, whether it is one
//!   variant or one of that variant's fields.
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
use crate::Rule;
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

    /// Variables this variant binds as a pattern in a positive atom: each
    /// argument that is a variable alone, those of the patterns among its
    /// arguments included. A variable inside any other argument is read,
    /// and a `_` binds nothing.
    #[must_use]
    pub fn bound_vars(&self) -> Vec<&Variable> {
        let mut bound = Vec::new();
        for arg in &self.args {
            if let Some(var) = arg.as_var() {
                bound.push(var);
            } else if let Some(inner) = arg.as_variant() {
                bound.extend(inner.bound_vars());
            }
        }
        bound
    }

    /// The read of `part` out of `value`, taken as this variant: what a
    /// match of `value` against this pattern reads of it.
    ///
    /// Returns an internal error before assembly, as [`Self::adt`] does.
    pub(crate) fn read_of(
        &self,
        value: Arithmetic,
        part: VariantPart,
    ) -> Result<Arithmetic, ParseError> {
        let adt = Arc::clone(self.adt()?);
        let read = VariantRead::new(value, adt, self.name.clone(), part, self.span);
        Ok(Arithmetic::new(Factor::VariantRead(read), vec![]))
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

/// What a [`VariantRead`] reads of its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum VariantPart {
    /// Whether the value is the variant: a boolean.
    Is,
    /// The variant's field at this position. Only a value that is the
    /// variant has one, so a rule reads it beside the [`Self::Is`] test.
    Field(usize),
}

/// One part of a value of an algebraic data type, seen as one of its
/// variants: the inverse of [`VariantExpr`]. It has no surface syntax:
/// assignment substitution makes them when it lowers a pattern,
/// `v = $Cst(x)` testing that `v` is a `Cst` and giving `x` the value of
/// its field.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct VariantRead {
    value: Box<Arithmetic>,
    adt: Arc<AdtType>,
    name: String,
    part: VariantPart,
    /// The pattern's.
    #[educe(PartialEq(ignore), Hash(ignore))]
    span: Span,
}

impl VariantRead {
    pub(crate) fn new(
        value: Arithmetic,
        adt: Arc<AdtType>,
        name: String,
        part: VariantPart,
        span: Span,
    ) -> Self {
        Self {
            value: Box::new(value),
            adt,
            name,
            part,
            span,
        }
    }

    /// The value read.
    #[must_use]
    #[inline]
    pub fn value(&self) -> &Arithmetic {
        &self.value
    }

    #[inline]
    pub(crate) fn value_mut(&mut self) -> &mut Arithmetic {
        &mut self.value
    }

    /// The algebraic data type that declares the variant.
    #[must_use]
    #[inline]
    pub fn adt(&self) -> &Arc<AdtType> {
        &self.adt
    }

    /// Variant name.
    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    #[inline]
    pub fn part(&self) -> VariantPart {
        self.part
    }

    /// Source location of the pattern this read was lowered from.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }
}

impl fmt::Display for VariantRead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { value, name, .. } = self;
        match self.part {
            VariantPart::Is => write!(f, "({value}) is ${name}"),
            VariantPart::Field(index) => write!(f, "({value}).${name}.{index}"),
        }
    }
}

/// Lowers a `variant` node: one with arguments to a [`VariantExpr`], and
/// one without, `$Top()`, to the constant that names the variant. Neither
/// has its type looked up yet. An argument is an expression or a `_`.
pub(super) fn lower_variant(node: Node) -> Result<Factor, ParseError> {
    let span = node.span();
    let mut children = node.children();
    let name = children.next_any("variant name")?.text().to_string();
    let args: Vec<Arithmetic> = children
        .map(|arg| match arg.rule() {
            Rule::placeholder => Ok(Arithmetic::new(Factor::Placeholder, vec![])),
            _ => arg.lower(),
        })
        .collect::<Result<_, _>>()?;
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
    #[case("$Pair(_, x)", "Pair", 2)]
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
