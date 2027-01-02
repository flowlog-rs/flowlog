//! Semilattice declarations for FlowLog programs.
//!
//! Syntax: `.extern semilattice name<type>`

use std::fmt;

use educe::Educe;
use flowlog_common::Span;

use crate::Lexeme;
use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::types::DataType;
use crate::types::TypeId;
use crate::types::TypeRegistry;

/// A semilattice declared with `.extern semilattice`: the merge of a
/// semilattice column `c: name<type>`, which the function `name` defines
/// outside the program by merging one value of the type into another.
///
/// A declaration read from source starts with its type as a name only,
/// and is resolved once that name is looked up. Every semilattice of a
/// [`Program`](crate::Program) is resolved.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq)]
pub struct ExternSemilattice {
    name: String,
    /// The type as the declaration names it.
    #[educe(PartialEq(ignore))]
    type_name: String,
    #[educe(PartialEq(ignore))]
    type_span: Span,
    /// `None` until the declaration is resolved.
    data_type: Option<DataType>,
    /// `None` until the declaration is resolved.
    type_id: Option<TypeId>,
    #[educe(PartialEq(ignore))]
    span: Span,
}

impl ExternSemilattice {
    /// The semilattice's name, which is the name of its function.
    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The name the declaration gives its type.
    #[must_use]
    #[inline]
    pub(crate) fn type_name(&self) -> &str {
        &self.type_name
    }

    /// The storage type of the values the function merges.
    ///
    /// # Panics
    ///
    /// Panics if the declaration is not resolved.
    #[must_use]
    #[inline]
    pub fn data_type(&self) -> &DataType {
        self.data_type
            .as_ref()
            .expect("a program's semilattices have their types resolved")
    }

    /// Which declared type the function merges. A subtype of it, or another
    /// tuple of the same fields, is stored the same way and is another type.
    ///
    /// # Panics
    ///
    /// Panics if the declaration is not resolved.
    #[must_use]
    #[inline]
    pub(crate) fn type_id(&self) -> TypeId {
        self.type_id
            .expect("a program's semilattices have their types resolved")
    }

    /// Span of the `.extern semilattice` declaration.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }

    /// Resolves the declaration's type name in `registry`.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError::UnknownSemilatticeType`] if `registry` holds
    /// no type of that name.
    pub(crate) fn resolve(&mut self, registry: &TypeRegistry) -> Result<(), ParseError> {
        let Some(type_id) = registry.lookup(&self.type_name) else {
            return Err(ParseError::UnknownSemilatticeType {
                span: self.type_span,
                semilattice: self.name.clone(),
                name: self.type_name.clone(),
            });
        };
        self.data_type = Some(registry.root_primitive(type_id));
        self.type_id = Some(type_id);
        Ok(())
    }
}

impl Lexeme for ExternSemilattice {
    /// Reads the unresolved declaration an `extern_semilattice` node
    /// makes.
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::extern_semilattice);
        let span = node.span();
        let mut children = node.children();
        children.require(Rule::semilattice_kw)?;
        let name = children.require(Rule::identifier)?.text().to_string();
        let type_ref = children.require(Rule::type_ref)?;
        Ok(Self {
            name,
            type_name: type_ref.text().trim().to_string(),
            type_span: type_ref.span(),
            data_type: None,
            type_id: None,
            span,
        })
    }
}

impl fmt::Display for ExternSemilattice {
    /// Writes the declaration with its type as written.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ".extern semilattice {}<{}>", self.name, self.type_name)
    }
}

#[cfg(test)]
mod tests {
    use pest::Parser as _;
    use pest::error::ErrorVariant;
    use rstest::rstest;

    use super::*;
    use crate::FlowLogParser;
    use crate::assert_err;
    use crate::test_harness::parse_node;

    /// `semilattice` and the name are separate words, a keyword names no
    /// semilattice, and the type is not optional.
    #[rstest]
    #[case(".extern semilatticejoin<int32>")]
    #[case(".extern semilattice min<int32>")]
    #[case(".extern semilattice join")]
    fn a_malformed_declaration_is_a_syntax_error(#[case] source: &str) {
        let err = FlowLogParser::parse(Rule::extern_semilattice, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    /// Resolving looks the type name up: an alias gets the type it
    /// stands for.
    #[test]
    fn resolve_gives_a_declaration_the_type_its_name_stands_for() {
        let mut decl: ExternSemilattice =
            parse_node(Rule::extern_semilattice, ".extern semilattice gcd<number>");
        decl.resolve(&TypeRegistry::new()).unwrap();
        assert_eq!(decl.data_type(), &DataType::Int32);
    }

    #[test]
    fn resolve_of_an_unknown_type_name_is_rejected_at_the_name() {
        let mut decl: ExternSemilattice =
            parse_node(Rule::extern_semilattice, ".extern semilattice join<Val>");
        assert_err!(
            decl.resolve(&TypeRegistry::new()),
            ParseError::UnknownSemilatticeType { span, semilattice, name }
                if semilattice == "join" && name == "Val" && (span.start(), span.end()) == (25, 28)
        );
    }

    #[test]
    fn a_declaration_roundtrips_through_display() {
        let source = ".extern semilattice join<Val>";
        let decl: ExternSemilattice = parse_node(Rule::extern_semilattice, source);
        assert_eq!(decl.to_string(), source);
    }
}
