//! External function declarations for FlowLog programs.
//!
//! Syntax: `.extern fn name(p1: type1, p2: type2) -> ret_type`

use std::fmt;

use educe::Educe;
use flowlog_common::Span;

use super::Attribute;
use crate::Lexeme;
use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::error::grammar_bug;
use crate::types::DataType;
use crate::types::TypeId;
use crate::types::TypeRegistry;

/// An external (user-defined) scalar function declared with `.extern fn`.
///
/// A declaration read from source starts with its types as names only,
/// and is resolved once those names are looked up. Every function of a
/// [`Program`](crate::Program) is resolved.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq)]
pub struct ExternFn {
    name: String,
    params: Vec<Attribute>,
    /// The return type as the declaration names it.
    #[educe(PartialEq(ignore))]
    ret_type_name: String,
    #[educe(PartialEq(ignore))]
    ret_type_span: Span,
    /// `None` until the declaration is resolved.
    ret_type: Option<DataType>,
    /// `None` until the declaration is resolved.
    ret_type_id: Option<TypeId>,
    #[educe(PartialEq(ignore))]
    span: Span,
}

impl ExternFn {
    /// Function name (a valid Rust identifier).
    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Typed parameter list.
    #[must_use]
    #[inline]
    pub fn params(&self) -> &[Attribute] {
        &self.params
    }

    /// The storage type of the value the function returns.
    ///
    /// # Panics
    ///
    /// Panics if the declaration is not resolved.
    #[must_use]
    #[inline]
    pub fn ret_type(&self) -> DataType {
        self.ret_type
            .clone()
            .expect("a program's extern functions have their types resolved")
    }

    /// Which declared type the function returns. A subtype of it, or another
    /// tuple of the same fields, is stored the same way and is another type.
    ///
    /// # Panics
    ///
    /// Panics if the declaration is not resolved.
    #[must_use]
    #[inline]
    pub(crate) fn ret_type_id(&self) -> TypeId {
        self.ret_type_id
            .expect("a program's extern functions have their types resolved")
    }

    /// Span of the `.extern fn` declaration.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }

    /// Number of parameters (arity). Tests only; production code uses `params().len()`.
    #[cfg(test)]
    #[must_use]
    #[inline]
    pub fn arity(&self) -> usize {
        self.params.len()
    }

    /// Resolves the type name of each parameter and of the result in
    /// `registry`.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError::UnknownExternFnType`] if `registry` holds no
    /// type of one of those names.
    pub(crate) fn resolve(&mut self, registry: &TypeRegistry) -> Result<(), ParseError> {
        for param in &mut self.params {
            // The attribute's own error speaks of a relation's column.
            param.resolve(registry).map_err(|err| match err {
                ParseError::UnknownAttributeType { span, name } => {
                    ParseError::UnknownExternFnType {
                        span,
                        function: self.name.clone(),
                        name,
                    }
                }
                other => other,
            })?;
        }
        let Some(ret_type_id) = registry.lookup(&self.ret_type_name) else {
            return Err(ParseError::UnknownExternFnType {
                span: self.ret_type_span,
                function: self.name.clone(),
                name: self.ret_type_name.clone(),
            });
        };
        self.ret_type = Some(registry.root_primitive(ret_type_id));
        self.ret_type_id = Some(ret_type_id);
        Ok(())
    }
}

impl Lexeme for ExternFn {
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::extern_fn);
        let span = node.span();
        let mut children = node.children();

        children.require(Rule::fn_kw)?;
        let name = children.next_any("name")?.text().to_string();

        let mut params = Vec::new();
        let mut ret_type = None;
        for child in children {
            match child.rule() {
                Rule::extern_fn_params => {
                    for param in child.children() {
                        params.push(parse_param(param)?);
                    }
                }
                // A primitive right before the next item's `.` is a bare
                // `data_type`.
                Rule::type_ref | Rule::data_type => ret_type = Some(child),
                _ => {}
            }
        }

        let ret_type = ret_type.ok_or_else(|| grammar_bug("extern fn missing return type"))?;
        Ok(Self {
            name,
            params,
            ret_type_name: ret_type.text().trim().to_string(),
            ret_type_span: ret_type.span(),
            ret_type: None,
            ret_type_id: None,
            span,
        })
    }
}

impl fmt::Display for ExternFn {
    /// Writes the declaration with its types as written.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ".extern fn {}(", self.name)?;
        for (i, attr) in self.params.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            attr.fmt(f)?;
        }
        write!(f, ") -> {}", self.ret_type_name)
    }
}

/// Reads the unresolved column an `extern_fn_param` node (`name: type`)
/// declares.
fn parse_param(node: Node) -> Result<Attribute, ParseError> {
    let mut parts = node.children();
    let name = parts.next_any("name")?;
    let ty = parts.next_any("type")?;
    let type_name = ty.text().trim().to_string();
    Ok(Attribute::new(name.text(), type_name, ty.span(), None))
}

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use pest::Parser as _;
    use pest::error::ErrorVariant;
    use rstest::rstest;

    use super::*;
    use crate::FlowLogParser;
    use crate::assert_err;
    use crate::declaration::TypeDecl;
    use crate::test_harness::parse_node;
    use crate::test_harness::parse_pair;

    #[rstest]
    #[case(".extern fn as(x: number) -> number")]
    #[case(".extern fn f(as: number) -> number")]
    #[case(".extern fnname(x: number) -> number")]
    fn extern_syntax_separates_keywords_from_names(#[case] source: &str) {
        let err = FlowLogParser::parse(Rule::extern_fn, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    fn ext(src: &str) -> ExternFn {
        let node = Node::new(parse_pair(Rule::extern_fn, src), FileId::new(0));
        let mut ext: ExternFn = node.lower().expect("extern_fn parses");
        ext.resolve(&TypeRegistry::new()).expect("built-in types");
        ext
    }

    #[test]
    fn parse_scalar_no_params() {
        let ext = ext(".extern fn get_time() -> int64");
        assert_eq!(ext.name(), "get_time");
        assert!(ext.params().is_empty());
        assert_eq!(ext.ret_type(), DataType::Int64);
    }

    #[test]
    fn parse_scalar_with_params() {
        let ext = ext(".extern fn my_hash(x: int64, y: int32) -> int64");
        assert_eq!(ext.name(), "my_hash");
        assert_eq!(ext.arity(), 2);
        assert_eq!(ext.params()[0].name(), "x");
        assert_eq!(*ext.params()[0].data_type(), DataType::Int64);
        assert_eq!(ext.params()[1].name(), "y");
        assert_eq!(*ext.params()[1].data_type(), DataType::Int32);
        assert_eq!(ext.ret_type(), DataType::Int64);
    }

    /// Resolving looks each type name up: a parameter and the result of a
    /// declared type get the storage type it stands for.
    #[test]
    fn resolve_gives_a_declaration_the_types_its_names_stand_for() {
        let range: TypeDecl = parse_node(
            Rule::type_alias_decl,
            ".type Range = (lo: int32, hi: int32)",
        );
        let mut registry = TypeRegistry::new();
        registry.register_all(&[range]).unwrap();
        let mut ext: ExternFn = parse_node(
            Rule::extern_fn,
            ".extern fn clip(r: Range, by: int32) -> Range",
        );
        ext.resolve(&registry).unwrap();
        let range = DataType::FixedTuple(vec![DataType::Int32, DataType::Int32]);
        assert_eq!(ext.params()[0].data_type(), &range);
        assert_eq!(ext.params()[1].data_type(), &DataType::Int32);
        assert_eq!(ext.ret_type(), range);
        assert_eq!(Some(ext.ret_type_id()), registry.lookup("Range"));
    }

    /// A primitive result ends where the next item's `.` begins, with no
    /// space between them, and does not take that item's word into its
    /// name.
    #[test]
    fn a_primitive_result_ends_at_the_dot_of_the_next_item() {
        let mut ext: ExternFn = parse_node(Rule::extern_fn, ".extern fn f() -> number.output R");
        ext.resolve(&TypeRegistry::new()).unwrap();
        assert_eq!(ext.ret_type(), DataType::Int32);
    }

    // Cases: declaration, span of the unknown name.
    #[rstest]
    #[case::of_a_parameter(".extern fn f(x: Missing) -> int32", (16, 23))]
    #[case::of_the_result(".extern fn f(x: int32) -> Missing", (26, 33))]
    fn resolve_of_an_unknown_type_name_is_rejected_at_the_name(
        #[case] source: &str,
        #[case] at: (u32, u32),
    ) {
        let mut ext: ExternFn = parse_node(Rule::extern_fn, source);
        assert_err!(
            ext.resolve(&TypeRegistry::new()),
            ParseError::UnknownExternFnType { span, function, name }
                if function == "f" && name == "Missing" && (span.start(), span.end()) == at
        );
    }

    /// Display round-trips the surface syntax, with and without parameters.
    #[test]
    fn display_round_trips_surface_syntax() {
        for src in [
            ".extern fn get_time() -> int64",
            ".extern fn my_hash(x: int64, y: int32) -> int64",
        ] {
            assert_eq!(ext(src).to_string(), src);
        }
    }

    /// A declaration displays the names it is written with, before and
    /// after they are resolved: the storage type of `Range` is no type a
    /// declaration can name, and that of `number` is spelled otherwise.
    #[test]
    fn a_declaration_displays_its_types_as_written() {
        let range: TypeDecl = parse_node(
            Rule::type_alias_decl,
            ".type Range = (lo: int32, hi: int32)",
        );
        let mut registry = TypeRegistry::new();
        registry.register_all(&[range]).unwrap();
        let source = ".extern fn clip(r: Range, by: number) -> Range";
        let mut ext: ExternFn = parse_node(Rule::extern_fn, source);
        assert_eq!(ext.to_string(), source);
        ext.resolve(&registry).unwrap();
        assert_eq!(ext.to_string(), source);
    }
}
