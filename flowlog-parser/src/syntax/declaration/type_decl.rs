//! A `.type` declaration as written.
//!
//! [`TypeDecl`] names the types it refers to without looking them up;
//! [`crate::types::TypeRegistry::register_all`] resolves them.

use flowlog_common::Span;

use crate::Lexeme;
use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::error::grammar_bug;

// =============================================================================
// TypeDecl
// =============================================================================

/// One `.type` declaration.
#[derive(Debug, Clone)]
pub(crate) struct TypeDecl {
    name: String,
    kind: TypeDeclKind,
    span: Span,
}

impl TypeDecl {
    /// The declared type's name as written.
    #[must_use]
    #[inline]
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    #[inline]
    pub(crate) fn kind(&self) -> &TypeDeclKind {
        &self.kind
    }

    #[must_use]
    #[inline]
    pub(crate) fn span(&self) -> Span {
        self.span
    }

    pub(crate) fn set_name(&mut self, name: String) {
        self.name = name;
    }

    /// The name of every type this declaration refers to: the parent of
    /// an alias or subtype, each field type of a tuple or of a variant, or
    /// each member of a union.
    pub(crate) fn type_names(&self) -> impl Iterator<Item = &str> {
        // A declaration has a parent, fields, members or variants, never
        // two of them, so at most one of the four parts below holds a name.
        let (parent, fields, members, variants) = match &self.kind {
            TypeDeclKind::Alias(parent) | TypeDeclKind::Subtype(parent) => {
                (Some(parent), None, None, None)
            }
            TypeDeclKind::Tuple(fields) => (None, Some(fields), None, None),
            TypeDeclKind::Union(members) => (None, None, Some(members), None),
            TypeDeclKind::Adt(variants) => (None, None, None, Some(variants)),
        };
        let variant_fields = variants
            .into_iter()
            .flatten()
            .flat_map(|variant| &variant.fields);
        let field_types = fields
            .into_iter()
            .flatten()
            .chain(variant_fields)
            .map(|(_, field_type)| field_type);
        let members = members.into_iter().flatten();
        let names = parent.into_iter().chain(field_types).chain(members);
        names.map(String::as_str)
    }

    /// [`Self::type_names`], mutably.
    pub(crate) fn type_names_mut(&mut self) -> impl Iterator<Item = &mut String> {
        // A declaration has a parent, fields, members or variants, never
        // two of them, so at most one of the four parts below holds a name.
        let (parent, fields, members, variants) = match &mut self.kind {
            TypeDeclKind::Alias(parent) | TypeDeclKind::Subtype(parent) => {
                (Some(parent), None, None, None)
            }
            TypeDeclKind::Tuple(fields) => (None, Some(fields), None, None),
            TypeDeclKind::Union(members) => (None, None, Some(members), None),
            TypeDeclKind::Adt(variants) => (None, None, None, Some(variants)),
        };
        let variant_fields = variants
            .into_iter()
            .flatten()
            .flat_map(|variant| &mut variant.fields);
        let field_types = fields
            .into_iter()
            .flatten()
            .chain(variant_fields)
            .map(|(_, field_type)| field_type);
        let members = members.into_iter().flatten();
        parent.into_iter().chain(field_types).chain(members)
    }
}

impl Lexeme for TypeDecl {
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::type_alias_decl);
        let span = node.span();
        let mut children = node.children();

        let name = children.next_any("name")?.text().to_string();
        let op = children
            .next_any("operator")?
            .children()
            .next_any("inner op")?
            .rule();
        let rhs = children.next_any("RHS type")?;
        // `children()` consumes `rhs` below, so read its text first. It is
        // the parent's name unless the right side is a tuple, a union, or
        // an algebraic data type.
        let rhs_text = rhs.text().trim().to_string();

        let kind = if rhs.rule() == Rule::adt_type {
            // A data type names no parent, so it must be defined with `=`.
            if op != Rule::alias_op {
                return Err(ParseError::AdtSubtypeDecl { span, name });
            }
            TypeDeclKind::Adt(parse_adt_variants(rhs)?)
        } else if rhs.rule() == Rule::union_type {
            // A union names no one parent, so it must be defined with `=`.
            if op != Rule::alias_op {
                return Err(ParseError::UnionSubtypeDecl { span, name });
            }
            let members = rhs
                .children()
                .map(|member| member.text().trim().to_string())
                .collect();
            TypeDeclKind::Union(members)
        } else if let Some(tuple_type) = rhs.children().take_if(Rule::tuple_type) {
            // A tuple cannot be subtyped, so it must be defined with `=`.
            if op != Rule::alias_op {
                return Err(ParseError::TupleSubtypeDecl { span, name });
            }
            TypeDeclKind::Tuple(parse_fields(tuple_type.children())?)
        } else {
            match op {
                Rule::alias_op => TypeDeclKind::Alias(rhs_text),
                Rule::subtype_op => TypeDeclKind::Subtype(rhs_text),
                other => return Err(grammar_bug(format!("unexpected type op: {other:?}"))),
            }
        };
        Ok(Self { name, kind, span })
    }
}

/// Parses `tuple_field` nodes, the fields of a tuple type or of a variant,
/// into `(field_name, field_type)` pairs in source order.
fn parse_fields<'a>(
    nodes: impl Iterator<Item = Node<'a>>,
) -> Result<Vec<(String, String)>, ParseError> {
    let mut fields = Vec::new();
    for field in nodes {
        if field.rule() != Rule::tuple_field {
            return Err(grammar_bug(format!(
                "unexpected child where a field was expected: {:?}",
                field.rule()
            )));
        }
        let mut parts = field.children();
        let fname = parts.next_any("name")?.text().to_string();
        let ftype = parts.next_any("type")?.text().trim().to_string();
        fields.push((fname, ftype));
    }
    Ok(fields)
}

/// Parses an `adt_type` node into the variants of a [`TypeDeclKind::Adt`].
fn parse_adt_variants(adt_type: Node) -> Result<Vec<AdtVariant>, ParseError> {
    debug_assert_eq!(adt_type.rule(), Rule::adt_type);
    let mut variants = Vec::new();
    for variant in adt_type.children() {
        let span = variant.span();
        let mut parts = variant.children();
        let name = parts.next_any("variant name")?.text().to_string();
        variants.push(AdtVariant {
            name,
            fields: parse_fields(parts)?,
            span,
        });
    }
    Ok(variants)
}

// =============================================================================
// TypeDeclKind
// =============================================================================

/// The form of a `.type` declaration, holding each type it refers to by
/// the name written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TypeDeclKind {
    /// `.type X = Parent`.
    Alias(String),
    /// `.type X <: Parent`.
    Subtype(String),
    /// `.type X = (f0: T0, ...)`, as `(field_name, field_type)` pairs.
    Tuple(Vec<(String, String)>),
    /// `.type X = A | B`, as its members in source order.
    Union(Vec<String>),
    /// `.type X = A {} | B { f0: T0 }`, as its variants in source order.
    Adt(Vec<AdtVariant>),
}

// =============================================================================
// AdtVariant
// =============================================================================

/// One variant of an algebraic data type's declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AdtVariant {
    pub(crate) name: String,
    /// `(field_name, field_type)` pairs in source order.
    pub(crate) fields: Vec<(String, String)>,
    pub(crate) span: Span,
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use pest::Parser as _;
    use pest::error::ErrorVariant;
    use rstest::rstest;

    use super::*;
    use crate::FlowLogParser;
    use crate::assert_err;
    use crate::test_harness::parse_pair;

    #[rstest]
    #[case(".type as = number")]
    #[case(".type True = number")]
    #[case(".type Pair = (as: number)")]
    fn type_and_field_names_cannot_be_keywords(#[case] source: &str) {
        let err = FlowLogParser::parse(Rule::type_alias_decl, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    #[rstest]
    #[case::complete(true)]
    #[case::unclosed(false)]
    fn tuple_type_syntax_handles_nested_fields(#[case] closed: bool) {
        let close = if closed {
            ")".repeat(256)
        } else {
            String::new()
        };
        let source = format!("{}number{close}", "(field:".repeat(256));
        let result = FlowLogParser::parse(Rule::type_ref, &source);
        if closed {
            assert_eq!(result.unwrap().as_str(), source);
        } else {
            assert!(matches!(
                result.unwrap_err().variant,
                ErrorVariant::ParsingError { .. }
            ));
        }
    }

    fn type_decl(src: &str) -> Result<TypeDecl, ParseError> {
        Node::new(parse_pair(Rule::type_alias_decl, src), FileId::new(0)).lower()
    }

    fn fields(pairs: &[(&str, &str)]) -> TypeDeclKind {
        TypeDeclKind::Tuple(
            pairs
                .iter()
                .map(|&(name, ty)| (name.to_string(), ty.to_string()))
                .collect(),
        )
    }

    fn members(names: &[&str]) -> TypeDeclKind {
        TypeDeclKind::Union(names.iter().map(|name| name.to_string()).collect())
    }

    // Cases: source, declared name, kind.
    #[rstest]
    #[case::alias(".type Money = number", "Money", TypeDeclKind::Alias("number".to_string()))]
    #[case::subtype(
        ".type UserId <: number",
        "UserId",
        TypeDeclKind::Subtype("number".to_string())
    )]
    #[case::tuple(
        ".type Pair = (a: symbol, b: number)",
        "Pair",
        fields(&[("a", "symbol"), ("b", "number")])
    )]
    #[case::question_mark_fields(
        ".type Pair = (?var: symbol, ?as: number)",
        "Pair",
        fields(&[("?var", "symbol"), ("?as", "number")])
    )]
    #[case::union(
        ".type Place = City | cfg.Town\n  | symbol",
        "Place",
        members(&["City", "cfg.Town", "symbol"])
    )]
    // A member is read whole, even one that begins as a primitive is
    // spelled, bare or qualified.
    #[case::union_members_spelled_like_primitives(
        ".type U = numberTag | symbol.Kind | int32",
        "U",
        members(&["numberTag", "symbol.Kind", "int32"])
    )]
    // So is any other name of a type: an alias's parent, a tuple's field.
    #[case::parent_spelled_like_a_primitive(
        ".type A <: numberTag",
        "A",
        TypeDeclKind::Subtype("numberTag".to_string())
    )]
    #[case::tuple_fields_spelled_like_primitives(
        ".type Pair = (a: numberTag, b: symbol.Kind, c: int32)",
        "Pair",
        fields(&[("a", "numberTag"), ("b", "symbol.Kind"), ("c", "int32")])
    )]
    fn type_decl_lowers_each_form(
        #[case] source: &str,
        #[case] name: &str,
        #[case] kind: TypeDeclKind,
    ) {
        let decl = type_decl(source).unwrap();
        assert_eq!((decl.name(), decl.kind()), (name, &kind));
    }

    /// Braces make a variant: one name with them is a data type of one
    /// variant, where the name alone would be an alias's parent.
    // Cases: source, variant names.
    #[rstest]
    #[case::several(".type Sign = Neg {} | Zer {}\n  | Pos {}", &["Neg", "Zer", "Pos"])]
    #[case::one(".type Unit = Only {}", &["Only"])]
    fn an_adt_lowers_to_its_variants_in_source_order(
        #[case] source: &str,
        #[case] expected: &[&str],
    ) {
        let decl = type_decl(source).unwrap();
        let TypeDeclKind::Adt(variants) = decl.kind() else {
            panic!("`{source}` lowered to {:?}", decl.kind());
        };
        let names: Vec<&str> = variants
            .iter()
            .map(|variant| variant.name.as_str())
            .collect();
        assert_eq!(names, expected);
    }

    #[test]
    fn an_adt_declared_with_the_subtype_operator_is_rejected() {
        assert_err!(
            type_decl(".type Sign <: Neg {} | Pos {}"),
            ParseError::AdtSubtypeDecl { name, .. } if name == "Sign"
        );
    }

    #[test]
    fn a_variant_holds_its_fields_in_source_order() {
        let decl = type_decl(".type Val = Top {} | Pair { a: number, s: symbol }").unwrap();
        let TypeDeclKind::Adt(variants) = decl.kind() else {
            panic!("expected an algebraic data type, got {:?}", decl.kind());
        };
        let fields: Vec<&[(String, String)]> = variants
            .iter()
            .map(|variant| variant.fields.as_slice())
            .collect();
        let pair = [
            ("a".to_string(), "number".to_string()),
            ("s".to_string(), "symbol".to_string()),
        ];
        assert_eq!(fields, [&[][..], &pair[..]]);
    }

    #[test]
    fn a_declaration_refers_to_the_types_of_its_variants_fields() {
        let decl = type_decl(".type Wrap = W { inner: Val, n: number }").unwrap();
        let names: Vec<&str> = decl.type_names().collect();
        assert_eq!(names, ["Val", "number"]);
    }

    #[test]
    fn a_tuple_declared_with_the_subtype_operator_is_rejected() {
        assert_err!(
            type_decl(".type Pair <: (a: symbol, b: symbol)"),
            ParseError::TupleSubtypeDecl { .. }
        );
    }

    #[test]
    fn a_union_declared_with_the_subtype_operator_is_rejected() {
        assert_err!(
            type_decl(".type Place <: City | Town"),
            ParseError::UnionSubtypeDecl { name, .. } if name == "Place"
        );
    }

    /// A primitive ends where the next item's `.` begins, with no space
    /// between them, as it did before a `.` could continue a name that
    /// begins as a primitive is spelled.
    // Cases: the item written right after `.type N = number`.
    #[rstest]
    #[case::decl(".decl S(x: number)")]
    #[case::type_decl(".type M = number")]
    #[case::input(".input R")]
    #[case::output(".output R")]
    #[case::printsize(".printsize R")]
    #[case::include(".include \"lib.dl\"")]
    #[case::extern_fn(".extern fn f(a: number) -> number")]
    #[case::comp(".comp C {}")]
    #[case::init(".init c = C")]
    fn a_primitive_ends_at_the_dot_of_the_next_item(#[case] next: &str) {
        let source = format!(".type N = number{next}");
        FlowLogParser::parse(Rule::main_grammar, &source).unwrap();
    }

    /// `.override` begins an item of a component's body alone.
    #[test]
    fn a_primitive_ends_at_the_dot_of_an_override() {
        let source = ".comp C { .type N = number.override R }";
        FlowLogParser::parse(Rule::main_grammar, source).unwrap();
    }

    /// A dotted name stays one name when its second part only begins as a
    /// directive is spelled.
    #[test]
    fn a_dot_before_a_word_that_begins_as_a_directive_continues_the_name() {
        let decl = type_decl(".type A <: symbol.outputs").unwrap();
        assert_eq!(
            decl.kind(),
            &TypeDeclKind::Subtype("symbol.outputs".to_string())
        );
    }

    /// No item begins inside parentheses or angle brackets, so a `.` there
    /// continues the name, whatever word follows it: `symbol.output` is
    /// the member type `output` of an instance called `symbol`.
    // Cases: an item holding the type `symbol.output`.
    #[rstest]
    #[case::column(".decl R(x: symbol.output)")]
    #[case::semilattice_column(".decl R(x: number, m: min<symbol.output>)")]
    #[case::tuple_field(".type P = (a: symbol.output, b: number)")]
    #[case::cast("R(as(x, symbol.output)) :- K(x).")]
    #[case::component_argument(".init c = C<symbol.output>")]
    fn a_qualified_name_ending_as_a_directive_is_one_name_where_delimited(#[case] item: &str) {
        FlowLogParser::parse(Rule::main_grammar, item).unwrap();
    }

    /// A union's members are type names. An inline tuple is no member, so
    /// the declaration ends at the tuple and the `|` after it does not
    /// parse.
    #[test]
    fn an_inline_tuple_is_no_union_member() {
        let source = ".type Pair = (a: number) | number";
        let err = FlowLogParser::parse(Rule::main_grammar, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    // Cases: source, kind after `!` is appended to each type name.
    #[rstest]
    #[case::alias(".type A = T", TypeDeclKind::Alias("T!".to_string()))]
    #[case::subtype(".type A <: T", TypeDeclKind::Subtype("T!".to_string()))]
    #[case::tuple(".type A = (x: T, y: U)", fields(&[("x", "T!"), ("y", "U!")]))]
    #[case::union(".type A = T | U", members(&["T!", "U!"]))]
    fn type_names_mut_reaches_every_referenced_type(
        #[case] source: &str,
        #[case] expected: TypeDeclKind,
    ) {
        let mut decl = type_decl(source).unwrap();
        for type_name in decl.type_names_mut() {
            type_name.push('!');
        }
        assert_eq!(decl.kind(), &expected);
    }
}
