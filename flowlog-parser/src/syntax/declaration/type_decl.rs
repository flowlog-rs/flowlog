//! Raw parsing of `.type` declarations.
//!
//! [`split_type_alias`] lowers a `type_alias_decl` node to its
//! `(name, op, parent)` parts, with [`RawTypeOp`] distinguishing the
//! alias (`=`), subtype (`<:`), tuple, and union forms. Referenced type
//! names stay as source strings for [`crate::types::TypeRegistry`] to
//! resolve.

use flowlog_common::Span;

use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::error::grammar_bug;

/// `.type` operator: `=` (alias), `<:` (subtype), or a tuple or union
/// declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RawTypeOp {
    Alias,
    Subtype,
    /// A tuple `.type`, as `(field_name, field_type_source)` pairs.
    Tuple(Vec<(String, String)>),
    /// A union `.type`, as its member type names in source order.
    Union(Vec<String>),
}

/// Split a `type_alias_decl` node into `(name, op, parent, span)`.
pub(crate) fn split_type_alias(
    node: Node,
) -> Result<(String, RawTypeOp, String, Span), ParseError> {
    debug_assert_eq!(node.rule(), Rule::type_alias_decl);
    let span = node.span();
    let mut children = node.children();

    let name = children.next_any("name")?.text().to_string();
    let op_inner = children
        .next_any("operator")?
        .children()
        .next_any("inner op")?;
    let rhs = children.next_any("RHS type")?;

    // A union RHS (`A | B`) is its own kind of `.type`. It must be defined
    // with `=`: `<:` names one parent.
    if rhs.rule() == Rule::union_type {
        if op_inner.rule() != Rule::alias_op {
            return Err(ParseError::UnionSubtypeDecl { span, name });
        }
        let members: Vec<String> = rhs
            .children()
            .map(|member| member.text().trim().to_string())
            .collect();
        return Ok((name, RawTypeOp::Union(members), String::new(), span));
    }

    // `children()` consumes `rhs` below, so read its surface text (the
    // alias/subtype parent name) before walking into it.
    let parent = rhs.text().trim().to_string();

    // A tuple RHS (`( f0: T0, ... )`) is its own kind of `.type`. It must be
    // defined with `=`: tuples cannot be subtyped.
    if let Some(tuple_type) = rhs.children().take_if(Rule::tuple_type) {
        if op_inner.rule() != Rule::alias_op {
            return Err(ParseError::TupleSubtypeDecl { span, name });
        }
        let fields = parse_tuple_fields(tuple_type)?;
        return Ok((name, RawTypeOp::Tuple(fields), String::new(), span));
    }

    let op = match op_inner.rule() {
        Rule::subtype_op => RawTypeOp::Subtype,
        Rule::alias_op => RawTypeOp::Alias,
        other => return Err(grammar_bug(format!("unexpected type op: {other:?}"))),
    };
    Ok((name, op, parent, span))
}

/// Parse a `tuple_type` node into the field pairs of a [`RawTypeOp::Tuple`].
/// Field types are kept as source strings and resolved (and recursion-checked)
/// by [`crate::types::TypeRegistry::register_tuple`].
fn parse_tuple_fields(tuple_type: Node) -> Result<Vec<(String, String)>, ParseError> {
    debug_assert_eq!(tuple_type.rule(), Rule::tuple_type);
    let mut fields = Vec::new();
    for field in tuple_type.children() {
        if field.rule() != Rule::tuple_field {
            return Err(grammar_bug(format!(
                "unexpected child of tuple_type: {:?}",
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

    fn node(src: &str) -> Node<'_> {
        Node::new(parse_pair(Rule::type_alias_decl, src), FileId::new(0))
    }

    /// The scalar (non-tuple) forms carry the name and the parent type name,
    /// with the operator mapped to its [`RawTypeOp`]: `=` to `Alias`, `<:` to
    /// `Subtype`.
    #[test]
    fn split_type_alias_reads_scalar_alias_and_subtype() {
        let (name, op, parent, _) = split_type_alias(node(".type Money = number")).unwrap();
        assert_eq!(
            (name, op, parent),
            ("Money".to_string(), RawTypeOp::Alias, "number".to_string())
        );

        let (name, op, parent, _) = split_type_alias(node(".type UserId <: number")).unwrap();
        assert_eq!(
            (name, op, parent),
            (
                "UserId".to_string(),
                RawTypeOp::Subtype,
                "number".to_string()
            )
        );
    }

    /// The `=` (alias) form on a tuple RHS is accepted and carries its fields.
    /// A tuple has no parent type, so `parent` comes back empty.
    #[test]
    fn split_type_alias_accepts_tuple_with_alias_op() {
        let (name, op, parent, _span) =
            split_type_alias(node(".type Pair = (a: symbol, b: number)")).unwrap();
        assert_eq!(name, "Pair");
        assert_eq!(parent, "");
        assert_eq!(
            op,
            RawTypeOp::Tuple(vec![
                ("a".to_string(), "symbol".to_string()),
                ("b".to_string(), "number".to_string()),
            ])
        );
    }

    #[test]
    fn tuple_fields_preserve_question_mark_prefixes() {
        let (_, op, ..) =
            split_type_alias(node(".type Pair = (?var: symbol, ?as: number)")).unwrap();
        assert_eq!(
            op,
            RawTypeOp::Tuple(vec![
                ("?var".to_string(), "symbol".to_string()),
                ("?as".to_string(), "number".to_string()),
            ])
        );
    }

    /// A union carries its members in source order, primitives included,
    /// and has no parent type, so `parent` comes back empty.
    #[test]
    fn split_type_alias_reads_union_members() {
        let (name, op, parent, _) =
            split_type_alias(node(".type Place = City | cfg.Town\n  | symbol")).unwrap();
        assert_eq!(name, "Place");
        assert_eq!(parent, "");
        assert_eq!(
            op,
            RawTypeOp::Union(vec![
                "City".to_string(),
                "cfg.Town".to_string(),
                "symbol".to_string(),
            ])
        );
    }

    /// A member is read whole, even one that begins as a primitive is
    /// spelled, bare or qualified.
    #[test]
    fn a_union_member_may_begin_with_a_primitive_name() {
        let (_, op, ..) =
            split_type_alias(node(".type U = numberTag | symbol.Kind | int32")).unwrap();
        assert_eq!(
            op,
            RawTypeOp::Union(vec![
                "numberTag".to_string(),
                "symbol.Kind".to_string(),
                "int32".to_string(),
            ])
        );
    }

    #[test]
    fn split_type_alias_rejects_subtype_op_on_union() {
        assert_err!(
            split_type_alias(node(".type Place <: City | Town")),
            ParseError::UnionSubtypeDecl { name, .. } if name == "Place"
        );
    }

    /// A union's members are type names. An inline tuple is no member, so
    /// the declaration ends at the tuple and the `|` after it does not
    /// parse.
    #[test]
    fn inline_tuple_is_no_union_member() {
        let source = ".type Pair = (a: number) | number";
        let err = FlowLogParser::parse(Rule::main_grammar, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    /// `split_type_alias` rejects `<:` (subtype) on a tuple RHS: a tuple must
    /// be defined with `=`. Tested at the producing function, not through a
    /// whole-program parse.
    #[test]
    fn split_type_alias_rejects_subtype_op_on_tuple() {
        assert_err!(
            split_type_alias(node(".type Pair <: (a: symbol, b: symbol)")),
            ParseError::TupleSubtypeDecl { .. }
        );
    }
}
