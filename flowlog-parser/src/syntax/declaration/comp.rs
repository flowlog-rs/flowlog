//! Raw AST for `.comp` / `.init`. Names stay as strings (no
//! [`TypeRegistry`](crate::TypeRegistry) lookups) because comp bodies can
//! reference unbound type parameters; the inliner resolves them. Inlined
//! and discarded before typechecking; see `pipeline::assemble::inline`.

use flowlog_common::Span;

use crate::Node;
use crate::Rule;
use crate::ast::FlowLogRule;
use crate::ast::Head;
use crate::declaration::InputDirective;
use crate::declaration::OutputDirective;
use crate::declaration::PrintSizeDirective;
use crate::declaration::Relation;
use crate::declaration::type_decl::RawTypeOp;
use crate::declaration::type_decl::split_type_alias;
use crate::error::ParseError;
use crate::error::grammar_bug;

// =============================================================================
// CompDecl
// =============================================================================

/// `.comp Name<T1, T2, ...> [: Super<args>, ...] { body... }`.
#[derive(Debug, Clone)]
pub(crate) struct CompDecl {
    pub(crate) name: String,
    pub(crate) type_params: Vec<String>,
    /// Inherited components in the order written; each body is spliced
    /// before this component's own.
    pub(crate) supertypes: Vec<SuperRef>,
    pub(crate) body: Vec<RawItem>,
    pub(crate) span: Span,
}

impl CompDecl {
    /// Parse a `.comp` pest node.
    pub(crate) fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::comp_decl);
        let span = node.span();
        let mut children = node.children();

        let name = children.next_any("name")?.text().to_string();

        let mut type_params = Vec::new();
        let mut supertypes = Vec::new();
        let mut body: Vec<RawItem> = Vec::new();

        for child in children {
            match child.rule() {
                Rule::comp_type_params => {
                    type_params.extend(child.children().map(|p| p.text().to_string()));
                }
                Rule::comp_supertype => {
                    for super_ref in child.children() {
                        supertypes.push(SuperRef::from_parsed_rule(super_ref)?);
                    }
                }
                // A body rule carries its own trailing `.plan`, applied when
                // `RawItem::from_parsed_rule` expands the rule.
                Rule::comp_body_item => {
                    let inner = child.children().next_any("body item")?;
                    body.extend(RawItem::from_parsed_rule(inner)?);
                }
                other => {
                    return Err(grammar_bug(format!(
                        "unexpected child of comp_decl: {other:?}"
                    )));
                }
            }
        }

        Ok(Self {
            name,
            type_params,
            supertypes,
            body,
            span,
        })
    }
}

// =============================================================================
// SuperRef
// =============================================================================

/// One `Base<arg1, arg2>` in the supertype list of a `.comp` header.
#[derive(Debug, Clone)]
pub(crate) struct SuperRef {
    pub(crate) name: String,
    /// Type-argument source strings (e.g. `["symbol", "NodeId"]`). May
    /// be primitive names, `.type` aliases, or component type-params
    /// from the enclosing `.comp`. Resolved per-instantiation.
    pub(crate) args: Vec<String>,
    pub(crate) span: Span,
}

impl SuperRef {
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::comp_super_ref);
        let span = node.span();
        let mut children = node.children();
        let name = children.next_any("name")?.text().to_string();
        let args = parse_comp_type_args(children.next())?;
        Ok(Self { name, args, span })
    }
}

// =============================================================================
// InitDecl
// =============================================================================

/// `.init instance = Comp<args...>`.
#[derive(Debug, Clone)]
pub(crate) struct InitDecl {
    pub(crate) instance: String,
    pub(crate) comp: String,
    pub(crate) args: Vec<String>,
    pub(crate) span: Span,
}

impl InitDecl {
    /// Parse an `.init` pest node.
    pub(crate) fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::init_decl);
        let span = node.span();
        let mut children = node.children();
        let instance = children.next_any("instance name")?.text().to_string();
        let comp = children.next_any("component name")?.text().to_string();
        let args = parse_comp_type_args(children.next())?;
        Ok(Self {
            instance,
            comp,
            args,
            span,
        })
    }
}

/// Parse the optional `comp_type_args` node (`<a, b, c>`) into a list of
/// type-reference source strings, empty when `None`. Shared by the
/// `<...>` lists on a `SuperRef` header and an `InitDecl`.
fn parse_comp_type_args(node: Option<Node>) -> Result<Vec<String>, ParseError> {
    let Some(node) = node else {
        return Ok(Vec::new());
    };
    debug_assert_eq!(node.rule(), Rule::comp_type_args);
    Ok(node
        .children()
        .map(|child| child.text().trim().to_string())
        .collect())
}

// =============================================================================
// RawItem
// =============================================================================

/// One body item inside a `.comp { ... }` block.
#[derive(Debug, Clone)]
pub(crate) enum RawItem {
    /// A `.decl`, its attributes unresolved and its name unqualified.
    Decl(Relation),
    TypeAlias {
        name: String,
        op: RawTypeOp,
        parent: String,
        span: Span,
    },
    /// A rule. Reused verbatim from the standard parser: atom/head
    /// names get rewritten at inline time, body predicates contain no
    /// type-name references that need substitution.
    Rule(FlowLogRule),
    /// A ground fact (`rel(c1, c2).`). Same rationale as `Rule`.
    Fact(FlowLogRule),
    /// A directive whose target is still the name as written, which each
    /// instance resolves to a relation of its own.
    Input(InputDirective),
    Output(OutputDirective),
    Printsize(PrintSizeDirective),
    /// Nested `.init` inside a component body.
    Init(InitDecl),
    /// Nested `.comp` inside a component body. Rare; hoisted to the
    /// global component map with a mangled name at inline time.
    Comp(CompDecl),
    /// `.override Name`: replace the parent's rules/facts for `Name`
    /// with this component's own derivations. Removed when inheritance
    /// is resolved, before instance expansion.
    Override {
        name: String,
        span: Span,
    },
}

impl RawItem {
    /// Parse a `comp_body_item`'s inner item node into one or more raw
    /// items.
    ///
    /// Returns a `Vec` because a single rule clause can expand to several
    /// rules: multi-head (`A, B :- C.`) and multi-body (`A :- B ; C.`)
    /// distribute the same way they do at top level. Every other body
    /// item yields exactly one element.
    pub(crate) fn from_parsed_rule(node: Node) -> Result<Vec<Self>, ParseError> {
        let item = match node.rule() {
            Rule::declaration => RawItem::Decl(node.lower()?),
            Rule::type_alias_decl => {
                let (name, op, parent, span) = split_type_alias(node)?;
                RawItem::TypeAlias {
                    name,
                    op,
                    parent,
                    span,
                }
            }
            Rule::rule => return parse_raw_rule(node),
            Rule::fact => parse_raw_fact(node)?,
            Rule::input_directive => RawItem::Input(node.lower()?),
            Rule::output_directive => RawItem::Output(node.lower()?),
            Rule::printsize_directive => RawItem::Printsize(node.lower()?),
            Rule::comp_decl => RawItem::Comp(CompDecl::from_parsed_rule(node)?),
            Rule::init_decl => RawItem::Init(InitDecl::from_parsed_rule(node)?),
            Rule::override_directive => parse_raw_override(node)?,
            other => {
                return Err(grammar_bug(format!(
                    "unexpected rule inside comp_body_item: {other:?}"
                )));
            }
        };
        Ok(vec![item])
    }
}

/// Reuse the standard rule parser, expanding multi-head / multi-body
/// rules into one `RawItem::Rule` per (head, body) pair. The inliner
/// then prefixes and rewrites each expanded rule independently, exactly
/// as it would a hand-written single-clause rule.
fn parse_raw_rule(node: Node) -> Result<Vec<RawItem>, ParseError> {
    let (pair, file) = node.into_parts();
    Ok(FlowLogRule::expand_from_parsed_rule(pair, file)?
        .into_iter()
        .map(RawItem::Rule)
        .collect())
}

fn parse_raw_fact(node: Node) -> Result<RawItem, ParseError> {
    let head = node.children().lower_next::<Head>("head")?;
    Ok(RawItem::Fact(FlowLogRule::new(head, vec![])))
}

fn parse_raw_override(node: Node) -> Result<RawItem, ParseError> {
    let span = node.span();
    let name = node
        .children()
        .next_any("relation name")?
        .text()
        .to_string();
    Ok(RawItem::Override { name, span })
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

    /// A body's `.decl` is checked when the body is read, so a component
    /// no `.init` instantiates is refused as well.
    #[test]
    fn a_component_decl_with_a_duplicate_attribute_is_rejected() {
        let node = Node::new(
            parse_pair(Rule::comp_decl, ".comp C { .decl R(x: number, X: number) }"),
            FileId::new(0),
        );
        assert_err!(
            CompDecl::from_parsed_rule(node),
            ParseError::DuplicateAttribute { relation, name, .. }
                if relation == "R" && name == "X"
        );
    }

    #[rstest]
    #[case::complete(true)]
    #[case::unclosed(false)]
    fn component_syntax_handles_nested_declarations(#[case] closed: bool) {
        let close = if closed {
            "}".repeat(256)
        } else {
            String::new()
        };
        let source = format!("{} .decl R(x: number){close}", ".comp C {".repeat(256));
        let result = FlowLogParser::parse(Rule::comp_decl, &source);
        if closed {
            assert_eq!(result.unwrap().as_str(), source);
        } else {
            assert!(matches!(
                result.unwrap_err().variant,
                ErrorVariant::ParsingError { .. }
            ));
        }
    }

    #[test]
    fn override_outside_comp_is_rejected() {
        let err = FlowLogParser::parse(Rule::main_grammar, ".decl Foo(x: number)\n.override Foo\n")
            .unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }
}
