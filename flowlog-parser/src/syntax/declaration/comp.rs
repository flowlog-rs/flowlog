//! `.comp`, `.init`, and `.override` as written. A component's body is a
//! list of [`Item`]s whose names are not yet qualified and whose types
//! are not looked up, because either may depend on the instance it is
//! expanded into.

use flowlog_common::Span;

use crate::Item;
use crate::Node;
use crate::Rule;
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
    pub(crate) body: Vec<Item>,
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
        let mut body: Vec<Item> = Vec::new();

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
                // `Item::from_parsed_rule` expands the rule.
                Rule::comp_body_item => {
                    let inner = child.children().next_any("body item")?;
                    body.extend(Item::from_parsed_rule(inner)?);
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
// OverrideDecl
// =============================================================================

/// `.override R`: the component's own rules and facts for `R` replace the
/// ones it inherits.
#[derive(Debug, Clone)]
pub(crate) struct OverrideDecl {
    /// The relation as written.
    pub(crate) name: String,
    pub(crate) span: Span,
}

impl OverrideDecl {
    /// Parse an `.override` pest node.
    pub(crate) fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::override_directive);
        let span = node.span();
        let name = node.children().next_any("relation name")?;
        Ok(Self {
            name: name.text().to_string(),
            span,
        })
    }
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

    #[test]
    fn a_component_decl_with_an_unknown_choice_column_is_rejected() {
        let node = Node::new(
            parse_pair(
                Rule::comp_decl,
                ".comp C { .decl T(u: number) choice-domain w }",
            ),
            FileId::new(0),
        );
        assert_err!(
            CompDecl::from_parsed_rule(node),
            ParseError::UnknownChoiceColumn { relation, column, .. }
                if relation == "T" && column == "w"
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
