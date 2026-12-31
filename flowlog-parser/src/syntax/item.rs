//! [`Item`]: one item of a program or of a `.comp` body, as written.

use crate::Node;
use crate::Rule;
use crate::ast::FlowLogRule;
use crate::ast::Head;
use crate::declaration::CompDecl;
use crate::declaration::ExternFn;
use crate::declaration::ExternSemilattice;
use crate::declaration::InitDecl;
use crate::declaration::InputDirective;
use crate::declaration::OutputDirective;
use crate::declaration::OverrideDecl;
use crate::declaration::PrintSizeDirective;
use crate::declaration::Relation;
use crate::declaration::TypeDecl;
use crate::error::ParseError;
use crate::error::grammar_bug;

/// One item of a program or of a `.comp` body, as written.
///
/// Nothing is looked up yet: a relation or a type is named as the source
/// names it, which inside a component is not its final name. Component
/// expansion replaces every `Init` with plain items and drops every
/// `Comp` and `Override`, so the items a program is built from are the
/// other eight kinds.
#[derive(Debug, Clone)]
pub(crate) enum Item {
    /// `.decl R(x: T)`: declares a relation. Each attribute's type is
    /// still a name.
    Decl(Relation),
    /// `.type T = U`, `.type T <: U`, or `.type T = (a: U, ...)`:
    /// declares a type.
    Type(TypeDecl),
    /// `head :- body.` A clause with several heads or a disjunctive body
    /// is lowered to one `Rule` per combination.
    Rule(FlowLogRule),
    /// `R(1, 2).`: a ground fact, held as a rule with no body.
    Fact(FlowLogRule),
    /// `.input R`: reads a relation's tuples from a source.
    Input(InputDirective),
    /// `.output R`: writes a relation's tuples to a sink.
    Output(OutputDirective),
    /// `.printsize R`: prints a relation's size.
    Printsize(PrintSizeDirective),
    /// `.extern fn f(x: T) -> U`: declares a function defined outside the
    /// program. The grammar admits it at top level only.
    ExternFn(ExternFn),
    /// `.extern semilattice f<T>`: declares the merge of a semilattice column,
    /// defined outside the program. The grammar admits it at top level
    /// only.
    ExternSemilattice(ExternSemilattice),
    /// `.init c = C<args>`: an instance of a component. It stands for the
    /// component's items, each named under `c`.
    Init(InitDecl),
    /// `.comp C<params> : Base { ... }`: defines a component, whose body
    /// is a list of items of its own.
    Comp(CompDecl),
    /// `.override R`: this component's rules and facts for `R` replace
    /// the inherited ones. The grammar admits it in a `.comp` body only.
    Override(OverrideDecl),
}

impl Item {
    /// Lowers one item node.
    ///
    /// Returns a `Vec` because one rule clause can stand for several
    /// rules: several heads (`A, B :- C.`) and a disjunctive body
    /// (`A :- B ; C.`) each yield one rule per combination. Every other
    /// node yields exactly one item.
    pub(crate) fn from_parsed_rule(node: Node) -> Result<Vec<Self>, ParseError> {
        let item = match node.rule() {
            Rule::declaration => Item::Decl(node.lower()?),
            Rule::type_alias_decl => Item::Type(node.lower()?),
            Rule::rule => {
                let (pair, file) = node.into_parts();
                let rules = FlowLogRule::expand_from_parsed_rule(pair, file)?;
                return Ok(rules.into_iter().map(Item::Rule).collect());
            }
            Rule::fact => {
                let head: Head = node.children().lower_next("fact head")?;
                Item::Fact(FlowLogRule::new(head, vec![]))
            }
            Rule::input_directive => Item::Input(node.lower()?),
            Rule::output_directive => Item::Output(node.lower()?),
            Rule::printsize_directive => Item::Printsize(node.lower()?),
            Rule::extern_fn => Item::ExternFn(node.lower()?),
            Rule::extern_semilattice => Item::ExternSemilattice(node.lower()?),
            Rule::init_decl => Item::Init(InitDecl::from_parsed_rule(node)?),
            Rule::comp_decl => Item::Comp(CompDecl::from_parsed_rule(node)?),
            Rule::override_directive => Item::Override(OverrideDecl::from_parsed_rule(node)?),
            other => return Err(grammar_bug(format!("unexpected item: {other:?}"))),
        };
        Ok(vec![item])
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::parse_pair;

    /// The variant an item lowers to, by name.
    fn kind(item: &Item) -> &'static str {
        match item {
            Item::Decl(_) => "decl",
            Item::Type(_) => "type",
            Item::Rule(_) => "rule",
            Item::Fact(_) => "fact",
            Item::Input(_) => "input",
            Item::Output(_) => "output",
            Item::Printsize(_) => "printsize",
            Item::ExternFn(_) => "extern fn",
            Item::ExternSemilattice(_) => "extern semilattice",
            Item::Init(_) => "init",
            Item::Comp(_) => "comp",
            Item::Override(_) => "override",
        }
    }

    // Cases: grammar rule, source, the kind of each item it lowers to.
    #[rstest]
    #[case(Rule::declaration, ".decl R(x: number)", &["decl"])]
    #[case(Rule::type_alias_decl, ".type T = number", &["type"])]
    #[case(Rule::rule, "A(x) :- B(x).", &["rule"])]
    #[case(Rule::rule, "A(x), B(x) :- C(x) ; D(x).", &["rule"; 4])]
    #[case(Rule::fact, "A(1).", &["fact"])]
    #[case(Rule::input_directive, ".input R", &["input"])]
    #[case(Rule::output_directive, ".output R", &["output"])]
    #[case(Rule::printsize_directive, ".printsize R", &["printsize"])]
    #[case(Rule::extern_fn, ".extern fn f(x: int64) -> int64", &["extern fn"])]
    #[case(Rule::extern_semilattice, ".extern semilattice f<int64>", &["extern semilattice"])]
    #[case(Rule::init_decl, ".init c = C", &["init"])]
    #[case(Rule::comp_decl, ".comp C { }", &["comp"])]
    #[case(Rule::override_directive, ".override R", &["override"])]
    fn each_item_node_lowers_to_its_kind(
        #[case] start: Rule,
        #[case] source: &str,
        #[case] expected: &[&str],
    ) {
        let node = Node::new(parse_pair(start, source), FileId::new(0));
        let items = Item::from_parsed_rule(node).unwrap();
        let kinds: Vec<&str> = items.iter().map(kind).collect();
        assert_eq!(kinds, expected);
    }
}
