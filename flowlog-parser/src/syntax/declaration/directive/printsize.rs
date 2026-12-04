//! `.printsize R`: report a relation's row count.

use educe::Educe;
use flowlog_common::Span;

use crate::Lexeme;
use crate::Node;
use crate::error::ParseError;

/// `.printsize R`: the target relation, named alone. Unlike `.input` and
/// `.output`, the directive takes no parameter list.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq)]
pub(crate) struct PrintSizeDirective {
    relation_name: String,
    raw_name: String,
    #[educe(PartialEq(ignore))]
    span: Span,
}

impl PrintSizeDirective {
    /// Canonical (lowercased) target relation name.
    #[must_use]
    pub(crate) fn relation_name(&self) -> &str {
        &self.relation_name
    }

    /// The target relation's name as the directive spells it.
    #[must_use]
    pub(crate) fn raw_name(&self) -> &str {
        &self.raw_name
    }

    /// Sets the target relation to `name`, lowercased. Leaves
    /// [`Self::raw_name`] untouched.
    pub(crate) fn set_relation_name(&mut self, name: String) {
        self.relation_name = name.to_lowercase();
    }

    /// Span of the directive's target relation-name token.
    #[must_use]
    #[inline]
    pub(crate) fn span(&self) -> Span {
        self.span
    }
}

impl Lexeme for PrintSizeDirective {
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        let name_node = node.children().next_any("relation name")?;
        let raw_name = name_node.text().to_string();
        Ok(Self {
            span: name_node.span(),
            relation_name: raw_name.to_lowercase(),
            raw_name,
        })
    }
}

#[cfg(test)]
mod tests {
    use flowlog_common::FileId;

    use super::*;
    use crate::Rule;
    use crate::test_harness::parse_node;
    use crate::test_harness::parse_pair;

    #[test]
    fn printsize_lowercases_name() {
        let d = PrintSizeDirective::from_parsed_rule(Node::new(
            parse_pair(Rule::printsize_directive, ".printsize Edge"),
            FileId::new(0),
        ))
        .expect("printsize_directive parses");
        assert_eq!(d.relation_name(), "edge");
    }

    /// Retargeting changes which relation the directive applies to, not
    /// the spelling a diagnostic echoes.
    #[test]
    fn retargeting_a_printsize_keeps_the_name_as_written() {
        let mut d: PrintSizeDirective = parse_node(Rule::printsize_directive, ".printsize Edge");
        d.set_relation_name("c.Edge".to_string());
        assert_eq!(d.relation_name(), "c.edge");
        assert_eq!(d.raw_name(), "Edge");
    }
}
