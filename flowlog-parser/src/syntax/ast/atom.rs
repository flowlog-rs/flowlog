//! Atom types for FlowLog Datalog programs.
//!
//! - [`AtomArg`]: variable / constant / placeholder (`_`) / pattern
//! - [`Atom`]: `name(arg1, ..., argN)`

use std::fmt;

use educe::Educe;
use flowlog_common::Span;
use flowlog_common::compute_fp;

use super::Constant;
use super::Factor;
use super::Variable;
use super::VariantExpr;
use super::variant::lower_variant;
use crate::Lexeme;
use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::error::grammar_bug;

/// An argument to an atom: variable, constant, `_`, or pattern.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AtomArg {
    Var(Variable),
    Const(Constant),
    Placeholder,
    /// `$Cst(x)`, a variant with arguments: the column is that variant and
    /// its fields are as the arguments say. In a positive atom it is a
    /// pattern: an argument that is a variable alone is bound to its
    /// field, a `_` reads nothing, and any other argument is a value the
    /// field equals. In a negated atom it is a value to look up.
    Pattern(VariantExpr),
}

impl fmt::Display for AtomArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Var(v) => write!(f, "{v}"),
            Self::Const(c) => write!(f, "{c}"),
            Self::Placeholder => write!(f, "_"),
            Self::Pattern(pattern) => write!(f, "{pattern}"),
        }
    }
}

impl Lexeme for AtomArg {
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        let span = node.span();
        // Inside shared parentheses, a call argument arrives as an expression
        // until the enclosing predicate identifies the call as a relation.
        let inner = match node.rule() {
            Rule::atom_arg => node.children().next_any("atom argument")?,
            Rule::placeholder => node,
            Rule::arithmetic_expr => {
                let mut children = node.children();
                let factor = children.require(Rule::factor)?;
                if children.next().is_some() {
                    return Err(ParseError::Syntax {
                        span,
                        message: "expected a constant, variable or '_' argument".into(),
                    });
                }
                factor.children().next_any("atom argument")?
            }
            _ => {
                return Err(ParseError::Syntax {
                    span,
                    message: "expected a constant, variable or '_' argument".into(),
                });
            }
        };
        Ok(match inner.rule() {
            Rule::variable => Self::Var(inner.text().into()),
            Rule::constant => Self::Const(inner.lower()?),
            Rule::variant => match lower_variant(inner)? {
                Factor::Const(constant) => Self::Const(constant),
                Factor::Variant(pattern) => Self::Pattern(pattern),
                // `lower_variant` makes one of the two above.
                other => return Err(grammar_bug(format!("`{other}` lowered from a variant"))),
            },
            Rule::placeholder => Self::Placeholder,
            _ => {
                return Err(ParseError::Syntax {
                    span: inner.span(),
                    message: "expected a constant, variable or '_' argument".into(),
                });
            }
        })
    }
}

/// `name(arg1, ..., argN)` predicate.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct Atom {
    /// Canonical (lowercased) relation name.
    name: String,
    /// Surface spelling as written; excluded from identity.
    #[educe(PartialEq(ignore), Hash(ignore))]
    raw_name: String,
    arguments: Vec<AtomArg>,
    /// `compute_fp(name)`; cached relation identity for downstream stages.
    fingerprint: u64,
    #[educe(PartialEq(ignore), Hash(ignore))]
    span: Span,
}

impl Atom {
    /// Creates a synthesized atom with no source location (`Span::DUMMY`).
    /// `fingerprint` must be `compute_fp` of the lowercased `name`.
    // TODO: compute the fingerprint here and go pub(crate) once
    // flowlog-planner's catalog stops hand-constructing atoms.
    #[must_use]
    pub fn new(name: &str, arguments: Vec<AtomArg>, fingerprint: u64) -> Self {
        Self {
            name: name.to_lowercase(),
            raw_name: name.to_string(),
            arguments,
            fingerprint,
            span: Span::DUMMY,
        }
    }

    /// Source location this atom was parsed from.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }

    /// Canonical (lowercased) relation name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Original surface spelling of the relation name as the user wrote it.
    #[must_use]
    pub fn raw_name(&self) -> &str {
        &self.raw_name
    }

    /// Rename in-place. Lowercases and refreshes the cached fingerprint.
    pub(crate) fn set_name(&mut self, name: String) {
        let lname = name.to_lowercase();
        self.fingerprint = compute_fp(&lname);
        self.name = lname;
    }

    /// Arguments in source order.
    #[must_use]
    pub fn arguments(&self) -> &[AtomArg] {
        &self.arguments
    }

    pub(crate) fn arguments_mut(&mut self) -> &mut [AtomArg] {
        &mut self.arguments
    }

    /// The patterns among the arguments, in source order.
    pub fn patterns(&self) -> impl Iterator<Item = &VariantExpr> {
        self.arguments.iter().filter_map(|arg| match arg {
            AtomArg::Pattern(pattern) => Some(pattern),
            AtomArg::Var(_) | AtomArg::Const(_) | AtomArg::Placeholder => None,
        })
    }

    pub(crate) fn patterns_mut(&mut self) -> impl Iterator<Item = &mut VariantExpr> {
        self.arguments.iter_mut().filter_map(|arg| match arg {
            AtomArg::Pattern(pattern) => Some(pattern),
            AtomArg::Var(_) | AtomArg::Const(_) | AtomArg::Placeholder => None,
        })
    }

    /// Variables the atom mentions, in source order, repeats included:
    /// its variable arguments and those its patterns hold. Constants and
    /// placeholders name nothing.
    #[must_use]
    pub fn vars(&self) -> Vec<&Variable> {
        let mut vars = Vec::new();
        for arg in &self.arguments {
            match arg {
                AtomArg::Var(var) => vars.push(var),
                AtomArg::Pattern(pattern) => vars.extend(pattern.vars()),
                AtomArg::Const(_) | AtomArg::Placeholder => {}
            }
        }
        vars
    }

    /// Variables the atom binds where it is positive, in source order,
    /// repeats included: its variable arguments and those its patterns
    /// bind ([`VariantExpr::bound_vars`]).
    #[must_use]
    pub fn bound_vars(&self) -> Vec<&Variable> {
        let mut bound = Vec::new();
        for arg in &self.arguments {
            match arg {
                AtomArg::Var(var) => bound.push(var),
                AtomArg::Pattern(pattern) => bound.extend(pattern.bound_vars()),
                AtomArg::Const(_) | AtomArg::Placeholder => {}
            }
        }
        bound
    }

    /// Number of arguments.
    #[must_use]
    pub fn arity(&self) -> usize {
        self.arguments.len()
    }

    /// Hash of the canonical name (`compute_fp`).
    #[must_use]
    pub fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    /// Name of the unit: a relation of one empty row that no program
    /// declares. A body without rows reads it in their place
    /// ([`FlowLogRule::to_unit_reading`](crate::FlowLogRule::to_unit_reading)).
    /// No relation name can start with `@`, so the unit's name and
    /// fingerprint are no declared relation's.
    pub const UNIT_NAME: &str = "@unit";

    /// Returns `@unit()`, the atom of the unit ([`Self::UNIT_NAME`]).
    #[must_use]
    pub(crate) fn unit() -> Self {
        Self::new(Self::UNIT_NAME, Vec::new(), Self::unit_fingerprint())
    }

    /// Returns the fingerprint of the unit ([`Self::UNIT_NAME`]).
    #[must_use]
    pub fn unit_fingerprint() -> u64 {
        compute_fp(Self::UNIT_NAME)
    }
}

impl fmt::Display for Atom {
    /// Formats as the user wrote it: the surface spelling of the name,
    /// always including parentheses (`Edge(a, b, _)`).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(", self.raw_name)?;
        for (i, arg) in self.arguments.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{arg}")?;
        }
        write!(f, ")")
    }
}

impl Lexeme for Atom {
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        let span = node.span();
        let mut arguments = node.children();
        let name = arguments.next_any("relation name")?;
        let raw_name = name.text().to_string();
        let name = raw_name.to_lowercase();
        let fingerprint = compute_fp(&name);
        let arguments = arguments.map(Node::lower).collect::<Result<_, _>>()?;
        Ok(Self {
            name,
            raw_name,
            arguments,
            fingerprint,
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
    use crate::test_harness::parse_node;
    use crate::test_harness::parse_pair;
    use crate::types::DataType;

    #[rstest]
    #[case("as(x, T)")]
    #[case("as()")]
    #[case("as.Edge(x)")]
    #[case("c.as(x)")]
    fn atom_names_cannot_contain_keyword_segments(#[case] source: &str) {
        let err = FlowLogParser::parse(Rule::atom, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    #[rstest]
    #[case("Edge(x + 1)")]
    #[case("Edge((x))")]
    #[case("Edge(f(x))")]
    #[case("Edge(x, c.T)")]
    fn atom_syntax_rejects_value_expressions_and_types(#[case] source: &str) {
        let err = FlowLogParser::parse(Rule::atom, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    #[rstest]
    #[case("x", AtomArg::Var("x".into()))]
    #[case("?x", AtomArg::Var("?x".into()))]
    #[case("?_temp123", AtomArg::Var("?_temp123".into()))]
    #[case("?True", AtomArg::Var("?True".into()))]
    #[case("_", AtomArg::Placeholder)]
    #[case("42", AtomArg::Const(Constant::new(DataType::IntLit, "42")))]
    #[case("$Pos()", AtomArg::Const(Constant::new(DataType::VariantLit, "Pos")))]
    fn atom_arg_parses_each_variant(
        #[values(Rule::atom_arg, Rule::call_arg)] start_rule: Rule,
        #[case] src: &str,
        #[case] expected: AtomArg,
    ) {
        assert_eq!(parse_node::<AtomArg>(start_rule, src), expected);
    }

    #[rstest]
    #[case("x + 1")]
    #[case("(x)")]
    #[case("f(x)")]
    fn expression_arguments_cannot_be_lowered_as_atom_arguments(#[case] source: &str) {
        let node = Node::new(parse_pair(Rule::call_arg, source), FileId::new(0));
        assert_err!(node.lower::<AtomArg>(), ParseError::Syntax { .. });
    }

    #[rstest]
    fn a_variant_with_arguments_is_a_pattern(
        #[values(Rule::atom_arg, Rule::call_arg)] start_rule: Rule,
    ) {
        let node = Node::new(parse_pair(start_rule, "$Cst(x, _)"), FileId::new(0));
        let AtomArg::Pattern(pattern) = node.lower::<AtomArg>().unwrap() else {
            panic!("expected a pattern");
        };
        assert_eq!(pattern.to_string(), "$Cst(x, _)");
    }

    /// An atom mentions every variable its patterns hold, and binds those
    /// that are an argument alone, of the atom or of a pattern, at any
    /// depth: one inside a computed argument is only read, and a `_`
    /// names nothing.
    // Cases: atom, the variables it mentions, those it binds.
    #[rstest]
    #[case::no_pattern("Edge(x, 1, _)", &["x"], &["x"])]
    #[case::a_pattern("Edge(x, $Pair(y, _))", &["x", "y"], &["x", "y"])]
    #[case::a_computed_argument("Edge($Pair(y, z + 1))", &["y", "z"], &["y"])]
    #[case::a_pattern_in_a_pattern("Edge($W($Cst(n)), $W(m + 1))", &["n", "m"], &["n"])]
    fn an_atom_binds_the_variables_its_patterns_name(
        #[case] source: &str,
        #[case] mentioned: &[&str],
        #[case] bound: &[&str],
    ) {
        let atom: Atom = parse_node(Rule::atom, source);
        let names = |vars: Vec<&Variable>| -> Vec<String> {
            vars.into_iter().map(ToString::to_string).collect()
        };
        assert_eq!(names(atom.vars()), mentioned);
        assert_eq!(names(atom.bound_vars()), bound);
    }

    #[test]
    fn atom_parses_arguments_in_source_order() {
        let atom = parse_node::<Atom>(Rule::atom, "edge(x, 1, _)");
        assert_eq!(atom.name(), "edge");
        assert_eq!(atom.arity(), 3);
        assert_eq!(
            atom.arguments(),
            &[
                AtomArg::Var("x".into()),
                AtomArg::Const(Constant::new(DataType::IntLit, "1")),
                AtomArg::Placeholder,
            ]
        );
    }

    #[test]
    fn nullary_atom_has_zero_arity() {
        let atom = parse_node::<Atom>(Rule::atom, "done()");
        assert_eq!(atom.name(), "done");
        assert_eq!(atom.arity(), 0);
    }

    #[test]
    fn atom_name_is_lowercased_and_raw_name_is_preserved() {
        let atom = parse_node::<Atom>(Rule::atom, "Edge(x)");
        assert_eq!(atom.name(), "edge", "canonical name is lowercased");
        assert_eq!(
            atom.raw_name(),
            "Edge",
            "raw name keeps the surface spelling"
        );
    }

    #[test]
    fn atom_fingerprint_is_derived_from_canonical_name() {
        let upper = parse_node::<Atom>(Rule::atom, "Edge(x)");
        // Fingerprint follows the canonical (lowercased) name, so `Edge` and
        // `edge` are the same relation.
        assert_eq!(upper.fingerprint(), compute_fp("edge"));
        // Distinct relation names get distinct fingerprints.
        let other = parse_node::<Atom>(Rule::atom, "path(x)");
        assert_ne!(upper.fingerprint(), other.fingerprint());
    }

    /// Identity ignores the surface spelling (and span): `Edge(x)` and
    /// `edge(x)` are the same atom to equality and hashing.
    #[test]
    fn atoms_differing_only_in_surface_case_are_equal() {
        let upper = parse_node::<Atom>(Rule::atom, "Edge(x)");
        let lower = parse_node::<Atom>(Rule::atom, "edge(x)");
        assert_eq!(upper, lower);
        assert_ne!(upper.raw_name(), lower.raw_name());
    }

    #[test]
    fn set_name_lowercases_and_refreshes_fingerprint() {
        let mut atom = parse_node::<Atom>(Rule::atom, "edge(x)");
        atom.set_name("Path".to_string());
        assert_eq!(atom.name(), "path");
        assert_eq!(atom.fingerprint(), compute_fp("path"));
    }

    #[rstest]
    #[case("done()")]
    #[case("Edge(x, 1, _)")]
    #[case("Edge(?x, x, ?_temp123, _)")]
    fn display_round_trips_source(#[case] src: &str) {
        assert_eq!(parse_node::<Atom>(Rule::atom, src).to_string(), src);
    }
}
