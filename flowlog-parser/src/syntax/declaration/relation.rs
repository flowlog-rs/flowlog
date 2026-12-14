//! Relation declarations: a [`Relation`] is read from a `.decl`, then its
//! attribute types resolve and its directives are applied. [`Mutability`]
//! is the keyword a `.decl` may carry.

use std::collections::HashMap;
use std::fmt;

use educe::Educe;
use flowlog_common::MAX_ROW_WIDTH;
use flowlog_common::Span;
use flowlog_common::compute_fp;

use super::Attribute;
use super::InputSource;
use super::Lattice;
use super::OutputSink;
use crate::Lexeme;
use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::error::grammar_bug;
use crate::types::DataType;
use crate::types::TypeId;
use crate::types::TypeRegistry;

// =============================================================================
// Mutability
// =============================================================================

/// How a relation may change after its first epoch.
///
/// An EDB's `.decl` may declare one; an EDB that declares none is static.
/// Variants are ordered from least to most changeable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Mutability {
    /// Complete at the first epoch; the input closes afterwards.
    #[default]
    Static,
    /// Accepts insertions at every epoch, never a deletion.
    Append,
    /// Accepts insertions and deletions at every epoch.
    Mutable,
}

impl Mutability {
    /// Returns `true` if a relation with this mutability is complete at the
    /// first epoch.
    #[must_use]
    pub fn is_static(self) -> bool {
        match self {
            Self::Static => true,
            Self::Append | Self::Mutable => false,
        }
    }

    /// Lowers a `mutability` node.
    pub(crate) fn from_node(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::mutability);
        let keyword = node.children().next_any("mutability keyword")?;
        match keyword.rule() {
            Rule::static_kw => Ok(Self::Static),
            Rule::append_kw => Ok(Self::Append),
            Rule::mutable_kw => Ok(Self::Mutable),
            other => Err(grammar_bug(format!(
                "unexpected rule in mutability: {other:?}"
            ))),
        }
    }
}

impl fmt::Display for Mutability {
    /// The keyword a `.decl` spells this mutability with.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Static => "static",
            Self::Append => "append",
            Self::Mutable => "mutable",
        })
    }
}

// =============================================================================
// Relation
// =============================================================================

/// A relation schema with input/output annotations.
///
/// A relation read from a `.decl` starts with unresolved attributes and no
/// directive applied; every relation of a [`Program`](crate::Program) is
/// resolved.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq)]
pub struct Relation {
    /// Canonical (lowercased) relation name.
    name: String,

    /// Original surface-syntax name (case-preserved). For relations
    /// inlined out of a `.comp`, this keeps the dotted form (`c.R`)
    /// even after `set_name` rewrites `name` to the Rust-safe
    /// `\u{b7}` form, used by I/O sinks for Souffle-style filenames.
    raw_name: String,

    /// Relation fingerprint.
    fingerprint: u64,

    /// Attributes of the relation.
    attributes: Vec<Attribute>,

    /// The resolved `.input` specification.
    input: Option<InputSource>,

    /// The resolved `.output` specification.
    output: Option<OutputSink>,

    /// Where the `.output` directive names this relation, or `None` when
    /// none does.
    #[educe(PartialEq(ignore))]
    output_span: Option<Span>,

    /// Whether to print results size (e.g. row count)
    printsize: bool,

    /// The mutability the `.decl` names, or `None` when it names none.
    mutability: Option<Mutability>,

    /// Where the `.decl` says `overridable`, which only a component body
    /// admits, or `None` when it does not say it.
    #[educe(PartialEq(ignore))]
    overridable: Option<Span>,

    /// The positions of the choice domain's columns, ascending, or `None`
    /// when the `.decl` declares no choice domain.
    choice_domain: Option<Vec<usize>>,

    /// Span of the `.decl` declaration.
    #[educe(PartialEq(ignore))]
    span: Span,
}

impl Relation {
    /// Resolves each attribute's type name in `registry`.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError::UnknownAttributeType`] for an attribute type
    /// `registry` holds no declaration of.
    pub(crate) fn resolve(&mut self, registry: &TypeRegistry) -> Result<(), ParseError> {
        for attribute in &mut self.attributes {
            attribute.resolve(registry)?;
        }
        Ok(())
    }

    /// Build a fresh relation. Tests only; production code goes through the
    /// parser.
    #[cfg(test)]
    #[must_use]
    #[inline]
    pub fn new(name: &str, attributes: Vec<Attribute>) -> Self {
        let raw_name = name.to_string();
        let name = name.to_lowercase();
        let fingerprint = compute_fp(&name);
        Self {
            name,
            raw_name,
            fingerprint,
            attributes,
            input: None,
            output: None,
            output_span: None,
            printsize: false,
            mutability: None,
            overridable: None,
            choice_domain: None,
            span: Span::DUMMY,
        }
    }

    /// Source location of this `.decl` declaration.
    #[must_use]
    #[inline]
    pub fn span(&self) -> Span {
        self.span
    }

    /// Canonical (lowercased) relation name: the relation's **internal**
    /// identity.
    ///
    /// Every internal use routes through this form: fingerprints, map
    /// keys, generated idents, and the lib-mode API surface
    /// (`insert_<name>`, result fields). Unique per program; for inlined
    /// component relations the dots are rewritten to `\u{b7}` (see
    /// `set_name`). Never show this to the user when
    /// [`Self::raw_name`] is available.
    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Original surface-syntax name (case and dots preserved): the
    /// relation's **user-facing** spelling.
    ///
    /// Anything a human reads uses this form: profiler labels,
    /// diagnostics, and Souffle-compatible I/O filenames (`Edge.facts` /
    /// `c.holds.csv`) rather than the lowercased canonical form returned
    /// by [`Self::name`]. Canonicalization is deterministic
    /// (lowercase, `.` to `\u{b7}`), so distinct relations always have
    /// distinct raw names too.
    #[must_use]
    #[inline]
    pub fn raw_name(&self) -> &str {
        &self.raw_name
    }

    /// Rename in-place. Refreshes the cached fingerprint and the
    /// canonical lower-case `name`, but **leaves `raw_name` alone** so
    /// the original surface form is preserved for I/O sinks and
    /// diagnostics.
    ///
    /// Used by the post-inliner pass that rewrites dotted instance
    /// names (`c.holds`) to the Rust-ident-safe middle-dot form
    /// (`c\u{b7}holds`); the dataflow refers to relations by `name`, but
    /// file paths still need the original `c.holds` (Souffle writes
    /// `c.holds.csv`).
    pub(crate) fn set_name(&mut self, name: String) {
        self.name = name.to_lowercase();
        self.fingerprint = compute_fp(&self.name);
    }

    /// Renames the relation to `raw_name` as written: the canonical name
    /// and the fingerprint follow it.
    pub(crate) fn set_raw_name(&mut self, raw_name: String) {
        self.name = raw_name.to_lowercase();
        self.fingerprint = compute_fp(&self.name);
        self.raw_name = raw_name;
    }

    /// Relation fingerprint.
    #[must_use]
    #[inline]
    pub fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    /// Data types of the relation, one per attribute.
    ///
    /// # Panics
    ///
    /// Panics if the relation is not resolved.
    #[must_use]
    #[inline]
    pub fn data_type(&self) -> Vec<DataType> {
        self.attributes
            .iter()
            .map(|a| a.data_type().clone())
            .collect()
    }

    /// The relation's declared attributes (column name + type), in order.
    /// Use this to inspect column *names*; [`Self::data_type`] gives just the
    /// types.
    #[must_use]
    #[inline]
    pub fn attributes(&self) -> &[Attribute] {
        &self.attributes
    }

    /// Returns `true` if a column holds an algebraic data type, alone or
    /// as a tuple's field.
    #[must_use]
    pub fn holds_adt(&self) -> bool {
        let is_adt = |scalar: &DataType| matches!(scalar, DataType::Adt(_));
        let mut columns = self.attributes.iter().map(Attribute::data_type);
        columns.any(|column| column.any_scalar(&is_adt))
    }

    /// The first lattice column and its merge, or `None` for a plain
    /// relation. Validation rejects a relation with more than one.
    #[must_use]
    pub fn lattice(&self) -> Option<(usize, Lattice)> {
        self.attributes
            .iter()
            .enumerate()
            .find_map(|(position, attr)| attr.lattice().map(|lattice| (position, lattice)))
    }

    /// The positions of the choice domain's columns, ascending, or `None`
    /// for a relation without one. The relation holds at most one row per
    /// value of those columns.
    #[must_use]
    #[inline]
    pub fn choice_domain(&self) -> Option<&[usize]> {
        self.choice_domain.as_deref()
    }

    /// The attributes, whose type names may change until they resolve.
    #[inline]
    pub(crate) fn attributes_mut(&mut self) -> &mut [Attribute] {
        &mut self.attributes
    }

    /// Where the `.decl` says `overridable`, or `None` when it does not.
    #[must_use]
    #[inline]
    pub(crate) fn overridable(&self) -> Option<Span> {
        self.overridable
    }

    /// Per-attribute declared `TypeId`s, where [`Self::data_type`] gives
    /// the storage types they erase to.
    ///
    /// # Panics
    ///
    /// Panics if the relation is not resolved.
    #[must_use]
    pub(crate) fn attribute_type_ids(&self) -> Vec<TypeId> {
        self.attributes.iter().map(|a| a.type_id()).collect()
    }

    /// The mutability the `.decl` names, or `None` when it names none,
    /// which for an EDB means [`Mutability::Static`]. Only an EDB may name
    /// one; a derived relation's mutability is inferred.
    ///
    /// For an EDB that rules also derive, the declaration covers only its
    /// input. The relation as a whole is at least that mutable, and more
    /// when its rules read something more mutable.
    #[must_use]
    #[inline]
    pub fn mutability(&self) -> Option<Mutability> {
        self.mutability
    }

    /// How this relation's input may change after the first epoch: the
    /// mutability its `.decl` names, [`Mutability::Static`] when it names
    /// none. Meaningful for an EDB; a derived relation's mutability is
    /// inferred per stratum instead.
    #[must_use]
    #[inline]
    pub fn input_mutability(&self) -> Mutability {
        self.mutability.unwrap_or_default()
    }

    /// This relation's `.input` directive, or `None` when it has none.
    #[must_use]
    #[inline]
    pub fn input(&self) -> Option<&InputSource> {
        self.input.as_ref()
    }

    /// This relation's `.output` directive, or `None` when FlowLog does not
    /// write it.
    #[must_use]
    #[inline]
    pub fn output_sink(&self) -> Option<&OutputSink> {
        self.output.as_ref()
    }

    /// Where the `.output` directive names this relation, or `None` when
    /// FlowLog does not write it.
    #[must_use]
    #[inline]
    pub(crate) fn output_span(&self) -> Option<Span> {
        self.output_span
    }

    /// Returns `true` if this relation's row count is reported
    /// (`.printsize`).
    #[must_use]
    #[inline]
    pub fn printsize(&self) -> bool {
        self.printsize
    }

    /// Returns `true` if this relation has an `.output` directive, whatever
    /// storage it names.
    #[must_use]
    #[inline]
    pub fn has_output(&self) -> bool {
        self.output.is_some()
    }

    /// Returns `true` if this relation has an `.input` directive, whatever
    /// storage it names.
    #[must_use]
    #[inline]
    pub fn has_input(&self) -> bool {
        self.input.is_some()
    }

    /// Returns `true` if anything of this relation is reported at all,
    /// rows or count; an IDB no directive names derives silently.
    #[must_use]
    #[inline]
    pub fn is_output_printsize(&self) -> bool {
        self.output.is_some() || self.printsize
    }

    /// Adopt a `.input` directive's parameters, resolving them against this
    /// relation's name for the filename default.
    ///
    /// `span` labels the directive, which is where a parameter this relation
    /// cannot be read with is reported.
    pub(crate) fn set_input(
        &mut self,
        params: &HashMap<String, String>,
        span: Span,
    ) -> Result<(), ParseError> {
        self.input = Some(InputSource::from_params(params, &self.raw_name, span)?);
        Ok(())
    }

    /// Adopt a `.output` directive's parameters, resolving them against this
    /// relation's name and attributes.
    ///
    /// `span` labels the directive, which is where a parameter this relation
    /// cannot be written with is reported, and what [`Self::output_span`]
    /// returns.
    pub(crate) fn set_output(
        &mut self,
        params: &HashMap<String, String>,
        span: Span,
    ) -> Result<(), ParseError> {
        let sink = OutputSink::from_params(params, &self.raw_name, &self.attributes, span)?;
        self.output = Some(sink);
        self.output_span = Some(span);
        Ok(())
    }

    /// Whether this `.output` relation takes the parallel file-drain path
    /// (binary file sink, arity > 0, no `ORDER BY`). Nullary, `ORDER BY`/`LIMIT`,
    /// and stderr stay on the sequential drain. Defined here so the drain router
    /// and the `itoa` feature marking (in two crates) share one predicate.
    #[must_use]
    pub fn uses_parallel_file_drain(&self, output_to_stdout: bool) -> bool {
        !output_to_stdout
            && self.arity() > 0
            && self.output.as_ref().is_some_and(|s| s.order_by().is_none())
    }

    /// Set printsize flag.
    pub(crate) fn set_printsize(&mut self, printsize: bool) {
        self.printsize = printsize;
    }

    /// Number of attributes.
    #[must_use]
    #[inline]
    pub fn arity(&self) -> usize {
        self.attributes.len()
    }
}

impl fmt::Display for Relation {
    /// Formats as `.decl name(a: ty, b: ty)` with optional input/output annotations on the same line.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, ".decl {}(", self.name)?;
        for (i, attr) in self.attributes.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{attr}")?;
        }
        write!(f, ")")?;

        if let Some(mutability) = self.mutability {
            write!(f, " {mutability}")?;
        }

        if let Some(domain) = &self.choice_domain {
            let columns: Vec<&str> = domain
                .iter()
                .map(|&position| self.attributes[position].name())
                .collect();
            match columns.as_slice() {
                [column] => write!(f, " choice-domain {column}")?,
                _ => write!(f, " choice-domain ({})", columns.join(", "))?,
            }
        }

        // Every parameter is rendered resolved, so what a relation prints is
        // what it will read and write, not what the user happened to write.
        if let Some(source) = &self.input {
            write!(f, " .input({source})")?;
        }

        if let Some(sink) = &self.output {
            write!(f, " .output({sink})")?;
        }

        // Add printsize directive on the same line if present
        if self.printsize {
            write!(f, " .printsize")?;
        }

        Ok(())
    }
}

impl Lexeme for Relation {
    /// Reads the relation a `.decl` declares, its attributes unresolved and
    /// no directive applied.
    ///
    /// Checks what no type argument can change, so that a component
    /// body's `.decl` is checked once for all of its instances: the
    /// attribute names are distinct, the choice domain names declared
    /// columns, and a row holds that many columns.
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::declaration);
        let span = node.span();
        let mut children = node.children();

        let name_node = children.next_any("name")?;
        let raw_name = name_node.text().to_string();
        let name_span = name_node.span();

        let mut attributes: Vec<Attribute> = Vec::new();
        let mut overridable = None;
        let mut mutability = None;
        let mut choice_domain = None;

        for child in children {
            match child.rule() {
                Rule::attributes_decl => {
                    let mut seen: HashMap<String, Span> = HashMap::new();
                    for attribute_node in child.children() {
                        let attribute_span = attribute_node.span();
                        // The diagnostic names the column as written, which
                        // lowering does not keep.
                        let written = attribute_node
                            .clone()
                            .children()
                            .next_any("attribute name")?
                            .text()
                            .to_string();
                        let attribute: Attribute = attribute_node.lower()?;
                        let canonical = attribute.name().to_string();
                        if let Some(prior) = seen.insert(canonical, attribute_span) {
                            return Err(ParseError::DuplicateAttribute {
                                span: attribute_span,
                                prior,
                                relation: raw_name,
                                name: written,
                            });
                        }
                        attributes.push(attribute);
                    }
                }
                Rule::mutability => mutability = Some(Mutability::from_node(child)?),
                Rule::overridable_kw => overridable = Some(child.span()),
                Rule::choice_domain => {
                    let columns: Vec<&str> = attributes.iter().map(Attribute::name).collect();
                    choice_domain = Some(resolve_choice_domain(child, &raw_name, &columns)?);
                }
                other => {
                    return Err(grammar_bug(format!(
                        "unexpected rule in relation declaration: {other:?}"
                    )));
                }
            }
        }
        reject_wide_relation(&raw_name, name_span, attributes.len())?;

        let name = raw_name.to_lowercase();
        let fingerprint = compute_fp(&name);
        Ok(Self {
            name,
            raw_name,
            fingerprint,
            attributes,
            input: None,
            output: None,
            output_span: None,
            printsize: false,
            mutability,
            overridable,
            choice_domain,
            span,
        })
    }
}

/// Resolves a `choice_domain` node against the names of `relation`'s
/// columns: the positions of the columns its key names, ascending. Column
/// names are case-insensitive, so a name matches its column in any case.
///
/// # Errors
///
/// Returns a [`ParseError`] for a second key, a name of no column, or a
/// column named twice.
fn resolve_choice_domain(
    node: Node,
    relation: &str,
    columns: &[&str],
) -> Result<Vec<usize>, ParseError> {
    debug_assert_eq!(node.rule(), Rule::choice_domain);
    let mut keys = node.children();
    keys.require(Rule::choice_domain_kw)?;
    let key = keys.require(Rule::choice_key)?;
    if let Some(second) = keys.next() {
        return Err(ParseError::MultipleChoiceDomains {
            span: second.span(),
            relation: relation.to_string(),
        });
    }

    let mut named: Vec<(usize, Span)> = Vec::new();
    for column in key.children() {
        let name = column.text();
        let canonical = name.to_lowercase();
        let Some(position) = columns
            .iter()
            .position(|declared| declared.to_lowercase() == canonical)
        else {
            return Err(ParseError::UnknownChoiceColumn {
                span: column.span(),
                relation: relation.to_string(),
                column: name.to_string(),
            });
        };
        if let Some(&(_, prior)) = named.iter().find(|(seen, _)| *seen == position) {
            return Err(ParseError::DuplicateChoiceColumn {
                span: column.span(),
                prior,
                relation: relation.to_string(),
                column: name.to_string(),
            });
        }
        named.push((position, column.span()));
    }
    let mut positions: Vec<usize> = named.into_iter().map(|(position, _)| position).collect();
    positions.sort_unstable();
    Ok(positions)
}

/// Refuses a relation `name` declared at `name_span` with `width` columns
/// when that is more than a row holds.
///
/// # Errors
///
/// Returns [`ParseError::RelationTooWide`] past [`MAX_ROW_WIDTH`] columns.
fn reject_wide_relation(name: &str, name_span: Span, width: usize) -> Result<(), ParseError> {
    if width > MAX_ROW_WIDTH {
        return Err(ParseError::RelationTooWide {
            span: name_span,
            name: name.to_string(),
            width,
        });
    }
    Ok(())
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
    use crate::test_harness::assembled;
    use crate::test_harness::parse_node;
    use crate::test_harness::parse_pair;
    use crate::types::DataType::Int32;
    use crate::types::DataType::String as Str;
    use crate::types::TypeRegistry;

    #[rstest]
    #[case(".decl as(x: number)")]
    #[case(".decl R(as: number)")]
    fn relation_and_attribute_names_cannot_be_keywords(#[case] source: &str) {
        let err = FlowLogParser::parse(Rule::declaration, source).unwrap_err();
        assert!(matches!(err.variant, ErrorVariant::ParsingError { .. }));
    }

    // Cases: the type of `R`'s second column, holds.
    #[rstest]
    #[case::alone("Sign", true)]
    #[case::tuple_field("Tagged", true)]
    #[case::none("int32", false)]
    fn a_relation_holds_an_adt_alone_or_in_a_tuple(#[case] column: &str, #[case] holds: bool) {
        let source = format!(
            ".type Sign = Neg {{}} | Pos {{}}\n\
             .type Tagged = (s: Sign, n: int32)\n\
             .decl R(x: int32, c: {column})\n\
             .output R\n"
        );
        let program = assembled(&source).unwrap();
        assert_eq!(program.relations()[0].holds_adt(), holds);
    }

    fn attrs() -> Vec<Attribute> {
        let reg = TypeRegistry::new();
        vec![
            Attribute::resolved("id", Int32, reg.primitive_id(Int32).unwrap(), None),
            Attribute::resolved("name", Str, reg.primitive_id(Str).unwrap(), None),
        ]
    }

    /// Directive parameters as the parser hands them over.
    fn params<const N: usize>(pairs: [(&str, &str); N]) -> HashMap<String, String> {
        pairs
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    // What each resolved parameter *means* is pinned on `InputSource` and
    // `OutputSink` themselves; these cover only what a relation adds:
    // adopting a directive, and supplying the name and attributes it
    // resolves against.

    #[test]
    fn a_relation_with_no_directive_is_neither_read_nor_written() {
        let rel = Relation::new("r", attrs());
        assert!(rel.input().is_none());
        assert!(rel.output_sink().is_none());
        assert!(!rel.has_input());
        assert!(!rel.has_output());
    }

    /// The `.input` filename default is the relation's case-preserved
    /// surface name, matching Souffle, not its canonical lowercase one.
    #[test]
    fn an_adopted_input_defaults_its_filename_to_the_raw_name() {
        let mut rel = Relation::new("Edge", attrs());
        rel.set_input(&HashMap::new(), Span::DUMMY).unwrap();
        assert_eq!(rel.input().unwrap().filename(), Some("Edge.facts"));
        assert!(rel.has_input());
    }

    #[test]
    fn an_adopted_output_defaults_its_filename_to_the_raw_name() {
        let mut rel = Relation::new("Path", attrs());
        rel.set_output(&HashMap::new(), Span::DUMMY).unwrap();
        assert_eq!(rel.output_sink().unwrap().filename(), "Path.csv");
        assert!(rel.has_output());
    }

    /// An `order_by` names a column, so only the relation can resolve it:
    /// the directive it comes from has no attributes.
    #[test]
    fn an_adopted_output_resolves_order_by_against_the_relations_attributes() {
        let mut rel = Relation::new("r", attrs());
        rel.set_output(&params([("order_by", "name DESC")]), Span::DUMMY)
            .unwrap();
        assert_eq!(
            rel.output_sink().unwrap().order_by(),
            Some([(1, Str, false)].as_slice())
        );
    }

    /// A parameter the relation cannot be read or written with leaves it
    /// with no directive at all, rather than a half-resolved one.
    #[test]
    fn a_refused_input_leaves_the_relation_unread() {
        let mut rel = Relation::new("r", attrs());
        assert_err!(
            rel.set_input(&params([("delimiter", "::")]), Span::DUMMY),
            ParseError::InvalidDelimiter { .. }
        );
        assert!(!rel.has_input());
    }

    #[test]
    fn a_refused_output_leaves_the_relation_unwritten() {
        let mut rel = Relation::new("r", attrs());
        assert_err!(
            rel.set_output(&params([("order_by", "nonexistent")]), Span::DUMMY),
            ParseError::InvalidOrderBy { .. }
        );
        assert!(!rel.has_output());
    }

    /// Rows are formatted across cores only when nothing constrains their
    /// order: an `ORDER BY`, a nullary relation, and stderr each keep the
    /// sequential drain.
    #[rstest]
    // Cases: order_by, arity, to_stdout, parallel.
    #[case(None, 2, false, true)]
    #[case(Some("id"), 2, false, false)]
    #[case(None, 0, false, false)]
    #[case(None, 2, true, false)]
    fn only_an_unordered_multi_column_file_sink_drains_in_parallel(
        #[case] order_by: Option<&str>,
        #[case] arity: usize,
        #[case] output_to_stdout: bool,
        #[case] parallel: bool,
    ) {
        let mut rel = Relation::new("r", attrs().into_iter().take(arity).collect());
        let p = order_by.map_or_else(HashMap::new, |spec| params([("order_by", spec)]));
        rel.set_output(&p, Span::DUMMY).unwrap();
        assert_eq!(rel.uses_parallel_file_drain(output_to_stdout), parallel);
    }

    /// A relation with no `.output` drains nothing, so it never takes the
    /// parallel path whatever its shape.
    #[test]
    fn a_relation_with_no_output_never_drains_in_parallel() {
        assert!(!Relation::new("r", attrs()).uses_parallel_file_drain(false));
    }

    /// `set_name` updates `name` (canonical, Rust-ident-safe) but
    /// MUST NOT touch `raw_name`: the inliner relies on the original
    /// surface form (incl. literal dots like `c.R`) surviving for
    /// I/O sinks. A regression that re-introduces `self.raw_name = name`
    /// would silently rename Souffle output files from `c.R.csv` to
    /// `c\u{b7}R.csv`.
    #[test]
    fn set_name_preserves_raw_name() {
        let mut rel = Relation::new("c.R", attrs());
        assert_eq!(rel.raw_name(), "c.R");
        rel.set_name("c\u{00B7}R".to_string());
        assert_eq!(rel.name(), "c\u{00B7}r");
        assert_eq!(rel.raw_name(), "c.R");
    }

    /// Renaming as written moves the canonical name and the fingerprint
    /// with the written one, which is what qualifying a component's
    /// relation by its instance needs.
    #[test]
    fn set_raw_name_renames_the_canonical_name_and_the_fingerprint() {
        let mut rel = Relation::new("R", attrs());
        rel.set_raw_name("c.R".to_string());
        assert_eq!(rel.raw_name(), "c.R");
        assert_eq!(rel.name(), "c.r");
        assert_eq!(
            rel.fingerprint(),
            Relation::new("c.R", attrs()).fingerprint()
        );
    }

    /// A rendered relation spells out both directives resolved, so it shows
    /// what will actually be read and written.
    #[test]
    fn display_renders_both_directives_resolved() {
        let mut rel = Relation::new("Edge", attrs());
        rel.set_input(&params([("delimiter", ",")]), Span::DUMMY)
            .unwrap();
        rel.set_output(&params([("filename", "out.tsv")]), Span::DUMMY)
            .unwrap();
        assert_eq!(
            rel.to_string(),
            ".decl edge(id: int32, name: string) \
             .input(IO=\"file\", filename=\"Edge.facts\", delimiter=\",\", header=\"false\") \
             .output(IO=\"file\", filename=\"out.tsv\", delimiter=\"\\t\")"
        );
    }

    /// Parse `.decl` source through a fresh registry. Returns the `Result`
    /// so error-path tests can pin the variant.
    fn parse_decl(src: &str) -> Result<Relation, ParseError> {
        let node = Node::new(parse_pair(Rule::declaration, src), FileId::new(0));
        let mut relation: Relation = node.lower()?;
        relation.resolve(&TypeRegistry::new())?;
        Ok(relation)
    }

    /// A well-formed `.decl` lowercases the relation name, keeps the surface
    /// spelling in `raw_name`, and resolves each attribute's declared type
    /// through the registry (`number` to `Int32`, `symbol` to `String`).
    #[test]
    fn decl_lowercases_name_and_resolves_attribute_types() {
        let rel = parse_decl(".decl Edge(src: number, dst: symbol)").expect("decl parses");
        assert_eq!(rel.name(), "edge");
        assert_eq!(rel.raw_name(), "Edge");
        assert_eq!(rel.data_type(), vec![Int32, Str]);
    }

    #[rstest]
    #[case("?var", "?var")]
    #[case("?Var_1", "?var_1")]
    #[case("?_temp", "?_temp")]
    #[case("?as", "?as")]
    #[case("?fn", "?fn")]
    #[case("?overridable", "?overridable")]
    #[case("?True", "?true")]
    #[case("?False", "?false")]
    fn decl_preserves_attribute_prefix_through_display_roundtrip(
        #[case] name: &str,
        #[case] expected: &str,
    ) {
        let rel = parse_decl(&format!(".decl R({name}: symbol)")).unwrap();
        assert_eq!(rel.attributes()[0].name(), expected);
        assert_eq!(rel.data_type(), vec![Str]);
        assert_eq!(
            parse_decl(&rel.to_string()).unwrap().attributes(),
            rel.attributes()
        );
    }

    /// The keyword after the attribute list sets the declared mutability, and a
    /// rendered declaration spells it back.
    #[rstest]
    #[case("", None)]
    #[case(" static", Some(Mutability::Static))]
    #[case(" mutable", Some(Mutability::Mutable))]
    fn decl_mutability_roundtrips_through_display(
        #[case] keyword: &str,
        #[case] expected: Option<Mutability>,
    ) {
        let rel = parse_decl(&format!(".decl R(x: number){keyword}")).unwrap();
        assert_eq!(rel.mutability(), expected);
        let reparsed = parse_decl(&rel.to_string()).unwrap();
        assert_eq!(reparsed.mutability(), expected);
    }

    // Cases: mutability, is_static.
    #[rstest]
    #[case(Mutability::Static, true)]
    #[case(Mutability::Append, false)]
    #[case(Mutability::Mutable, false)]
    fn only_the_static_mutability_is_static(
        #[case] mutability: Mutability,
        #[case] expected: bool,
    ) {
        assert_eq!(mutability.is_static(), expected);
    }

    /// An input that names no mutability is static.
    #[rstest]
    #[case("", Mutability::Static)]
    #[case(" static", Mutability::Static)]
    #[case(" append", Mutability::Append)]
    #[case(" mutable", Mutability::Mutable)]
    fn input_mutability_defaults_to_static(#[case] keyword: &str, #[case] expected: Mutability) {
        let rel = parse_decl(&format!(".decl R(x: number){keyword}")).unwrap();
        assert_eq!(rel.input_mutability(), expected);
    }

    #[test]
    fn decl_keeps_plain_and_prefixed_attribute_names_distinct() {
        let rel = parse_decl(".decl R(x: number, ?x: symbol)").unwrap();
        assert_eq!(rel.attributes()[0].name(), "x");
        assert_eq!(rel.attributes()[1].name(), "?x");
    }

    #[test]
    fn decl_with_unknown_attribute_type_is_rejected() {
        assert_err!(
            parse_decl(".decl R(x: NoSuchType)"),
            ParseError::UnknownAttributeType { .. }
        );
    }

    // Cases: source, lattice.
    #[rstest]
    #[case(".decl Dist(n: int32, d: min<int32>)", Some((1, Lattice::Min)))]
    #[case(".decl Best(s: max<float>, k: symbol)", Some((0, Lattice::Max)))]
    #[case(".decl Plain(n: int32, d: int32)", None)]
    fn decl_reports_its_lattice_column(
        #[case] source: &str,
        #[case] expected: Option<(usize, Lattice)>,
    ) {
        assert_eq!(parse_decl(source).unwrap().lattice(), expected);
    }

    /// A lattice column keeps its storage type and renders its merge, and
    /// the rendering parses back to the same relation.
    #[test]
    fn lattice_decl_roundtrips_through_display() {
        let rel = parse_decl(".decl Dist(n: int32, d: min<int32>)").unwrap();
        assert_eq!(rel.attributes()[1].data_type(), &DataType::Int32);
        assert_eq!(rel.to_string(), ".decl dist(n: int32, d: min<int32>)");
        assert_eq!(
            parse_decl(&rel.to_string()).unwrap().attributes(),
            rel.attributes()
        );
    }

    #[test]
    fn lattice_over_an_unknown_type_is_rejected() {
        assert_err!(
            parse_decl(".decl R(x: min<NoSuchType>)"),
            ParseError::UnknownAttributeType { name, .. } if name == "NoSuchType"
        );
    }

    #[rstest]
    #[case(".decl R(x: number, X: number)")]
    #[case(".decl R(?x: number, ?X: number)")]
    fn decl_with_duplicate_attribute_name_is_rejected(#[case] source: &str) {
        assert_err!(parse_decl(source), ParseError::DuplicateAttribute { .. });
    }

    /// Returns a `.decl R(...)` of `width` `number` columns.
    fn decl_of_width(width: usize) -> String {
        let columns: Vec<String> = (0..width).map(|i| format!("c{i}: number")).collect();
        format!(".decl R({})", columns.join(", "))
    }

    #[test]
    fn a_decl_as_wide_as_a_row_parses() {
        assert_eq!(parse_decl(&decl_of_width(64)).unwrap().arity(), 64);
    }

    #[test]
    fn a_decl_wider_than_a_row_is_rejected() {
        assert_err!(
            parse_decl(&decl_of_width(65)),
            ParseError::RelationTooWide { name, width: 65, .. } if name == "R"
        );
    }

    /// A `.decl` records where it says `overridable`, so one outside a
    /// component can be refused at the keyword.
    // Cases: source, (start, end) of the keyword.
    #[rstest]
    #[case(".decl Foo(x: number) overridable", Some((21, 32)))]
    #[case(".decl Foo(x: number)", None)]
    fn decl_records_where_it_is_overridable(
        #[case] source: &str,
        #[case] expected: Option<(u32, u32)>,
    ) {
        let relation: Relation = parse_node(Rule::declaration, source);
        assert_eq!(
            relation
                .overridable()
                .map(|span| (span.start(), span.end())),
            expected
        );
    }

    // --- Choice domain ---

    // Cases: source, domain positions.
    #[rstest]
    #[case(".decl R(x: number, y: number)", None)]
    #[case(".decl R(x: number, y: number) choice-domain y", Some(vec![1]))]
    #[case(".decl R(x: number, y: number, z: number) choice-domain (z, x)", Some(vec![0, 2]))]
    #[case(".decl R(x: number, Y: number) choice-domain y", Some(vec![1]))]
    #[case(".decl R(x: number, y: number) choice-domain (x, y)", Some(vec![0, 1]))]
    #[case(".decl R(x: number, y: number) mutable choice-domain x", Some(vec![0]))]
    #[case(
        ".decl V(?h: symbol, ?ctx: symbol, ?var: symbol, ?n: number) choice-domain (?ctx, ?var, ?n)",
        Some(vec![1, 2, 3])
    )]
    fn decl_resolves_its_choice_domain_to_ascending_positions(
        #[case] source: &str,
        #[case] expected: Option<Vec<usize>>,
    ) {
        assert_eq!(
            parse_decl(source).unwrap().choice_domain(),
            expected.as_deref()
        );
    }

    // Cases: source, rendering.
    #[rstest]
    #[case(
        ".decl R(x: number, y: number) choice-domain Y",
        ".decl r(x: int32, y: int32) choice-domain y"
    )]
    #[case(
        ".decl R(x: number, y: number, z: number) append choice-domain (z, x)",
        ".decl r(x: int32, y: int32, z: int32) append choice-domain (x, z)"
    )]
    fn choice_domain_roundtrips_through_display(#[case] source: &str, #[case] rendered: &str) {
        let rel = parse_decl(source).unwrap();
        assert_eq!(rel.to_string(), rendered);
        let reparsed = parse_decl(rendered).unwrap();
        assert_eq!(reparsed.choice_domain(), rel.choice_domain());
        assert_eq!(reparsed.mutability(), rel.mutability());
    }

    #[test]
    fn a_second_choice_domain_is_rejected_at_its_key() {
        let source = ".decl R(x: number, y: number) choice-domain x, (y)";
        assert_err!(
            parse_decl(source),
            ParseError::MultipleChoiceDomains { span, relation }
                if relation == "R" && span.range() == (source.len() - 3..source.len())
        );
    }

    #[test]
    fn a_choice_domain_naming_no_column_is_rejected() {
        assert_err!(
            parse_decl(".decl R(x: number) choice-domain (x, z)"),
            ParseError::UnknownChoiceColumn { relation, column, .. }
                if relation == "R" && column == "z"
        );
    }

    #[test]
    fn a_choice_domain_naming_a_column_twice_is_rejected() {
        let source = ".decl R(x: number, y: number) choice-domain (x, X)";
        assert_err!(
            parse_decl(source),
            ParseError::DuplicateChoiceColumn { span, prior, column, .. }
                if column == "X"
                    && span.range() == (source.len() - 2..source.len() - 1)
                    && prior.range() == (source.len() - 5..source.len() - 4)
        );
    }
}
