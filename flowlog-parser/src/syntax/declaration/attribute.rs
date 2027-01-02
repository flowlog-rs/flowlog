//! Relation column schema.
//!
//! An `Attribute` names its type and, once resolved, carries two facts
//! about it in parallel:
//!
//! - `primitive_type` ([`DataType`]): the storage type. Read by every
//!   stage below the typechecker.
//! - `type_id` ([`TypeId`]): which declared type it is. Read only by the
//!   typechecker to enforce subtype identity; dead weight downstream.
//!
//! A semilattice column (`dist: min<int32>`) also carries its [`Semilattice`].

use std::fmt;

use educe::Educe;
use flowlog_common::Span;

use crate::AggregationOperator;
use crate::Lexeme;
use crate::Node;
use crate::Rule;
use crate::error::ParseError;
use crate::error::grammar_bug;
use crate::types::DataType;
use crate::types::TypeId;
use crate::types::TypeRegistry;

// =============================================================================
// Semilattice
// =============================================================================

/// How a semilattice column merges the values a relation's rules derive for one
/// value of its other columns: the relation keeps only the least or the
/// greatest, or what a declared semilattice merges them to. Tuples compare
/// field by field, the first deciding and each later one breaking a tie of
/// those before it.
///
/// Whatever differs by kind matches it exhaustively, so a new kind fails to
/// compile until each such place names it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Semilattice {
    Min,
    Max,
    /// The semilattice an `.extern semilattice` declares by this name.
    Extern(String),
}

impl Semilattice {
    /// Returns `true` if a column of type `ty` can merge by this kind:
    /// `min` and `max` take the types `<` orders, and a tuple whose every
    /// field they take. A declared semilattice sets no rule here: its
    /// declaration names the one type it merges.
    #[must_use]
    pub(crate) fn admits(&self, ty: &DataType) -> bool {
        match self {
            Self::Min | Self::Max => {
                ty.is_ordered()
                    || matches!(ty, DataType::FixedTuple(fields)
                        if fields.iter().all(|field| self.admits(field)))
            }
            Self::Extern(_) => true,
        }
    }
}

impl fmt::Display for Semilattice {
    /// Writes the name the grammar spells the kind with: the keyword of
    /// the aggregation `min` or `max` merges as, or the semilattice's own.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Min => fmt::Display::fmt(&AggregationOperator::Min, f),
            Self::Max => fmt::Display::fmt(&AggregationOperator::Max, f),
            Self::Extern(name) => f.write_str(name),
        }
    }
}

impl Lexeme for Semilattice {
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        Ok(match node.rule() {
            Rule::min => Self::Min,
            Rule::max => Self::Max,
            Rule::identifier => Self::Extern(node.text().to_string()),
            other => {
                return Err(grammar_bug(format!(
                    "unexpected semilattice rule: {other:?}"
                )));
            }
        })
    }
}

// =============================================================================
// Attribute
// =============================================================================

/// One `name: type` column of a relation's schema.
///
/// A column read from a `.decl` starts with its type as a name only, and
/// is resolved once that name is looked up. Every column of a relation
/// in a [`Program`](crate::Program) is resolved.
#[derive(Debug, Clone, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct Attribute {
    name: String,
    /// The type as the declaration names it. Two columns of one type are
    /// equal under whichever of its names each was declared with.
    #[educe(PartialEq(ignore), Hash(ignore))]
    type_name: String,
    #[educe(PartialEq(ignore), Hash(ignore))]
    type_span: Span,
    /// `None` until the column is resolved.
    primitive_type: Option<DataType>,
    /// `None` until the column is resolved.
    type_id: Option<TypeId>,
    semilattice: Option<Semilattice>,
}

impl Attribute {
    /// An unresolved column named `name`, lowercased, whose type is named
    /// `type_name` at `type_span`; a semilattice column when `semilattice` is
    /// `Some`.
    #[must_use]
    pub(crate) fn new(
        name: &str,
        type_name: String,
        type_span: Span,
        semilattice: Option<Semilattice>,
    ) -> Self {
        Self {
            name: name.to_lowercase(),
            type_name,
            type_span,
            primitive_type: None,
            type_id: None,
            semilattice,
        }
    }

    /// A resolved column named `name`, lowercased, of the given types,
    /// named by the primitive's own name.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn resolved(
        name: &str,
        primitive_type: DataType,
        type_id: TypeId,
        semilattice: Option<Semilattice>,
    ) -> Self {
        Self {
            name: name.to_lowercase(),
            type_name: primitive_type.to_string(),
            type_span: Span::DUMMY,
            primitive_type: Some(primitive_type),
            type_id: Some(type_id),
            semilattice,
        }
    }

    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The name the column's type is declared by; inside a semilattice column,
    /// the type its merge wraps.
    #[must_use]
    #[inline]
    pub(crate) fn type_name(&self) -> &str {
        &self.type_name
    }

    /// Where the column's type is named.
    #[must_use]
    #[inline]
    pub(crate) fn type_span(&self) -> Span {
        self.type_span
    }

    /// Sets the name the column's type resolves from.
    pub(crate) fn set_type_name(&mut self, type_name: String) {
        self.type_name = type_name;
    }

    /// Resolves the column's type name in `registry`.
    ///
    /// # Errors
    ///
    /// Returns [`ParseError::UnknownAttributeType`] if `registry` holds no
    /// type of that name.
    pub(crate) fn resolve(&mut self, registry: &TypeRegistry) -> Result<(), ParseError> {
        let Some(type_id) = registry.lookup(&self.type_name) else {
            return Err(ParseError::UnknownAttributeType {
                span: self.type_span,
                name: self.type_name.clone(),
            });
        };
        // Recursive tuples were rejected at registration, so this erases to
        // a finite fixed tuple.
        self.primitive_type = Some(registry.root_primitive(type_id));
        self.type_id = Some(type_id);
        Ok(())
    }

    /// # Panics
    ///
    /// Panics if the column is not resolved.
    #[must_use]
    #[inline]
    pub fn data_type(&self) -> &DataType {
        self.primitive_type
            .as_ref()
            .expect("a program's relations have their columns resolved")
    }

    /// # Panics
    ///
    /// Panics if the column is not resolved.
    #[must_use]
    #[inline]
    pub(crate) fn type_id(&self) -> TypeId {
        self.type_id
            .expect("a program's relations have their columns resolved")
    }

    /// The merge of a semilattice column; `None` for a plain one.
    #[must_use]
    #[inline]
    pub fn semilattice(&self) -> Option<&Semilattice> {
        self.semilattice.as_ref()
    }
}

impl Lexeme for Attribute {
    /// Reads the unresolved column an `attribute_decl` node declares.
    fn from_parsed_rule(node: Node) -> Result<Self, ParseError> {
        debug_assert_eq!(node.rule(), Rule::attribute_decl);
        let mut parts = node.children();
        let name = parts.next_any("attribute name")?;
        let ty = parts.next_any("attribute type")?;
        let (type_ref, semilattice) = if ty.rule() == Rule::semilattice_type {
            let mut wrapped = ty.children();
            let merge: Semilattice = wrapped.lower_next("semilattice operator")?;
            (wrapped.require(Rule::type_ref)?, Some(merge))
        } else {
            (ty, None)
        };
        Ok(Self::new(
            name.text(),
            type_ref.text().trim().to_string(),
            type_ref.span(),
            semilattice,
        ))
    }
}

impl fmt::Display for Attribute {
    /// Writes the column with the name of its type.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // A resolved column could be written with its storage type instead,
        // as a relation's directives are written resolved. The name keeps
        // two types of one storage apart and parses back, which the storage
        // type of a tuple does not, at the cost that a rendered relation
        // does not show how the column is stored.
        match &self.semilattice {
            Some(semilattice) => write!(f, "{}: {semilattice}<{}>", self.name, self.type_name),
            None => write!(f, "{}: {}", self.name, self.type_name),
        }
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::test_harness::parse_node;
    use crate::types::TypeRegistry;

    /// A column read from a `.decl` keeps its type as written and where it
    /// is written; a semilattice column keeps the type its merge wraps, not the
    /// wrapper, and any name but `min` and `max` as a semilattice's.
    // Cases: source, (name, type name, type span, semilattice).
    #[rstest]
    #[case("x: number", ("x", "number", (3, 9), None))]
    #[case("?X: cfg.Context", ("?x", "cfg.Context", (4, 15), None))]
    #[case("d: min<int32>", ("d", "int32", (7, 12), Some(Semilattice::Min)))]
    #[case("s: max<float>", ("s", "float", (7, 12), Some(Semilattice::Max)))]
    #[case("c: join<Val>", ("c", "Val", (8, 11), Some(Semilattice::Extern("join".into()))))]
    fn a_declared_column_keeps_its_type_as_written(
        #[case] source: &str,
        #[case] expected: (&str, &str, (u32, u32), Option<Semilattice>),
    ) {
        let attr: Attribute = parse_node(Rule::attribute_decl, source);
        assert_eq!(
            (
                attr.name(),
                attr.type_name(),
                (attr.type_span().start(), attr.type_span().end()),
                attr.semilattice().cloned()
            ),
            expected
        );
    }

    /// Resolving looks the type name up: an alias gets the type it stands
    /// for, and the name stays as written.
    #[test]
    fn resolve_gives_a_column_the_types_its_name_stands_for() {
        let mut attr: Attribute = parse_node(Rule::attribute_decl, "x: number");
        attr.resolve(&TypeRegistry::new()).unwrap();
        assert_eq!(attr.data_type(), &DataType::Int32);
        assert_eq!(attr.type_id(), int32_id());
        assert_eq!(attr.type_name(), "number");
    }

    #[test]
    fn resolve_of_an_unknown_type_name_is_rejected_at_the_name() {
        let mut attr: Attribute = parse_node(Rule::attribute_decl, "x: Missing");
        let Err(ParseError::UnknownAttributeType { span, name }) =
            attr.resolve(&TypeRegistry::new())
        else {
            panic!("no type is declared as `Missing`");
        };
        assert_eq!(name, "Missing");
        assert_eq!((span.start(), span.end()), (3, 10));
    }

    /// The resolved name, not the written one, decides the type.
    #[test]
    fn set_type_name_changes_what_a_column_resolves_to() {
        let mut attr: Attribute = parse_node(Rule::attribute_decl, "x: T");
        attr.set_type_name("symbol".to_string());
        attr.resolve(&TypeRegistry::new()).unwrap();
        assert_eq!(attr.data_type(), &DataType::String);
    }

    /// Columns of one type are equal whichever of its names declared them.
    #[test]
    fn columns_declared_by_two_names_of_one_type_are_equal() {
        let registry = TypeRegistry::new();
        let mut by_alias: Attribute = parse_node(Rule::attribute_decl, "x: number");
        let mut by_name: Attribute = parse_node(Rule::attribute_decl, "x: int32");
        by_alias.resolve(&registry).unwrap();
        by_name.resolve(&registry).unwrap();
        assert_eq!(by_alias, by_name);
    }

    /// A column displays the name of its type, before and after the name
    /// is resolved: `number` stays `number`, not the `int32` it stands for.
    #[rstest]
    #[case("x: number")]
    #[case("d: min<number>")]
    fn a_column_displays_the_name_of_its_type(#[case] source: &str) {
        let mut attr: Attribute = parse_node(Rule::attribute_decl, source);
        assert_eq!(attr.to_string(), source);
        attr.resolve(&TypeRegistry::new()).unwrap();
        assert_eq!(attr.to_string(), source);
    }

    fn int32_id() -> TypeId {
        TypeRegistry::new()
            .primitive_id(DataType::Int32)
            .expect("int32 is a seeded primitive")
    }

    /// A kind is written as the grammar spells it: `min` and `max` as the
    /// aggregations of those names, a declared semilattice by its name.
    // Cases: semilattice, spelling.
    #[rstest]
    #[case(Semilattice::Min, "min")]
    #[case(Semilattice::Max, "max")]
    #[case(Semilattice::Extern("join".into()), "join")]
    fn a_semilattice_is_written_as_the_grammar_spells_it(
        #[case] semilattice: Semilattice,
        #[case] spelling: &str,
    ) {
        assert_eq!(semilattice.to_string(), spelling);
    }

    /// `min` and `max` take the column types `<` orders and the tuples
    /// whose every field, at any depth, is such a type, and no other; a
    /// declared semilattice refuses none.
    // Cases: semilattice, column type, admitted.
    #[rstest]
    #[case(Semilattice::Extern("join".into()), DataType::Bool, true)]
    #[case(Semilattice::Min, DataType::UInt8, true)]
    #[case(Semilattice::Min, DataType::String, true)]
    #[case(Semilattice::Min, DataType::Bool, false)]
    #[case(Semilattice::Max, DataType::Float64, true)]
    #[case(Semilattice::Max, DataType::String, true)]
    #[case(Semilattice::Max, DataType::FixedTuple(vec![DataType::Int32]), true)]
    #[case(
        Semilattice::Min,
        DataType::FixedTuple(vec![
            DataType::Int32,
            DataType::FixedTuple(vec![DataType::String, DataType::Float64]),
        ]),
        true
    )]
    #[case(
        Semilattice::Min,
        DataType::FixedTuple(vec![DataType::Int32, DataType::Bool]),
        false
    )]
    #[case(
        Semilattice::Max,
        DataType::FixedTuple(vec![
            DataType::Int32,
            DataType::FixedTuple(vec![DataType::Bool]),
        ]),
        false
    )]
    fn a_semilattice_admits_only_ordered_columns(
        #[case] semilattice: Semilattice,
        #[case] ty: DataType,
        #[case] admitted: bool,
    ) {
        assert_eq!(semilattice.admits(&ty), admitted, "{semilattice}<{ty}>");
    }

    /// A column's name is lowercased (names are case-insensitive) and its
    /// types and semilattice are stored verbatim; the accessors read them back.
    #[test]
    fn a_resolved_column_lowercases_its_name_and_keeps_its_types() {
        let id = int32_id();
        let attr = Attribute::resolved("Age", DataType::Int32, id, Some(Semilattice::Min));
        assert_eq!(attr.name(), "age");
        assert_eq!(attr.data_type(), &DataType::Int32);
        assert_eq!(attr.type_id(), id);
        assert_eq!(attr.semilattice(), Some(&Semilattice::Min));
    }

    /// `Display` renders `name: type` with the canonical (lowercased) name;
    /// an empty (default) rendering is caught.
    #[test]
    fn display_renders_name_and_type() {
        let attr = Attribute::resolved("Age", DataType::Int32, int32_id(), None);
        assert_eq!(attr.to_string(), "age: int32");
    }
}
