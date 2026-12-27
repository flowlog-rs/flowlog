//! Data types of FlowLog programs.
//!
//! - [`DataType`]: the type vocabulary and its compatibility algebra.
//!   After type checking only the concrete types remain; codegen,
//!   planner, and storage work in those exclusively.
//! - [`AdtType`]: the declaration of an algebraic data type, which a
//!   [`DataType`] names; [`Program::adts`](crate::Program::adts) holds a
//!   program's, by name.
//! - [`Variant`]: one variant of such a type.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::str::FromStr;
use std::sync::Arc;

// =============================================================================
// DataType
// =============================================================================

/// The type vocabulary of FlowLog programs.
///
/// Twelve scalar primitives, fixed tuples, and algebraic data types are
/// the column types a `.decl` can declare; `IntLit`/`FloatLit` type
/// not-yet-pinned literals and never survive type checking, and
/// `VariantLit` types a variant constant until assembly looks its variant up.
///
/// The grammar spelling of each primitive (canonical name plus accepted
/// aliases, e.g. `number` for `Int32`) is defined once in `PRIM_NAMES`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DataType {
    /// An integer literal's type before the typechecker pins its width.
    #[doc(hidden)]
    IntLit,
    /// A float literal's type before the typechecker pins its width.
    #[doc(hidden)]
    FloatLit,
    /// A `$Variant()` constant's type before its variant is looked up.
    #[doc(hidden)]
    VariantLit,

    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    /// UTF-8 string.
    String,
    Bool,
    /// Fixed-arity tuple column; fields may nest but not recurse.
    FixedTuple(Vec<DataType>),
    /// An algebraic data type, whose values are its variants, by the name
    /// its declaration gives it: a program declares one type of a name,
    /// and [`Program::adts`](crate::Program::adts) holds the declarations
    /// by name. `<` does not order a type's values.
    // The name, not the declaration. A variant's field has a type of its
    // own, so a type that held its declaration would hold that of every
    // type its fields reach, and an order over types would compare each
    // of them along every path to it. A name is compared alone. The cost
    // is that what looks into a type has to be given the program's
    // declarations, and finds no variants under a name they lack.
    //
    // Shared, where every other type owns what it holds. Each constant
    // and each column of the type carries the name, and each stage clones
    // them, so a clone counts a reference where an owned name would be
    // copied. It also keeps a `DataType` to three words: an owned name
    // makes it four, and `ParseError`, whose largest variants hold two
    // types, the 128 bytes clippy's `result_large_err` rejects.
    Adt(Arc<str>),
}

/// Surface spellings for each primitive, the single source of truth for
/// grammar names: the first name in each row is canonical, the rest are
/// accepted aliases.
///
/// A row's position is also the primitive's [`TypeId`](super::TypeId),
/// so row order must not change.
pub(super) const PRIM_NAMES: [(DataType, &[&str]); 12] = [
    (DataType::Int8, &["int8"]),
    (DataType::Int16, &["int16"]),
    (DataType::Int32, &["int32", "number"]),
    (DataType::Int64, &["int64"]),
    (DataType::UInt8, &["uint8"]),
    (DataType::UInt16, &["uint16"]),
    (DataType::UInt32, &["uint32", "unsigned"]),
    (DataType::UInt64, &["uint64"]),
    (DataType::Float32, &["f32", "float"]),
    (DataType::Float64, &["f64"]),
    (DataType::String, &["string", "symbol"]),
    (DataType::Bool, &["bool"]),
];

impl DataType {
    /// Returns `true` for all integer and floating-point types.
    pub fn is_numeric(&self) -> bool {
        self.is_integer() || self.is_float()
    }

    /// Returns `true` for the types `<` orders: the numeric types and
    /// strings.
    #[must_use]
    pub fn is_ordered(&self) -> bool {
        self.is_numeric() || matches!(self, Self::String)
    }

    /// Returns `true` for signed and unsigned integer types.
    pub fn is_integer(&self) -> bool {
        matches!(
            self,
            Self::Int8
                | Self::Int16
                | Self::Int32
                | Self::Int64
                | Self::UInt8
                | Self::UInt16
                | Self::UInt32
                | Self::UInt64
        )
    }

    /// Returns `true` for floating-point types.
    pub fn is_float(&self) -> bool {
        matches!(self, Self::Float32 | Self::Float64)
    }

    /// Returns `true` for fixed tuple types.
    pub fn is_tuple(&self) -> bool {
        matches!(self, DataType::FixedTuple(_))
    }

    /// Returns `true` for the polymorphic literal families
    /// (`IntLit`/`FloatLit`), which the typechecker pins away.
    pub(crate) fn is_literal(&self) -> bool {
        matches!(self, Self::IntLit | Self::FloatLit)
    }

    /// Returns `true` if `pred` holds for any scalar in this type: the
    /// type itself if it is a scalar, any scalar reached through
    /// (possibly nested) tuple fields, and, for an algebraic data type,
    /// any scalar reached through a field of one of its variants.
    /// `adt_decls` holds the declarations to look into, by name, as
    /// [`Program::adts`](crate::Program::adts) gives them: of a type it
    /// does not hold, `pred` is asked of the type alone.
    #[must_use]
    pub fn any_scalar(
        &self,
        adt_decls: &BTreeMap<Arc<str>, Arc<AdtType>>,
        pred: &impl Fn(&DataType) -> bool,
    ) -> bool {
        // The types still to look at, and the algebraic data types looked
        // into, which several variants or types may hold. A call for each
        // type held would overflow the stack on types that each hold the
        // next: in a debug build, on 4,000 of them.
        let mut pending = vec![self];
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        while let Some(data_type) = pending.pop() {
            match data_type {
                DataType::FixedTuple(fields) => pending.extend(fields),
                DataType::Adt(name) => {
                    let name: &str = name;
                    if !seen.insert(name) {
                        continue;
                    }
                    if pred(data_type) {
                        return true;
                    }
                    let declared = adt_decls.get(name);
                    let variants = declared.into_iter().flat_map(|adt| adt.variants());
                    pending.extend(variants.flat_map(Variant::fields));
                }
                DataType::IntLit
                | DataType::FloatLit
                | DataType::VariantLit
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
                | DataType::String
                | DataType::Bool => {
                    if pred(data_type) {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Combines two types that have to be one: equal types combine to
    /// themselves, a polymorphic literal family adopts a concrete partner
    /// of the same family, and two tuples as wide combine field by field.
    /// `None` on any other pairing (cross-family, or two different concrete
    /// widths).
    #[must_use]
    pub(crate) fn merge(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (x, y) if x == y => Some(x.clone()),
            (Self::IntLit, t) | (t, Self::IntLit) if t.is_integer() => Some(t.clone()),
            (Self::FloatLit, t) | (t, Self::FloatLit) if t.is_float() => Some(t.clone()),
            (Self::FixedTuple(left), Self::FixedTuple(right)) if left.len() == right.len() => {
                let fields = left.iter().zip(right);
                let merged: Option<Vec<DataType>> =
                    fields.map(|(left, right)| left.merge(right)).collect();
                merged.map(Self::FixedTuple)
            }
            _ => None,
        }
    }

    /// Returns `true` if a value of this type can inhabit a column of
    /// type `expected`: a polymorphic literal family fits any concrete
    /// width of its family, and a tuple a tuple whose fields its own fit;
    /// anything else must match exactly.
    #[must_use]
    pub(crate) fn fits(&self, expected: &DataType) -> bool {
        match (self, expected) {
            (Self::IntLit, _) => expected.is_integer(),
            (Self::FloatLit, _) => expected.is_float(),
            (Self::FixedTuple(fields), Self::FixedTuple(expected)) => {
                fields.len() == expected.len()
                    && fields
                        .iter()
                        .zip(expected)
                        .all(|(field, expected)| field.fits(expected))
            }
            (t, _) => t == expected,
        }
    }

    /// This type with each polymorphic literal family in it, a tuple's
    /// fields included, replaced by its representative width: `IntLit`
    /// becomes `Int32`, `FloatLit` becomes `Float32`; concrete types return
    /// themselves.
    #[must_use]
    pub(crate) fn defaulted(&self) -> DataType {
        match self {
            Self::IntLit => DataType::Int32,
            Self::FloatLit => DataType::Float32,
            Self::FixedTuple(fields) => {
                DataType::FixedTuple(fields.iter().map(DataType::defaulted).collect())
            }
            t => t.clone(),
        }
    }
}

impl FromStr for DataType {
    type Err = String;

    /// Parses a [`DataType`] from its grammar spelling, accepting any
    /// canonical name or alias listed in the `PRIM_NAMES` table.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        PRIM_NAMES
            .iter()
            .find(|(_, names)| names.contains(&s))
            .map(|(dt, _)| dt.clone())
            .ok_or_else(|| {
                format!(
                    "Parser error: '{s}'. Invalid data type. Expected one of: \
                    int8, int16, int32 (number), int64, \
                    uint8, uint16, uint32 (unsigned), uint64, \
                    f32 (float), f64, string (symbol), bool."
                )
            })
    }
}

impl fmt::Display for DataType {
    /// Formats the grammar spelling of this type: a scalar's canonical name
    /// from the `PRIM_NAMES` table, or a `FixedTuple` rendered structurally
    /// as `(t0, t1, ...)`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IntLit => write!(f, "integer literal"),
            Self::FloatLit => write!(f, "float literal"),
            Self::VariantLit => write!(f, "variant constant"),
            Self::Adt(name) => write!(f, "{name}"),
            Self::FixedTuple(fields) => {
                let inner = fields
                    .iter()
                    .map(DataType::to_string)
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(f, "({inner})")
            }
            Self::Int8
            | Self::Int16
            | Self::Int32
            | Self::Int64
            | Self::UInt8
            | Self::UInt16
            | Self::UInt32
            | Self::UInt64
            | Self::Float32
            | Self::Float64
            | Self::String
            | Self::Bool => {
                let name = PRIM_NAMES
                    .iter()
                    .find(|(dt, _)| dt == self)
                    .map_or("<unknown-type>", |(_, names)| names[0]);
                write!(f, "{name}")
            }
        }
    }
}

// =============================================================================
// AdtType
// =============================================================================

/// The declaration of an algebraic data type,
/// `.type Val = Top {} | Cst { v: number }`: its name and its variants,
/// each as written and in declaration order.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AdtType {
    /// Shared with each [`DataType::Adt`] that names the type.
    name: Arc<str>,
    variants: Vec<Variant>,
    /// The types in a cycle with this one, itself among them: each holds
    /// a value of every other, in a field of its own or of a type it
    /// holds. Empty if no value of the type holds another of it. The
    /// types of a cycle share one list: a list in each would come to
    /// 9 million names for 3,000 types.
    cycle: Arc<[Arc<str>]>,
}

impl AdtType {
    pub(crate) fn new(name: Arc<str>, variants: Vec<Variant>, cycle: Arc<[Arc<str>]>) -> Self {
        Self {
            name,
            variants,
            cycle,
        }
    }

    /// The type `name` whose variants, spelled `variants`, have no fields.
    #[cfg(test)]
    pub(crate) fn fieldless(name: &str, variants: &[&str]) -> Self {
        let variants = variants
            .iter()
            .map(|variant| Variant::new(variant.to_string(), Vec::new()));
        Self::new(Arc::from(name), variants.collect(), Arc::from([]))
    }

    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The type of a column that holds a value of this type.
    #[must_use]
    #[inline]
    pub fn data_type(&self) -> DataType {
        DataType::Adt(Arc::clone(&self.name))
    }

    #[must_use]
    #[inline]
    pub fn variants(&self) -> &[Variant] {
        &self.variants
    }

    /// The variant spelled `name`, or `None` if the type declares none of
    /// that exact spelling.
    #[must_use]
    pub fn variant(&self, name: &str) -> Option<&Variant> {
        self.variants.iter().find(|variant| variant.name == name)
    }

    /// Returns `true` if a value of this type can hold another value of
    /// it, in a field of its own or of a type it holds.
    #[must_use]
    #[inline]
    pub fn is_recursive(&self) -> bool {
        !self.cycle.is_empty()
    }

    /// Returns `true` if a field of the type `field` holds this type in
    /// turn: `field` is one of the types in a cycle with it.
    #[must_use]
    pub fn recurs_in(&self, field: &DataType) -> bool {
        matches!(field, DataType::Adt(name) if self.cycle.contains(name))
    }

    /// Returns `true` if a value of the type is a variant's name alone:
    /// no variant has a field.
    #[must_use]
    pub fn is_fieldless(&self) -> bool {
        self.variants
            .iter()
            .all(|variant| variant.fields.is_empty())
    }
}

impl Hash for AdtType {
    /// Hashes the name alone. A program declares one type of a name, so
    /// two equal types hash alike, and the hash of an expression that
    /// holds the type does not read every variant of it, as the derived
    /// one would.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl fmt::Debug for AdtType {
    /// Prints the name, which is the type's identity. The derived output
    /// would list every variant at each mention of the type.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

// =============================================================================
// Variant
// =============================================================================

/// One variant of an algebraic data type, `Cst { v: number }`: its name as
/// written and the type of each field in declaration order. A field's
/// name is not kept: a value gives its fields by position, `$Cst(1)`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Variant {
    name: String,
    fields: Vec<DataType>,
}

impl Variant {
    pub(crate) fn new(name: String, fields: Vec<DataType>) -> Self {
        Self { name, fields }
    }

    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The type of each field; a field is never a tuple, nor the type the
    /// variant belongs to.
    #[must_use]
    #[inline]
    pub fn fields(&self) -> &[DataType] {
        &self.fields
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use std::hash::DefaultHasher;
    use std::slice;
    use std::str::FromStr;
    use std::sync::Arc;

    use rstest::rstest;

    use super::*;

    // --- DataType ---

    /// Every concrete scalar variant (the lit families and tuples are
    /// covered case-by-case where their behavior differs).
    const ALL: [DataType; 12] = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::String,
        DataType::Bool,
    ];

    #[test]
    fn display_roundtrip() {
        for t in ALL {
            let parsed = DataType::from_str(&t.to_string()).unwrap();
            assert_eq!(t, parsed);
        }
    }

    /// Every spelling in `PRIM_NAMES`, canonical and alias, parses to its
    /// primitive. Guards the single-source table that `FromStr` derives from.
    #[test]
    fn from_str_accepts_every_prim_name() {
        for (dt, names) in PRIM_NAMES {
            for name in names {
                assert_eq!(DataType::from_str(name).unwrap(), dt, "{name}");
            }
        }
    }

    /// Spellings outside `PRIM_NAMES` are refused: unknown words, wrong
    /// case, and the `Display` renderings of tuples and lit families
    /// (which deliberately do not roundtrip).
    #[rstest]
    #[case("invalid")]
    #[case("Int32")]
    #[case("(int32, string)")]
    #[case("integer literal")]
    fn from_str_rejects_spellings_outside_the_table(#[case] spelling: &str) {
        let err = DataType::from_str(spelling).unwrap_err();
        assert!(err.contains("Invalid data type"), "{spelling}");
    }

    #[rstest]
    // Cases: type, (is_integer, is_float, is_numeric, is_ordered, is_tuple,
    // is_literal).
    #[case(DataType::Int8, (true, false, true, true, false, false))]
    #[case(DataType::Int16, (true, false, true, true, false, false))]
    #[case(DataType::Int32, (true, false, true, true, false, false))]
    #[case(DataType::Int64, (true, false, true, true, false, false))]
    #[case(DataType::UInt8, (true, false, true, true, false, false))]
    #[case(DataType::UInt16, (true, false, true, true, false, false))]
    #[case(DataType::UInt32, (true, false, true, true, false, false))]
    #[case(DataType::UInt64, (true, false, true, true, false, false))]
    #[case(DataType::Float32, (false, true, true, true, false, false))]
    #[case(DataType::Float64, (false, true, true, true, false, false))]
    #[case(DataType::String, (false, false, false, true, false, false))]
    #[case(DataType::Bool, (false, false, false, false, false, false))]
    #[case(DataType::FixedTuple(vec![DataType::Int32]), (false, false, false, false, true, false))]
    #[case(
        AdtType::fieldless("Sign", &["Neg"]).data_type(),
        (false, false, false, false, false, false)
    )]
    // The public predicates answer for concrete types only; the lit
    // families classify as nothing.
    #[case(DataType::IntLit, (false, false, false, false, false, true))]
    #[case(DataType::FloatLit, (false, false, false, false, false, true))]
    fn classification_matrix(
        #[case] dt: DataType,
        #[case] expected: (bool, bool, bool, bool, bool, bool),
    ) {
        let (integer, float, numeric, ordered, tuple, literal) = expected;
        assert_eq!(dt.is_integer(), integer, "is_integer({dt})");
        assert_eq!(dt.is_float(), float, "is_float({dt})");
        assert_eq!(dt.is_numeric(), numeric, "is_numeric({dt})");
        assert_eq!(dt.is_ordered(), ordered, "is_ordered({dt})");
        assert_eq!(dt.is_tuple(), tuple, "is_tuple({dt})");
        assert_eq!(dt.is_literal(), literal, "is_literal({dt})");
    }

    /// A type is its declaration: a value of one fits a column of that
    /// one, and of no other type, whatever its variants are called.
    #[test]
    fn an_adt_fits_itself_and_no_other_type() {
        let adt = |name: &str| AdtType::fieldless(name, &["Neg", "Pos"]).data_type();
        assert!(adt("Sign").fits(&adt("Sign")));
        assert!(!adt("Sign").fits(&adt("Charge")));
        assert!(!adt("Sign").fits(&DataType::Int32));
        assert!(!DataType::IntLit.fits(&adt("Sign")));
    }

    /// The variant list takes no part: no program holds two types of one
    /// name, and a type with many variants hashes as fast as one with few.
    #[test]
    fn an_adt_hashes_by_its_name_alone() {
        let hash = |name: &str, variants: &[&str]| {
            let mut hasher = DefaultHasher::new();
            AdtType::fieldless(name, variants).hash(&mut hasher);
            hasher.finish()
        };
        assert_eq!(hash("Sign", &["Neg", "Pos"]), hash("Sign", &["Neg"]));
        assert_ne!(hash("Sign", &["Neg"]), hash("Parity", &["Neg"]));
    }

    #[test]
    fn an_adt_is_printed_by_its_name_as_written() {
        let sign = AdtType::fieldless("Sign", &["Neg", "Pos"]);
        assert_eq!(sign.data_type().to_string(), "Sign");
        assert_eq!(format!("{sign:?}"), "Sign");
    }

    /// A type recurs in a field of a type of its cycle, itself among
    /// them, and in no other.
    #[test]
    fn an_adt_recurs_in_a_field_of_a_type_of_its_cycle() {
        let named = |name: &str| DataType::Adt(Arc::from(name));
        let cycle: Arc<[Arc<str>]> = Arc::from([Arc::from("Tree"), Arc::from("Forest")]);
        let tree = AdtType::new(Arc::from("Tree"), Vec::new(), cycle);
        assert!(tree.is_recursive());
        assert!(tree.recurs_in(&named("Tree")));
        assert!(tree.recurs_in(&named("Forest")));
        assert!(!tree.recurs_in(&named("Sign")));
        assert!(!tree.recurs_in(&DataType::Int32));

        let sign = AdtType::fieldless("Sign", &["Neg", "Pos"]);
        assert!(!sign.is_recursive());
        assert!(!sign.recurs_in(&named("Sign")));
    }

    /// The type `name`, each of whose `variants` has the fields given
    /// with it.
    fn adt(name: &str, variants: &[(&str, &[DataType])]) -> Arc<AdtType> {
        let variants = variants
            .iter()
            .map(|(variant, fields)| Variant::new(variant.to_string(), fields.to_vec()));
        Arc::new(AdtType::new(
            Arc::from(name),
            variants.collect(),
            Arc::from([]),
        ))
    }

    /// `types`, each under its name.
    fn by_name(types: Vec<Arc<AdtType>>) -> BTreeMap<Arc<str>, Arc<AdtType>> {
        let named = types.into_iter().map(|adt| (Arc::clone(&adt.name), adt));
        named.collect()
    }

    #[test]
    fn any_scalar_looks_into_the_fields_of_an_adt_at_any_depth() {
        let val = adt(
            "Val",
            &[("Top", &[]), ("Cst", &[DataType::Int32, DataType::String])],
        );
        let val_type = val.data_type();
        let wrap = adt("Wrap", &[("W", slice::from_ref(&val_type))]);
        let row = DataType::FixedTuple(vec![DataType::Bool, wrap.data_type()]);
        let adt_decls = by_name(vec![val, wrap]);
        assert!(row.any_scalar(&adt_decls, &|scalar| scalar == &DataType::String));
        assert!(row.any_scalar(&adt_decls, &|scalar| scalar == &val_type));
        assert!(!row.any_scalar(&adt_decls, &DataType::is_float));
    }

    /// A type several variants hold is looked into once: a chain of 21
    /// types asks of 21 types and of the first one's two numbers, where a
    /// walk of every path would ask over four million times.
    #[test]
    fn any_scalar_looks_into_a_shared_adt_once() {
        let mut chain = Vec::new();
        let mut held = DataType::Int32;
        for depth in 0..21 {
            let fields = [held.clone()];
            let shared = adt(&format!("T{depth}"), &[("L", &fields), ("R", &fields)]);
            held = shared.data_type();
            chain.push(shared);
        }
        let adt_decls = by_name(chain);
        let asked = std::cell::Cell::new(0);
        let found = held.any_scalar(&adt_decls, &|_| {
            asked.set(asked.get() + 1);
            false
        });
        assert!(!found);
        assert_eq!(asked.get(), 23);
    }

    /// Types that each hold the next are looked into to the last without
    /// a call for each, which would overflow the stack on these 100,000.
    #[test]
    fn any_scalar_looks_into_100_000_adts_that_each_hold_the_next() {
        let count = 100_000;
        let named = |place: usize| DataType::Adt(Arc::from(format!("T{place}")));
        let ring = (0..count).map(|place| {
            let next = named((place + 1) % count);
            adt(&format!("T{place}"), &[("Next", slice::from_ref(&next))])
        });
        let adt_decls = by_name(ring.collect());
        let last = named(count - 1);
        assert!(named(0).any_scalar(&adt_decls, &|scalar| scalar == &last));
        assert!(!named(0).any_scalar(&adt_decls, &DataType::is_float));
    }

    /// No declaration gives such a type variants to look into, so the
    /// type alone is asked of.
    #[test]
    fn any_scalar_does_not_look_into_an_adt_that_is_not_declared() {
        let val = adt("Val", &[("Cst", &[DataType::String])]).data_type();
        let none = BTreeMap::new();
        assert!(val.any_scalar(&none, &|scalar| scalar == &val));
        assert!(!val.any_scalar(&none, &|scalar| scalar == &DataType::String));
    }

    #[test]
    fn any_scalar_applies_predicate_to_a_scalar_type() {
        let none = BTreeMap::new();
        assert!(DataType::Float32.any_scalar(&none, &DataType::is_float));
        assert!(!DataType::Int32.any_scalar(&none, &DataType::is_float));
    }

    #[test]
    fn any_scalar_recurses_through_nested_tuples() {
        // `((int32, string), f64)`: the only float scalar is nested two deep.
        let nested = DataType::FixedTuple(vec![
            DataType::FixedTuple(vec![DataType::Int32, DataType::String]),
            DataType::Float64,
        ]);
        let none = BTreeMap::new();
        assert!(nested.any_scalar(&none, &DataType::is_float));
        assert!(nested.any_scalar(&none, &|l| matches!(l, DataType::String)));
        assert!(!nested.any_scalar(&none, &|l| matches!(l, DataType::Bool)));
        // Zero fields reach no scalar: vacuously false for any predicate.
        assert!(!DataType::FixedTuple(vec![]).any_scalar(&none, &|_| true));
    }

    /// Fixtures pin only `merge`'s rejection paths; a regression that
    /// silently widened acceptance (e.g. Int8+Int16 -> Int16) would let
    /// bad programs through and surface only as wrong codegen width.
    #[test]
    fn merge_table() {
        use DataType::*;

        // Both sides polymorphic: must stay polymorphic so outer context
        // can still pin. Collapsing to Int32 would break narrow-width
        // columns consuming `1 + 2`.
        assert_eq!(IntLit.merge(&IntLit), Some(IntLit));
        assert_eq!(FloatLit.merge(&FloatLit), Some(FloatLit));

        // Polymorphic meets concrete: concrete wins, picks the exact width.
        assert_eq!(IntLit.merge(&Int8), Some(Int8));
        assert_eq!(UInt16.merge(&IntLit), Some(UInt16));
        assert_eq!(FloatLit.merge(&Float64), Some(Float64));

        // Same family, different width: rejects. Any "promote to wider"
        // rule added here would silently accept type-mismatched programs.
        assert_eq!(Int8.merge(&Int16), None);
        assert_eq!(Float32.merge(&Float64), None);

        // Cross-family: rejects.
        assert_eq!(IntLit.merge(&FloatLit), None);
        assert_eq!(Int32.merge(&Float32), None);
        assert_eq!(Bool.merge(&IntLit), None);

        // Tuples (reachable via tuple-typed variables in comparisons) merge
        // field by field, each literal field with the one it faces.
        let pair = FixedTuple(vec![Int32, String]);
        assert_eq!(pair.merge(&pair), Some(pair.clone()));
        assert_eq!(
            FixedTuple(vec![IntLit, Int64]).merge(&FixedTuple(vec![Int8, IntLit])),
            Some(FixedTuple(vec![Int8, Int64]))
        );
        assert_eq!(pair.merge(&FixedTuple(vec![Int64, String])), None);
        assert_eq!(pair.merge(&FixedTuple(vec![Int32])), None);
        assert_eq!(pair.merge(&Int32), None);
    }

    #[test]
    fn fits_lit_families_and_exact_match() {
        use DataType::*;
        assert!(IntLit.fits(&Int8) && IntLit.fits(&UInt64));
        assert!(FloatLit.fits(&Float32) && FloatLit.fits(&Float64));
        assert!(!IntLit.fits(&Float32) && !FloatLit.fits(&Int32));
        assert!(Int32.fits(&Int32) && !Int32.fits(&Int64));
        assert!(!String.fits(&Bool));
    }

    /// Each field fits on its own, at any depth, and the widths of the two
    /// tuples are the same.
    #[test]
    fn a_tuple_fits_a_tuple_field_by_field() {
        use DataType::*;
        let written = FixedTuple(vec![IntLit, FixedTuple(vec![String])]);
        assert!(written.fits(&FixedTuple(vec![Int64, FixedTuple(vec![String])])));
        assert!(!written.fits(&FixedTuple(vec![Float64, FixedTuple(vec![String])])));
        assert!(!written.fits(&FixedTuple(vec![Int64])));
        assert!(!written.fits(&Int64));
    }

    /// A changed default would silently repin every orphan all-literal
    /// expression (`5 > 10` with no variables) to a different width.
    #[test]
    fn defaulted_maps_literals_to_defaults_and_concrete_to_itself() {
        assert_eq!(DataType::IntLit.defaulted(), DataType::Int32);
        assert_eq!(DataType::FloatLit.defaulted(), DataType::Float32);
        assert_eq!(DataType::Bool.defaulted(), DataType::Bool);
    }

    #[test]
    fn defaulted_reaches_the_literal_fields_of_a_tuple() {
        let written = DataType::FixedTuple(vec![DataType::IntLit, DataType::Int64]);
        let defaulted = DataType::FixedTuple(vec![DataType::Int32, DataType::Int64]);
        assert_eq!(written.defaulted(), defaulted);
    }

    /// The lit families have no grammar spelling; they render as prose
    /// so a diagnostic that carries one stays readable.
    #[test]
    fn display_lit_families_as_prose() {
        assert_eq!(DataType::IntLit.to_string(), "integer literal");
        assert_eq!(DataType::FloatLit.to_string(), "float literal");
    }

    #[test]
    fn display_formats_tuples_structurally() {
        let pair = DataType::FixedTuple(vec![DataType::Int32, DataType::String]);
        assert_eq!(pair.to_string(), "(int32, string)");
        // Nested tuples render recursively.
        let nested = DataType::FixedTuple(vec![pair, DataType::Bool]);
        assert_eq!(nested.to_string(), "((int32, string), bool)");
    }
}
