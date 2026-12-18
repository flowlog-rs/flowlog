//! Data types of FlowLog programs.
//!
//! - [`DataType`]: the type vocabulary and its compatibility algebra.
//!   After type checking only the concrete types remain; codegen,
//!   planner, and storage work in those exclusively.
//! - [`AdtType`]: an algebraic data type, which a [`DataType`] carries
//!   whole, as it has no registry downstream to look its variants up in.
//! - [`Variant`]: one variant of such a type.

use std::cmp::Ordering;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::ptr;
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
    /// An algebraic data type, whose values are its variants. Two such
    /// types are equal when they are one declaration; `<` does not order
    /// a type's values.
    // Shared, where every other type owns what it holds. Each constant
    // and each column of the type carries it, and each stage clones them,
    // so an owned copy of the variant list per clone would grow with the
    // type's variants times its uses. The registry makes one, and a clone
    // counts a reference. It also keeps a `DataType` to three words,
    // which `ParseError`, holding two by value, needs to stay under the
    // size clippy's `result_large_err` allows.
    Adt(Arc<AdtType>),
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
    pub fn any_scalar(&self, pred: &impl Fn(&DataType) -> bool) -> bool {
        self.any_unseen_scalar(pred, &mut Vec::new())
    }

    /// [`Self::any_scalar`], looking into each algebraic data type once:
    /// `seen` names those already looked into, which several variants or
    /// types may hold.
    // A type reaches few others, so their names are scanned, not hashed.
    fn any_unseen_scalar<'a>(
        &'a self,
        pred: &impl Fn(&DataType) -> bool,
        seen: &mut Vec<&'a str>,
    ) -> bool {
        match self {
            DataType::FixedTuple(fields) => fields.iter().any(|f| f.any_unseen_scalar(pred, seen)),
            DataType::Adt(adt) => {
                if seen.contains(&adt.name()) {
                    return false;
                }
                seen.push(adt.name());
                let mut fields = adt.variants().iter().flat_map(Variant::fields);
                pred(self) || fields.any(|field| field.any_unseen_scalar(pred, seen))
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
            | DataType::Bool => pred(self),
        }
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
            Self::Adt(adt) => write!(f, "{}", adt.name()),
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

/// An algebraic data type, `.type Val = Top {} | Cst { v: number }`: its
/// name and its variants, each as written and in declaration order.
#[derive(Clone, PartialEq, Eq)]
pub struct AdtType {
    name: String,
    variants: Vec<Variant>,
}

impl AdtType {
    pub(crate) fn new(name: String, variants: Vec<Variant>) -> Self {
        Self { name, variants }
    }

    /// The type `name` whose variants, spelled `variants`, have no fields.
    #[cfg(test)]
    pub(crate) fn fieldless(name: &str, variants: &[&str]) -> Self {
        let variants = variants
            .iter()
            .map(|variant| Variant::new(variant.to_string(), Vec::new()));
        Self::new(name.to_string(), variants.collect())
    }

    #[must_use]
    #[inline]
    pub fn name(&self) -> &str {
        &self.name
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
    /// two equal types hash alike, and a constant's hash does not read
    /// every variant of its type, as the derived one would.
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl Ord for AdtType {
    /// Orders by name, then by the variants in turn. A type equals itself
    /// without a look at its variants: the derived order would compare a
    /// type that several variants hold once along every path to it.
    fn cmp(&self, other: &Self) -> Ordering {
        if ptr::eq(self, other) {
            return Ordering::Equal;
        }
        let by_name = self.name.cmp(&other.name);
        by_name.then_with(|| self.variants.cmp(&other.variants))
    }
}

impl PartialOrd for AdtType {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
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
        DataType::Adt(Arc::new(AdtType::fieldless("Sign", &["Neg"]))),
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
        let adt = |name: &str| DataType::Adt(Arc::new(AdtType::fieldless(name, &["Neg", "Pos"])));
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
        let sign = DataType::Adt(Arc::new(AdtType::fieldless("Sign", &["Neg", "Pos"])));
        assert_eq!(sign.to_string(), "Sign");
        assert_eq!(format!("{sign:?}"), "Adt(Sign)");
    }

    /// Returns the last of `types` algebraic data types, each of which
    /// holds the one before it twice, and the first two numbers.
    fn chain_of_shared_adts(types: usize) -> DataType {
        let mut held = DataType::Int32;
        for depth in 0..types {
            let variants = ["L", "R"]
                .map(|side| Variant::new(side.to_string(), vec![held.clone()]))
                .to_vec();
            held = DataType::Adt(Arc::new(AdtType::new(format!("T{depth}"), variants)));
        }
        held
    }

    /// A type several variants hold is looked into once: a chain of 21
    /// types asks of 21 types and of the first one's two numbers, where a
    /// walk of every path would ask over four million times.
    #[test]
    fn any_scalar_looks_into_a_shared_adt_once() {
        let held = chain_of_shared_adts(21);
        let asked = std::cell::Cell::new(0);
        let found = held.any_scalar(&|_| {
            asked.set(asked.get() + 1);
            false
        });
        assert!(!found);
        assert_eq!(asked.get(), 23);
    }

    /// A type is ordered against itself without a walk of its variants:
    /// the last of 64 chained types reaches the first along 2^63 paths,
    /// each of which the derived order would compare.
    #[test]
    fn an_adt_is_ordered_against_itself_without_a_walk() {
        let held = chain_of_shared_adts(64);
        let again = held.clone();
        assert_eq!(held.cmp(&again), Ordering::Equal);
    }

    #[test]
    fn any_scalar_applies_predicate_to_a_scalar_type() {
        assert!(DataType::Float32.any_scalar(&DataType::is_float));
        assert!(!DataType::Int32.any_scalar(&DataType::is_float));
    }

    #[test]
    fn any_scalar_recurses_through_nested_tuples() {
        // `((int32, string), f64)`: the only float scalar is nested two deep.
        let nested = DataType::FixedTuple(vec![
            DataType::FixedTuple(vec![DataType::Int32, DataType::String]),
            DataType::Float64,
        ]);
        assert!(nested.any_scalar(&DataType::is_float));
        assert!(nested.any_scalar(&|l| matches!(l, DataType::String)));
        assert!(!nested.any_scalar(&|l| matches!(l, DataType::Bool)));
        // Zero fields reach no scalar: vacuously false for any predicate.
        assert!(!DataType::FixedTuple(vec![]).any_scalar(&|_| true));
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
