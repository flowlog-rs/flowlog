//! The per-program table of named types.
//!
//! - [`TypeRegistry`]: interns every named type (primitives plus user
//!   `.type` aliases, subtypes, and tuples) under a [`TypeId`]. Subtype
//!   identity exists only here; downstream stages see only root
//!   [`DataType`]s, so subtypes are zero-cost compile-time phantom
//!   types.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::collections::HashMap;
use std::collections::HashSet;

use flowlog_common::MAX_ROW_WIDTH;
use flowlog_common::Span;

use super::DataType;
use super::data_type::PRIM_NAMES;
use crate::declaration::TypeDecl;
use crate::declaration::TypeDeclKind;
use crate::error::ParseError;
use crate::error::grammar_bug;

// =============================================================================
// TypeRegistry
// =============================================================================

/// Stable handle for a named type: an index into the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct TypeId(usize);

/// One row in the registry: a distinct type identity (primitive,
/// subtype, or tuple). Aliases add no row (see `by_name`).
#[derive(Debug, Clone)]
struct TypeDef {
    name: String,
    /// `None` for primitives; `Some` for subtypes (the type they refine).
    parent: Option<TypeId>,
    /// What this type erases to; cached so `root_primitive()` is O(1).
    root_primitive: DataType,
    /// `Span::DUMMY` for built-in primitives.
    span: Span,
}

/// Definition of a tuple type, keyed by its [`TypeId`] in [`TypeRegistry`].
#[derive(Debug, Clone)]
struct TupleDef {
    fields: Vec<TypeId>,
}

/// Interned table of every type the program can refer to.
///
/// Built during parsing, each type after those it refers to
/// ([`Self::register_all`]); read-only after.
#[derive(Debug, Clone)]
pub(crate) struct TypeRegistry {
    /// One `TypeDef` per distinct identity, append-only; a `TypeId` is
    /// an index here, so ids stay dense and stable.
    types: Vec<TypeDef>,
    /// Lowercased spelling to id, for `lookup`. Many-to-one: primitive
    /// aliases (`number`) and `.type X = Y` aliases insert extra names
    /// for an existing id instead of new `types` entries.
    by_name: HashMap<String, TypeId>,
    /// Field lists for the ids in `types` that are tuples.
    tuples: HashMap<TypeId, TupleDef>,
}

impl TypeRegistry {
    /// Pre-populated with the 12 built-in primitives.
    #[must_use]
    pub(crate) fn new() -> Self {
        let mut reg = Self {
            types: Vec::with_capacity(16),
            by_name: HashMap::with_capacity(20),
            tuples: HashMap::new(),
        };
        for (i, (prim, names)) in PRIM_NAMES.iter().enumerate() {
            reg.types.push(TypeDef {
                name: names[0].to_string(),
                parent: None,
                root_primitive: prim.clone(),
                span: Span::DUMMY,
            });
            for n in *names {
                reg.by_name.insert(n.to_lowercase(), TypeId(i));
            }
        }
        reg
    }

    /// Case-insensitive surface-name lookup; `None` for a name no
    /// registered type goes by.
    #[must_use]
    pub(crate) fn lookup(&self, name: &str) -> Option<TypeId> {
        self.by_name.get(&name.to_lowercase()).copied()
    }

    /// The erased [`DataType`] this type lowers to: a primitive returns
    /// itself, a subtype its ancestor primitive, a tuple its fixed-tuple
    /// shape.
    #[must_use]
    #[inline]
    pub(crate) fn root_primitive(&self, id: TypeId) -> DataType {
        self.types[id.0].root_primitive.clone()
    }

    /// Canonical `TypeId` for a built-in primitive, or `None` for types
    /// with no registry row (tuples and the lit families are not seeded).
    /// Tests only; production code looks a type up by its name.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn primitive_id(&self, dt: DataType) -> Option<TypeId> {
        PRIM_NAMES.iter().position(|(p, _)| p == &dt).map(TypeId)
    }

    /// Registers every `.type` declaration of a program. A declaration may
    /// refer to any other, wherever the two are written: each is registered
    /// after those it refers to, and otherwise in the order of `decls`.
    ///
    /// # Errors
    ///
    /// Returns the error of the first declaration, in that order, that
    /// does not register, and [`ParseError::CircularTypeDecl`] for
    /// declarations that refer to one another in a cycle.
    pub(crate) fn register_all(&mut self, decls: &[TypeDecl]) -> Result<(), ParseError> {
        // The declaration each name refers to: the first of that name,
        // unless a registered type has the name already. Registering any
        // other declaration of it reports the duplicate.
        let mut declared: HashMap<String, usize> = HashMap::new();
        let indexed = decls.iter().enumerate();
        for (index, decl) in indexed.clone() {
            if self.lookup(decl.name()).is_none() {
                declared.entry(decl.name().to_lowercase()).or_insert(index);
            }
        }

        // The declarations each one refers to, and those that refer to it.
        // A tuple that names itself is left out: `register_tuple` reports
        // it as recursive. A later declaration of a name refers to the
        // first of it, so that the first registers first and the later one
        // is the one reported as the duplicate.
        let mut refers_to: Vec<Vec<usize>> = Vec::with_capacity(decls.len());
        let mut referred_by: Vec<Vec<usize>> = vec![Vec::new(); decls.len()];
        for (index, decl) in indexed {
            let is_tuple = matches!(decl.kind(), TypeDeclKind::Tuple(_));
            let first_of_name = declared.get(&decl.name().to_lowercase()).copied();
            let referred = decl
                .type_names()
                .filter_map(|name| declared.get(&name.to_lowercase()).copied())
                .filter(|&other| !(is_tuple && other == index))
                .chain(first_of_name.filter(|&first| first != index));
            let referred: Vec<usize> = referred.collect();
            for &other in &referred {
                referred_by[other].push(index);
            }
            refers_to.push(referred);
        }

        // Registers a declaration once all it refers to are registered,
        // the earliest ready one first: declarations already written in
        // such an order keep it, and so keep their `TypeId`s.
        let mut waiting_on: Vec<usize> = refers_to.iter().map(Vec::len).collect();
        let refers_to_none = (0..decls.len()).filter(|&index| waiting_on[index] == 0);
        let mut ready: BinaryHeap<Reverse<usize>> = refers_to_none.map(Reverse).collect();
        while let Some(Reverse(index)) = ready.pop() {
            self.register(&decls[index])?;
            for &dependent in &referred_by[index] {
                waiting_on[dependent] -= 1;
                if waiting_on[dependent] == 0 {
                    ready.push(Reverse(dependent));
                }
            }
        }

        // A declaration that was never ready is in a cycle, or refers to
        // one that is.
        let Some(start) = waiting_on.iter().position(|&count| count > 0) else {
            return Ok(());
        };
        Err(circular_type_decl(decls, &refers_to, &waiting_on, start))
    }

    /// Registers one `.type` declaration. It may refer only to a built-in
    /// type or one registered before it.
    fn register(&mut self, decl: &TypeDecl) -> Result<(), ParseError> {
        let (name, span) = (decl.name(), decl.span());
        match decl.kind() {
            TypeDeclKind::Alias(parent) => self.register_alias(name, parent, span)?,
            TypeDeclKind::Subtype(parent) => self.register_subtype(name, parent, span)?,
            TypeDeclKind::Tuple(fields) => self.register_tuple(name, fields, span)?,
        };
        Ok(())
    }

    /// Registers `.type X = Y`: `X` becomes a synonym for `Y`'s existing
    /// `TypeId`. No new entry is created; the alias is invisible after
    /// registration.
    fn register_alias(
        &mut self,
        name: &str,
        parent_name: &str,
        span: Span,
    ) -> Result<TypeId, ParseError> {
        let canonical = self.reject_duplicate(name, span)?;
        let parent_id = self.resolve_parent(name, parent_name, span)?;
        self.by_name.insert(canonical, parent_id);
        Ok(parent_id)
    }

    /// Registers `.type X <: Y`: `X` gets a fresh `TypeId` that the
    /// typechecker treats as distinct from siblings.
    fn register_subtype(
        &mut self,
        name: &str,
        parent_name: &str,
        span: Span,
    ) -> Result<TypeId, ParseError> {
        let canonical = self.reject_duplicate(name, span)?;
        let parent_id = self.resolve_parent(name, parent_name, span)?;
        if self.tuples.contains_key(&parent_id) {
            return Err(ParseError::SubtypeOfTuple {
                span,
                name: name.to_string(),
                parent: parent_name.to_string(),
            });
        }
        let root = self.types[parent_id.0].root_primitive.clone();
        let id = TypeId(self.types.len());
        self.types.push(TypeDef {
            name: canonical.clone(),
            parent: Some(parent_id),
            root_primitive: root,
            span,
        });
        self.by_name.insert(canonical, id);
        Ok(id)
    }

    /// Registers a fixed tuple type `.type T = (f0: T0, ..., fk: Tk)`.
    /// `fields` is the list of `(field_name, field_type_name)` in source
    /// order.
    ///
    /// Recursion is rejected as `RecursiveTuple`: a field naming this
    /// very tuple resolves (it is not an unknown type), as does any
    /// field reaching this tuple transitively.
    fn register_tuple(
        &mut self,
        name: &str,
        fields: &[(String, String)],
        span: Span,
    ) -> Result<TypeId, ParseError> {
        let canonical = self.reject_duplicate(name, span)?;
        if fields.len() > MAX_ROW_WIDTH {
            return Err(ParseError::TupleTooWide {
                span,
                name: name.to_string(),
                width: fields.len(),
            });
        }

        // Phase 1: reserve id + name before resolving fields, so a self-typed
        // field resolves to this tuple and the recursion check below sees it.
        let id = TypeId(self.types.len());
        self.types.push(TypeDef {
            name: canonical.clone(),
            parent: None,
            // Overwritten below once fields are erased.
            root_primitive: DataType::FixedTuple(Vec::new()),
            span,
        });
        self.by_name.insert(canonical, id);

        // Phase 2: resolve field types (self-name now resolves to `id`).
        let mut field_ids = Vec::with_capacity(fields.len());
        for (fname, ftype) in fields {
            let fid = self
                .lookup(ftype)
                .ok_or_else(|| ParseError::TupleFieldUnknownType {
                    span,
                    tuple: name.to_string(),
                    field: fname.clone(),
                    field_type: ftype.clone(),
                })?;
            field_ids.push(fid);
        }

        // Recursive tuples are not supported: reject at definition with a
        // clean error rather than carry a representation we can't lower.
        if self.tuple_reaches(id, &field_ids) {
            return Err(ParseError::RecursiveTuple {
                span,
                name: name.to_string(),
            });
        }

        // Non-recursive: erase each field to its primitive (a nested tuple field
        // erases to its own already-computed fixed tuple).
        let erased: Vec<DataType> = field_ids
            .iter()
            .map(|&fid| self.root_primitive(fid))
            .collect();
        self.types[id.0].root_primitive = DataType::FixedTuple(erased);
        self.tuples.insert(id, TupleDef { fields: field_ids });
        Ok(id)
    }

    /// Returns `true` if any of `fields` transitively reaches `target`,
    /// i.e. the tuple being registered is recursive. Works before
    /// `target`'s own `TupleDef` is inserted: a direct self-reference is
    /// caught by id comparison, not the `tuples` table.
    fn tuple_reaches(&self, target: TypeId, fields: &[TypeId]) -> bool {
        let mut stack: Vec<TypeId> = fields.to_vec();
        let mut seen: HashSet<TypeId> = HashSet::new();
        while let Some(t) = stack.pop() {
            if t == target {
                return true;
            }
            if !seen.insert(t) {
                continue;
            }
            if let Some(def) = self.tuples.get(&t) {
                stack.extend(def.fields.iter().copied());
            }
        }
        false
    }

    fn reject_duplicate(&self, name: &str, span: Span) -> Result<String, ParseError> {
        let canonical = name.to_lowercase();
        if let Some(prior) = self.by_name.get(&canonical) {
            return Err(ParseError::DuplicateTypeDecl {
                span,
                prior: self.types[prior.0].span,
                name: name.to_string(),
            });
        }
        Ok(canonical)
    }

    fn resolve_parent(
        &self,
        name: &str,
        parent_name: &str,
        span: Span,
    ) -> Result<TypeId, ParseError> {
        self.lookup(parent_name)
            .ok_or_else(|| ParseError::UnknownTypeParent {
                span,
                name: name.to_string(),
                parent: parent_name.to_string(),
            })
    }

    // --- Compatibility predicates ---

    /// Returns `true` if `sub` is `sup` or refines it through any chain
    /// of subtype declarations. Aliases share their parent's `TypeId`,
    /// so they are transparent here without extra handling.
    #[must_use]
    pub(crate) fn is_widening(&self, sub: TypeId, sup: TypeId) -> bool {
        let mut cur = sub;
        loop {
            if cur == sup {
                return true;
            }
            match self.types[cur.0].parent {
                Some(p) => cur = p,
                None => return false,
            }
        }
    }

    /// Returns whichever of `a` and `b` is the more specific type when
    /// one widens to the other, or `None` when neither does (sibling
    /// subtypes, or types with different primitive roots).
    #[must_use]
    pub(crate) fn meet(&self, a: TypeId, b: TypeId) -> Option<TypeId> {
        if self.is_widening(a, b) {
            Some(a)
        } else if self.is_widening(b, a) {
            Some(b)
        } else {
            None
        }
    }

    /// Canonical (lowercased) name for diagnostics.
    #[must_use]
    pub(crate) fn name_of(&self, id: TypeId) -> &str {
        &self.types[id.0].name
    }

    /// Field `TypeId`s of a tuple type, or `None` if `id` is not a tuple.
    #[must_use]
    pub(crate) fn tuple_field_ids(&self, id: TypeId) -> Option<&[TypeId]> {
        self.tuples.get(&id).map(|def| def.fields.as_slice())
    }
}

/// Returns the error for a cycle among the declarations of `decls` that
/// never registered, found from `start`, one of them. `waiting_on` holds,
/// for each declaration, how many of those it refers to (`refers_to`)
/// never registered.
#[must_use]
fn circular_type_decl(
    decls: &[TypeDecl],
    refers_to: &[Vec<usize>],
    waiting_on: &[usize],
    start: usize,
) -> ParseError {
    // Each declaration left refers to another that is left, so a walk
    // along such references comes back to a declaration it has passed,
    // and from that one on it is a cycle.
    let mut walk: Vec<usize> = Vec::new();
    let mut passed_at: Vec<Option<usize>> = vec![None; decls.len()];
    let mut current = start;
    let cycle_start = loop {
        if let Some(at) = passed_at[current] {
            break at;
        }
        passed_at[current] = Some(walk.len());
        walk.push(current);
        let mut left = refers_to[current]
            .iter()
            .filter(|&&other| waiting_on[other] > 0);
        let Some(&next) = left.next() else {
            return grammar_bug(format!(
                "type `{}` did not register, yet all it refers to did",
                decls[current].name()
            ));
        };
        current = next;
    };

    // The walk came back to `current`; the rest of the cycle follows it.
    let head = &decls[current];
    let others = walk[cycle_start + 1..]
        .iter()
        .map(|&index| (decls[index].span(), decls[index].name().to_string()));
    ParseError::CircularTypeDecl {
        span: head.span(),
        name: head.name().to_string(),
        others: others.collect(),
    }
}

impl PartialEq for TypeRegistry {
    /// Structural equality on the type list: same length, each row
    /// agreeing on name and parent. Spans and cached erasures are
    /// identity-irrelevant.
    fn eq(&self, other: &Self) -> bool {
        self.types.len() == other.types.len()
            && self
                .types
                .iter()
                .zip(other.types.iter())
                .all(|(a, b)| a.name == b.name && a.parent == b.parent)
    }
}

impl Eq for TypeRegistry {}

// =============================================================================
// Tests
// =============================================================================
#[cfg(test)]
mod tests {
    use flowlog_common::FileId;
    use rstest::rstest;

    use super::*;
    use crate::Node;
    use crate::Rule;
    use crate::assert_err;
    use crate::test_harness::parse_pair;

    /// Surface aliases must resolve to the same canonical `TypeId`;
    /// otherwise `.decl R(x: number)` and `.decl S(x: int32)` would
    /// disagree on column identity.
    #[test]
    fn primitives_seeded_with_aliases() {
        let r = TypeRegistry::new();
        assert_eq!(r.lookup("number"), r.lookup("int32"));
        assert_eq!(r.lookup("symbol"), r.lookup("string"));
        assert_eq!(r.lookup("unsigned"), r.lookup("uint32"));
        assert_eq!(r.lookup("float"), r.lookup("f32"));
    }

    /// Guards the seeding invariant: a primitive's `TypeId` is its
    /// `PRIM_NAMES` row position, so id-by-value and id-by-name agree.
    #[test]
    fn primitive_id_matches_seeded_lookup() {
        let r = TypeRegistry::new();
        for (dt, names) in PRIM_NAMES {
            assert_eq!(r.primitive_id(dt.clone()), r.lookup(names[0]), "{dt}");
        }
    }

    #[rstest]
    #[case(DataType::FixedTuple(vec![]))]
    #[case(DataType::IntLit)]
    #[case(DataType::FloatLit)]
    fn primitive_id_is_none_for_unseeded_types(#[case] dt: DataType) {
        let r = TypeRegistry::new();
        assert_eq!(r.primitive_id(dt), None);
    }

    #[test]
    fn lookup_is_case_insensitive() {
        let r = TypeRegistry::new();
        assert_eq!(r.lookup("NUMBER"), r.lookup("number"));
        assert!(r.lookup("Int32").is_some());
    }

    #[test]
    fn lookup_unknown_name_is_none() {
        let r = TypeRegistry::new();
        assert_eq!(r.lookup("nosuchtype"), None);
    }

    /// `.type X = Y` creates a synonym: the returned id is the parent's,
    /// and looking either name up agrees.
    #[test]
    fn alias_resolves_to_parent_id() {
        let mut r = TypeRegistry::new();
        let id = r.register_alias("Money", "number", Span::DUMMY).unwrap();
        assert_eq!(Some(id), r.lookup("number"));
        assert_eq!(r.lookup("money"), r.lookup("number"));
    }

    /// Alias chains resolve transitively: `A = B = C = number` all share the
    /// `number` id and bottom out at the `Int32` primitive.
    #[test]
    fn alias_chain_resolves_transitively() {
        let mut r = TypeRegistry::new();
        r.register_alias("C", "number", Span::DUMMY).unwrap();
        r.register_alias("B", "C", Span::DUMMY).unwrap();
        let a = r.register_alias("A", "B", Span::DUMMY).unwrap();
        assert_eq!(Some(a), r.lookup("number"));
        assert_eq!(r.root_primitive(a), DataType::Int32);
    }

    /// Core invariant: sibling subtypes have no meet, so the typechecker
    /// rejects `R(x: UserId), S(x: ProductId)`.
    #[test]
    fn meet_sibling_subtypes_rejected() {
        let mut r = TypeRegistry::new();
        let a = r.register_subtype("UserId", "number", Span::DUMMY).unwrap();
        let b = r
            .register_subtype("ProductId", "number", Span::DUMMY)
            .unwrap();
        assert_eq!(r.meet(a, b), None);
    }

    /// Most-specific-wins, order-independent.
    #[test]
    fn meet_subtype_with_parent_picks_more_specific() {
        let mut r = TypeRegistry::new();
        let s = r.register_subtype("UserId", "number", Span::DUMMY).unwrap();
        let n = r.primitive_id(DataType::Int32).unwrap();
        assert_eq!(r.meet(s, n), Some(s));
        assert_eq!(r.meet(n, s), Some(s));
    }

    #[test]
    fn meet_of_unrelated_primitives_is_none() {
        let r = TypeRegistry::new();
        let n = r.primitive_id(DataType::Int32).unwrap();
        let s = r.primitive_id(DataType::String).unwrap();
        assert_eq!(r.meet(n, s), None);
    }

    #[test]
    fn is_widening_walks_a_subtype_chain_transitively() {
        let mut r = TypeRegistry::new();
        let a = r.register_subtype("A", "number", Span::DUMMY).unwrap();
        let b = r.register_subtype("B", "A", Span::DUMMY).unwrap();
        let n = r.primitive_id(DataType::Int32).unwrap();
        assert!(r.is_widening(b, n));
        assert!(!r.is_widening(n, b));
        assert_eq!(r.meet(b, a), Some(b));
    }

    /// Asymmetric: a subtype widens to its parent, but not the reverse.
    #[test]
    fn is_widening_is_asymmetric() {
        let mut r = TypeRegistry::new();
        let s = r.register_subtype("UserId", "number", Span::DUMMY).unwrap();
        let n = r.primitive_id(DataType::Int32).unwrap();
        assert!(r.is_widening(s, n));
        assert!(!r.is_widening(n, s));
    }

    #[test]
    fn name_of_returns_canonical_lowercased_name() {
        let mut r = TypeRegistry::new();
        let user = r.register_subtype("UserId", "number", Span::DUMMY).unwrap();
        assert_eq!(r.name_of(user), "userid");
        assert_eq!(r.name_of(r.primitive_id(DataType::Int32).unwrap()), "int32");
    }

    /// `PartialEq` is structural: two registries are equal iff their type
    /// lists have the same length and agree on each row's name and parent.
    #[test]
    fn partial_eq_is_structural() {
        let sub = |name: &str, parent: &str| {
            let mut r = TypeRegistry::new();
            r.register_subtype(name, parent, Span::DUMMY).unwrap();
            r
        };

        // Same declarations compare equal.
        assert_eq!(sub("Foo", "number"), sub("Foo", "number"));

        // Differing only by name (same length, same parent) is not equal.
        assert_ne!(sub("Foo", "number"), sub("Bar", "number"));

        // Differing only by parent (same length, same name) is not equal.
        assert_ne!(sub("Foo", "int32"), sub("Foo", "int64"));

        // Differ by length, but the shorter list is a prefix of the longer.
        let mut longer = sub("Foo", "number");
        longer
            .register_subtype("Bar", "number", Span::DUMMY)
            .unwrap();
        assert_ne!(sub("Foo", "number"), longer);
    }

    // --- Tuples ---

    fn fields(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(n, t)| (n.to_string(), t.to_string()))
            .collect()
    }

    #[test]
    fn flat_tuple_erases_to_fixed_tuple() {
        let mut r = TypeRegistry::new();
        let id = r
            .register_tuple(
                "Pair",
                &fields(&[("a", "symbol"), ("b", "symbol")]),
                Span::DUMMY,
            )
            .unwrap();
        assert_eq!(
            r.root_primitive(id),
            DataType::FixedTuple(vec![DataType::String, DataType::String])
        );
        // A `.decl` column of this type resolves to one tuple column.
        assert_eq!(r.lookup("Pair"), Some(id));
    }

    #[test]
    fn tuple_field_ids_reflects_tuple_shape() {
        let mut r = TypeRegistry::new();
        let int32 = r.primitive_id(DataType::Int32).unwrap();
        assert_eq!(r.tuple_field_ids(int32), None);

        let id = r
            .register_tuple(
                "Mix",
                &fields(&[("a", "symbol"), ("b", "number")]),
                Span::DUMMY,
            )
            .unwrap();
        let field_ids = r.tuple_field_ids(id).expect("Mix is a tuple");
        assert_eq!(
            field_ids,
            [
                r.primitive_id(DataType::String).unwrap(),
                r.primitive_id(DataType::Int32).unwrap()
            ]
            .as_slice()
        );
    }

    #[test]
    fn tuple_fields_may_be_heterogeneous() {
        let mut r = TypeRegistry::new();
        let id = r
            .register_tuple(
                "Mix",
                &fields(&[("a", "symbol"), ("b", "number")]),
                Span::DUMMY,
            )
            .unwrap();
        assert_eq!(
            r.root_primitive(id),
            DataType::FixedTuple(vec![DataType::String, DataType::Int32])
        );
    }

    #[test]
    fn tuple_fields_may_nest_non_recursively() {
        let mut r = TypeRegistry::new();
        r.register_tuple(
            "Pair",
            &fields(&[("a", "symbol"), ("b", "symbol")]),
            Span::DUMMY,
        )
        .unwrap();
        let outer = r
            .register_tuple(
                "Outer",
                &fields(&[("p", "Pair"), ("n", "number")]),
                Span::DUMMY,
            )
            .unwrap();
        assert_eq!(
            r.root_primitive(outer),
            DataType::FixedTuple(vec![
                DataType::FixedTuple(vec![DataType::String, DataType::String]),
                DataType::Int32,
            ])
        );
    }

    /// Returns `width` fields named `f0`, `f1`, ..., each a `symbol`.
    fn symbol_fields(width: usize) -> Vec<(String, String)> {
        (0..width)
            .map(|i| (format!("f{i}"), "symbol".to_string()))
            .collect()
    }

    #[test]
    fn a_tuple_as_wide_as_a_row_registers() {
        let mut r = TypeRegistry::new();
        assert!(
            r.register_tuple("Wide", &symbol_fields(64), Span::DUMMY)
                .is_ok()
        );
    }

    #[test]
    fn a_tuple_wider_than_a_row_is_rejected() {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_tuple("Wide", &symbol_fields(65), Span::DUMMY),
            ParseError::TupleTooWide { width: 65, .. }
        );
    }

    #[test]
    fn unknown_field_type_is_rejected() {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_tuple("R", &fields(&[("a", "Nope")]), Span::DUMMY),
            ParseError::TupleFieldUnknownType { .. }
        );
    }

    #[test]
    fn self_referential_tuple_is_rejected() {
        let mut r = TypeRegistry::new();
        // `.type List = ( head: symbol, tail: List )`: a tuple referencing its
        // own type is recursive and rejected at registration.
        assert_err!(
            r.register_tuple(
                "List",
                &fields(&[("head", "symbol"), ("tail", "List")]),
                Span::DUMMY,
            ),
            ParseError::RecursiveTuple { .. }
        );
    }

    #[test]
    fn subtyping_a_tuple_is_rejected() {
        let mut r = TypeRegistry::new();
        r.register_tuple(
            "Pair",
            &fields(&[("a", "symbol"), ("b", "symbol")]),
            Span::DUMMY,
        )
        .unwrap();
        assert_err!(
            r.register_subtype("P2", "Pair", Span::DUMMY),
            ParseError::SubtypeOfTuple { .. }
        );
    }

    #[test]
    fn register_subtype_of_unknown_parent_is_rejected() {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_subtype("UserId", "NoSuchType", Span::DUMMY),
            ParseError::UnknownTypeParent { .. }
        );
    }

    #[test]
    fn register_alias_of_unknown_parent_is_rejected() {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_alias("Money", "NoSuchType", Span::DUMMY),
            ParseError::UnknownTypeParent { .. }
        );
    }

    #[test]
    fn registering_a_duplicate_type_name_is_rejected() {
        let mut r = TypeRegistry::new();
        r.register_alias("Id", "number", Span::DUMMY).unwrap();
        assert_err!(
            r.register_subtype("Id", "number", Span::DUMMY),
            ParseError::DuplicateTypeDecl { .. }
        );
    }

    #[test]
    fn registering_a_name_that_shadows_a_primitive_is_rejected() {
        // `.type number = int64` collides with the built-in primitive `number`.
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_alias("number", "int64", Span::DUMMY),
            ParseError::DuplicateTypeDecl { .. }
        );
    }

    // --- Registering a program's declarations ---

    /// Lowers each `.type` declaration of `sources` as a file of its own,
    /// so that its span tells it from the others.
    fn decls<S: AsRef<str>>(sources: &[S]) -> Vec<TypeDecl> {
        let lowered = sources.iter().enumerate().map(|(file, source)| {
            let file = FileId::new(u32::try_from(file).unwrap());
            let pair = parse_pair(Rule::type_alias_decl, source.as_ref());
            Node::new(pair, file).lower().unwrap()
        });
        lowered.collect()
    }

    /// A declaration may name one written after it: every type registers,
    /// each after those it names.
    #[test]
    fn register_all_registers_a_declaration_after_those_it_names() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type Pair = (c: C, s: symbol)",
            ".type C <: B",
            ".type B = A",
            ".type A <: number",
        ]))
        .unwrap();
        let (a, c) = (r.lookup("A").unwrap(), r.lookup("C").unwrap());
        assert_eq!(r.lookup("B"), Some(a));
        assert!(r.is_widening(c, a));
        assert_eq!(
            r.root_primitive(r.lookup("Pair").unwrap()),
            DataType::FixedTuple(vec![DataType::Int32, DataType::String])
        );
    }

    /// Declarations written each after those it names register in the
    /// order written, so the first takes the id after the built-in types'.
    #[test]
    fn register_all_keeps_an_order_that_needs_no_change() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type A <: number",
            ".type S <: symbol",
            ".type B <: A",
        ]))
        .unwrap();
        let ids = ["A", "S", "B"].map(|name| r.lookup(name).unwrap());
        let first = PRIM_NAMES.len();
        assert_eq!(ids, [TypeId(first), TypeId(first + 1), TypeId(first + 2)]);
    }

    /// Declarations that name one another in a cycle are reported at one
    /// of them, with the others in the order each names the next. A
    /// declaration that only names one of them is not of the cycle.
    // Cases: sources, index of the declaration reported, indices of the
    // others of its cycle.
    #[rstest]
    #[case::an_alias_of_itself(&[".type X = X"], 0, &[])]
    #[case::a_subtype_of_itself(&[".type X <: X"], 0, &[])]
    #[case::two_types(&[".type A <: B", ".type B = A"], 0, &[1])]
    #[case::two_tuples(&[".type A = (b: B)", ".type B = (a: A)"], 0, &[1])]
    #[case::three_types(&[".type A <: C", ".type B <: A", ".type C <: B"], 0, &[2, 1])]
    #[case::a_type_that_names_one_of_a_cycle(
        &[".type D <: A", ".type A <: B", ".type B <: A"],
        1,
        &[2]
    )]
    fn register_all_rejects_declarations_in_a_cycle(
        #[case] sources: &[&str],
        #[case] reported: usize,
        #[case] others: &[usize],
    ) {
        let decls = decls(sources);
        let reported = &decls[reported];
        let expected: Vec<(Span, String)> = others
            .iter()
            .map(|&index| (decls[index].span(), decls[index].name().to_string()))
            .collect();
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_all(&decls),
            ParseError::CircularTypeDecl { span, name, others }
                if *span == reported.span() && name == reported.name() && *others == expected
        );
    }

    /// A built-in type's name goes on meaning that type when a declaration
    /// takes it: the declaration is a duplicate, not one of a cycle.
    #[rstest]
    #[case::named_by_itself(&[".type Number <: number"])]
    #[case::named_by_the_type_it_names(&[".type A <: number", ".type Number = A"])]
    fn register_all_reports_a_declaration_named_as_a_built_in_type_as_a_duplicate(
        #[case] sources: &[&str],
    ) {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_all(&decls(sources)),
            ParseError::DuplicateTypeDecl { name, .. } if name == "Number"
        );
    }

    /// A declaration that cannot register for a reason of its own is
    /// reported as before: a tuple with itself as a field, a name no
    /// declaration gives, and a name declared twice.
    #[test]
    fn register_all_reports_what_registering_one_declaration_does() {
        let register = |sources: &[&str]| TypeRegistry::new().register_all(&decls(sources));
        assert_err!(
            register(&[".type T = (next: T)"]),
            ParseError::RecursiveTuple { name, .. } if name == "T"
        );
        assert_err!(
            register(&[".type A <: Nope"]),
            ParseError::UnknownTypeParent { name, parent, .. } if name == "A" && parent == "Nope"
        );
        assert_err!(
            register(&[".type A <: number", ".type a <: symbol"]),
            ParseError::DuplicateTypeDecl { name, .. } if name == "a"
        );
    }

    /// A name declared twice is reported at the later declaration, with
    /// the first as the one it repeats, even when the first has to wait
    /// for a type written after both.
    #[test]
    fn register_all_reports_the_later_declaration_of_a_name_as_the_duplicate() {
        let decls = decls(&[".type A <: B", ".type A <: symbol", ".type B <: number"]);
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_all(&decls),
            ParseError::DuplicateTypeDecl { span, prior, .. }
                if *span == decls[1].span() && *prior == decls[0].span()
        );
    }

    /// A chain of subtypes written from its last type back to its first
    /// registers however long it is: registering each type from the one
    /// that names it, by recursion, would overflow the stack on this one.
    #[test]
    fn register_all_registers_a_long_chain_written_backwards() {
        // Picked to be past the calls a test thread's stack holds; nothing
        // was measured.
        let depth = 50_000;
        let sources: Vec<String> = (0..depth)
            .rev()
            .map(|level| match level {
                0 => ".type T0 <: number".to_string(),
                _ => format!(".type T{level} <: T{}", level - 1),
            })
            .collect();
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&sources)).unwrap();
        let bottom = r.lookup(&format!("T{}", depth - 1)).unwrap();
        assert!(r.is_widening(bottom, r.lookup("T0").unwrap()));
    }
}
