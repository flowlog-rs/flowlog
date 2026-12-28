//! The per-program table of named types.
//!
//! - [`TypeRegistry`]: interns every named type (primitives plus user
//!   `.type` aliases, subtypes, unions, tuples, and algebraic data types)
//!   under a [`TypeId`]. Subtype and union identity exists only here;
//!   downstream stages see only root [`DataType`]s, so both are zero-cost
//!   compile-time phantom types.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BinaryHeap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::iter;
use std::sync::Arc;

use flowlog_common::MAX_ROW_WIDTH;
use flowlog_common::Span;
use flowlog_common::is_plain_rust_ident;
use flowlog_common::is_rust_primitive_type;

use super::AdtType;
use super::DataType;
use super::Variant;
use super::data_type::PRIM_NAMES;
use crate::declaration::AdtVariant;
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
/// subtype, union, tuple, or algebraic data type). Aliases add no row
/// (see `by_name`).
#[derive(Debug, Clone)]
struct TypeDef {
    name: String,
    /// `Some` for subtypes (the type they refine); `None` for every
    /// other type.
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

/// Where a variant was declared, the type it is a variant of, and the
/// declared type of each of its fields.
#[derive(Debug, Clone)]
struct VariantDef {
    adt: TypeId,
    fields: Vec<TypeId>,
    span: Span,
}

/// An algebraic data type as declared, `.type name = variants`, written
/// at `span`.
#[derive(Debug, Clone, Copy)]
struct AdtDecl<'decl> {
    name: &'decl str,
    variants: &'decl [AdtVariant],
    span: Span,
}

impl<'decl> AdtDecl<'decl> {
    /// The algebraic data type `decl` declares, or `None` if it declares
    /// a type of another kind.
    #[must_use]
    fn of(decl: &'decl TypeDecl) -> Option<Self> {
        match decl.kind() {
            TypeDeclKind::Adt(variants) => Some(Self {
                name: decl.name(),
                variants,
                span: decl.span(),
            }),
            TypeDeclKind::Alias(_)
            | TypeDeclKind::Subtype(_)
            | TypeDeclKind::Tuple(_)
            | TypeDeclKind::Union(_) => None,
        }
    }
}

/// An alias as declared, `.type name = parent`, written at `span`.
#[derive(Debug, Clone, Copy)]
struct AliasDecl<'decl> {
    name: &'decl str,
    parent: &'decl str,
    span: Span,
}

impl<'decl> AliasDecl<'decl> {
    /// The alias `decl` declares, or `None` if it declares a type of
    /// another kind.
    #[must_use]
    fn of(decl: &'decl TypeDecl) -> Option<Self> {
        match decl.kind() {
            TypeDeclKind::Alias(parent) => Some(Self {
                name: decl.name(),
                parent,
                span: decl.span(),
            }),
            TypeDeclKind::Adt(_)
            | TypeDeclKind::Subtype(_)
            | TypeDeclKind::Tuple(_)
            | TypeDeclKind::Union(_) => None,
        }
    }
}

/// What a group of declarations that register together waits for:
/// another such group, and the declaration that makes it wait.
#[derive(Debug, Clone, Copy)]
struct Awaited {
    /// The group waited for, as the index of the first algebraic data
    /// type in it, or of the declaration that is alone.
    group: usize,
    /// The index of the declaration, one of the waiting group, that
    /// refers to it.
    referring: usize,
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
    /// Where each `.type X = Y` alias was declared, by its lowercased
    /// name. An alias has no entry in `types`, and the one its name leads
    /// to holds its parent's declaration, not its own.
    aliases: HashMap<String, Span>,
    /// Field lists for the ids in `types` that are tuples.
    tuples: HashMap<TypeId, TupleDef>,
    /// The scalar types each union holds, for the ids in `types` that are
    /// unions: its members in source order, each member that is a union
    /// replaced by the types that one holds, none listed twice, and none
    /// that refines another of them.
    unions: HashMap<TypeId, Vec<TypeId>>,
    /// The declaration of each algebraic data type in `types`, by its
    /// name as written: its row there lowers to that name alone.
    // Ordered, where the tables beside it are hashed: what walks the
    // declarations meets them in the same order on every run, as
    // generated code with one enum for each needs, and a hash map's order
    // changes from run to run.
    //
    // Shared: each variant expression holds the type that declares its
    // variant, and a copy of the declaration for each would grow with the
    // type's variants times its uses.
    adts: BTreeMap<Arc<str>, Arc<AdtType>>,
    /// Each variant of every algebraic data type, by its name as written.
    /// A variant constant names only its variant, so one name is one
    /// variant across the whole program, as in Souffle.
    variants: HashMap<String, VariantDef>,
}

impl TypeRegistry {
    /// Pre-populated with the 12 built-in primitives.
    #[must_use]
    pub(crate) fn new() -> Self {
        let mut reg = Self {
            types: Vec::with_capacity(16),
            by_name: HashMap::with_capacity(20),
            aliases: HashMap::new(),
            tuples: HashMap::new(),
            unions: HashMap::new(),
            adts: BTreeMap::new(),
            variants: HashMap::new(),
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
    /// itself, a subtype its ancestor primitive, a union the primitive its
    /// members share, a tuple its fixed-tuple shape, an algebraic data
    /// type itself.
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
    /// Algebraic data types that hold one another, each in a field of the
    /// next, are a cycle and register together, at the place of the first.
    /// A field may name the next by an alias, which registers with them
    /// wherever it is written.
    ///
    /// # Errors
    ///
    /// Returns the error of the first declaration, in that order, that
    /// does not register, and [`ParseError::CircularTypeDecl`] for
    /// declarations that refer to one another in any other cycle.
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

        // The declarations each one refers to. A tuple or an algebraic
        // data type that names itself is left out: `register_tuple`
        // reports the one as recursive, and `register_adts` registers the
        // other as a cycle of its own. A later declaration of a name
        // refers to the first of it, so that the first registers first and
        // the later one is the one reported as the duplicate.
        let mut refers_to: Vec<Vec<usize>> = Vec::with_capacity(decls.len());
        for (index, decl) in indexed {
            let names_itself = match decl.kind() {
                TypeDeclKind::Tuple(_) | TypeDeclKind::Adt(_) => true,
                TypeDeclKind::Alias(_) | TypeDeclKind::Subtype(_) | TypeDeclKind::Union(_) => false,
            };
            let first_of_name = declared.get(&decl.name().to_lowercase()).copied();
            let referred = decl
                .type_names()
                .filter_map(|name| declared.get(&name.to_lowercase()).copied())
                .filter(|&other| !(names_itself && other == index))
                .chain(first_of_name.filter(|&first| first != index));
            refers_to.push(referred.collect());
        }

        // The declarations that register together: algebraic data types
        // that hold one another, and the aliases they do so through. An
        // alias stands for the type it names, so a type that names one in
        // a field holds that type. Every other declaration is alone.
        let as_adt: Vec<Option<AdtDecl>> = decls.iter().map(AdtDecl::of).collect();
        let as_alias: Vec<Option<AliasDecl>> = decls.iter().map(AliasDecl::of).collect();
        let is_adt_or_alias = |index: usize| as_adt[index].is_some() || as_alias[index].is_some();
        let mut holds: Vec<Vec<usize>> = vec![Vec::new(); decls.len()];
        for (index, referred) in refers_to.iter().enumerate() {
            if is_adt_or_alias(index) {
                let held = referred
                    .iter()
                    .copied()
                    .filter(|&other| is_adt_or_alias(other));
                holds[index] = held.collect();
            }
        }
        let first_of_cycle = first_of_cycles(&holds);
        // A group is listed at the first algebraic data type of its cycle
        // and registers at that place: an alias written before the type
        // does not move it ahead of other declarations. Aliases that name
        // one another, with no algebraic data type among them, stand for
        // no type: each stays alone, waits for the next, and never
        // registers.
        let mut first_adt: Vec<Option<usize>> = vec![None; decls.len()];
        let first_of_each = first_of_cycle.iter().enumerate();
        for (index, &first) in first_of_each.clone() {
            if as_adt[index].is_some() {
                first_adt[first].get_or_insert(index);
            }
        }
        let first_of_group: Vec<usize> = first_of_each
            .map(|(index, &first)| first_adt[first].unwrap_or(index))
            .collect();
        let mut groups: Vec<Vec<usize>> = vec![Vec::new(); decls.len()];
        for (index, &first) in first_of_group.iter().enumerate() {
            groups[first].push(index);
        }

        // Such a group waits for what any of its declarations refers to,
        // and what refers to any of them waits for the group. It does not
        // wait for another declaration of its own; a declaration that
        // still refers to itself waits for itself, and never registers.
        let mut waits_for: Vec<Vec<Awaited>> = vec![Vec::new(); decls.len()];
        let mut awaited_by: Vec<Vec<usize>> = vec![Vec::new(); decls.len()];
        for (index, referred) in refers_to.iter().enumerate() {
            let group = first_of_group[index];
            let apart = |other: usize| other == index || first_of_group[other] != group;
            let awaited = referred.iter().copied().filter(|&other| apart(other));
            for other in awaited {
                waits_for[group].push(Awaited {
                    group: first_of_group[other],
                    referring: index,
                });
                awaited_by[first_of_group[other]].push(group);
            }
        }

        // Registers a group once all it waits for are registered, the
        // earliest ready one first: declarations already written in such
        // an order keep it, and so keep their `TypeId`s.
        let mut waiting_on: Vec<usize> = waits_for.iter().map(Vec::len).collect();
        let waits_for_none = (0..decls.len())
            .filter(|&index| first_of_group[index] == index && waiting_on[index] == 0);
        let mut ready: BinaryHeap<Reverse<usize>> = waits_for_none.map(Reverse).collect();
        while let Some(Reverse(first)) = ready.pop() {
            match groups[first].as_slice() {
                [alone] => self.register(&decls[*alone])?,
                // Only algebraic data types and aliases are in a group of
                // several, so no member is left out here.
                members => {
                    let adts: Vec<AdtDecl> =
                        members.iter().filter_map(|&index| as_adt[index]).collect();
                    let aliases: Vec<AliasDecl> = members
                        .iter()
                        .filter_map(|&index| as_alias[index])
                        .collect();
                    self.register_adts(&adts, &aliases)?;
                }
            }
            for &dependent in &awaited_by[first] {
                waiting_on[dependent] -= 1;
                if waiting_on[dependent] == 0 {
                    ready.push(Reverse(dependent));
                }
            }
        }

        // A group that was never ready is in a cycle of groups, or waits
        // for one that is.
        let Some(start) = waiting_on.iter().position(|&count| count > 0) else {
            return Ok(());
        };
        Err(circular_type_decl(decls, &waits_for, &waiting_on, start))
    }

    /// Registers one `.type` declaration. It may refer only to a built-in
    /// type or one registered before it.
    fn register(&mut self, decl: &TypeDecl) -> Result<(), ParseError> {
        let (name, span) = (decl.name(), decl.span());
        match decl.kind() {
            TypeDeclKind::Alias(parent) => self.register_alias(name, parent, span)?,
            TypeDeclKind::Subtype(parent) => self.register_subtype(name, parent, span)?,
            TypeDeclKind::Tuple(fields) => self.register_tuple(name, fields, span)?,
            TypeDeclKind::Union(members) => self.register_union(name, members, span)?,
            TypeDeclKind::Adt(variants) => self.register_adt(name, variants, span)?,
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
        self.aliases.insert(canonical.clone(), span);
        self.by_name.insert(canonical, parent_id);
        Ok(parent_id)
    }

    /// Registers `.type X <: Y`: `X` gets a fresh `TypeId` that the
    /// typechecker treats as distinct from siblings. `Y` is a scalar type
    /// other than a union, as in Souffle.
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
        if self.unions.contains_key(&parent_id) {
            return Err(ParseError::SubtypeOfUnion {
                span,
                name: name.to_string(),
                parent: parent_name.to_string(),
            });
        }
        let root = self.types[parent_id.0].root_primitive.clone();
        if matches!(root, DataType::Adt(_)) {
            return Err(ParseError::SubtypeOfAdt {
                span,
                name: name.to_string(),
                parent: parent_name.to_string(),
            });
        }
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

    /// Registers `.type X = A | B | ...`: `X` gets a fresh `TypeId` that
    /// every member widens to. `members` holds the member type names in
    /// source order: scalar types that all lower to one primitive, which
    /// `X` lowers to as well.
    pub(crate) fn register_union(
        &mut self,
        name: &str,
        members: &[String],
        span: Span,
    ) -> Result<TypeId, ParseError> {
        let canonical = self.reject_duplicate(name, span)?;

        let mut member_ids = Vec::with_capacity(members.len());
        for member in members {
            let member_id = self.resolve_parent(name, member, span)?;
            if self.tuples.contains_key(&member_id) {
                return Err(ParseError::UnionOfTuple {
                    span,
                    name: name.to_string(),
                    member: member.clone(),
                });
            }
            if matches!(self.types[member_id.0].root_primitive, DataType::Adt(_)) {
                return Err(ParseError::UnionOfAdt {
                    span,
                    name: name.to_string(),
                    member: member.clone(),
                });
            }
            member_ids.push(member_id);
        }

        let &first_id = member_ids
            .first()
            .ok_or_else(|| grammar_bug(format!("union type `{name}` has no members")))?;
        let root = self.root_primitive(first_id);
        let resolved_members = members.iter().zip(&member_ids);
        for (member, &member_id) in resolved_members {
            let member_root = self.root_primitive(member_id);
            if member_root != root {
                return Err(ParseError::UnionRootMismatch {
                    span,
                    name: name.to_string(),
                    root: root.to_string(),
                    member: member.clone(),
                    member_root: member_root.to_string(),
                });
            }
        }

        let id = TypeId(self.types.len());
        self.types.push(TypeDef {
            name: canonical.clone(),
            parent: None,
            root_primitive: root,
            span,
        });
        self.by_name.insert(canonical, id);

        // Source order, each scalar once. The set keeps the check for a
        // repeat constant: a union over wide unions holds many scalars.
        let mut seen = HashSet::new();
        let mut held = Vec::with_capacity(member_ids.len());
        for &member_id in &member_ids {
            for scalar in self.held(member_id) {
                if seen.insert(scalar) {
                    held.push(scalar);
                }
            }
        }
        let held = self.uncovered(&held);
        self.unions.insert(id, held);
        Ok(id)
    }

    /// Registers `.type X = A {} | B { f: T } | ...`, a type in no cycle
    /// with another: [`Self::register_adts`] of it alone.
    fn register_adt(
        &mut self,
        name: &str,
        variants: &[AdtVariant],
        span: Span,
    ) -> Result<TypeId, ParseError> {
        let id = TypeId(self.types.len());
        let decl = AdtDecl {
            name,
            variants,
            span,
        };
        self.register_adts(&[decl], &[])?;
        Ok(id)
    }

    /// Registers the algebraic data types of one cycle, `.type X = A {} |
    /// B { f: T } | ...` each, in the order of `decls`: every `X` gets a
    /// fresh `TypeId` that lowers to the [`DataType::Adt`] of its name,
    /// and each variant becomes a name [`Self::variant_adt`] resolves. A
    /// field lowers to the erased type of the type it names. Several
    /// types are a cycle, and one alone is if a field of it names it.
    /// `aliases` are the aliases of the cycle, `.type Y = X` each: `Y`
    /// names a type of `decls`, directly or through another of them, and
    /// a field that names `Y` holds that type.
    ///
    /// # Errors
    ///
    /// - [`ParseError::ReservedAdtName`] if the name of a type or of a
    ///   variant begins with `_` or is a Rust keyword's or primitive
    ///   type's.
    /// - [`ParseError::DuplicateVariant`] if a variant has the name of one
    ///   registered before it, of these types or another.
    /// - [`ParseError::AdtFieldUnknownType`] if a field names no
    ///   registered type and none of `decls` or `aliases`.
    /// - [`ParseError::AdtFieldTuple`] if a field is a tuple.
    fn register_adts(
        &mut self,
        decls: &[AdtDecl],
        aliases: &[AliasDecl],
    ) -> Result<(), ParseError> {
        // Phase 1: reserve each type's id and name before any field is
        // read, so that a field naming a type of the cycle resolves to it.
        let first = self.types.len();
        let mut names: Vec<Arc<str>> = Vec::with_capacity(decls.len());
        for decl in decls {
            // The generated program declares a Rust enum under the type's
            // name with the variants' names, for code outside it to name.
            // A keyword cannot be such a name, and a primitive type's
            // would change what the code beside the enum means by the
            // word. Another case of either is free: `Type`, `Str`. A name
            // that begins with `_` is left to that code: serde's derive
            // imports serde as `_serde`, which hides a type of that name
            // inside the impls it writes.
            let variant_names = decl
                .variants
                .iter()
                .map(|variant| (variant.name.as_str(), variant.span));
            let declared = iter::once((decl.name, decl.span)).chain(variant_names);
            for (declared_name, declared_at) in declared {
                if declared_name.starts_with('_')
                    || !is_plain_rust_ident(declared_name)
                    || is_rust_primitive_type(declared_name)
                {
                    return Err(ParseError::ReservedAdtName {
                        span: declared_at,
                        name: declared_name.to_string(),
                    });
                }
            }
            let canonical = self.reject_duplicate(decl.name, decl.span)?;
            let id = TypeId(self.types.len());
            // As written, where the row's own name is lowercased: this is
            // the name the type is printed by.
            let name: Arc<str> = Arc::from(decl.name);
            self.types.push(TypeDef {
                name: canonical.clone(),
                parent: None,
                root_primitive: DataType::Adt(Arc::clone(&name)),
                span: decl.span,
            });
            self.by_name.insert(canonical, id);
            names.push(name);
        }

        // Phase 2: register each alias, so that a field naming it resolves
        // too. An alias names a type of the cycle or another alias of it,
        // and registers after the one it names: from each name registered,
        // the aliases that name it are next.
        let mut named_by: HashMap<String, Vec<AliasDecl>> = HashMap::new();
        for alias in aliases {
            let parent = alias.parent.to_lowercase();
            named_by.entry(parent).or_default().push(*alias);
        }
        let mut registered: Vec<String> =
            decls.iter().map(|decl| decl.name.to_lowercase()).collect();
        while let Some(name) = registered.pop() {
            let naming = named_by.remove(&name).unwrap_or_default();
            for alias in naming {
                self.register_alias(alias.name, alias.parent, alias.span)?;
                registered.push(alias.name.to_lowercase());
            }
        }

        // Phase 3: lower each variant's fields. A field that names a type
        // from `first` on names one of the cycle.
        let mut lowered: Vec<Vec<Variant>> = Vec::with_capacity(decls.len());
        let mut recursive = false;
        for (place, decl) in decls.iter().enumerate() {
            let mut variants = Vec::with_capacity(decl.variants.len());
            for variant in decl.variants {
                if let Some(prior) = self.variants.get(&variant.name) {
                    return Err(ParseError::DuplicateVariant {
                        span: variant.span,
                        prior: prior.span,
                        variant: variant.name.clone(),
                    });
                }
                let fields = self.adt_field_ids(variant)?;
                recursive |= fields.iter().any(|field| field.0 >= first);
                let erased = fields
                    .iter()
                    .map(|&field| self.root_primitive(field))
                    .collect();
                variants.push(Variant::new(variant.name.clone(), erased));
                let def = VariantDef {
                    adt: TypeId(first + place),
                    fields,
                    span: variant.span,
                };
                self.variants.insert(variant.name.clone(), def);
            }
            lowered.push(variants);
        }

        // Phase 4: each declaration, with the cycle it is in. Several
        // types come here only as one, and a type alone is in one if a
        // field of it names it.
        let cycle: Arc<[Arc<str>]> = if recursive {
            Arc::from(names.as_slice())
        } else {
            Arc::from([])
        };
        for (name, variants) in names.into_iter().zip(lowered) {
            let adt = AdtType::new(Arc::clone(&name), variants, Arc::clone(&cycle));
            self.adts.insert(name, Arc::new(adt));
        }
        Ok(())
    }

    /// The declared type of each field of `variant`, a variant of a type
    /// [`Self::register_adts`] is registering. Errors as it does for a
    /// field.
    fn adt_field_ids(&self, variant: &AdtVariant) -> Result<Vec<TypeId>, ParseError> {
        let mut ids = Vec::with_capacity(variant.fields.len());
        for (field, field_type) in &variant.fields {
            let tuple_field = || ParseError::AdtFieldTuple {
                span: variant.span,
                variant: variant.name.clone(),
                field: field.clone(),
            };
            // A tuple written in place is no registered name.
            if field_type.starts_with('(') {
                return Err(tuple_field());
            }
            let id = self
                .lookup(field_type)
                .ok_or_else(|| ParseError::AdtFieldUnknownType {
                    span: variant.span,
                    variant: variant.name.clone(),
                    field: field.clone(),
                    field_type: field_type.clone(),
                })?;
            if self.root_primitive(id).is_tuple() {
                return Err(tuple_field());
            }
            ids.push(id);
        }
        Ok(ids)
    }

    /// Every algebraic data type, by its name as written.
    #[must_use]
    #[inline]
    pub(crate) fn adts(&self) -> &BTreeMap<Arc<str>, Arc<AdtType>> {
        &self.adts
    }

    /// The algebraic data type `variant` is a variant of; `None` when no
    /// registered type declares a variant of that exact spelling.
    #[must_use]
    pub(crate) fn variant_adt(&self, variant: &str) -> Option<Arc<AdtType>> {
        let def = self.variants.get(variant)?;
        // `register_adts` alone fills `variants`, each with the row it
        // gave an algebraic data type, so the row lowers to one's name.
        let DataType::Adt(name) = &self.types[def.adt.0].root_primitive else {
            return None;
        };
        self.adts.get(name).cloned()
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
            // An alias's name leads to its parent's entry, so the alias's
            // own declaration is read first.
            let declared_at = self.aliases.get(&canonical);
            let prior = declared_at.copied().unwrap_or(self.types[prior.0].span);
            return Err(ParseError::DuplicateTypeDecl {
                span,
                prior,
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

    /// Returns `true` if a value of `sub` may stand where `sup` is
    /// expected: `sub` is `sup`, refines it through a chain of subtype
    /// declarations, or reaches it through a union. A union widens to
    /// `sup` when every type it holds does, and a type widens to a union
    /// when it is one the union holds, or refines one. Aliases share their
    /// parent's `TypeId`, so they are transparent here without extra
    /// handling.
    #[must_use]
    pub(crate) fn is_widening(&self, sub: TypeId, sup: TypeId) -> bool {
        if sub == sup {
            return true;
        }
        let targets = self.held(sup);
        let covers = |scalar: TypeId| targets.iter().any(|&target| self.refines(scalar, target));
        self.held(sub).into_iter().all(covers)
    }

    /// Returns `true` if the scalar type `sub` is the scalar type `sup`, or
    /// refines it through a chain of subtype declarations.
    #[must_use]
    fn refines(&self, sub: TypeId, sup: TypeId) -> bool {
        // `sub` and each type it refines, in turn. No union is among them:
        // a subtype's parent is never one.
        let mut refined = iter::successors(Some(sub), |&id| self.types[id.0].parent);
        refined.any(|id| id == sup)
    }

    /// The scalar types `id` holds: a union's, and for any other type `id`
    /// alone.
    #[must_use]
    pub(crate) fn held(&self, id: TypeId) -> Vec<TypeId> {
        self.unions.get(&id).cloned().unwrap_or_else(|| vec![id])
    }

    /// Returns the meet of `left` and `right`, each the scalar types a
    /// value may be: the scalar types a value of both may be. They are the
    /// more specific type of every pair, one from each side, where one type
    /// widens to the other; a type that widens to another of them is left
    /// out, as that one covers it. Empty when no pair has one: sibling
    /// subtypes, and types with different primitive roots.
    #[must_use]
    pub(crate) fn meet(&self, left: &[TypeId], right: &[TypeId]) -> Vec<TypeId> {
        let mut shared: Vec<TypeId> = Vec::new();
        for &left_id in left {
            for &right_id in right {
                let lower = if self.refines(left_id, right_id) {
                    left_id
                } else if self.refines(right_id, left_id) {
                    right_id
                } else {
                    continue;
                };
                if !shared.contains(&lower) {
                    shared.push(lower);
                }
            }
        }
        self.uncovered(&shared)
    }

    /// Returns the types of `held`, a set of scalar types, that widen to no
    /// other of them. One that does adds no value to the set: the other
    /// covers it.
    #[must_use]
    fn uncovered(&self, held: &[TypeId]) -> Vec<TypeId> {
        let covered = |id: TypeId| {
            let mut others = held.iter().filter(|&&other| other != id);
            others.any(|&other| self.refines(id, other))
        };
        let uncovered = held.iter().copied().filter(|&id| !covered(id));
        uncovered.collect()
    }

    /// Canonical (lowercased) name for diagnostics.
    #[must_use]
    pub(crate) fn name_of(&self, id: TypeId) -> &str {
        &self.types[id.0].name
    }

    /// The name `held`, the scalar types a value may be, goes by in
    /// diagnostics: the type's own when it is one type, that of the first
    /// union declared to hold exactly these, and otherwise the types'
    /// names joined by ` | `.
    #[must_use]
    pub(crate) fn name_of_held(&self, held: &[TypeId]) -> String {
        if let [id] = held {
            return self.name_of(*id).to_string();
        }
        let holds_these = |union: &[TypeId]| {
            union.len() == held.len() && held.iter().all(|id| union.contains(id))
        };
        // In declaration order, as a map's own order would change the name
        // from run to run.
        let mut ids = (0..self.types.len()).map(TypeId);
        let union = ids.find(|id| {
            let union = self.unions.get(id);
            union.is_some_and(|union| holds_these(union))
        });
        match union {
            Some(id) => self.name_of(id).to_string(),
            None => {
                let names: Vec<&str> = held.iter().map(|&id| self.name_of(id)).collect();
                names.join(" | ")
            }
        }
    }

    /// The declared type of each field of the variant spelled `variant`,
    /// or `None` if no type declares it. A field's erased type, which
    /// [`Variant::fields`] holds, forgets a subtype's name.
    #[must_use]
    pub(crate) fn variant_field_ids(&self, variant: &str) -> Option<&[TypeId]> {
        self.variants.get(variant).map(|def| def.fields.as_slice())
    }

    /// Field `TypeId`s of a tuple type, or `None` if `id` is not a tuple.
    #[must_use]
    pub(crate) fn tuple_field_ids(&self, id: TypeId) -> Option<&[TypeId]> {
        self.tuples.get(&id).map(|def| def.fields.as_slice())
    }
}

/// Returns, for each of the declarations `holds` lists, the first of
/// those in a cycle with it: itself if it is in none. `holds` gives, for
/// each declaration, those it holds. Two declarations are in a cycle when
/// each leads to the other along what they hold.
#[must_use]
fn first_of_cycles(holds: &[Vec<usize>]) -> Vec<usize> {
    // Tarjan's strongly connected components algorithm
    // (https://doi.org/10.1137/0201010), with the depth of the search on
    // a stack of its own (`walk`): a long chain of declarations would
    // overflow the call stack.
    let mut first: Vec<usize> = (0..holds.len()).collect();
    // When the search first saw each declaration, and, of one it has
    // seen, the earliest seen declaration it leads back to among those
    // still `open`.
    let mut seen_at: Vec<Option<usize>> = vec![None; holds.len()];
    let mut leads_back_to = vec![0; holds.len()];
    // The declarations seen whose cycle is not yet known, as seen, and
    // the place of each in that list.
    let mut open: Vec<usize> = Vec::new();
    let mut opened_at = vec![0; holds.len()];
    let mut is_open = vec![false; holds.len()];
    let mut seen = 0;
    for root in 0..holds.len() {
        if seen_at[root].is_some() {
            continue;
        }
        // Each declaration on the way from `root`, with how many of the
        // declarations it holds the search has taken.
        let mut walk: Vec<(usize, usize)> = vec![(root, 0)];
        while let Some((current, taken)) = walk.last_mut() {
            let current = *current;
            let Some(current_at) = seen_at[current] else {
                seen_at[current] = Some(seen);
                leads_back_to[current] = seen;
                seen += 1;
                opened_at[current] = open.len();
                open.push(current);
                is_open[current] = true;
                continue;
            };
            if let Some(&held) = holds[current].get(*taken) {
                *taken += 1;
                match seen_at[held] {
                    None => walk.push((held, 0)),
                    Some(held_at) if is_open[held] => {
                        leads_back_to[current] = leads_back_to[current].min(held_at);
                    }
                    // Its cycle is known, and `current` is not in it.
                    Some(_) => {}
                }
                continue;
            }
            walk.pop();
            if let Some(&(holder, _)) = walk.last() {
                leads_back_to[holder] = leads_back_to[holder].min(leads_back_to[current]);
            }
            // `current` leads back to nothing seen before it, so it and
            // the declarations opened after it are one cycle.
            if leads_back_to[current] == current_at {
                let cycle = open.split_off(opened_at[current]);
                let earliest = cycle.iter().copied().fold(current, usize::min);
                for member in cycle {
                    is_open[member] = false;
                    first[member] = earliest;
                }
            }
        }
    }
    first
}

/// Returns the error for a cycle among the groups of `decls` that never
/// registered, found from `start`, one of them. A group is the
/// declarations that register together: algebraic data types that hold
/// one another with the aliases they do so through, known by the index
/// of the first of the types, or one declaration alone.
/// `waits_for` holds what each group waits for, and `waiting_on` how many
/// of those never registered. The error names, of each group in the
/// cycle, the declaration that refers to the next group.
#[must_use]
fn circular_type_decl(
    decls: &[TypeDecl],
    waits_for: &[Vec<Awaited>],
    waiting_on: &[usize],
    start: usize,
) -> ParseError {
    // Each group left waits for another that is left, so a walk from one
    // to one it waits for comes back to a group it has passed, and from
    // that one on it is a cycle. `walk` holds, of each group passed, the
    // declaration that refers to the next.
    let mut walk: Vec<usize> = Vec::new();
    let mut passed_at: Vec<Option<usize>> = vec![None; decls.len()];
    let mut current = start;
    let cycle_start = loop {
        if let Some(at) = passed_at[current] {
            break at;
        }
        let mut left = waits_for[current]
            .iter()
            .filter(|awaited| waiting_on[awaited.group] > 0);
        let Some(&Awaited { group, referring }) = left.next() else {
            return grammar_bug(format!(
                "type `{}` did not register, yet all it refers to did",
                decls[current].name()
            ));
        };
        passed_at[current] = Some(walk.len());
        walk.push(referring);
        current = group;
    };

    // The walk came back to the group passed at `cycle_start`; the rest
    // of the cycle follows it.
    let head = &decls[walk[cycle_start]];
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
    /// agreeing on name and parent, each union on the types it holds,
    /// each variant on its type, and each algebraic data type on its
    /// declaration. Spans and cached erasures are identity-irrelevant.
    fn eq(&self, other: &Self) -> bool {
        let same_variants = self.variants.len() == other.variants.len()
            && self.variants.iter().all(|(name, def)| {
                let theirs = other.variants.get(name);
                theirs.is_some_and(|theirs| theirs.adt == def.adt)
            });
        same_variants
            // A column names its type and does not hold the declaration,
            // so this alone tells apart two declarations of one name that
            // differ in a field's type or in the order of the variants.
            && self.adts == other.adts
            && self.unions == other.unions
            && self.types.len() == other.types.len()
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

    /// The names of the scalar types in the meet of what `left` and `right`
    /// hold, sorted.
    fn meet(registry: &TypeRegistry, left: TypeId, right: TypeId) -> Vec<&str> {
        let met = registry.meet(&registry.held(left), &registry.held(right));
        let mut names: Vec<&str> = met.iter().map(|&id| registry.name_of(id)).collect();
        names.sort_unstable();
        names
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
        assert_eq!(meet(&r, a, b), Vec::<&str>::new());
    }

    /// Most-specific-wins, order-independent.
    #[test]
    fn meet_subtype_with_parent_picks_more_specific() {
        let mut r = TypeRegistry::new();
        let s = r.register_subtype("UserId", "number", Span::DUMMY).unwrap();
        let n = r.primitive_id(DataType::Int32).unwrap();
        assert_eq!(meet(&r, s, n), ["userid"]);
        assert_eq!(meet(&r, n, s), ["userid"]);
    }

    #[test]
    fn meet_of_unrelated_primitives_is_none() {
        let r = TypeRegistry::new();
        let n = r.primitive_id(DataType::Int32).unwrap();
        let s = r.primitive_id(DataType::String).unwrap();
        assert_eq!(meet(&r, n, s), Vec::<&str>::new());
    }

    #[test]
    fn is_widening_walks_a_subtype_chain_transitively() {
        let mut r = TypeRegistry::new();
        let a = r.register_subtype("A", "number", Span::DUMMY).unwrap();
        let b = r.register_subtype("B", "A", Span::DUMMY).unwrap();
        let n = r.primitive_id(DataType::Int32).unwrap();
        assert!(r.is_widening(b, n));
        assert!(!r.is_widening(n, b));
        assert_eq!(meet(&r, b, a), ["b"]);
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

    /// `PartialEq` is structural: registries whose type lists differ in
    /// length, or in a row's name or parent, are unequal.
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

    /// Registries are unequal if they declare an algebraic data type of
    /// one name differently, in the type of a field or in the order of
    /// the variants. Two programs may differ in nothing else: a column
    /// names its type and does not hold the declaration.
    // Cases: the other declaration of `Val`.
    #[rstest]
    #[case::in_a_field_type(".type Val = Top {} | Cst { v: symbol }")]
    #[case::in_the_order_of_variants(".type Val = Cst { v: number } | Top {}")]
    fn registries_that_declare_an_adt_differently_are_unequal(#[case] other: &str) {
        let registry_of = |source: &str| {
            let mut r = TypeRegistry::new();
            r.register_all(&decls(&[source])).unwrap();
            r
        };
        let val = ".type Val = Top {} | Cst { v: number }";
        assert_eq!(registry_of(val), registry_of(val));
        assert_ne!(registry_of(val), registry_of(other));
    }

    // --- Unions ---

    /// The registry of
    ///
    /// ```text
    /// .type A <: number    .type B <: A     .type C <: A
    /// .type D <: number    .type E <: number
    /// .type Text <: symbol
    /// .type BC = B | C     .type BD = B | D
    /// .type BCD = BC | D   .type AD = A | D
    /// .type BCE = B | C | E
    /// ```
    fn unions() -> TypeRegistry {
        let mut r = TypeRegistry::new();
        let subtypes = [
            ("A", "number"),
            ("B", "A"),
            ("C", "A"),
            ("D", "number"),
            ("E", "number"),
            ("Text", "symbol"),
        ];
        for (name, parent) in subtypes {
            r.register_subtype(name, parent, Span::DUMMY).unwrap();
        }
        let unions: [(&str, &[&str]); 5] = [
            ("BC", &["B", "C"]),
            ("BD", &["B", "D"]),
            ("BCD", &["BC", "D"]),
            ("AD", &["A", "D"]),
            ("BCE", &["B", "C", "E"]),
        ];
        for (name, members) in unions {
            let members: Vec<String> = members.iter().map(ToString::to_string).collect();
            r.register_union(name, &members, Span::DUMMY).unwrap();
        }
        r
    }

    #[test]
    fn a_union_lowers_to_the_primitive_its_members_share() {
        let r = unions();
        assert_eq!(r.root_primitive(r.lookup("BCD").unwrap()), DataType::Int32);
    }

    // Cases: sub, sup, whether sub widens to sup.
    #[rstest]
    #[case::a_member_to_its_union("B", "BC", true)]
    #[case::a_union_to_its_member("BC", "B", false)]
    #[case::a_subtype_outside_the_union("D", "BC", false)]
    #[case::the_members_parent_to_the_union("A", "BC", false)]
    #[case::a_union_to_a_parent_of_every_member("BC", "A", true)]
    #[case::a_union_to_a_parent_of_one_member("BD", "A", false)]
    #[case::a_union_to_its_primitive("BD", "number", true)]
    #[case::the_primitive_to_a_union("number", "BD", false)]
    #[case::a_union_to_a_union_holding_it("BC", "BCD", true)]
    #[case::a_union_to_a_union_holding_each_member("BD", "BCD", true)]
    #[case::a_union_to_a_union_it_holds("BCD", "BC", false)]
    #[case::a_member_of_a_member("C", "BCD", true)]
    #[case::a_subtype_of_a_member("B", "AD", true)]
    #[case::a_union_of_subtypes_of_a_member("BC", "AD", true)]
    #[case::a_union_to_itself("BD", "BD", true)]
    fn is_widening_follows_union_membership(
        #[case] sub: &str,
        #[case] sup: &str,
        #[case] expected: bool,
    ) {
        let r = unions();
        let sub_id = r.lookup(sub).unwrap();
        let sup_id = r.lookup(sup).unwrap();
        assert_eq!(r.is_widening(sub_id, sup_id), expected);
    }

    /// A chain of subtypes widens end to end however long it is: walking
    /// it by recursion would overflow the stack on this one.
    #[test]
    fn is_widening_walks_a_long_subtype_chain() {
        let mut r = TypeRegistry::new();
        let mut parent = "number".to_string();
        // Picked to be far past the calls a test thread's stack holds;
        // nothing was measured.
        for depth in 0..200_000 {
            let name = format!("T{depth}");
            r.register_subtype(&name, &parent, Span::DUMMY).unwrap();
            parent = name;
        }
        let bottom = r.lookup(&parent).unwrap();
        let top = r.primitive_id(DataType::Int32).unwrap();
        assert!(r.is_widening(bottom, top));
        assert!(!r.is_widening(top, bottom));
    }

    /// Two unions at each level both hold the two below, so a path from
    /// the top to a leaf turns either way at every level: `2^64` paths,
    /// more than could be walked. A union holds each type once, however
    /// many paths reach it.
    #[test]
    fn is_widening_holds_through_unions_nested_over_shared_members() {
        let mut r = TypeRegistry::new();
        for leaf in ["L0", "R0", "Other"] {
            r.register_subtype(leaf, "number", Span::DUMMY).unwrap();
        }
        for level in 1..=64 {
            let below = [format!("L{}", level - 1), format!("R{}", level - 1)];
            for side in ["L", "R"] {
                r.register_union(&format!("{side}{level}"), &below, Span::DUMMY)
                    .unwrap();
            }
        }
        let top = r.lookup("L64").unwrap();
        let other_top = r.lookup("R64").unwrap();
        let other = r.lookup("Other").unwrap();
        assert!(r.is_widening(top, other_top));
        assert!(!r.is_widening(top, other));
        assert!(!r.is_widening(other, top));
    }

    /// A union holds its members' scalar types, flattened through a member
    /// that is a union, and none that refines another: `B` and `C` refine
    /// `A`, so a union of the three holds `A` alone.
    // Cases: the union's members, the scalar types it holds.
    #[rstest]
    #[case::scalar_members(&["B", "D"], &["b", "d"])]
    #[case::a_union_member(&["BC", "E"], &["b", "c", "e"])]
    #[case::a_type_listed_twice(&["B", "BC"], &["b", "c"])]
    #[case::members_another_covers(&["B", "A", "C"], &["a"])]
    fn a_union_holds_the_scalar_types_none_of_which_refines_another(
        #[case] members: &[&str],
        #[case] expected: &[&str],
    ) {
        let mut r = unions();
        let members: Vec<String> = members.iter().map(ToString::to_string).collect();
        let union = r.register_union("U", &members, Span::DUMMY).unwrap();
        let held = r.held(union);
        let names: Vec<&str> = held.iter().map(|&id| r.name_of(id)).collect();
        assert_eq!(names, expected);
    }

    /// The meet of two types is every scalar type a value of both may be,
    /// in either order: of each pair one of which widens to the other, the
    /// more specific.
    // Cases: a, b, the scalar types of their meet.
    #[rstest]
    #[case::a_member_and_its_union("B", "BC", &["b"])]
    #[case::a_union_and_one_holding_it("BC", "BCD", &["b", "c"])]
    #[case::unions_sharing_one_member("BC", "BD", &["b"])]
    #[case::unions_sharing_two_members("BCD", "BCE", &["b", "c"])]
    #[case::a_union_and_the_parent_of_its_members("BC", "AD", &["b", "c"])]
    #[case::a_union_and_a_subtype_outside_it("BC", "D", &[])]
    fn meet_of_a_union_is_the_scalar_types_both_allow(
        #[case] a: &str,
        #[case] b: &str,
        #[case] expected: &[&str],
    ) {
        let r = unions();
        let a_id = r.lookup(a).unwrap();
        let b_id = r.lookup(b).unwrap();
        assert_eq!(meet(&r, a_id, b_id), expected);
        assert_eq!(meet(&r, b_id, a_id), expected);
    }

    /// A type the meet holds beside one it refines says nothing more, so
    /// it is left out: a value of `A` or `B`, and of `A`, is an `A`.
    #[test]
    fn meet_leaves_out_a_type_another_covers() {
        let r = unions();
        let (a, b) = (r.lookup("A").unwrap(), r.lookup("B").unwrap());
        assert_eq!(r.meet(&[a, b], &[a]), [a]);
        assert_eq!(r.meet(&[a], &[b, a]), [a]);
    }

    /// A set of scalar types goes by the type's own name, the name of the
    /// first union that holds exactly it, or else its types' names.
    // Cases: scalar types, the name.
    #[rstest]
    #[case::one_type(&["B"], "b")]
    #[case::a_declared_union(&["C", "B"], "bc")]
    #[case::no_declared_union(&["B", "E"], "b | e")]
    fn name_of_held_is_a_declared_name_where_one_fits(
        #[case] held: &[&str],
        #[case] expected: &str,
    ) {
        let r = unions();
        let held: Vec<TypeId> = held.iter().map(|name| r.lookup(name).unwrap()).collect();
        assert_eq!(r.name_of_held(&held), expected);
    }

    #[test]
    fn subtype_of_a_union_is_rejected() {
        let mut r = unions();
        assert_err!(
            r.register_subtype("Sub", "BC", Span::DUMMY),
            ParseError::SubtypeOfUnion { name, parent, .. } if name == "Sub" && parent == "BC"
        );
    }

    #[test]
    fn unknown_union_member_is_rejected() {
        let mut r = unions();
        assert_err!(
            r.register_union("U", &["B".into(), "Nope".into()], Span::DUMMY),
            ParseError::UnknownTypeParent { name, parent, .. }
                if name == "U" && parent == "Nope"
        );
    }

    /// A union is registered only after its members resolve, so it cannot
    /// name itself: no union reaches itself through its members.
    #[test]
    fn self_referential_union_is_rejected() {
        let mut r = unions();
        assert_err!(
            r.register_union("U", &["U".into(), "B".into()], Span::DUMMY),
            ParseError::UnknownTypeParent { parent, .. } if parent == "U"
        );
    }

    /// A tuple is rejected as a member through an alias too.
    // Cases: the member's name.
    #[rstest]
    #[case("Pair")]
    #[case("PairAlias")]
    fn tuple_union_member_is_rejected(#[case] tuple: &str) {
        let mut r = unions();
        r.register_tuple("Pair", &fields(&[("a", "number")]), Span::DUMMY)
            .unwrap();
        r.register_alias("PairAlias", "Pair", Span::DUMMY).unwrap();
        assert_err!(
            r.register_union("U", &["B".into(), tuple.into()], Span::DUMMY),
            ParseError::UnionOfTuple { name, member, .. } if name == "U" && member == tuple
        );
    }

    /// The variants `names`, each without fields and at no source location.
    fn variants(names: &[&str]) -> Vec<AdtVariant> {
        let variant = |name: &&str| AdtVariant {
            name: name.to_string(),
            fields: Vec::new(),
            span: Span::DUMMY,
        };
        names.iter().map(variant).collect()
    }

    /// The type is found by its name in any case, and keeps the spelling
    /// it was declared with.
    #[test]
    fn an_adt_lowers_to_itself_under_its_name_as_written() {
        let mut r = TypeRegistry::new();
        let id = r
            .register_adt("Sign", &variants(&["Neg", "Pos"]), Span::DUMMY)
            .unwrap();
        assert_eq!(r.lookup("sign"), Some(id));
        let sign = AdtType::fieldless("Sign", &["Neg", "Pos"]);
        assert_eq!(r.root_primitive(id), sign.data_type());
    }

    /// The order is that of the names, whichever type registers first.
    #[test]
    fn adts_are_listed_once_each_in_the_order_of_their_names() {
        let mut r = TypeRegistry::new();
        r.register_adt("Sign", &variants(&["Neg", "Pos"]), Span::DUMMY)
            .unwrap();
        r.register_subtype("Id", "number", Span::DUMMY).unwrap();
        r.register_adt("Parity", &variants(&["Even", "Odd"]), Span::DUMMY)
            .unwrap();
        r.register_alias("Signum", "Sign", Span::DUMMY).unwrap();
        let declared = r.adts().values();
        let names: Vec<&str> = declared.map(|adt| adt.name()).collect();
        assert_eq!(names, ["Parity", "Sign"]);
    }

    #[test]
    fn each_variant_resolves_to_the_adt_that_declares_it() {
        let mut r = TypeRegistry::new();
        r.register_adt("Parity", &variants(&["Even", "Odd"]), Span::DUMMY)
            .unwrap();
        r.register_adt("Sign", &variants(&["Neg", "Pos"]), Span::DUMMY)
            .unwrap();
        let parity = AdtType::fieldless("Parity", &["Even", "Odd"]);
        let sign = AdtType::fieldless("Sign", &["Neg", "Pos"]);
        assert_eq!(r.variant_adt("Odd").as_deref(), Some(&parity));
        assert_eq!(r.variant_adt("Neg").as_deref(), Some(&sign));
        assert_eq!(r.variant_adt("Pos").as_deref(), Some(&sign));
    }

    /// A variant is spelled exactly as declared, unlike a type's name.
    #[rstest]
    #[case::undeclared("Zer")]
    #[case::other_case("neg")]
    #[case::the_types_name("Sign")]
    fn a_name_no_adt_declares_is_no_variant(#[case] name: &str) {
        let mut r = TypeRegistry::new();
        r.register_adt("Sign", &variants(&["Neg", "Pos"]), Span::DUMMY)
            .unwrap();
        assert_eq!(r.variant_adt(name), None);
    }

    // Cases: variants of a type registered after `Sign = Neg {} | Pos {}`,
    // the variant that repeats.
    #[rstest]
    #[case::in_another_type(&["Even", "Pos"], "Pos")]
    #[case::in_one_type(&["Even", "Even"], "Even")]
    fn a_variant_declared_twice_is_rejected(#[case] later: &[&str], #[case] repeated: &str) {
        let mut r = TypeRegistry::new();
        r.register_adt("Sign", &variants(&["Neg", "Pos"]), Span::DUMMY)
            .unwrap();
        assert_err!(
            r.register_adt("Parity", &variants(later), Span::DUMMY),
            ParseError::DuplicateVariant { variant, .. } if variant == repeated
        );
    }

    /// The registry with `Named = Only {} | <variant> {}` registered, or
    /// the error of registering it.
    fn with_variant(variant: &str) -> Result<TypeRegistry, ParseError> {
        let mut r = TypeRegistry::new();
        r.register_adt("Named", &variants(&["Only", variant]), Span::DUMMY)?;
        Ok(r)
    }

    // Cases: name.
    #[rstest]
    #[case::keyword("type")]
    #[case::capitalized_keyword("Self")]
    #[case::keyword_of_the_2024_edition("gen")]
    #[case::primitive_type("str")]
    #[case::leading_underscore("_serde")]
    fn a_reserved_name_names_no_type_and_no_variant(#[case] reserved: &str) {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_adt(reserved, &variants(&["Only"]), Span::DUMMY),
            ParseError::ReservedAdtName { name, .. } if name == reserved
        );
        assert_err!(
            with_variant(reserved),
            ParseError::ReservedAdtName { name, .. } if name == reserved
        );
    }

    /// Only the exact word is reserved, and a word Rust reads as a keyword
    /// in some positions alone is free, as is a `_` past the first letter.
    #[rstest]
    #[case::another_case_of_a_keyword("Type")]
    #[case::another_case_of_a_primitive("Str")]
    #[case::keyword_as_a_prefix("selfish")]
    #[case::contextual_keyword("union")]
    #[case::underscore_past_the_first_letter("a_serde")]
    fn a_name_close_to_a_reserved_one_is_free(#[case] name: &str) {
        with_variant(name).unwrap();
    }

    #[test]
    fn a_subtype_of_an_adt_is_rejected() {
        let mut r = TypeRegistry::new();
        r.register_adt("Sign", &variants(&["Neg", "Pos"]), Span::DUMMY)
            .unwrap();
        assert_err!(
            r.register_subtype("Strict", "Sign", Span::DUMMY),
            ParseError::SubtypeOfAdt { name, parent, .. } if name == "Strict" && parent == "Sign"
        );
    }

    #[test]
    fn a_union_over_an_adt_is_rejected() {
        let mut r = TypeRegistry::new();
        r.register_adt("Sign", &variants(&["Neg", "Pos"]), Span::DUMMY)
            .unwrap();
        r.register_adt("Parity", &variants(&["Even", "Odd"]), Span::DUMMY)
            .unwrap();
        assert_err!(
            r.register_union("U", &["Sign".into(), "Parity".into()], Span::DUMMY),
            ParseError::UnionOfAdt { name, member, .. } if name == "U" && member == "Sign"
        );
    }

    #[test]
    fn union_members_of_different_primitives_are_rejected() {
        let mut r = unions();
        assert_err!(
            r.register_union("U", &["BC".into(), "Text".into()], Span::DUMMY),
            ParseError::UnionRootMismatch { name, root, member, member_root, .. }
                if name == "U" && root == "int32" && member == "Text" && member_root == "string"
        );
    }

    #[test]
    fn union_reusing_a_type_name_is_rejected() {
        let mut r = unions();
        assert_err!(
            r.register_union("bc", &["B".into(), "D".into()], Span::DUMMY),
            ParseError::DuplicateTypeDecl { name, .. } if name == "bc"
        );
    }

    /// The grammar gives a union two members or more, so one without any
    /// is a parser bug, not a user's mistake.
    #[test]
    fn union_without_members_is_an_internal_error() {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_union("U", &[], Span::DUMMY),
            ParseError::Internal(_)
        );
    }

    #[test]
    fn partial_eq_tells_unions_apart_by_the_types_they_hold() {
        let with_union = |members: [&str; 2]| {
            let mut r = unions();
            r.register_union("U", &members.map(String::from), Span::DUMMY)
                .unwrap();
            r
        };
        assert_eq!(with_union(["B", "C"]), with_union(["B", "C"]));
        assert_ne!(with_union(["B", "C"]), with_union(["B", "D"]));
        // A member union stands for the types it holds.
        assert_eq!(with_union(["BC", "D"]), with_union(["BCD", "B"]));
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
    fn variant_field_ids_are_the_types_its_fields_declare() {
        let mut r = TypeRegistry::new();
        let int32 = r.primitive_id(DataType::Int32).unwrap();
        let user_id = r.register_subtype("UserId", "number", Span::DUMMY).unwrap();
        let mut owner = variants(&["Nobody", "User"]);
        owner[1].fields = fields(&[("id", "UserId"), ("n", "number")]);
        r.register_adt("Owner", &owner, Span::DUMMY).unwrap();

        assert_eq!(
            r.variant_field_ids("User"),
            Some([user_id, int32].as_slice())
        );
        assert_eq!(r.variant_field_ids("Nobody"), Some([].as_slice()));
        assert_eq!(r.variant_field_ids("Nope"), None);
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

    /// A field lowers to the erased type of the type it names, wherever
    /// that type is declared.
    #[test]
    fn a_variant_field_lowers_to_the_erased_type_it_names() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type Wrap = W { inner: Val, id: Id }",
            ".type Val = Top {} | Cst { v: number, s: symbol }",
            ".type Id <: int64",
        ]))
        .unwrap();
        let val = r.root_primitive(r.lookup("Val").unwrap());
        let fields_of = |variant: &str| {
            let adt = r.variant_adt(variant).unwrap();
            adt.variant(variant).unwrap().fields().to_vec()
        };
        assert_eq!(fields_of("Top"), []);
        assert_eq!(fields_of("Cst"), [DataType::Int32, DataType::String]);
        assert_eq!(fields_of("W"), [val, DataType::Int64]);
    }

    /// The type registers as itself and its field reads as the type,
    /// under the name the type is declared by, whatever case the field
    /// writes it in.
    #[test]
    fn an_adt_with_a_field_of_its_own_type_is_recursive() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type List = Nil {} | Cons { head: number, tail: list }",
        ]))
        .unwrap();
        let list_id = r.lookup("List").unwrap();
        let list = r.root_primitive(list_id);
        let adt = r.variant_adt("Cons").unwrap();
        assert!(adt.is_recursive());
        let fields = adt.variant("Cons").unwrap().fields();
        assert_eq!(fields, [DataType::Int32, list]);
        assert!(!adt.recurs_in(&fields[0]));
        assert!(adt.recurs_in(&fields[1]));
        let int32 = r.primitive_id(DataType::Int32).unwrap();
        assert_eq!(
            r.variant_field_ids("Cons"),
            Some([int32, list_id].as_slice())
        );
    }

    /// Types that hold one another register together, at the place of
    /// the first: `Wrap`, written between them, holds a type of the cycle
    /// and is none of it.
    #[test]
    fn adts_that_hold_one_another_register_as_one_cycle() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type Even = Zero {} | SuccOdd { pred: Odd }",
            ".type Wrap = W { inner: Odd }",
            ".type Odd = SuccEven { pred: Even }",
        ]))
        .unwrap();
        let ids = ["Even", "Odd", "Wrap"].map(|name| r.lookup(name).unwrap());
        let first = PRIM_NAMES.len();
        assert_eq!(ids, [TypeId(first), TypeId(first + 1), TypeId(first + 2)]);

        let [even, odd, _wrap] = ids.map(|id| r.root_primitive(id));
        let adt_of = |variant: &str| r.variant_adt(variant).unwrap();
        let field_of =
            |variant: &str| adt_of(variant).variant(variant).unwrap().fields()[0].clone();
        assert_eq!(field_of("SuccOdd"), odd);
        assert_eq!(field_of("SuccEven"), even);
        assert_eq!(field_of("W"), odd);
        assert!(adt_of("SuccOdd").recurs_in(&odd));
        assert!(adt_of("SuccEven").recurs_in(&even));
        assert!(!adt_of("W").recurs_in(&odd));
        assert!(!adt_of("W").is_recursive());
    }

    /// Each type leads back to itself only through both others, and the
    /// cycle is found from its first declaration, not from the type the
    /// others are written after.
    #[test]
    fn three_adts_that_hold_one_another_in_a_ring_are_one_cycle() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type B = MkB { c: C }",
            ".type A = MkA { b: B } | Stop {}",
            ".type C = MkC { a: A }",
        ]))
        .unwrap();
        let ids = ["B", "A", "C"].map(|name| r.lookup(name).unwrap());
        let first = PRIM_NAMES.len();
        assert_eq!(ids, [TypeId(first), TypeId(first + 1), TypeId(first + 2)]);
        let recurs = |variant: &str| {
            let adt = r.variant_adt(variant).unwrap();
            adt.recurs_in(&adt.variant(variant).unwrap().fields()[0])
        };
        assert!(recurs("MkB"));
        assert!(recurs("MkA"));
        assert!(recurs("MkC"));
    }

    /// A cycle registers at the place of its first type, whatever leads
    /// to it from before that place. `Wrap` leads to the cycle at `Odd`,
    /// its last type, and the cycle is still at the place of `Even`,
    /// before `Mid`; `Wrap`, written first, is ready as soon as the cycle
    /// is. `Rest` is of the cycle of `List` and adds no type, so `Flag`
    /// keeps the place before `List`. `Outer` names `List` and nothing
    /// of the cycle names it, so it is no part of the cycle: `Wrap`,
    /// which holds it, waits for the place of `Outer`, after `Mid`.
    // Cases: sources, the types in the order they register.
    #[rstest]
    #[case::when_a_type_that_holds_it_is_written_first(
        &[
            ".type Wrap = W { inner: Odd }",
            ".type Even = Zero {} | SuccOdd { pred: Odd }",
            ".type Mid = M {}",
            ".type Odd = SuccEven { pred: Even }",
        ],
        &["Even", "Odd", "Wrap", "Mid"]
    )]
    #[case::when_an_alias_of_it_is_written_first(
        &[
            ".type Rest = List",
            ".type Flag <: number",
            ".type List = Nil {} | Cons { tail: Rest }",
        ],
        &["Flag", "List"]
    )]
    #[case::when_an_alias_outside_it_is_held_first(
        &[
            ".type Wrap = W { x: Outer }",
            ".type List = Nil {} | Cons { tail: Rest }",
            ".type Mid = M {}",
            ".type Outer = List",
            ".type Rest = List",
        ],
        &["List", "Mid", "Wrap"]
    )]
    fn a_cycle_registers_at_its_first_type(#[case] sources: &[&str], #[case] in_order: &[&str]) {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(sources)).unwrap();
        let ids: Vec<TypeId> = in_order
            .iter()
            .map(|name| r.lookup(name).unwrap())
            .collect();
        let first = PRIM_NAMES.len();
        let expected: Vec<TypeId> = (first..first + in_order.len()).map(TypeId).collect();
        assert_eq!(ids, expected);
    }

    /// `R` leads to `P` by itself and through `Q`: two ways to one type,
    /// along which no type leads back to itself.
    #[test]
    fn adts_that_hold_one_type_along_two_ways_are_no_cycle() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type R = MkR { p: P, q: Q }",
            ".type P = MkP {}",
            ".type Q = MkQ { p: P }",
        ]))
        .unwrap();
        let recursive = |variant: &str| r.variant_adt(variant).unwrap().is_recursive();
        assert!(!recursive("MkR"));
        assert!(!recursive("MkP"));
        assert!(!recursive("MkQ"));
    }

    /// Two cycles, the second holding a type of the first, are two: a
    /// type of the first holds none of the second.
    #[test]
    fn a_cycle_that_holds_another_is_not_one_with_it() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type Stmt = Skip {} | Seq { first: Stmt, then: Block } | Set { to: Expr }",
            ".type Block = Stmts { body: Stmt }",
            ".type Expr = Num { n: number } | Neg { e: Expr }",
        ]))
        .unwrap();
        let recurs = |variant: &str| {
            let adt = r.variant_adt(variant).unwrap();
            adt.recurs_in(&adt.variant(variant).unwrap().fields()[0])
        };
        assert!(!recurs("Set"));
        assert!(recurs("Neg"));
        assert!(recurs("Stmts"));
    }

    /// A type holds what an alias it names stands for, itself or another
    /// type, through one alias or a chain of them, wherever they are
    /// written and in whatever case an alias spells the type. The alias
    /// is a name for the type and no type of the cycle.
    // Cases: sources, for each alias a field names (the alias, the type it
    // stands for, the variant with the field), the types of the cycle.
    #[rstest]
    #[case::itself(&[".type A = X { b: B } | Y {}", ".type B = A"], &[("B", "A", "X")], &["A"])]
    #[case::itself_by_a_name_in_another_case(
        &[".type A = X { b: B } | Y {}", ".type B = a"],
        &[("B", "A", "X")],
        &["A"]
    )]
    #[case::itself_through_two_aliases(
        &[".type C = B", ".type A = X { b: C } | Y {}", ".type B = A"],
        &[("C", "A", "X")],
        &["A"]
    )]
    #[case::itself_through_either_of_two_aliases(
        &[".type A = X { b: B } | Z { c: C } | Y {}", ".type B = A", ".type C = A"],
        &[("B", "A", "X"), ("C", "A", "Z")],
        &["A"]
    )]
    #[case::another_type(
        &[".type A = X { b: C } | Y {}", ".type B = Z { a: A }", ".type C = B"],
        &[("C", "B", "X")],
        &["A", "B"]
    )]
    #[case::another_type_that_holds_it_through_an_alias_too(
        &[
            ".type A = X { b: ToB } | Y {}",
            ".type ToB = B",
            ".type B = Z { a: ToA }",
            ".type ToA = A",
        ],
        &[("ToB", "B", "X"), ("ToA", "A", "Z")],
        &["A", "B"]
    )]
    fn adts_that_hold_one_another_through_an_alias_are_one_cycle(
        #[case] sources: &[&str],
        #[case] aliases: &[(&str, &str, &str)],
        #[case] cycle: &[&str],
    ) {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(sources)).unwrap();
        for &(alias, stands_for, variant) in aliases {
            let stood_for = r.lookup(stands_for).unwrap();
            assert_eq!(r.lookup(alias), Some(stood_for));
            let held = DataType::Adt(Arc::from(stands_for));
            let holder = r.adts().values().find_map(|adt| adt.variant(variant));
            assert_eq!(holder.unwrap().fields(), [held]);
        }

        let recursive = r.adts().values().filter(|adt| adt.is_recursive());
        let names: Vec<&str> = recursive.map(|adt| adt.name()).collect();
        assert_eq!(names, cycle);
        for name in cycle {
            assert!(r.adts()["A"].recurs_in(&DataType::Adt(Arc::from(*name))));
        }
    }

    /// A variant is one name across the types of a cycle too.
    #[test]
    fn a_variant_declared_twice_in_a_cycle_is_rejected() {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_all(&decls(&[
                ".type Even = Zero {} | Succ { pred: Odd }",
                ".type Odd = Succ { pred: Even }",
            ])),
            ParseError::DuplicateVariant { variant, .. } if variant == "Succ"
        );
    }

    // Cases: field type.
    #[rstest]
    #[case::written_in_place("(a: number, b: number)")]
    #[case::by_name("Point")]
    fn a_variant_field_that_is_a_tuple_is_rejected(#[case] field_type: &str) {
        let mut r = TypeRegistry::new();
        let holder = format!(".type Shape = Dot {{ at: {field_type} }}");
        assert_err!(
            r.register_all(&decls(&[".type Point = (x: number, y: number)", &holder])),
            ParseError::AdtFieldTuple { variant, field, .. } if variant == "Dot" && field == "at"
        );
    }

    #[test]
    fn a_variant_field_of_an_undeclared_type_is_rejected() {
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_all(&decls(&[".type Val = Cst { v: Missing }"])),
            ParseError::AdtFieldUnknownType { variant, field, field_type, .. }
                if variant == "Cst" && field == "v" && field_type == "Missing"
        );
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

    /// A union's members are types it names, so it registers after them,
    /// one that is itself a union included.
    #[test]
    fn register_all_registers_a_union_after_its_members() {
        let mut r = TypeRegistry::new();
        r.register_all(&decls(&[
            ".type Place = Settlement | Camp",
            ".type Settlement = City | Town",
            ".type Camp <: symbol",
            ".type Town <: symbol",
            ".type City <: symbol",
        ]))
        .unwrap();
        let place = r.lookup("Place").unwrap();
        for member in ["City", "Town", "Camp", "Settlement"] {
            assert!(r.is_widening(r.lookup(member).unwrap(), place), "{member}");
        }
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
    /// declaration that only names one of them is not of the cycle. Of
    /// algebraic data types that hold one another, which are no cycle by
    /// themselves, the one that names a declaration outside them is
    /// reported: `B`, and not `A`, which does not mention `C`.
    // Cases: sources, index of the declaration reported, indices of the
    // others of its cycle.
    #[rstest]
    #[case::an_alias_of_itself(&[".type X = X"], 0, &[])]
    #[case::a_subtype_of_itself(&[".type X <: X"], 0, &[])]
    #[case::two_types(&[".type A <: B", ".type B = A"], 0, &[1])]
    #[case::two_aliases(&[".type A = B", ".type B = A"], 0, &[1])]
    #[case::two_tuples(&[".type A = (b: B)", ".type B = (a: A)"], 0, &[1])]
    #[case::three_types(&[".type A <: C", ".type B <: A", ".type C <: B"], 0, &[2, 1])]
    #[case::a_type_that_names_one_of_a_cycle(
        &[".type D <: A", ".type A <: B", ".type B <: A"],
        1,
        &[2]
    )]
    #[case::adts_that_hold_one_another_and_a_subtype_of_one(
        &[".type A = X { b: B } | Y {}", ".type B = Z { a: A, c: C }", ".type C <: B"],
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

    /// An alias has no row of its own, and the row its name leads to is
    /// its parent's: a second declaration of the alias's name repeats the
    /// alias, not the parent.
    // Cases: declarations, of which the second repeats the first.
    #[rstest]
    #[case::parent_written_last(&[".type A = B", ".type A <: number", ".type B <: number"])]
    #[case::parent_written_first(&[".type B <: number", ".type A = B", ".type A <: number"])]
    #[case::alias_of_a_built_in_type(&[".type A = number", ".type A = symbol"])]
    fn register_all_reports_a_repeated_alias_as_repeating_the_alias(#[case] sources: &[&str]) {
        let decls = decls(sources);
        let alias = decls.iter().position(|decl| decl.name() == "A").unwrap();
        let mut r = TypeRegistry::new();
        assert_err!(
            r.register_all(&decls),
            ParseError::DuplicateTypeDecl { span, prior, .. }
                if *span == decls[alias + 1].span() && *prior == decls[alias].span()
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
