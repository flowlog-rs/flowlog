//! Collection types used during planning.
//!
//! A Collection models a relation of tuples represented by a key/value
//! layout of argument positions. Collections can be row-based (no keys) or
//! key/value-based. A fingerprint says which plan node a collection is;
//! a canonical form says what rows it holds.

use std::fmt;

use flowlog_common::compute_fp;
use flowlog_parser::Mutability;
use flowlog_parser::Relation;

use crate::catalog::AtomArgumentSignature;
use crate::planner::CanonicalForm;
use crate::planner::KeyValueLayout;
use crate::planner::TransformationArgument;

/// Represents a data collection with key-value structure.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct Collection {
    /// Identity of this collection in the plan graph, which readers name
    /// their inputs by. A relation's is its name's hash, and names all of
    /// its rows; inside the loop deriving it, the rows derived so far. A
    /// incomplete binding of a relation has one of its own (see
    /// [`Self::incomplete_from_input`]). Any other is its producing step's (see
    /// [`crate::planner::Transformation::content_fingerprint`]), so equal
    /// fingerprints mean the same step over the same inputs in the same
    /// shape, and nothing about rows: the same rows reached through
    /// another plan carry a different fingerprint.
    fingerprint: u64,

    /// Hierarchical name describing how this collection was built from EDBs
    /// (e.g. `join[y](reach, arc)` or `project[x](filter[x > 0](arc))`).
    /// Used for log/debug rendering. Empty for internal placeholders.
    name: String,

    /// Key and value argument signatures; the key is empty for a row-only
    /// collection.
    kv_layout: KeyValueLayout,

    /// The query this collection computes, independent of the plan that
    /// built it. Where the fingerprint says which node this is, the form
    /// says what rows it holds, so equal forms are what sharing acts on.
    canonical: CanonicalForm,

    /// How the rows change after the first epoch, determined by the
    /// relations `canonical` reads and negates.
    mutability: Mutability,
}

impl Collection {
    /// Returns all of `relation`'s rows in declared column order at
    /// `mutability`, under the relation's own fingerprint.
    #[must_use]
    pub(crate) fn from_relation(relation: &Relation, mutability: Mutability) -> Self {
        let canonical = CanonicalForm::relation(relation.name(), relation.arity());
        Self::new(
            relation.fingerprint(),
            relation.name().to_string(),
            KeyValueLayout::new(Vec::new(), canonical.value().to_vec()),
            canonical,
            mutability,
        )
    }

    /// Returns the rows the input `relation` is loaded with, when rules add
    /// more: an incomplete binding of `relation`.
    ///
    /// A relation is bound once by its loading and once by each stratum
    /// with rules for it. Every binding but the last holds part of its rows
    /// and is an incomplete binding: it has a fingerprint and a name of its
    /// own, and is the relation's in everything else. Rules read the
    /// relation's fingerprint, which names all of its rows; an incomplete
    /// binding is read only as the seed of the next binding.
    #[must_use]
    pub(crate) fn incomplete_from_input(relation: &Relation, mutability: Mutability) -> Self {
        Self {
            fingerprint: compute_fp(("input_binding", relation.fingerprint())),
            name: format!("{}@input", relation.name()),
            ..Self::from_relation(relation, mutability)
        }
    }

    /// Returns the rows the stratum at position `stratum` leaves
    /// `relation` with, in declared column order at `mutability`, where a
    /// later stratum's rules add to them: an incomplete binding, as
    /// [`Self::incomplete_from_input`] describes, with a fingerprint of its
    /// own for each stratum.
    #[must_use]
    pub(crate) fn incomplete_from_stratum(
        relation: &Relation,
        stratum: usize,
        mutability: Mutability,
    ) -> Self {
        Self {
            fingerprint: compute_fp(("stratum_binding", relation.fingerprint(), stratum)),
            name: format!("{}@{stratum}", relation.name()),
            ..Self::from_relation(relation, mutability)
        }
    }

    /// Creates a new collection with the given fingerprint, name, layout,
    /// canonical form, and the mutability that form determines.
    pub(crate) fn new(
        fingerprint: u64,
        name: String,
        kv_layout: KeyValueLayout,
        canonical: CanonicalForm,
        mutability: Mutability,
    ) -> Self {
        Self {
            fingerprint,
            name,
            kv_layout,
            canonical,
            mutability,
        }
    }

    /// Returns the arity as (key_count, value_count).
    #[inline]
    pub fn arity(&self) -> (usize, usize) {
        (self.kv_layout.key().len(), self.kv_layout.value().len())
    }

    /// Returns `true` if this collection has only keys (no values).
    pub fn is_k_only(&self) -> bool {
        self.kv_layout.value().is_empty()
    }

    /// Returns the collection fingerprint.
    pub fn fingerprint(&self) -> u64 {
        self.fingerprint
    }

    /// Returns the query this collection computes.
    pub(crate) fn canonical(&self) -> &CanonicalForm {
        &self.canonical
    }

    /// Returns which argument positions the key and value slots hold.
    #[must_use]
    pub(crate) fn kv_layout(&self) -> &KeyValueLayout {
        &self.kv_layout
    }

    /// This collection under `fingerprint`, otherwise unchanged.
    #[must_use]
    pub(crate) fn renamed(&self, fingerprint: u64) -> Self {
        Self {
            fingerprint,
            ..self.clone()
        }
    }

    /// Returns how this collection's rows change after the first epoch.
    #[must_use]
    pub fn mutability(&self) -> Mutability {
        self.mutability
    }

    /// Where each of a relation's `arity` declared columns is held in this
    /// collection, which holds that relation's columns: at a column's
    /// declared position, its key or value slot as `KV((is_key, index))`.
    ///
    /// Returns `None` if a held position is not a plain column
    /// of the relation, or the collection does not hold each declared
    /// column exactly once.
    #[must_use]
    pub fn relation_layout(&self, arity: usize) -> Option<Vec<TransformationArgument>> {
        let (key_count, value_count) = self.arity();
        if arity != key_count + value_count {
            return None;
        }
        let mut slots: Vec<Option<TransformationArgument>> = vec![None; arity];
        let key = self.kv_layout.key().iter().enumerate();
        let value = self.kv_layout.value().iter().enumerate();
        let held = key
            .map(|(index, position)| (true, index, position))
            .chain(value.map(|(index, position)| (false, index, position)));
        for (is_key, index, position) in held {
            let column = position
                .rest()
                .is_empty()
                .then(|| position.init().as_var_signature())
                .flatten()
                .map(AtomArgumentSignature::argument_id);
            let slot = column
                .and_then(|column| slots.get_mut(column))
                .filter(|slot| slot.is_none())?;
            *slot = Some(TransformationArgument::KV((is_key, index)));
        }
        slots.into_iter().collect()
    }

    /// This collection held as rows: the same columns, keys first, with no
    /// key, under the same fingerprint. The producer's step changes shape,
    /// so its fingerprint is stale until the step is hashed again.
    pub(crate) fn unkeyed(&self) -> Self {
        let layout = &self.kv_layout;
        Self {
            fingerprint: self.fingerprint,
            name: self.name.clone(),
            kv_layout: KeyValueLayout::new(
                Vec::new(),
                layout.key().iter().chain(layout.value()).cloned().collect(),
            ),
            canonical: self.canonical.unkeyed(),
            mutability: self.mutability,
        }
    }

    /// This collection holding `kv_layout`, whose columns `canonical` gives
    /// in the same order, otherwise unchanged. The fingerprint stays, so the
    /// producing step's is stale until that step is hashed again.
    #[must_use]
    pub(super) fn with_columns(&self, kv_layout: KeyValueLayout, canonical: CanonicalForm) -> Self {
        Self {
            kv_layout,
            canonical,
            ..self.clone()
        }
    }
}

impl fmt::Display for Collection {
    /// Canonical form: `<name> [0x{:016x}], key:(..), value:(..)`.
    /// When `name` is empty (internal placeholder), only the hex form appears.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.name.is_empty() {
            write!(f, "0x{:016x}, {}", self.fingerprint, self.kv_layout)
        } else {
            write!(
                f,
                "{} [0x{:016x}], {}",
                self.name, self.fingerprint, self.kv_layout
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use flowlog_parser::Constant;
    use flowlog_parser::DataType;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::catalog::ArithmeticPos;
    use crate::catalog::AtomSignature;
    use crate::catalog::FactorPos;

    /// Column `column` of the relation atom.
    fn column(column: usize) -> ArithmeticPos {
        ArithmeticPos::from_var_signature(AtomArgumentSignature::new(
            AtomSignature::new(true, 0),
            column,
        ))
    }

    /// A collection of relation `r` holding `key` then `value`.
    fn held(key: Vec<ArithmeticPos>, value: Vec<ArithmeticPos>) -> Collection {
        Collection::new(
            0,
            "r".to_string(),
            KeyValueLayout::new(key, value),
            CanonicalForm::relation("r", 3),
            Mutability::Static,
        )
    }

    fn kv(is_key: bool, index: usize) -> TransformationArgument {
        TransformationArgument::KV((is_key, index))
    }

    // Cases: held key, held value, where each declared column is held.
    #[rstest]
    #[case::declared_row(
        vec![],
        vec![column(0), column(1), column(2)],
        vec![kv(false, 0), kv(false, 1), kv(false, 2)]
    )]
    #[case::permuted_row(
        vec![],
        vec![column(2), column(0), column(1)],
        vec![kv(false, 1), kv(false, 2), kv(false, 0)]
    )]
    #[case::keyed(
        vec![column(1)],
        vec![column(2), column(0)],
        vec![kv(false, 1), kv(true, 0), kv(false, 0)]
    )]
    fn a_relation_layout_places_each_declared_column(
        #[case] key: Vec<ArithmeticPos>,
        #[case] value: Vec<ArithmeticPos>,
        #[case] expected: Vec<TransformationArgument>,
    ) {
        assert_eq!(held(key, value).relation_layout(3).unwrap(), expected);
    }

    #[test]
    fn a_relation_layout_rejects_an_arity_too_large_to_allocate() {
        let collection = held(vec![column(0)], vec![column(1), column(2)]);
        assert_eq!(collection.relation_layout(usize::MAX), None);
    }

    // Cases: held value that is not each of three columns once.
    #[rstest]
    #[case::repeated(vec![column(0), column(0), column(1)])]
    #[case::missing(vec![column(0), column(1)])]
    #[case::out_of_range(vec![column(0), column(1), column(3)])]
    #[case::constant(vec![
        column(0),
        column(1),
        ArithmeticPos::new(FactorPos::Const(Constant::new(DataType::Int32, "7")), Vec::new()),
    ])]
    fn a_relation_layout_rejects_a_collection_not_holding_each_column_once(
        #[case] value: Vec<ArithmeticPos>,
    ) {
        assert_eq!(held(Vec::new(), value).relation_layout(3), None);
    }

    /// All of a relation's rows, what it is loaded with, and what each
    /// stratum leaves it with are four collections.
    #[test]
    fn each_binding_of_a_relation_has_a_fingerprint_of_its_own() {
        let program = program(".decl R(a: int32)\n.input R\n.output R\n");
        let relation = &program.relations()[0];
        let bindings = [
            Collection::from_relation(relation, Mutability::Static),
            Collection::incomplete_from_input(relation, Mutability::Static),
            Collection::incomplete_from_stratum(relation, 0, Mutability::Static),
            Collection::incomplete_from_stratum(relation, 1, Mutability::Static),
        ];
        let fingerprints: HashSet<u64> = bindings.iter().map(Collection::fingerprint).collect();
        assert_eq!(fingerprints.len(), 4);
    }

    #[test]
    fn incomplete_bindings_of_two_relations_have_different_fingerprints() {
        let program = program(
            ".decl R(a: int32)\n.input R\n.output R\n\
             .decl S(a: int32)\n.input S\n.output S\n",
        );
        let [r, s] = program.relations() else {
            panic!("the program declares R and S");
        };
        assert_ne!(
            Collection::incomplete_from_input(r, Mutability::Static).fingerprint(),
            Collection::incomplete_from_input(s, Mutability::Static).fingerprint()
        );
        assert_ne!(
            Collection::incomplete_from_stratum(r, 0, Mutability::Static).fingerprint(),
            Collection::incomplete_from_stratum(s, 0, Mutability::Static).fingerprint()
        );
    }

    /// An incomplete binding differs from all of its relation's rows in its
    /// fingerprint and its name alone: its layout, its form, and its
    /// mutability are theirs.
    // Cases: whether the incomplete binding is what is loaded.
    #[rstest]
    #[case::loaded(true)]
    #[case::left_by_a_stratum(false)]
    fn an_incomplete_binding_is_shaped_as_all_of_its_relation_is(#[case] loaded: bool) {
        let program = program(".decl R(a: int32, b: int32)\n.input R\n.output R\n");
        let relation = &program.relations()[0];
        let whole = Collection::from_relation(relation, Mutability::Append);
        let incomplete = if loaded {
            Collection::incomplete_from_input(relation, Mutability::Append)
        } else {
            Collection::incomplete_from_stratum(relation, 0, Mutability::Append)
        };
        assert_eq!(
            (
                incomplete.kv_layout(),
                incomplete.canonical(),
                incomplete.mutability()
            ),
            (whole.kv_layout(), whole.canonical(), whole.mutability())
        );
    }

    /// A plan dump tells an incomplete binding from all of its relation's rows
    /// by its name, which says where the binding comes from.
    // Cases: whether the incomplete binding is what is loaded, its name.
    #[rstest]
    #[case::loaded(true, "r@input")]
    #[case::left_by_a_stratum(false, "r@3")]
    fn an_incomplete_binding_is_displayed_with_where_it_comes_from(
        #[case] loaded: bool,
        #[case] name: &str,
    ) {
        let program = program(".decl R(a: int32)\n.input R\n.output R\n");
        let relation = &program.relations()[0];
        let incomplete = if loaded {
            Collection::incomplete_from_input(relation, Mutability::Static)
        } else {
            Collection::incomplete_from_stratum(relation, 3, Mutability::Static)
        };
        let shown = incomplete.to_string();
        assert_eq!(shown.split(' ').next(), Some(name));
    }
}
