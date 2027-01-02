//! FlowLog program representation.
//!
//! A [`Program`] is the parser's output: everything needed to evaluate a
//! FlowLog Datalog program. Build one with [`parse_file`](crate::parse_file)
//! or [`parse_str`](crate::parse_str).
//!
//! | Component | Description |
//! |-----------|-------------|
//! | [`Relation`] declarations | Schema: name, attribute types, EDB/IDB role |
//! | Rules | Every rule, in source order |
//! | UDF declarations | External scalar functions (`.extern fn`) |
//! | Inline facts | Ground tuples written directly in source (`rel(1, 2).`) |

mod display;
mod fact;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

pub use fact::InlineFact;

use crate::ast::FlowLogRule;
use crate::declaration::ExternFn;
use crate::declaration::ExternSemilattice;
use crate::declaration::InputSource;
use crate::declaration::Mutability;
use crate::declaration::Relation;
use crate::types::AdtType;
use crate::types::TypeRegistry;
use crate::warning::ParseWarning;

// =============================================================================
// Program
// =============================================================================

/// A fully-parsed FlowLog program.
///
/// Construct one with [`parse_file`](crate::parse_file) or
/// [`parse_str`](crate::parse_str); there is deliberately no `Default`,
/// so parsing is the only way to build a `Program`, and the library
/// otherwise exposes it read-only.
#[derive(Debug, Clone)]
pub struct Program {
    /// All relation declarations (`.decl`), in source order.
    pub(crate) relations: Vec<Relation>,
    /// Every rule in source order, preserved exactly across included files.
    pub(crate) rules: Vec<FlowLogRule>,
    /// External scalar UDF declarations (`.extern fn`).
    pub(crate) udfs: Vec<ExternFn>,
    /// Semilattice declarations (`.extern semilattice`).
    pub(crate) semilattices: Vec<ExternSemilattice>,
    /// Inline ground facts, keyed by canonical relation name.
    pub(crate) facts: HashMap<String, Vec<InlineFact>>,
    /// Type declarations (aliases, subtypes, tuples). Compile-time only;
    /// not needed to evaluate the program.
    pub(crate) type_registry: TypeRegistry,
    /// See [`Self::warnings`].
    pub(crate) warnings: Vec<ParseWarning>,
}

impl PartialEq for Program {
    /// Equality of the programs themselves: what parsing warned about is
    /// not compared. A warning holds spans, which nothing else compared
    /// here does, so one source parsed twice stays equal to itself.
    fn eq(&self, other: &Self) -> bool {
        // Destructured so that a new field must be placed here.
        let Self {
            relations,
            rules,
            udfs,
            semilattices,
            facts,
            type_registry,
            warnings: _,
        } = self;
        *relations == other.relations
            && *rules == other.rules
            && *udfs == other.udfs
            && *semilattices == other.semilattices
            && *facts == other.facts
            && *type_registry == other.type_registry
    }
}

impl Eq for Program {}

// =============================================================================
// Public API
// =============================================================================

impl Program {
    // --- Relation declarations ---

    /// All relation declarations.
    #[must_use]
    #[inline]
    pub fn relations(&self) -> &[Relation] {
        &self.relations
    }

    /// Look up a declared relation by fingerprint, or `None` if none matches.
    ///
    /// Recovers a relation's original spelling ([`Relation::raw_name`]) from
    /// its canonical fingerprint. Linear scan; not for the data path.
    #[must_use]
    pub fn relation_by_fingerprint(&self, fp: u64) -> Option<&Relation> {
        self.relations.iter().find(|rel| rel.fingerprint() == fp)
    }

    /// Whether the relation of fingerprint `fp` has a semilattice column. A
    /// fingerprint of no relation has none.
    #[must_use]
    pub fn is_semilattice(&self, fp: u64) -> bool {
        self.relation_by_fingerprint(fp)
            .is_some_and(|rel| rel.semilattice().is_some())
    }

    // --- EDB inputs (file-backed `.input` + inline facts) ---

    /// EDB relations available before rule evaluation starts.
    ///
    /// This is the union of:
    /// - file-backed relations declared with `.input`
    /// - relations with inline ground facts such as `rel(1, 2).`
    ///
    /// A relation may belong to both subsets.
    #[must_use]
    pub fn edbs(&self) -> Vec<&Relation> {
        self.relations
            .iter()
            .filter(|rel| self.is_edb_relation(rel))
            .collect()
    }

    /// Returns each input relation loaded from a file at startup, with the
    /// file's name, in declaration order.
    pub fn file_inputs(&self) -> impl Iterator<Item = (&Relation, &str)> {
        self.edbs().into_iter().filter_map(|relation| {
            relation
                .input()
                .filter(|source| source.is_file_backed())
                .and_then(InputSource::filename)
                .map(|filename| (relation, filename))
        })
    }

    /// Returns `true` if some input relation is loaded from a file at
    /// startup.
    #[must_use]
    pub fn has_file_inputs(&self) -> bool {
        self.file_inputs().next().is_some()
    }

    /// Returns `true` if some relation is an input, loaded from a file or
    /// given inline facts ([`Self::edbs`]).
    #[must_use]
    pub fn has_inputs(&self) -> bool {
        self.relations.iter().any(|rel| self.is_edb_relation(rel))
    }

    /// Returns `true` if no relation is left. Pruning keeps only what an
    /// output needs, so after it a program whose every output was pruned
    /// is empty: it has nothing to compute.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.relations.is_empty()
    }

    /// Returns `true` if some relation has an `.output` directive.
    #[must_use]
    pub fn has_outputs(&self) -> bool {
        self.relations.iter().any(Relation::has_output)
    }

    /// Returns `true` if some EDB declares itself `append` or `mutable`,
    /// so the engine runs across epochs as inputs change; `false` if every
    /// input is static, so it runs once.
    #[must_use]
    pub fn is_incremental(&self) -> bool {
        self.edbs()
            .into_iter()
            .any(|rel| rel.input_mutability() != Mutability::Static)
    }

    /// Ordered EDB relation names (sorted lexicographically).
    #[must_use]
    pub fn edb_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .edbs()
            .iter()
            .map(|rel| rel.name().to_string())
            .collect();
        names.sort_unstable();
        names
    }

    /// Deduplicated EDB relation fingerprints.
    #[must_use]
    pub fn edb_fingerprints(&self) -> HashSet<u64> {
        self.edbs().iter().map(|rel| rel.fingerprint()).collect()
    }

    // --- IDB outputs (`.output` / `.printsize`) ---

    /// IDB relations (those annotated with `.output` or `.printsize`).
    ///
    /// Returned in declaration order.
    #[must_use]
    #[inline]
    pub fn idbs(&self) -> Vec<&Relation> {
        self.relations
            .iter()
            .filter(|rel| rel.is_output_printsize())
            .collect()
    }

    /// IDB relations annotated with `.output`, in declaration order.
    #[must_use]
    #[inline]
    pub fn output_idbs(&self) -> Vec<&Relation> {
        self.relations
            .iter()
            .filter(|rel| rel.has_output())
            .collect()
    }

    /// IDB relations annotated with `.printsize`, in declaration order.
    #[must_use]
    #[inline]
    pub fn printsize_idbs(&self) -> Vec<&Relation> {
        self.relations
            .iter()
            .filter(|rel| rel.printsize())
            .collect()
    }

    // --- Rules ---

    /// Returns every rule in source order.
    #[must_use]
    #[inline]
    pub fn rules(&self) -> &[FlowLogRule] {
        &self.rules
    }

    /// Mutable version of [`rules`](Self::rules). Owned so a stage can add
    /// or drop rules, not only rewrite them in place.
    #[inline]
    pub(crate) fn rules_mut(&mut self) -> &mut Vec<FlowLogRule> {
        &mut self.rules
    }

    /// Returns the rule with global source-order ID `rule_id`.
    #[must_use]
    #[inline]
    pub fn rule(&self, rule_id: usize) -> Option<&FlowLogRule> {
        self.rules.get(rule_id)
    }

    // --- Inline facts ---

    /// Inline facts (ground tuples), keyed by canonical relation name. A
    /// relation is a set, so each fact is listed once, by value: `R(1)`
    /// written twice, or as `R(1)` and `R(01)`, is one fact.
    #[must_use]
    #[inline]
    pub fn facts(&self) -> &HashMap<String, Vec<InlineFact>> {
        &self.facts
    }

    /// Mutable access to inline ground facts, for rewriting polymorphic
    /// literals to their concrete declared types.
    pub(crate) fn facts_mut(&mut self) -> &mut HashMap<String, Vec<InlineFact>> {
        &mut self.facts
    }

    /// Whether the named relation has any inline ground facts.
    #[must_use]
    #[inline]
    pub fn has_inline_facts(&self, relation_name: &str) -> bool {
        self.facts.contains_key(relation_name)
    }

    // --- Types ---

    /// Every algebraic data type the program declares, by its name as
    /// written, whether or not a relation holds it. A
    /// [`DataType::Adt`](crate::DataType::Adt) holds the name of one.
    #[must_use]
    #[inline]
    pub fn adts(&self) -> &BTreeMap<Arc<str>, Arc<AdtType>> {
        self.type_registry.adts()
    }

    // --- UDFs ---

    /// External UDF declarations.
    #[must_use]
    #[inline]
    pub fn udfs(&self) -> &[ExternFn] {
        &self.udfs
    }

    /// Semilattice declarations.
    #[must_use]
    #[inline]
    pub fn semilattices(&self) -> &[ExternSemilattice] {
        &self.semilattices
    }

    // --- Warnings ---

    /// What the pipeline warned about on the way to this program, in the
    /// order its stages found them. None of them stopped it.
    #[must_use]
    #[inline]
    pub fn warnings(&self) -> &[ParseWarning] {
        &self.warnings
    }

    // --- Internal ---

    #[inline]
    pub(crate) fn is_edb_relation(&self, rel: &Relation) -> bool {
        rel.has_input() || self.has_inline_facts(rel.name())
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::InputSource;
    use crate::Mutability;
    use crate::Relation;
    use crate::test_harness::assembled;
    use crate::test_harness::pruned;

    #[test]
    fn equality_ignores_warnings() {
        let program = pruned(
            "
            .decl Src(x: int32)
            .decl Unused(x: int32)
            Src(1).
            .output Src
            ",
        )
        .expect("valid program");
        assert!(!program.warnings().is_empty());
        let mut unwarned = program.clone();
        unwarned.warnings.clear();
        assert_eq!(program, unwarned);
    }

    #[test]
    fn rules_are_returned_in_source_order() {
        let program = assembled(
            "
            .decl a(x: number)
            .decl b(x: number)
            .output a
            a(X) :- b(X).
            a(2) :- b(2).
            a(1) :- b(1).
            ",
        )
        .expect("assembles");
        let rules = program.rules();
        assert_eq!(rules.len(), 3);
        assert!(rules[1].to_string().contains("2"));
    }

    /// A relation is a semilattice when one of its columns is declared one; a
    /// fingerprint of no relation is not.
    // Cases: relation looked up, expected.
    #[rstest]
    #[case::semilattice_relation(Some("dist"), true)]
    #[case::plain_relation(Some("edge"), false)]
    #[case::no_relation(None, false)]
    fn is_semilattice_follows_the_declared_column(
        #[case] relation: Option<&str>,
        #[case] expected: bool,
    ) {
        let program = assembled(
            "
            .decl edge(x: number, y: number)
            .decl dist(x: number, d: min<number>)
            .output dist
            dist(X, 0) :- edge(X, _).
            ",
        )
        .expect("assembles");
        let fp = relation.map_or(u64::MAX, |name| {
            program
                .relations()
                .iter()
                .find(|rel| rel.name() == name)
                .expect("declared")
                .fingerprint()
        });
        assert_eq!(program.is_semilattice(fp), expected);
    }

    #[test]
    fn rule_returns_none_for_out_of_bounds_id() {
        let program = assembled(
            "
            .decl a(x: number)
            .decl b(x: number)
            .output a
            a(X) :- b(X).
            ",
        )
        .expect("assembles");
        assert!(program.rule(1).is_none());
    }

    /// `edbs()` is the union of relations carrying an `.input` and relations
    /// carrying inline facts, and the two overlap. Neither holds a `put`-fed
    /// `IO="command"` source, which reads no file and declares no facts yet
    /// is available before evaluation all the same.
    #[test]
    fn edbs_unions_file_backed_inline_and_put_fed_relations() {
        let program = assembled(
            "
            .decl file_only(x: number)
            .decl fact_only(x: number)
            .decl cmd_only(x: number)
            .decl both(x: number)
            .decl out(x: number)
            .input file_only(IO=\"file\", filename=\"file_only.csv\", delimiter=\",\")
            .input both(IO=\"file\", filename=\"both.csv\", delimiter=\",\")
            .input cmd_only(IO=\"command\", delimiter=\",\")
            .output out

            fact_only(1).
            both(2).

            out(X) :- file_only(X).
            out(X) :- fact_only(X).
            out(X) :- cmd_only(X).
            out(X) :- both(X).
            ",
        )
        .expect("assembles");

        let names = |rels: Vec<&Relation>| {
            let mut v: Vec<String> = rels.iter().map(|r| r.name().to_string()).collect();
            v.sort_unstable();
            v
        };
        let file_backed: Vec<&Relation> = program
            .relations()
            .iter()
            .filter(|rel| rel.input().is_some_and(InputSource::is_file_backed))
            .collect();
        let inline_facts: Vec<&Relation> = program
            .relations()
            .iter()
            .filter(|rel| program.has_inline_facts(rel.name()))
            .collect();

        assert_eq!(
            names(program.edbs()),
            vec!["both", "cmd_only", "fact_only", "file_only"]
        );
        assert_eq!(names(file_backed), vec!["both", "file_only"]);
        assert_eq!(names(inline_facts), vec!["both", "fact_only"]);
    }

    /// A mutability on a `.decl` inside a `.comp` reaches the inlined relation.
    #[test]
    fn component_decl_carries_its_mutability() {
        let program = assembled(
            "
            .comp C {
                .decl E(x: number) mutable
                .input E
                .decl R(x: number)
                .output R
                R(x) :- E(x).
            }
            .init c = C
            ",
        )
        .expect("assembles");
        let edb = program
            .relations()
            .iter()
            .find(|rel| rel.raw_name() == "c.E")
            .expect("inlined");
        assert_eq!(edb.mutability(), Some(Mutability::Mutable));
    }

    /// The engine runs across epochs exactly when some input, fed by
    /// `.input` or by inline facts, declares itself append or mutable.
    #[rstest]
    #[case::no_input(".decl R(x: number) .output R R(1).", false)]
    #[case::static_input(".decl E(x: number) .input E .output E", false)]
    #[case::append_input(".decl E(x: number) append .input E .output E", true)]
    #[case::mutable_input(".decl E(x: number) mutable .input E .output E", true)]
    #[case::mutable_inline_facts(".decl E(x: number) mutable E(1). .output E", true)]
    fn is_incremental_follows_the_inputs(#[case] src: &str, #[case] expected: bool) {
        assert_eq!(
            assembled(src).expect("assembles").is_incremental(),
            expected
        );
    }

    /// An input is a relation loaded from a file or given inline facts; a
    /// relation only rules derive is none.
    // Cases: program, has inputs.
    #[rstest]
    #[case::file_input(".decl E(x: number) .input E .output E", true)]
    #[case::inline_facts(".decl R(x: number) .output R R(1).", true)]
    #[case::derived_only(".decl P(x: number) P(x) :- P(x). .output P", false)]
    fn has_inputs_counts_files_and_inline_facts(#[case] src: &str, #[case] expected: bool) {
        assert_eq!(assembled(src).expect("assembles").has_inputs(), expected);
    }

    /// A program is empty once pruning removed its every output, as it
    /// does an output nothing derives; an output a rule derives stays.
    // Cases: program, empty after pruning.
    #[rstest]
    #[case::every_output_pruned(".decl A(x: int32) .output A", true)]
    #[case::output_derived(".decl P(x: number) P(x) :- P(x). .output P", false)]
    fn a_program_is_empty_when_pruning_removed_every_output(
        #[case] src: &str,
        #[case] expected: bool,
    ) {
        assert_eq!(pruned(src).expect("prunes").is_empty(), expected);
    }

    /// Only an `.input` with a file behind it is a file input: inline
    /// facts and command-fed inputs are not.
    #[test]
    fn file_inputs_are_the_inputs_with_a_file() {
        let program = assembled(
            ".decl A(x: number) .input A(IO=\"file\", filename=\"a.csv\")
             .decl B(x: number) .input B(IO=\"command\")
             .decl C(x: number) C(1).
             .decl Out(x: number) .output Out
             Out(x) :- A(x). Out(x) :- B(x). Out(x) :- C(x).",
        )
        .expect("assembles");
        let names: Vec<(&str, &str)> = program
            .file_inputs()
            .map(|(relation, filename)| (relation.raw_name(), filename))
            .collect();
        assert_eq!(names, [("A", "a.csv")]);
    }
}
