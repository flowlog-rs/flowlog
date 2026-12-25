//! Builds ordered strata and derives their relation metadata.
//!
//! Rules are ordered through dependency components; a component with a
//! cycle becomes a recursive stratum.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;

use flowlog_common::SUBSECTION_BAR;
use flowlog_common::Span;
use flowlog_parser::AtomArg;
use flowlog_parser::FlowLogRule;
use flowlog_parser::Mutability;
use flowlog_parser::OutputSink;
use flowlog_parser::Predicate;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use flowlog_parser::Variable;
use itertools::Itertools;
use tracing::debug;
use tracing::info;
use tracing::warn;

use crate::planner::PlanError;
use crate::stratifier::dependency_graph::DependencyGraph;
use crate::stratifier::scc;

// =============================================================================
// Stratum
// =============================================================================

/// Rules evaluated together and the metadata needed to plan them.
#[derive(Debug, Clone)]
pub(crate) struct Stratum {
    /// Position in evaluation order, from 0.
    index: usize,

    /// The rules evaluated here, as global source-order rule IDs.
    rule_ids: Vec<usize>,

    /// Whether the rules run to a fixpoint: one of them reads a head of
    /// this stratum.
    is_recursive: bool,

    /// Heads a rule of this stratum reads, which feed back into its
    /// fixpoint. Sorted; empty unless `is_recursive`.
    recursive_relations: Vec<u64>,

    /// Heads kept after this stratum: a later stratum reads the head, or
    /// it is an `.output` or `.printsize` relation. Sorted.
    leave_relations: Vec<u64>,

    /// Heads a later stratum has more rules for, so this stratum leaves
    /// each with part of its rows. With `R(x) :- A(x).` here and
    /// `R(x) :- B(x).` in a later stratum, `R` is incomplete here and not
    /// there. Sorted.
    incomplete_relations: Vec<u64>,

    /// What the rules may read from outside the stratum: the EDBs and
    /// every relation an earlier stratum leaves.
    available_relations: HashSet<u64>,

    /// Mutability of each relation the rules read or produce (see
    /// [`Self::mutabilities`]).
    mutabilities: BTreeMap<u64, Mutability>,
}

impl Stratum {
    fn new(index: usize, rule_ids: Vec<usize>, is_recursive: bool) -> Self {
        Self {
            index,
            rule_ids,
            is_recursive,
            recursive_relations: Vec::new(),
            leave_relations: Vec::new(),
            incomplete_relations: Vec::new(),
            available_relations: HashSet::new(),
            mutabilities: BTreeMap::new(),
        }
    }

    /// Returns this stratum's position in evaluation order.
    #[must_use]
    pub(crate) fn index(&self) -> usize {
        self.index
    }

    /// Returns global source-order rule IDs evaluated as a unit.
    #[must_use]
    pub(crate) fn rule_ids(&self) -> &[usize] {
        &self.rule_ids
    }

    /// Returns `true` if this stratum is recursive.
    #[must_use]
    pub(crate) fn is_recursive(&self) -> bool {
        self.is_recursive
    }

    /// Returns the relations that feed back into this stratum's fixpoint.
    ///
    /// The fingerprints are sorted. The slice is empty for a non-recursive
    /// stratum.
    #[must_use]
    pub(crate) fn recursive_relations(&self) -> &[u64] {
        &self.recursive_relations
    }

    /// Returns sorted relation fingerprints retained after this stratum.
    ///
    /// A head is retained when a later stratum consumes it or it is an IDB
    /// output.
    #[must_use]
    pub(crate) fn leave_relations(&self) -> &[u64] {
        &self.leave_relations
    }

    /// Returns the sorted heads of this stratum that a later stratum has
    /// more rules for: this stratum leaves each with part of its rows.
    ///
    /// A recursive stratum has none: one of its rules reads each of its
    /// heads, and a rule runs after every rule deriving a relation it
    /// reads.
    #[must_use]
    pub(crate) fn incomplete_relations(&self) -> &[u64] {
        &self.incomplete_relations
    }

    /// Returns EDBs and retained relations from all preceding strata.
    #[must_use]
    pub(crate) fn available_relations(&self) -> &HashSet<u64> {
        &self.available_relations
    }

    /// Returns the mutability of every relation this stratum reads or
    /// produces, keyed by fingerprint.
    ///
    /// Every such relation has one value within the stratum. A relation it
    /// reads has its final value: a rule reading a relation runs after every
    /// rule producing it. A relation whose rules span strata may still have
    /// a different value in each stratum producing it: a later stratum
    /// includes what the earlier ones produced, so its value is never lower.
    #[must_use]
    pub(crate) fn mutabilities(&self) -> &BTreeMap<u64, Mutability> {
        &self.mutabilities
    }
}

// =============================================================================
// Stratifier
// =============================================================================

/// Ordered evaluation strata for a program.
///
/// Every rule ID in `strata` indexes `program`.
#[derive(Debug, Clone)]
pub(crate) struct Stratifier {
    program: Program,
    strata: Vec<Stratum>,
}

impl Stratifier {
    /// Returns the strata in evaluation order.
    #[must_use]
    pub(crate) fn strata(&self) -> &[Stratum] {
        &self.strata
    }

    /// Returns a program's strata in evaluation order.
    ///
    /// # Errors
    ///
    /// Returns [`PlanError::AggregateInRecursion`] when an aggregate reads a
    /// relation of its own recursion,
    /// [`PlanError::LatticeValueUseInRecursion`] when a rule uses a lattice
    /// value of its own recursion outside a lattice column of its head and
    /// a comparison,
    /// [`PlanError::ChoiceBesideLatticeInChangingRecursion`] when a choice
    /// and a lattice feed back into one recursion over append or mutable
    /// input, [`PlanError::LimitOnChangingOutput`] when an output with a
    /// `limit` is not static, and an internal [`PlanError`] when a rule
    /// reads a relation that has no mutability, which parsing and stratum
    /// order rule out.
    pub(crate) fn from_program(program: &Program) -> Result<Self, PlanError> {
        // A `.init` splices its instance's rules in at the position the
        // `.init` held, so a relation may be defined by a later instance than
        // the one referencing it. Stratifying the whole program as one SCC
        // problem makes instance order irrelevant, matching Souffle's global
        // stratification.
        let mut strata = Self::stratify(program.rules());

        // SCC traversal order is incidental; global rule IDs preserve source
        // order for downstream plans and diagnostics.
        for stratum in &mut strata {
            stratum.rule_ids.sort_unstable();
        }

        let mut instance = Self {
            program: program.clone(),
            strata,
        };

        instance.reject_aggregates_in_recursion()?;
        instance.build_stratum_metadata();
        instance.reject_lattice_value_uses_in_recursion()?;
        instance.assign_mutabilities()?;
        instance.reject_choices_beside_lattices_in_changing_recursion()?;
        instance.reject_limits_on_changing_outputs()?;

        debug!("\n{}", instance);
        info!(
            "Successfully stratified program: produced {} strata ({} recursive)",
            instance.strata.len(),
            instance.strata.iter().filter(|s| s.is_recursive).count()
        );

        Ok(instance)
    }

    /// Returns ordered strata for `rules`, whose indices are the global
    /// source-order rule IDs.
    fn stratify(rules: &[FlowLogRule]) -> Vec<Stratum> {
        if rules.is_empty() {
            return Vec::new();
        }

        let dep_graph = DependencyGraph::from_rules(rules);
        let components = scc::compute_sccs(&dep_graph);

        Self::warn_negation_edges(&dep_graph, rules, &components);

        scc::merge_strata(components, &dep_graph)
            .into_iter()
            .enumerate()
            .map(|(index, component)| {
                Stratum::new(
                    index,
                    component.rule_ids().to_vec(),
                    component.is_recursive(),
                )
            })
            .collect()
    }

    // --- Negation warnings ---

    /// Warns for negative dependency edges that close a recursive cycle.
    fn warn_negation_edges(
        dep_graph: &DependencyGraph,
        rules: &[FlowLogRule],
        components: &[scc::Component],
    ) {
        for &(src, dst) in dep_graph.negative_edges() {
            if !scc::is_recursive_edge(components, src, dst) {
                continue;
            }
            let source_rule = &rules[src];
            if src == dst {
                warn!(
                    "Negation in recursive stratum (rule {} negates itself): \
                     negation is not monotone; the fixpoint may never converge.\n  \
                     Rule {}: {}",
                    src, src, source_rule
                );
            } else {
                let target_rule = &rules[dst];
                warn!(
                    "Negation in recursive stratum (rule {} negates rule {}): \
                     negation is not monotone; the fixpoint may never converge.\n  \
                     Rule {}: {}\n  Rule {}: {}",
                    src, dst, src, source_rule, dst, target_rule
                );
            }
        }
    }

    // --- Aggregates in recursion ---

    /// Rejects an aggregate that reads a relation its own recursive stratum
    /// derives. Its input would change every round, retracting its earlier
    /// answers, so the loop has no fixpoint to settle on; only a lattice
    /// column may merge values across recursion. An aggregate over relations
    /// from earlier strata is fixed for the whole loop, so a recursive rule
    /// may hold one.
    fn reject_aggregates_in_recursion(&self) -> Result<(), PlanError> {
        let program_rules = self.program.rules();
        for stratum in self.strata.iter().filter(|stratum| stratum.is_recursive) {
            let heads: HashSet<u64> = stratum
                .rule_ids
                .iter()
                .map(|&rule_id| program_rules[rule_id].head().head_fingerprint())
                .collect();
            for &rule_id in &stratum.rule_ids {
                let rule = &program_rules[rule_id];
                for predicate in rule.rhs() {
                    let Predicate::Aggregate(aggregate) = predicate else {
                        continue;
                    };
                    if let Some(atom) = aggregate
                        .body_atoms()
                        .into_iter()
                        .find(|atom| heads.contains(&atom.fingerprint()))
                    {
                        return Err(PlanError::AggregateInRecursion {
                            relation: atom.raw_name().to_string(),
                            read_span: atom.span(),
                            rule_span: rule.span(),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    // --- Lattice values in recursion ---

    /// Rejects a rule that uses the lattice value of a relation its own
    /// recursive stratum derives anywhere but a lattice column of its head
    /// or a comparison. The value may still improve, and a static loop
    /// keeps what the rule derived from one a later round beats (issue #600).
    fn reject_lattice_value_uses_in_recursion(&self) -> Result<(), PlanError> {
        let program_rules = self.program.rules();
        let lattice_column = |fp: u64| {
            let (column, _) = self.program.relation_by_fingerprint(fp)?.lattice()?;
            Some(column)
        };
        let recursive_strata = self.strata.iter().filter(|stratum| stratum.is_recursive);
        for stratum in recursive_strata {
            for &rule_id in &stratum.rule_ids {
                let rule = &program_rules[rule_id];
                let head_lattice = lattice_column(rule.head().head_fingerprint());
                let predicates = rule.rhs().iter().enumerate();
                for (read_at, predicate) in predicates {
                    let Predicate::PositiveAtom(read) = predicate else {
                        continue;
                    };
                    let fp = read.fingerprint();
                    if !stratum.recursive_relations.contains(&fp) {
                        continue;
                    }
                    let Some(read_column) = lattice_column(fp) else {
                        continue;
                    };
                    let Some(AtomArg::Var(value)) = read.arguments().get(read_column) else {
                        continue;
                    };
                    let use_span =
                        lattice_value_use(rule, value, read_at, read_column, head_lattice);
                    if let Some(use_span) = use_span {
                        return Err(PlanError::LatticeValueUseInRecursion {
                            relation: read.raw_name().to_string(),
                            read_span: read.span(),
                            use_span,
                            rule_span: rule.span(),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    // --- Choices beside lattices in recursion ---

    /// Rejects a choice and a lattice that feed back into one recursion
    /// over append or mutable input. A choice there takes the least
    /// `(round, candidate)`, which is the batch choice only while its
    /// candidates grow from round to round; a mutable lattice retracts each
    /// value it improves on, and a rule reading the retracted value loses
    /// what it derived. A static loop runs as a batch run does, so it may
    /// hold both.
    fn reject_choices_beside_lattices_in_changing_recursion(&self) -> Result<(), PlanError> {
        let relations: HashMap<u64, &Relation> = self
            .program
            .relations()
            .iter()
            .map(|relation| (relation.fingerprint(), relation))
            .collect();
        for stratum in self.strata.iter().filter(|stratum| stratum.is_recursive) {
            let fed_back = || {
                stratum
                    .recursive_relations
                    .iter()
                    .filter_map(|fp| relations.get(fp).copied())
            };
            let Some(choice) = fed_back().find(|relation| {
                relation.choice_domain().is_some()
                    && stratum.mutabilities.get(&relation.fingerprint())
                        == Some(&Mutability::Mutable)
            }) else {
                continue;
            };
            if let Some(lattice) = fed_back().find(|relation| relation.lattice().is_some()) {
                return Err(PlanError::ChoiceBesideLatticeInChangingRecursion {
                    choice: choice.raw_name().to_string(),
                    choice_span: choice.span(),
                    lattice: lattice.raw_name().to_string(),
                    lattice_span: lattice.span(),
                });
            }
        }
        Ok(())
    }

    // --- Limits on changing outputs ---

    /// Rejects a `limit` on an output that is not static. A limit keeps the
    /// first rows of a whole relation, but after the first epoch an output
    /// writes only the rows that changed. A row that enters the first rows
    /// as one ahead of it is retracted, or leaves them as one ahead of it
    /// arrives, has not changed, so no epoch writes that it moved. A static
    /// output is written once, whole, so its limit holds.
    fn reject_limits_on_changing_outputs(&self) -> Result<(), PlanError> {
        let limited = self
            .program
            .relations()
            .iter()
            .filter(|relation| relation.output_sink().and_then(OutputSink::limit).is_some());
        for relation in limited {
            let mutability = self.final_mutability(relation);
            if !mutability.is_static() {
                return Err(PlanError::LimitOnChangingOutput {
                    relation: relation.raw_name().to_string(),
                    mutability,
                    span: relation.span(),
                });
            }
        }
        Ok(())
    }

    /// Returns the mutability `relation` ends with: its value in the last
    /// stratum that reads or produces it, or its input's when none does.
    /// That value is final, because a rule reading a relation runs after
    /// every rule producing it, and a later producer's value is never lower.
    fn final_mutability(&self, relation: &Relation) -> Mutability {
        let fp = relation.fingerprint();
        self.strata
            .iter()
            .rev()
            .find_map(|stratum| stratum.mutabilities.get(&fp))
            .copied()
            .unwrap_or_else(|| relation.input_mutability())
    }

    // --- Stratum metadata ---

    /// Derives recursive, leave, incomplete, and available relations for every
    /// stratum.
    fn build_stratum_metadata(&mut self) {
        let program = &self.program;
        let program_rules = program.rules();

        // Metadata vectors reach emitted code, so ordered input sets keep
        // output stable across processes.
        let idb_fp_set: HashSet<u64> = program
            .idbs()
            .into_iter()
            .map(|r| r.fingerprint())
            .collect();
        let mut later_union: HashSet<u64> = HashSet::new();
        let mut later_head_union: HashSet<u64> = HashSet::new();
        let mut later_body_atoms = Vec::with_capacity(self.strata.len());
        let mut later_heads = Vec::with_capacity(self.strata.len());
        for stratum in self.strata.iter().rev() {
            later_body_atoms.push(later_union.clone());
            later_heads.push(later_head_union.clone());
            let rules = stratum.rule_ids.iter().map(|&id| &program_rules[id]);
            later_union.extend(rules.clone().flat_map(body_atom_fps));
            later_head_union.extend(rules.map(|rule| rule.head().head_fingerprint()));
        }
        later_body_atoms.reverse();
        later_heads.reverse();

        let edb_fps = program.edb_fingerprints();
        let mut accumulated = HashSet::new();
        let later = later_body_atoms.into_iter().zip(later_heads);
        let strata = self.strata.iter_mut().zip(later);
        for (stratum, (later_body_atoms, later_heads)) in strata {
            let heads: BTreeSet<u64> = stratum
                .rule_ids
                .iter()
                .map(|&rule_id| program_rules[rule_id].head().head_fingerprint())
                .collect();
            let body_atoms: BTreeSet<u64> = stratum
                .rule_ids
                .iter()
                .flat_map(|&rule_id| body_atom_fps(&program_rules[rule_id]))
                .collect();

            if stratum.is_recursive {
                stratum.recursive_relations = heads.intersection(&body_atoms).copied().collect();
            }

            stratum.leave_relations = heads
                .iter()
                .filter(|fp| later_body_atoms.contains(fp) || idb_fp_set.contains(fp))
                .copied()
                .collect();
            stratum.incomplete_relations = heads
                .iter()
                .filter(|fp| later_heads.contains(fp))
                .copied()
                .collect();
            debug_assert!(
                !stratum.is_recursive || stratum.incomplete_relations.is_empty(),
                "a recursive stratum reads each of its heads, so every rule deriving one \
                 runs in it or before it, yet later strata derive {:?}",
                stratum.incomplete_relations
            );
            stratum.available_relations = accumulated.clone();
            stratum.available_relations.extend(&edb_fps);
            accumulated.extend(&stratum.leave_relations);
        }
    }

    /// Assigns each stratum's heads their mutability, in evaluation order so
    /// every body relation already has a value.
    ///
    /// An EDB has its declared mutability, static by default. A head takes
    /// the most mutable of its rules in the stratum, as [`body_mutability`]
    /// computes them, and of the value it already has from an `.input` or an
    /// earlier stratum. A lattice or choice relation merges the rows its
    /// rules derive with the rows it already has, so both its starting value
    /// and each rule's value pass through [`aggregate_mutability`] first.
    ///
    /// # Errors
    ///
    /// Returns an internal [`PlanError`] when a rule reads a relation that
    /// has no mutability yet.
    fn assign_mutabilities(&mut self) -> Result<(), PlanError> {
        let program_rules = self.program.rules();
        let merges: HashSet<u64> = self
            .program
            .relations()
            .iter()
            .filter(|relation| relation.lattice().is_some() || relation.choice_domain().is_some())
            .map(Relation::fingerprint)
            .collect();
        let merged = |fp: u64, value: Mutability| {
            if merges.contains(&fp) {
                aggregate_mutability(value)
            } else {
                value
            }
        };
        let mut latest: HashMap<u64, Mutability> = self
            .program
            .edbs()
            .into_iter()
            .map(|rel| (rel.fingerprint(), rel.input_mutability()))
            .collect();

        for stratum in &mut self.strata {
            // A head starts from the value it already has, from an `.input`
            // or an earlier stratum, and otherwise from static, the least; a
            // lattice relation starts from that value's aggregate.
            let mut heads: BTreeMap<u64, Mutability> = stratum
                .rule_ids
                .iter()
                .map(|&rule_id| {
                    let fp = program_rules[rule_id].head().head_fingerprint();
                    (fp, merged(fp, latest.get(&fp).copied().unwrap_or_default()))
                })
                .collect();

            // A recursive stratum reads its own heads, and a rule may read a
            // head that a later rule raises, so iterate to a fixpoint.
            // Values only rise and there are finitely many, so this
            // terminates; a non-recursive stratum settles in one pass.
            loop {
                let mut changed = false;
                for &rule_id in &stratum.rule_ids {
                    let rule = &program_rules[rule_id];
                    let found = body_mutability(rule.rhs(), &|fp| {
                        heads.get(&fp).or_else(|| latest.get(&fp)).copied()
                    })
                    .map_err(|fp| {
                        PlanError::internal(format!(
                            "rule {rule_id} reads relation 0x{fp:016x}, which has no \
                             mutability: prune makes every underived relation an EDB, \
                             and an earlier stratum produces every other one\n  {rule}"
                        ))
                    })?;
                    let head_fp = rule.head().head_fingerprint();
                    let found = merged(head_fp, found);
                    let head = heads.entry(head_fp).or_default();
                    if found > *head {
                        *head = found;
                        changed = true;
                    }
                }
                if !changed {
                    break;
                }
            }

            // Every head of an SCC reads, directly or not, every other, and
            // a mutable body relation makes a rule mutable whether it is
            // negated or not. So the fixpoint leaves the SCC one value.
            debug_assert!(
                !stratum.is_recursive || heads.values().all_equal(),
                "a recursive stratum's heads should share one mutability, found {heads:?}"
            );

            latest.extend(heads.iter().map(|(&fp, &value)| (fp, value)));

            // Every body relation a rule reads is a head here or already has
            // a value in `latest`, as `body_mutability` confirmed above, so
            // the lookup finds each one.
            let reads: Vec<(u64, Mutability)> = stratum
                .rule_ids
                .iter()
                .flat_map(|&rule_id| body_atom_fps(&program_rules[rule_id]))
                .filter_map(|fp| latest.get(&fp).map(|&value| (fp, value)))
                .collect();
            heads.extend(reads);
            stratum.mutabilities = heads;
        }
        Ok(())
    }
}

// --- Display ---

impl fmt::Display for Stratifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "\nStratum:")?;
        writeln!(f, "{SUBSECTION_BAR}")?;

        let fp2name: HashMap<u64, String> = self
            .program
            .relations()
            .iter()
            .map(|r| (r.fingerprint(), r.name().to_string()))
            .collect();
        let name_of = |fp: &u64| -> String {
            fp2name
                .get(fp)
                .cloned()
                .unwrap_or_else(|| format!("0x{:016x}", fp))
        };
        let fmt_fps = |fps: &[u64]| -> String {
            let mut names: Vec<String> = fps.iter().map(name_of).collect();
            names.sort();
            names.dedup();
            names.join(", ")
        };
        let rules = self.program.rules();

        for (idx, stratum) in self.strata.iter().enumerate() {
            let label = if stratum.is_recursive {
                "recursive"
            } else {
                "non-recursive"
            };
            let ids = stratum
                .rule_ids
                .iter()
                .sorted()
                .map(|r| r.to_string())
                .join(", ");
            writeln!(f, "#{} [{}] [{}]", idx + 1, label, ids)?;

            if stratum.is_recursive && !stratum.recursive_relations.is_empty() {
                writeln!(
                    f,
                    "  recursive: [{}]",
                    fmt_fps(&stratum.recursive_relations)
                )?;
            }
            writeln!(f, "  leave: [{}]", fmt_fps(&stratum.leave_relations))?;
            if !stratum.incomplete_relations.is_empty() {
                writeln!(
                    f,
                    "  incomplete: [{}]",
                    fmt_fps(&stratum.incomplete_relations)
                )?;
            }
            let mutabilities = stratum
                .mutabilities
                .iter()
                .map(|(fp, mutability)| format!("{}: {mutability}", name_of(fp)))
                .sorted()
                .join(", ");
            writeln!(f, "  mutability: [{mutabilities}]")?;

            for &rid in &stratum.rule_ids {
                if let Some(rule) = rules.get(rid) {
                    writeln!(f, "{rule}")?;
                } else {
                    writeln!(f, "<invalid rule #{rid}>")?;
                }
            }
            writeln!(f)?;
        }
        Ok(())
    }
}

/// Returns the mutability of a relation derived from others: `positive`
/// holds the mutabilities of the relations it reads, and `negated` those
/// of the relations it negates.
///
/// The derived relation is as mutable as the most mutable relation it
/// reads. Negating a relation that is not static makes it mutable, since a
/// growing filter retracts what was already derived.
pub(crate) fn derived_mutability(
    positive: impl IntoIterator<Item = Mutability>,
    negated: impl IntoIterator<Item = Mutability>,
) -> Mutability {
    let derived = positive
        .into_iter()
        .fold(Mutability::Static, Mutability::max);
    negated
        .into_iter()
        .fold(derived, |derived, filter| match filter {
            Mutability::Static => derived,
            Mutability::Append | Mutability::Mutable => Mutability::Mutable,
        })
}

/// Returns the mutability of an aggregate over a group whose rows have
/// mutability `input`. A group that only grows changes its answer, and the
/// old answer has to go, so an aggregate over append rows is mutable; a
/// static group's answer is final, and a mutable group's is already signed.
#[must_use]
pub fn aggregate_mutability(input: Mutability) -> Mutability {
    match input {
        Mutability::Static => Mutability::Static,
        Mutability::Append | Mutability::Mutable => Mutability::Mutable,
    }
}

/// Returns the mutability of the rows `predicates` derive:
/// [`derived_mutability`] over what they read, given `of`, the mutability of
/// each body relation. An aggregate reads like a positive atom of
/// [`aggregate_mutability`] over its own body.
///
/// # Errors
///
/// Returns the fingerprint of the first body relation `of` has no value
/// for.
fn body_mutability(
    predicates: &[Predicate],
    of: &impl Fn(u64) -> Option<Mutability>,
) -> Result<Mutability, u64> {
    let mut positive = Vec::new();
    let mut negated = Vec::new();
    for predicate in predicates {
        match predicate {
            Predicate::PositiveAtom(atom) => {
                let fp = atom.fingerprint();
                positive.push(of(fp).ok_or(fp)?);
            }
            Predicate::NegativeAtom(atom) => {
                let fp = atom.fingerprint();
                negated.push(of(fp).ok_or(fp)?);
            }
            Predicate::Compare(_) => {}
            Predicate::Aggregate(aggregate) => {
                positive.push(aggregate_mutability(body_mutability(aggregate.body(), of)?));
            }
        }
    }
    Ok(derived_mutability(positive, negated))
}

/// Returns where `rule` uses `value` outside the places it may go: column
/// `read_column` of body predicate `read_at`, which reads it, column
/// `head_lattice` of the head, and a comparison. The use is the head, or
/// the first atom, value hoisted out of one, aggregate, or assignment for a
/// negated atom of the body.
#[must_use]
fn lattice_value_use(
    rule: &FlowLogRule,
    value: &Variable,
    read_at: usize,
    read_column: usize,
    head_lattice: Option<usize>,
) -> Option<Span> {
    let head = rule.head();
    let mut head_columns = head.head_arguments().iter().enumerate();
    if head_columns.any(|(column, arg)| Some(column) != head_lattice && arg.vars().contains(&value))
    {
        return Some(head.span());
    }
    let bound = rule.bound_vars();
    let predicates = rule.rhs().iter().enumerate();
    for (at, predicate) in predicates {
        match predicate {
            Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => {
                let mut columns = atom.arguments().iter().enumerate();
                let uses_value = columns.any(|(column, arg)| {
                    (at, column) != (read_at, read_column)
                        && match arg {
                            AtomArg::Var(var) => var == value,
                            AtomArg::Pattern(pattern) => pattern.vars().contains(&value),
                            AtomArg::Const(_) | AtomArg::Placeholder => false,
                        }
                });
                if uses_value {
                    return Some(atom.span());
                }
            }
            // An aggregate's answer would carry the value on under another
            // name, so an aggregate may not mention it at all.
            Predicate::Aggregate(aggregate) => {
                if aggregate.vars().contains(value) {
                    return Some(aggregate.span());
                }
            }
            // A value hoisted out of an atom is still that atom's, and
            // substitution keeps an assignment only for a negated atom to
            // read its variable, so either puts the value it reads there.
            Predicate::Compare(comparison) => {
                let for_an_atom = comparison
                    .as_hoisted_value()
                    .or_else(|| comparison.as_assignment(|var| bound.contains(var)));
                if for_an_atom.is_some_and(|(_, assigned)| assigned.vars().contains(&value)) {
                    return Some(comparison.span());
                }
            }
        }
    }
    None
}

fn body_atom_fps(rule: &FlowLogRule) -> impl Iterator<Item = u64> + '_ {
    rule.body_atoms().into_iter().map(|atom| atom.fingerprint())
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;
    use rstest::rstest;
    use tracing_test::traced_test;

    use super::*;

    fn stratify(source: &str) -> Stratifier {
        Stratifier::from_program(&program(source)).expect("stratifies")
    }

    /// `name`'s mutability in the stratum that evaluates rule `rule_id`.
    fn mutability_at(s: &Stratifier, rule_id: usize, name: &str) -> Option<Mutability> {
        let fp = s
            .program
            .relations()
            .iter()
            .find(|rel| rel.name() == name)
            .expect("declared")
            .fingerprint();
        s.strata()
            .iter()
            .find(|stratum| stratum.rule_ids().contains(&rule_id))
            .expect("stratified")
            .mutabilities()
            .get(&fp)
            .copied()
    }

    /// Relations of every mutability, for the rules the mutability tests
    /// derive `Out` and the lattice `L` from.
    const MUTABILITY_DECLS: &str = "\
        .decl S(x: int32) static\n.input S\n\
        .decl T(x: int32)\n.input T\n\
        .decl A(x: int32) append\n.input A\n\
        .decl B(x: int32) append\n.input B\n\
        .decl M(x: int32) mutable\n.input M\n\
        .decl N(x: int32) mutable\n.input N\n\
        .decl L(x: int32, m: min<int32>)\n.output L\n\
        .decl Out(x: int32)\n.output Out\n";

    /// A rule is as mutable as its most mutable positive atom, and mutable
    /// when it negates anything that is not static. The four filter cases
    /// are the antijoin matrix: only a static source over a static filter
    /// stays static.
    #[rstest]
    #[case::static_input("Out(x) :- S(x).", Mutability::Static)]
    #[case::append_input("Out(x) :- A(x).", Mutability::Append)]
    #[case::mutable_input("Out(x) :- M(x).", Mutability::Mutable)]
    #[case::mixed_join("Out(x) :- S(x), M(x).", Mutability::Mutable)]
    #[case::static_append_join("Out(x) :- S(x), A(x).", Mutability::Append)]
    #[case::append_mutable_join("Out(x) :- A(x), M(x).", Mutability::Mutable)]
    #[case::static_filter("Out(x) :- S(x), !T(x).", Mutability::Static)]
    #[case::append_filter("Out(x) :- S(x), !A(x).", Mutability::Mutable)]
    #[case::mutable_filter("Out(x) :- S(x), !M(x).", Mutability::Mutable)]
    #[case::static_filter_over_append_source("Out(x) :- A(x), !T(x).", Mutability::Append)]
    #[case::append_filter_over_append_source("Out(x) :- A(x), !B(x).", Mutability::Mutable)]
    #[case::static_filter_over_mutable_source("Out(x) :- M(x), !T(x).", Mutability::Mutable)]
    #[case::mutable_filter_over_mutable_source("Out(x) :- M(x), !N(x).", Mutability::Mutable)]
    #[case::aggregate_over_static("Out(c) :- c = count : S(_).", Mutability::Static)]
    #[case::aggregate_over_append("Out(c) :- c = count : A(_).", Mutability::Mutable)]
    #[case::extreme_over_append("Out(m) :- m = min x : A(x).", Mutability::Mutable)]
    #[case::aggregate_over_mutable("Out(c) :- c = count : M(_).", Mutability::Mutable)]
    #[case::aggregate_beside_a_static_atom(
        "Out(x) :- S(x), c = count : A(_), c > x.",
        Mutability::Mutable
    )]
    fn body_mutability_follows_the_body(#[case] rule: &str, #[case] expected: Mutability) {
        let s = stratify(&format!("{MUTABILITY_DECLS}{rule}\n"));
        assert_eq!(mutability_at(&s, 0, "out"), Some(expected));
    }

    /// A lattice relation merges the rows its rules derive, so it answers
    /// at the value of an aggregate over them: static over static rows,
    /// mutable over any other.
    // Cases: rule, mutability.
    #[rstest]
    #[case::over_static("L(x, x) :- S(x).", Mutability::Static)]
    #[case::over_append("L(x, x) :- A(x).", Mutability::Mutable)]
    #[case::over_mutable("L(x, x) :- M(x).", Mutability::Mutable)]
    fn a_lattice_relation_answers_at_the_aggregates_value(
        #[case] rule: &str,
        #[case] expected: Mutability,
    ) {
        let s = stratify(&format!("{MUTABILITY_DECLS}{rule}\n"));
        assert_eq!(mutability_at(&s, 0, "l"), Some(expected));
    }

    /// A choice relation merges the rows its rules derive as a lattice
    /// relation does, so it answers at the same value.
    // Cases: rule, mutability.
    #[rstest]
    #[case::over_static("C(x, x) :- S(x).", Mutability::Static)]
    #[case::over_append("C(x, x) :- A(x).", Mutability::Mutable)]
    #[case::over_mutable("C(x, x) :- M(x).", Mutability::Mutable)]
    fn a_choice_relation_answers_at_the_aggregates_value(
        #[case] rule: &str,
        #[case] expected: Mutability,
    ) {
        let decl = ".decl C(x: int32, y: int32) choice-domain x\n.output C\n";
        let s = stratify(&format!("{MUTABILITY_DECLS}{decl}{rule}\n"));
        assert_eq!(mutability_at(&s, 0, "c"), Some(expected));
    }

    /// A lattice or choice relation with an `.input` merges the rows it
    /// loads with those its rules derive, so its input's mutability passes
    /// through the aggregate too: append input under static rules answers
    /// as mutable. A relation with neither a lattice column nor a choice
    /// domain only unions the two, so its append input stays append.
    // Cases: relation declaration, mutability.
    #[rstest]
    #[case::static_lattice("K(x: int32, y: min<int32>)", Mutability::Static)]
    #[case::append_lattice("K(x: int32, y: min<int32>) append", Mutability::Mutable)]
    #[case::mutable_lattice("K(x: int32, y: min<int32>) mutable", Mutability::Mutable)]
    #[case::append_choice("K(x: int32, y: int32) append choice-domain x", Mutability::Mutable)]
    #[case::append_union("K(x: int32, y: int32) append", Mutability::Append)]
    fn an_input_passes_through_the_aggregate_only_when_merged(
        #[case] declaration: &str,
        #[case] expected: Mutability,
    ) {
        let s = stratify(&format!(
            "{MUTABILITY_DECLS}.decl {declaration}\n.input K\n.output K\nK(x, x) :- S(x).\n"
        ));
        assert_eq!(mutability_at(&s, 0, "k"), Some(expected));
    }

    /// A negated IDB counts with the mutability its own stratum derived: a
    /// filter computed from a mutable input makes the antijoin mutable even
    /// though every relation this rule names directly is static or derived.
    #[test]
    fn negating_a_mutable_idb_makes_the_rule_mutable() {
        let src = "\
            .decl S(x: int32)\n.input S\n\
            .decl M(x: int32) mutable\n.input M\n\
            .decl F(x: int32)\n\
            .decl Out(x: int32)\n.output Out\n\
            F(x) :- M(x).\n\
            Out(x) :- S(x), !F(x).\n";
        let s = stratify(src);
        assert_eq!(mutability_at(&s, 0, "f"), Some(Mutability::Mutable));
        assert_eq!(mutability_at(&s, 1, "out"), Some(Mutability::Mutable));
    }

    /// A relation split across strata has a value in each: the partial
    /// result from a static input stays static, and the recursive stratum
    /// that completes it over a mutable input is mutable, for every
    /// relation in its SCC.
    #[test]
    fn split_relation_gets_a_mutability_per_stratum() {
        let src = "\
            .decl S(x: int32)\n.input S\n\
            .decl E(x: int32) mutable\n.input E\n\
            .decl A(x: int32)\n\
            .decl B(x: int32)\n.output B\n\
            A(x) :- B(x), E(x).\n\
            B(x) :- A(x).\n\
            B(x) :- S(x).\n";
        let s = stratify(src);
        assert_eq!(mutability_at(&s, 2, "b"), Some(Mutability::Static));
        assert_eq!(mutability_at(&s, 0, "a"), Some(Mutability::Mutable));
        assert_eq!(mutability_at(&s, 0, "b"), Some(Mutability::Mutable));
    }

    /// A body relation without a value is reported by its fingerprint.
    /// Parsing and stratum order keep this unreachable through
    /// `from_program`, so the helper is driven directly.
    #[test]
    fn body_mutability_reports_a_body_relation_without_a_value() {
        let program = program(
            ".decl S(x: int32)\n.input S\n.decl Out(x: int32)\n.output Out\nOut(x) :- S(x).\n",
        );
        let s_fp = program
            .relations()
            .iter()
            .find(|rel| rel.name() == "s")
            .expect("declared")
            .fingerprint();
        assert_eq!(
            body_mutability(program.rules()[0].rhs(), &|_| None),
            Err(s_fp)
        );
    }

    /// A stratum answers for every relation it reads or produces, with
    /// the final value of what it reads, and for nothing else.
    #[test]
    fn stratum_mutability_covers_what_it_reads_and_produces() {
        let src = "\
            .decl S(x: int32)\n.input S\n\
            .decl M(x: int32) mutable\n.input M\n\
            .decl F(x: int32)\n\
            .decl Out(x: int32)\n.output Out\n\
            F(x) :- M(x).\n\
            Out(x) :- S(x), !F(x).\n";
        let s = stratify(src);
        assert_eq!(mutability_at(&s, 1, "s"), Some(Mutability::Static));
        assert_eq!(mutability_at(&s, 1, "f"), Some(Mutability::Mutable));
        assert_eq!(mutability_at(&s, 1, "out"), Some(Mutability::Mutable));
        assert_eq!(mutability_at(&s, 0, "s"), None);
        assert_eq!(mutability_at(&s, 0, "out"), None);
    }

    /// A rule can read a head that a later rule in the same recursive
    /// stratum makes mutable, so one pass in rule order is not enough.
    #[test]
    fn recursive_stratum_iterates_until_every_head_settles() {
        let src = "\
            .decl S(x: int32)\n.input S\n\
            .decl E(x: int32) mutable\n.input E\n\
            .decl A(x: int32)\n\
            .decl B(x: int32)\n\
            .decl C(x: int32)\n.output C\n\
            C(x) :- B(x).\n\
            B(x) :- A(x).\n\
            A(x) :- C(x), E(x).\n\
            C(x) :- S(x).\n";
        let s = stratify(src);
        for name in ["a", "b", "c"] {
            assert_eq!(
                mutability_at(&s, 0, name),
                Some(Mutability::Mutable),
                "{name}"
            );
        }
    }

    /// An `.input` that a recursive rule also derives carries its declared
    /// mutability into the recursive stratum, whose static rules alone
    /// would leave it static.
    #[test]
    fn recursive_input_with_rules_carries_its_declared_mutability() {
        let src = "\
            .decl T(x: int32, y: int32) mutable\n.input T\n\
            .decl E(x: int32, y: int32)\n.input E\n\
            .output T\n\
            T(x, z) :- T(x, y), E(y, z).\n";
        let s = stratify(src);
        assert_eq!(mutability_at(&s, 0, "t"), Some(Mutability::Mutable));
    }

    /// A declared `static` covers only the relation's own input. Rules that
    /// read a mutable relation still make the relation mutable.
    #[test]
    fn static_input_with_mutable_rules_is_mutable() {
        let src = "\
            .decl H(x: int32) static\n.input H\n\
            .decl M(x: int32) mutable\n.input M\n\
            .output H\n\
            H(x) :- M(x).\n";
        let s = stratify(src);
        assert_eq!(mutability_at(&s, 0, "h"), Some(Mutability::Mutable));
    }

    /// A relation with both an `.input` and rules keeps its declared
    /// mutability even when its rules alone would be static.
    #[test]
    fn input_with_rules_carries_its_declared_mutability() {
        let src = "\
            .decl H(x: int32) mutable\n.input H\n\
            .decl S(x: int32)\n.input S\n\
            .output H\n\
            H(x) :- S(x).\n";
        let s = stratify(src);
        assert_eq!(mutability_at(&s, 0, "h"), Some(Mutability::Mutable));
    }

    /// Each `.init` splices its instance's rules in at the position the
    /// `.init` held, so instance `a` negating `b.Keep`, produced by a *later*
    /// instance, reads as a forward reference. Stratifying the whole rule
    /// list as one SCC problem makes instance order irrelevant, matching
    /// Souffle's global stratification.
    #[test]
    fn cross_instance_forward_reference_stratifies() {
        let src = "\
            .decl In(x: int32)\n\
            .input In(IO=\"file\", filename=\"In.csv\", delimiter=\",\")\n\
            .comp A {\n\
              .decl Out(x: int32)\n\
              Out(x) :- In(x), !b.Keep(x).\n\
            }\n\
            .comp B {\n\
              .decl Keep(x: int32)\n\
              Keep(x) :- In(x).\n\
            }\n\
            .init a = A\n\
            .init b = B\n\
            .output a.Out\n";
        stratify(src);
    }

    /// Negation on a back-edge inside a recursive SCC must warn.
    #[test]
    #[traced_test]
    fn warns_negation_through_recursion() {
        let src = "\
            .decl Edge(a: int32, b: int32)\n\
            .decl A(a: int32, b: int32)\n\
            .decl B(a: int32, b: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            A(x, y) :- Edge(x, y), !B(x, y).\n\
            B(x, y) :- A(x, y).\n\
            .output A\n\
            .output B\n";
        stratify(src);
        assert!(logs_contain("Negation in recursive stratum"));
    }

    /// A rule negating its own head is negation through recursion and
    /// must warn.
    #[test]
    #[traced_test]
    fn warns_self_negation() {
        let src = "\
            .decl Edge(a: int32, b: int32)\n\
            .decl A(a: int32, b: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            A(x, y) :- Edge(x, y), !A(x, y).\n\
            .output A\n";
        stratify(src);
        assert!(logs_contain("Negation in recursive stratum"));
    }

    /// Shared declarations for the aggregate-in-recursion tests: a graph,
    /// a recursive `Dist`, and a `Total` read after it.
    const AGGREGATE_DECLS: &str = "\
        .decl Edge(x: int32, y: int32, w: int32)\n\
        .decl Dist(x: int32, d: int32)\n\
        .decl Total(n: int32)\n\
        .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
        .output Dist\n\
        .output Total\n\
        Dist(x, 0) :- Edge(x, _, _).\n";

    /// An aggregate over its own recursion has no fixpoint, whatever the
    /// operator or the depth of nesting; the error names the relation it
    /// reads.
    // Cases: recursive rule.
    #[rstest]
    #[case("Dist(y, s) :- Dist(x, _), Edge(x, y, _), s = sum d : Dist(y, d).")]
    #[case("Dist(y, m) :- Dist(x, _), Edge(x, y, _), m = min d : Dist(y, d).")]
    #[case(
        "Dist(y, s) :- Dist(x, _), Edge(x, y, _), \
         s = sum c : { Edge(y, z, _), c = count : Dist(z, _) }."
    )]
    fn an_aggregate_over_its_own_recursion_is_rejected(#[case] rule: &str) {
        let program = program(&format!("{AGGREGATE_DECLS}{rule}\n"));
        let err = Stratifier::from_program(&program).expect_err("must be rejected");
        assert!(
            matches!(&err, PlanError::AggregateInRecursion { relation, .. } if relation == "Dist"),
            "{err:?}"
        );
    }

    /// Shared declarations for the lattice-value tests: a graph, the
    /// lattices `Near`, seeded at node 1, and `Cand`, and two relations
    /// without a lattice column.
    const LATTICE_VALUE_DECLS: &str = "\
        .decl Edge(x: int32, y: int32, w: int32)\n.input Edge\n\
        .decl Near(n: int32, d: min<int32>)\n.output Near\n\
        .decl Cand(n: int32, d: min<int32>)\n.output Cand\n\
        .decl Seen(n: int32, d: int32)\n.output Seen\n\
        .decl Reached(n: int32)\n.output Reached\n\
        Near(1, 0).\n";

    /// Inside its own recursion a lattice value goes into no column of the
    /// head but a lattice column, no atom of the body but the one that
    /// reads it, not even a lattice column or a computed pattern argument
    /// of one, no aggregate, and no negated atom by way of an assignment.
    /// The error names the lattice relation and points at the use.
    // Cases: the source the error points at as the use, rules.
    #[rstest]
    #[case::copied(
        "Seen(n, d)",
        "Seen(n, d) :- Near(n, d).\nNear(y, d + w) :- Seen(x, d), Edge(x, y, w)."
    )]
    #[case::copied_in_an_expression(
        "Seen(n, d + 1)",
        "Seen(n, d + 1) :- Near(n, d).\nNear(y, d) :- Seen(y, d)."
    )]
    #[case::copied_into_a_key_of_a_lattice("Near(d, 0)", "Near(d, 0) :- Near(_, d).")]
    #[case::joined("Edge(x, y, d)", "Near(y, d) :- Near(x, d), Edge(x, y, d).")]
    #[case::joined_with_another_lattice(
        "Cand(n, d)",
        "Reached(n) :- Near(n, d), Cand(n, d).\n\
         Near(y, d + w) :- Near(x, d), Edge(x, y, w), Reached(x)."
    )]
    #[case::joined_with_its_own_lattice(
        "Near(y, d)",
        "Near(y, d + 1) :- Near(x, d), Edge(x, y, _), Near(y, d)."
    )]
    #[case::negated(
        "Edge(d, _, _)",
        "Near(y, d) :- Near(x, d), Edge(x, y, _), !Edge(d, _, _)."
    )]
    #[case::assigned_then_negated(
        "t = d + 1",
        "Near(y, d) :- Near(x, d), Edge(x, y, _), t = d + 1, !Edge(t, _, _)."
    )]
    #[case::in_a_pattern(
        "Held($Cst(d))",
        ".type Val = Cst { v: int32 }\n.decl Held(v: Val)\nHeld($Cst(x)) :- Edge(x, _, _).\n\
         Near(y, d) :- Near(x, d), Edge(x, y, _), Held($Cst(d))."
    )]
    #[case::in_an_expression_in_a_pattern(
        "d + 0",
        ".type Val = Cst { v: int32 }\n.decl Held(v: Val)\nHeld($Cst(x)) :- Edge(x, _, _).\n\
         Near(y, d) :- Near(x, d), Edge(x, y, _), Held($Cst(d + 0))."
    )]
    #[case::in_a_cast_in_a_pattern(
        "as(d, int32)",
        ".type Val = Cst { v: int32 }\n.decl Held(v: Val)\nHeld($Cst(x)) :- Edge(x, _, _).\n\
         Near(y, d) :- Near(x, d), Edge(x, y, _), Held($Cst(as(d, int32)))."
    )]
    #[case::in_a_variant_under_a_negation(
        "$Cst(d)",
        ".type Val = Cst { v: int32 }\n.decl Held(v: Val)\nHeld($Cst(x)) :- Edge(x, _, _).\n\
         Near(y, d) :- Near(x, d), Edge(x, y, _), !Held($Cst(d))."
    )]
    #[case::aggregated(
        "count : Edge(d, _, _)",
        "Near(y, d + c) :- Near(x, d), Edge(x, y, _), c = count : Edge(d, _, _)."
    )]
    #[case::in_an_aggregates_target(
        "min (d + w) : Edge(y, _, w)",
        "Near(y, c) :- Near(x, d), Edge(x, y, _), c = min (d + w) : Edge(y, _, w)."
    )]
    #[case::in_an_aggregates_comparison(
        "count : { Edge(y, _, w), w < d }",
        "Near(y, d + c) :- Near(x, d), Edge(x, y, _), c = count : { Edge(y, _, w), w < d }."
    )]
    #[case::in_a_nested_aggregate(
        "sum m : { Edge(y, z, _), m = min (d + w) : Edge(z, _, w) }",
        "Near(y, d + c) :- Near(x, d), Edge(x, y, _), \
         c = sum m : { Edge(y, z, _), m = min (d + w) : Edge(z, _, w) }."
    )]
    fn a_lattice_value_outside_the_heads_lattice_or_a_comparison_is_rejected(
        #[case] expected_use: &str,
        #[case] rules: &str,
    ) {
        let source = format!("{LATTICE_VALUE_DECLS}{rules}\n");
        let err = Stratifier::from_program(&program(&source)).expect_err("must be rejected");
        let PlanError::LatticeValueUseInRecursion {
            relation, use_span, ..
        } = &err
        else {
            panic!("{err:?}");
        };
        assert_eq!(relation, "Near");
        assert_eq!(&source[use_span.range()], expected_use);
    }

    /// Inside its recursion a lattice value may go into a lattice column
    /// of the head or a comparison, an equality with a variable an atom
    /// binds included, or be ignored. A variable assigned from it stands
    /// for its expression and goes where the value may. An aggregate or an
    /// assignment that does not mention it is no use of it.
    // Cases: rules.
    #[rstest]
    #[case::into_its_own_lattice("Near(y, d + w) :- Near(x, d), Edge(x, y, w).")]
    #[case::into_another_lattice(
        "Cand(y, d + w) :- Near(x, d), Edge(x, y, w).\nNear(n, d) :- Cand(n, d)."
    )]
    #[case::assigned_into_its_own_lattice("Near(y, t) :- Near(x, d), Edge(x, y, _), t = d + 1.")]
    #[case::compared("Near(y, d + w) :- Near(x, d), Edge(x, y, w), d < 100.")]
    #[case::compared_with_a_column("Near(y, d) :- Near(x, d), Edge(x, y, t), t = d + 1.")]
    #[case::beside_an_aggregate(
        "Near(y, d + c) :- Near(x, d), Edge(x, y, _), c = count : Edge(y, _, _)."
    )]
    #[case::beside_an_assignment(
        "Near(y, d + w) :- Near(x, d), Edge(x, y, w), t = w + 1, !Edge(t, _, _)."
    )]
    #[case::ignored(
        "Reached(y) :- Near(y, _).\nNear(y, d + w) :- Near(x, d), Edge(x, y, w), Reached(x)."
    )]
    fn a_lattice_value_in_the_heads_lattice_or_a_comparison_is_accepted(#[case] rules: &str) {
        let program = program(&format!("{LATTICE_VALUE_DECLS}{rules}\n"));
        Stratifier::from_program(&program).expect("stratifies");
    }

    /// A stratum after the recursion reads the final value, so it may use
    /// it anywhere, in a rule of a recursion of its own included.
    // Cases: rules.
    #[rstest]
    #[case::copied("Near(y, d + w) :- Near(x, d), Edge(x, y, w).\nSeen(n, d) :- Near(n, d).")]
    #[case::copied_inside_a_later_recursion(
        "Near(y, d + w) :- Near(x, d), Edge(x, y, w).\n\
         Seen(n, d) :- Near(n, d).\nSeen(y, d) :- Seen(x, _), Edge(x, y, _), Near(y, d)."
    )]
    fn a_lattice_value_read_after_its_recursion_may_go_anywhere(#[case] rules: &str) {
        let program = program(&format!("{LATTICE_VALUE_DECLS}{rules}\n"));
        Stratifier::from_program(&program).expect("stratifies");
    }

    /// A spanning tree over edges of the given mutability: the choice keeps
    /// one parent per node.
    fn spanning_tree(mutability: &str) -> String {
        format!(
            ".decl Edge(x: int32, y: int32) {mutability}\n.input Edge\n\
             .decl Root(x: int32)\n.input Root\n\
             .decl T(x: int32, y: int32) choice-domain y\n.output T\n\
             T(x, x) :- Root(x).\n\
             T(x, y) :- T(_, x), Edge(x, y).\n"
        )
    }

    /// A choice may grow in a recursion over edges of any mutability. Over
    /// static edges it answers static; over append or mutable edges a later
    /// epoch can retract a candidate or add one of an earlier round, so the
    /// recursion answers mutable.
    // Cases: edge mutability, the recursion's mutability.
    #[rstest]
    #[case("static", Mutability::Static)]
    #[case("append", Mutability::Mutable)]
    #[case("mutable", Mutability::Mutable)]
    fn a_choice_may_grow_in_a_recursion_of_any_mutability(
        #[case] edges: &str,
        #[case] expected: Mutability,
    ) {
        let s = stratify(&spanning_tree(edges));
        assert_eq!(mutability_at(&s, 1, "t"), Some(expected));
    }

    /// A recursion where the choice `C` feeds the lattice `A` and reads
    /// back which keys it holds, over edges of the given mutability.
    fn choice_beside_lattice(mutability: &str) -> String {
        format!(
            ".decl E(k: int32, v: int32) {mutability}\n.input E\n\
             .decl A(k: int32, v: min<int32>)\n.output A\n\
             .decl C(k: int32, v: int32) choice-domain k\n.output C\n\
             A(k, v) :- E(k, v).\n\
             C(k, v) :- A(k, _), E(k, v).\n\
             A(k, 1) :- C(k, 10).\n"
        )
    }

    /// Over append or mutable input a lattice in the choice's recursion
    /// retracts values the choice's candidates were derived from, so the
    /// recursion is rejected.
    // Cases: edge mutability.
    #[rstest]
    #[case("append")]
    #[case("mutable")]
    fn a_choice_beside_a_lattice_over_changing_input_is_rejected(#[case] mutability: &str) {
        let program = program(&choice_beside_lattice(mutability));
        let err = Stratifier::from_program(&program).expect_err("must be rejected");
        assert!(
            matches!(
                &err,
                PlanError::ChoiceBesideLatticeInChangingRecursion { choice, lattice, .. }
                    if choice == "C" && lattice == "A"
            ),
            "{err:?}"
        );
    }

    /// A static loop runs as a batch run does, so a choice may share it
    /// with a lattice.
    #[test]
    fn a_choice_beside_a_lattice_over_static_input_is_accepted() {
        let s = stratify(&choice_beside_lattice("static"));
        assert_eq!(mutability_at(&s, 1, "c"), Some(Mutability::Static));
    }

    /// A choice made after a mutable recursion has finished reads a fixed
    /// input, so it is accepted.
    #[test]
    fn a_choice_over_a_finished_mutable_recursion_is_accepted() {
        let s = stratify(
            ".decl Edge(x: int32, y: int32) mutable\n.input Edge\n\
             .decl Reach(x: int32, y: int32)\n\
             .decl C(x: int32, y: int32) choice-domain x\n.output C\n\
             Reach(x, y) :- Edge(x, y).\n\
             Reach(x, z) :- Reach(x, y), Edge(y, z).\n\
             C(x, y) :- Reach(x, y).\n",
        );
        assert_eq!(mutability_at(&s, 2, "c"), Some(Mutability::Mutable));
    }

    /// Inputs of every mutability, and an `Out` written with a `limit`, for
    /// the rules the limit tests derive `Out` from.
    const LIMIT_DECLS: &str = "\
        .decl S(x: int32)\n.input S\n\
        .decl A(x: int32) append\n.input A\n\
        .decl M(x: int32) mutable\n.input M\n\
        .decl Out(x: int32)\n.output Out(order_by=\"x\", limit=\"1\")\n";

    /// An output that changes after the first epoch writes only its changes,
    /// which a limit cannot cut to the first rows, so the limit is rejected,
    /// with the mutability the output ends with.
    // Cases: rule deriving `Out`, its mutability.
    #[rstest]
    #[case::append_input("Out(x) :- A(x).", Mutability::Append)]
    #[case::mutable_input("Out(x) :- M(x).", Mutability::Mutable)]
    #[case::static_append_join("Out(x) :- S(x), A(x).", Mutability::Append)]
    #[case::append_filter("Out(x) :- S(x), !A(x).", Mutability::Mutable)]
    #[case::aggregate_over_append("Out(c) :- c = count : A(_).", Mutability::Mutable)]
    fn a_limit_on_a_changing_output_is_rejected(#[case] rule: &str, #[case] expected: Mutability) {
        let program = program(&format!("{LIMIT_DECLS}{rule}\n"));
        let err = Stratifier::from_program(&program).expect_err("must be rejected");
        assert!(
            matches!(
                &err,
                PlanError::LimitOnChangingOutput { relation, mutability, .. }
                    if relation == "Out" && *mutability == expected
            ),
            "{err:?}"
        );
    }

    /// A static output is written once, whole, so a limit on it holds even
    /// beside an output that changes.
    // Cases: rule deriving `Out`.
    #[rstest]
    #[case::static_input("Out(x) :- S(x).")]
    #[case::aggregate_over_static("Out(c) :- c = count : S(_).")]
    fn a_limit_on_a_static_output_is_accepted(#[case] rule: &str) {
        stratify(&format!(
            "{LIMIT_DECLS}{rule}\n\
             .decl Live(x: int32)\n.output Live\n\
             Live(x) :- A(x), M(x).\n"
        ));
    }

    /// An input written straight out changes as its input does, so a limit
    /// on it is rejected, whether a rule reads it or not.
    // Cases: rules.
    #[rstest]
    #[case::unread("")]
    #[case::read(".decl Copy(x: int32)\n.output Copy\nCopy(x) :- R(x).\n")]
    fn a_limit_on_a_changing_input_is_rejected(#[case] rules: &str) {
        let program = program(&format!(
            ".decl R(x: int32) append\n.input R\n.output R(order_by=\"x\", limit=\"1\")\n{rules}"
        ));
        let err = Stratifier::from_program(&program).expect_err("must be rejected");
        assert!(
            matches!(
                &err,
                PlanError::LimitOnChangingOutput { relation, mutability: Mutability::Append, .. }
                    if relation == "R"
            ),
            "{err:?}"
        );
    }

    /// A relation whose rules span strata ends with its value in the last
    /// one, so a limit on it is rejected though the stratum that starts it
    /// is static.
    #[test]
    fn a_limit_on_an_output_that_a_later_stratum_makes_mutable_is_rejected() {
        let program = program(
            ".decl S(x: int32)\n.input S\n\
             .decl E(x: int32) mutable\n.input E\n\
             .decl A(x: int32)\n\
             .decl B(x: int32)\n.output B(order_by=\"x\", limit=\"1\")\n\
             A(x) :- B(x), E(x).\n\
             B(x) :- A(x).\n\
             B(x) :- S(x).\n",
        );
        let err = Stratifier::from_program(&program).expect_err("must be rejected");
        assert!(
            matches!(
                &err,
                PlanError::LimitOnChangingOutput { relation, mutability: Mutability::Mutable, .. }
                    if relation == "B"
            ),
            "{err:?}"
        );
    }

    /// Sorting the rows that changed loses none of them, so an output that
    /// changes may still have an `order_by`.
    #[test]
    fn an_order_by_on_a_changing_output_is_accepted() {
        stratify(
            ".decl M(x: int32) mutable\n.input M\n\
             .decl Out(x: int32)\n.output Out(order_by=\"x\")\n\
             Out(x) :- M(x).\n",
        );
    }

    /// An aggregate over relations of earlier strata is fixed for the whole
    /// loop, so a recursive rule may hold one, nested or not.
    // Cases: recursive rule.
    #[rstest]
    #[case("Dist(y, d + n) :- Dist(x, d), Edge(x, y, _), n = count : Edge(y, _, _).")]
    #[case(
        "Dist(y, d + n) :- Dist(x, d), Edge(x, y, _), \
         n = sum c : { Edge(y, z, _), c = count : Edge(z, _, _) }."
    )]
    fn a_recursive_rule_may_aggregate_over_earlier_strata(#[case] rule: &str) {
        stratify(&format!("{AGGREGATE_DECLS}{rule}\n"));
    }

    /// An aggregate depends on what its body reads, so one over a recursive
    /// relation runs in a stratum after the recursion has finished.
    #[test]
    fn an_aggregate_runs_after_the_recursion_it_reads() {
        let s = stratify(&format!(
            "{AGGREGATE_DECLS}\
             Dist(y, d + w) :- Dist(x, d), Edge(x, y, w).\n\
             Total(n) :- n = count : Dist(_, _).\n"
        ));
        let stratum_of = |rule_id| {
            s.strata()
                .iter()
                .position(|stratum| stratum.rule_ids().contains(&rule_id))
                .expect("every rule has a stratum")
        };
        assert!(stratum_of(2) > stratum_of(1));
        assert!(!s.strata()[stratum_of(2)].is_recursive());
    }

    /// Rules that feed a recursive SCC, the SCC itself, and rules that read
    /// its results land in separate strata, ordered by dependency.
    #[test]
    fn recursive_scc_is_isolated_from_its_neighbors() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl A(x: int32)\n\
            .decl Reach(x: int32, y: int32)\n\
            .decl Out(x: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Out\n\
            .output Reach\n\
            A(x) :- Edge(x, y).\n\
            Reach(x, y) :- Edge(x, y).\n\
            Reach(x, z) :- Edge(x, y), Reach(y, z).\n\
            Out(x) :- A(x).\n";
        let s = stratify(src);
        assert!(s.strata().len() >= 3);
        assert_eq!(
            s.strata()
                .iter()
                .filter(|stratum| stratum.is_recursive())
                .count(),
            1
        );
    }

    /// Inline fact-only relations are EDBs and must be available to the very
    /// first stratum just like file-backed `.input` relations.
    #[test]
    fn inline_fact_relations_are_available_before_first_stratum() {
        let src = "\
            .decl Param(x: int32)\n\
            .decl Out(x: int32)\n\
            Param(1).\n\
            Out(x) :- Param(x).\n\
            .output Out\n";
        let program = program(src);
        let param_fp = program
            .relations()
            .iter()
            .find(|r| r.name() == "param")
            .expect("param relation missing")
            .fingerprint();

        let s = Stratifier::from_program(&program).expect("stratifies");
        let first = s.strata().first().expect("first stratum missing");

        assert!(
            first.available_relations().contains(&param_fp),
            "inline fact relation should be available before the first stratum"
        );
    }

    /// Every head that also appears as a body atom in the same stratum is a
    /// feedback relation. In this k-core-like cycle all three heads qualify.
    #[test]
    fn recursive_relations_capture_every_feedback_head() {
        let src = "\
            .decl edge(x: int32, y: int32)\n\
            .decl active_edge(x: int32, y: int32)\n\
            .decl degree(x: int32, d: int32)\n\
            .decl removed(x: int32)\n\
            .input edge(IO=\"file\", filename=\"edge.csv\", delimiter=\",\")\n\
            .output removed\n\
            active_edge(x, y) :- edge(x, y), !removed(x), !removed(y).\n\
            degree(x, y) :- active_edge(x, y).\n\
            removed(x) :- degree(x, d), d < 2.\n";
        let s = stratify(src);

        assert_eq!(s.strata().len(), 1);
        let stratum = s.strata().first().expect("recursive stratum missing");
        assert!(stratum.is_recursive());
        assert_eq!(
            stratum.recursive_relations().len(),
            3,
            "active_edge, degree, and removed all feed back"
        );
    }

    fn fp_of(program: &Program, name: &str) -> u64 {
        program
            .relations()
            .iter()
            .find(|r| r.name() == name)
            .unwrap_or_else(|| panic!("relation `{name}` missing"))
            .fingerprint()
    }

    /// Leave set for stratum N must contain a head relation consumed by any
    /// *later* stratum. If `later_body_atoms_per_stratum` accumulation breaks,
    /// intermediate relations get dropped and codegen silently loses data.
    #[test]
    fn leave_set_includes_relation_consumed_by_later_stratum() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl Mid(x: int32, y: int32)\n\
            .decl Out(x: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Out\n\
            Mid(x, y) :- Edge(x, y).\n\
            Out(x) :- Mid(x, y).\n";
        let program = program(src);
        let s = Stratifier::from_program(&program).expect("stratifies");

        let mid_fp = fp_of(&program, "mid");
        let first = s.strata().first().expect("first stratum missing");
        assert!(
            first.leave_relations().contains(&mid_fp),
            "mid should be retained for stratum 1 to consume"
        );
    }

    /// Leave set for the last stratum must contain any `.output` relation it
    /// heads, even with no later consumer. Guards the `idb_fp_set` branch of
    /// the leave-set computation; a bug there would drop outputs from the
    /// persisted set.
    #[test]
    fn leave_set_includes_idb_even_with_no_later_consumer() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl Final(x: int32, y: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Final\n\
            Final(x, y) :- Edge(x, y).\n";
        let program = program(src);
        let s = Stratifier::from_program(&program).expect("stratifies");

        let final_fp = fp_of(&program, "final");
        let last = s.strata().last().expect("last stratum missing");
        assert!(
            last.leave_relations().contains(&final_fp),
            "output relation must stay in leave set of its stratum"
        );
    }

    /// The last stratum's available set includes leaves from every predecessor.
    #[test]
    fn available_set_accumulates_leaves_across_strata() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl A(x: int32, y: int32)\n\
            .decl B(x: int32, y: int32)\n\
            .decl Out(x: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Out\n\
            A(x, y) :- Edge(x, y).\n\
            B(x, y) :- A(x, y).\n\
            Out(x) :- A(x, y), B(x, y).\n";
        let program = program(src);
        let s = Stratifier::from_program(&program).expect("stratifies");

        assert!(s.strata().len() >= 3, "expected at least 3 strata");
        let a_fp = fp_of(&program, "a");
        let b_fp = fp_of(&program, "b");
        let last = s.strata().last().expect("last stratum missing");
        let available = last.available_relations();
        assert!(
            available.contains(&a_fp),
            "A's leave from stratum 0 missing"
        );
        assert!(
            available.contains(&b_fp),
            "B's leave from stratum 1 missing"
        );
    }

    /// A program deriving `R` from an input and `Aux` from the same
    /// input, then running `later_rule`: one over `Aux` or over `R`
    /// itself puts `R`'s rules in two strata.
    fn rules_spanning_strata(later_rule: &str) -> String {
        format!(
            ".decl E(x: int32)\n.input E\n\
             .decl Aux(x: int32)\n\
             .decl R(x: int32)\n.output R\n\
             Aux(x) :- E(x).\n\
             R(x) :- E(x).\n\
             {later_rule}\n"
        )
    }

    /// A stratum leaves a head with part of its rows when a later stratum
    /// has more rules for it, whether that stratum loops or not; the last
    /// stratum deriving it leaves all of them.
    // Cases: the later rule for `R`.
    #[rstest]
    #[case::then_a_non_recursive_stratum("R(x) :- Aux(x).")]
    #[case::then_a_recursive_stratum("R(x) :- R(x), E(x).")]
    fn only_the_last_stratum_deriving_a_relation_leaves_all_of_it(#[case] later_rule: &str) {
        let program = program(&rules_spanning_strata(later_rule));
        let s = Stratifier::from_program(&program).expect("stratifies");
        let r_fp = fp_of(&program, "r");
        let incomplete: Vec<bool> = s
            .strata()
            .iter()
            .map(|stratum| stratum.incomplete_relations().contains(&r_fp))
            .collect();

        assert_eq!(incomplete, [true, false]);
    }

    /// The one stratum deriving a relation leaves all of it, and no
    /// stratum leaves part of an input that rules read but none derives.
    #[test]
    fn a_relation_derived_by_one_stratum_is_never_incomplete() {
        let s = stratify(&rules_spanning_strata(""));

        assert!(
            s.strata()
                .iter()
                .all(|stratum| stratum.incomplete_relations().is_empty())
        );
    }

    #[test]
    fn a_stratum_knows_its_position_in_evaluation_order() {
        let s = stratify(&rules_spanning_strata("R(x) :- R(x), E(x)."));
        let positions: Vec<usize> = s.strata().iter().map(Stratum::index).collect();

        assert_eq!(positions, [0, 1]);
    }

    /// Negation across *non-recursive* strata must not trigger the recursive-
    /// stratum negation warning. A regression that broadens the trigger would
    /// silently spam warnings on every cross-stratum `!B(...)` the user writes.
    #[test]
    #[traced_test]
    fn no_warn_on_non_recursive_negation() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl B(x: int32)\n\
            .decl A(x: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output A\n\
            B(x) :- Edge(x, y).\n\
            A(x) :- Edge(x, y), !B(x).\n";
        stratify(src);
        assert!(
            !logs_contain("Negation in recursive stratum"),
            "non-recursive negation should not fire the recursive-stratum warning"
        );
    }

    // --- Determinism (issue #231, byte-stable emission) ---

    /// The recursive and leave vectors order feedback variables and retained
    /// tuples in emitted code, so they are sorted by fingerprint at
    /// construction rather than following set-iteration order.
    #[test]
    fn stratum_metadata_vectors_are_sorted_by_fingerprint() {
        let src = "\
            .decl edge(x: int32, y: int32)\n\
            .decl active_edge(x: int32, y: int32)\n\
            .decl degree(x: int32, d: int32)\n\
            .decl removed(x: int32)\n\
            .input edge(IO=\"file\", filename=\"edge.csv\", delimiter=\",\")\n\
            .output removed\n\
            .output active_edge\n\
            .output degree\n\
            active_edge(x, y) :- edge(x, y), !removed(x), !removed(y).\n\
            degree(x, y) :- active_edge(x, y).\n\
            removed(x) :- degree(x, d), d < 2.\n";
        let s = stratify(src);
        let stratum = s.strata().first().expect("recursive stratum missing");
        assert!(stratum.recursive_relations().is_sorted());
        assert!(stratum.leave_relations().is_sorted());
    }

    /// The base rule forms its own stratum and the self-referential rule a
    /// recursive one after it.
    #[test]
    fn recursion_separates_the_base_rule_from_the_recursive_stratum() {
        let src = "\
            .decl Edge(x: int32, y: int32)\n\
            .decl Reach(x: int32, y: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Reach\n\
            Reach(x, y) :- Edge(x, y).\n\
            Reach(x, z) :- Edge(x, y), Reach(y, z).\n";
        let s = stratify(src);
        assert_eq!(s.strata().len(), 2);
        assert!(!s.strata()[0].is_recursive());
        assert!(s.strata()[1].is_recursive());
        assert_eq!(s.strata()[1].recursive_relations().len(), 1);
    }
}
