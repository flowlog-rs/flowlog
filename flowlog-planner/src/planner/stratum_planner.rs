//! Stratum planner that plans a stratum (a group of rules).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::iter;
use std::mem;
use std::sync::Arc;

use flowlog_common::SECTION_BAR;
use flowlog_common::SUBSECTION_BAR;
use flowlog_parser::Atom;
use flowlog_parser::DataType;
use flowlog_parser::FlowLogRule;
use flowlog_parser::Mutability;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use flowlog_profiler::PlanGraph;
use flowlog_profiler::with_plan_graph;
use tracing::debug;
use tracing::trace;

use crate::catalog::Catalog;
use crate::optimizer::Optimizer;
use crate::planner::Collection;
use crate::planner::PlanError;
use crate::planner::RulePlanner;
use crate::planner::Transformation;
use crate::stratifier::Stratum;

mod binding;
mod dedup;
mod leaf;

pub use binding::RelationBinding;
pub use leaf::AttachedColumn;
pub use leaf::Attachment;
pub use leaf::LeafColumn;
pub use leaf::LeafJoin;

/// Each relation's rule head outputs, in concatenation order, while
/// sharing may still merge or replace them; they become its binding's
/// contributors once its seed is known.
type RuleHeadOutputs = BTreeMap<u64, Vec<Arc<Collection>>>;

/// Planned transformations and execution metadata for one stratum.
///
/// Work is shared across its rules, and with the preludes of the strata
/// before it, by canonical form: a collection equal to an earlier one is
/// that collection, and a join whose rows another collection already
/// holds becomes a map over it. Recursive plans separate work that runs
/// once from work repeated at each iteration, and every plan separates the
/// static work outside its loop from the rest.
#[derive(Debug, Default)]
pub struct StratumPlanner {
    /// One planner per rule; these own the raw transformation infos.
    rule_planners: Vec<RulePlanner>,

    /// Static leaf counts by relation and contributor position. Layout
    /// search preserves these positions even when it rewrites the head.
    leaf_counts: BTreeMap<(u64, usize), usize>,

    /// Whether the stratum is recursive.
    is_recursive: bool,

    /// Deduplicated transformations awaiting recursive partitioning.
    transformations: Vec<Transformation>,

    /// Transformations outside any loop whose output is static; computed
    /// once.
    non_recursive_static_transformations: Vec<Transformation>,

    /// Transformations outside any loop whose output is not static.
    non_recursive_non_static_transformations: Vec<Transformation>,

    /// Transformations that touch IDB inputs; re-run during recursion.
    recursive_transformations: Vec<Transformation>,

    /// The collections that enter recursion, each at the mutability it has
    /// outside the loop.
    recursion_enter_collections: Vec<Arc<Collection>>,

    /// The collections that feed back into the recursion: each feedback
    /// relation's binding's collapse.
    recursion_feedback_collections: Vec<Arc<Collection>>,

    /// The static collections that the non-static part reads, each once,
    /// in the order of its first reader.
    non_static_enter_collections: Vec<Arc<Collection>>,

    /// Fingerprints of the relations that leave the recursion: heads of
    /// this stratum, so each is bound in `relation_bindings`.
    recursion_leave_relations: Vec<u64>,

    /// Fingerprints of the relations a later stratum has more rules for,
    /// sorted: heads of this stratum, whose bindings in
    /// `relation_bindings` are incomplete.
    incomplete_relations: Vec<u64>,

    /// Each relation's binding. Keyed in fingerprint order, the order
    /// codegen emits the relations in.
    relation_bindings: BTreeMap<u64, RelationBinding>,

    /// Atom fingerprints unioned across every rule's rhs. Computed once at
    /// stratum construction so codegen can tell which transformation inputs
    /// are named atoms without re-walking the rule planners.
    atom_fps: HashSet<u64>,

    /// The mutability of every relation the stratum reads or produces,
    /// keyed by fingerprint.
    mutabilities: BTreeMap<u64, Mutability>,
}

impl StratumPlanner {
    /// Builds a stratum planner from a stratum, sharing work with
    /// `preludes`, the non-recursive transformations of the strata before
    /// it in order. `bound_relations` holds what its input or the strata
    /// before this one left of each relation: all of a relation the
    /// stratum's rules read, and of a relation the stratum binds, the
    /// incomplete binding that seeds its binding here.
    ///
    /// # Errors
    ///
    /// Returns errors from rule planning or sharing, including internal
    /// errors for inconsistent metadata or dependencies.
    pub(super) fn from_stratum(
        program: &Program,
        stratified: &Stratum,
        optimizer: &mut Optimizer,
        plan_graph: &mut Option<PlanGraph>,
        preludes: &[Transformation],
        declarations: &HashMap<u64, &Relation>,
        bound_relations: &HashMap<u64, Arc<Collection>>,
    ) -> Result<Self, PlanError> {
        let rules = program.rules();
        let stratum: Vec<FlowLogRule> = stratified
            .rule_ids()
            .iter()
            .map(|&rule_id| rules[rule_id].clone())
            .collect();
        let is_recursive = stratified.is_recursive();
        let mut catalogs = Vec::with_capacity(stratum.len());
        let mut rule_planners = Vec::with_capacity(stratum.len());
        let mut mutabilities = stratified.mutabilities().clone();
        let mut rule_head_outputs = RuleHeadOutputs::new();

        trace!("New Stratum");

        // Phase 1 plans each rule's body to one atom. A body that reads no
        // rows reads the unit instead, a static relation.
        for (i, rule) in stratum.iter().enumerate() {
            let rule = match rule.to_unit_reading() {
                Some(rule) => {
                    mutabilities.insert(Atom::unit_fingerprint(), Mutability::Static);
                    rule
                }
                None => rule.clone(),
            };
            let mut catalog = Catalog::from_rule(&rule, &BTreeSet::new())?;
            let mut planner = RulePlanner::new(rule, stratified.recursive_relations());
            planner.plan_body(&mut catalog, optimizer)?;
            planner.debug_assert_wired_by_content("plan_body");
            debug!(
                "rule[{i}] planned: {} transformations",
                planner.transformation_infos().len()
            );
            trace!("rule[{i}] planned:\n{catalog}");
            catalogs.push(catalog);
            rule_planners.push(planner);
        }

        // Phase 2 pushes folded original filters down the finished plans.
        for (planner, catalog) in rule_planners.iter_mut().zip(catalogs.iter()) {
            planner.pushdown(catalog)?;
            planner.debug_assert_wired_by_content("pushdown");
        }

        // Phase 3 combines transformations before final output alignment.
        // A relation the loop derives is static when its inputs are, yet
        // grows round by round, so no row in the loop sees all of it.
        let seekable: HashMap<u64, Vec<DataType>> = declarations
            .iter()
            .filter(|&(fp, _)| mutabilities.get(fp) == Some(&Mutability::Static))
            .filter(|&(fp, _)| !stratified.recursive_relations().contains(fp))
            .map(|(&fp, relation)| (fp, relation.data_type()))
            .collect();
        for (planner, catalog) in rule_planners.iter_mut().zip(catalogs.iter()) {
            planner.fuse(catalog.original_atom_fingerprints(), &seekable)?;
            planner.debug_assert_wired_by_content("fuse");
        }

        // Phase 4 aligns each final output with its rule head and row format.
        for (planner, catalog) in rule_planners.iter_mut().zip(catalogs.iter_mut()) {
            planner.post(catalog)?;
            planner.debug_assert_wired_by_content("post");
        }

        // Phase 5 materializes each rule's pipeline and derives every
        // collection's canonical form and mutability.
        for planner in rule_planners.iter_mut() {
            planner.materialize(&|fp| mutabilities.get(&fp).copied())?;
            Transformation::debug_assert_named_by_content(planner.transformations(), "materialize");
        }

        // Debug info for per-rule plan trees
        rule_planners.iter().for_each(|rp| {
            debug!("{}", rp);
        });

        // Phase 6 shares work across rules, and with earlier preludes, by
        // canonical form. Heads stay even when nothing in the stratum reads
        // them: codegen unions them into their relations.
        let atom_fps: HashSet<u64> = rule_planners
            .iter()
            .flat_map(RulePlanner::rhs_atom_fps)
            .collect();
        // Each rule's last transformation is its head; sharing rewrites the
        // bindings as it merges heads or serves one from another collection.
        let heads: Vec<Transformation> = rule_planners
            .iter()
            .map(|planner| {
                planner.transformations().last().cloned().ok_or_else(|| {
                    PlanError::internal(format!(
                        "rule {} has no head transformation after post and materialization",
                        planner.rule()
                    ))
                })
            })
            .collect::<Result<_, PlanError>>()?;
        for (catalog, head) in catalogs.iter().zip(&heads) {
            rule_head_outputs
                .entry(catalog.head_idb_fingerprint())
                .or_default()
                .push(Arc::clone(head.output()));
        }
        let mut stratum_planner = Self {
            rule_planners,
            is_recursive,
            recursion_leave_relations: stratified.leave_relations().to_vec(),
            incomplete_relations: stratified.incomplete_relations().to_vec(),
            atom_fps,
            mutabilities,
            ..Self::default()
        };
        stratum_planner.dedup_transformations(preludes, &mut rule_head_outputs)?;

        // Sharing can merge heads. Save the position of the surviving
        // contributor before layout search rewrites its columns.
        for ((rule, catalog), head) in stratum_planner
            .rule_planners
            .iter()
            .zip(&catalogs)
            .zip(&heads)
        {
            if rule.output_leaves > 0 {
                let relation = catalog.head_idb_fingerprint();
                let (index, _) = Self::standing_for(&rule_head_outputs, relation, head);
                stratum_planner
                    .leaf_counts
                    .insert((relation, index), rule.output_leaves);
            }
        }

        // Record the shared producers before phase 7 partitions them.
        with_plan_graph(plan_graph, |plan_graph| {
            for ((rule, catalog), head) in stratum.iter().zip(&catalogs).zip(&heads) {
                let (_, head) =
                    Self::standing_for(&rule_head_outputs, catalog.head_idb_fingerprint(), head);
                let plan = stratum_planner.producers_of(head, preludes);
                plan_graph.insert_rule(rule.to_string(), plan);
            }
        });

        // Phase 7 classifies each transformation by where it runs.
        stratum_planner.classify_transformations(is_recursive, &rule_head_outputs);

        // Phase 8 builds the bindings. A relation bound before is seeded
        // with what that binding left, an incomplete binding with a fingerprint
        // of its own, so a seed never shares one with what the stratum
        // binds.
        for (relation, contributors) in rule_head_outputs {
            let declaration = declarations.get(&relation).ok_or_else(|| {
                PlanError::internal(format!(
                    "relation binding 0x{relation:016x} has no declaration"
                ))
            })?;
            let seed = bound_relations.get(&relation).cloned();
            let binding = if stratified.incomplete_relations().contains(&relation) {
                RelationBinding::incomplete(declaration, stratified.index(), seed, contributors)
            } else {
                RelationBinding::new(declaration, seed, contributors)
            };
            stratum_planner.relation_bindings.insert(relation, binding);
        }
        for relation in stratified.recursive_relations() {
            if let Some(binding) = stratum_planner.relation_bindings.get(relation) {
                let collapse = Arc::clone(binding.collapse());
                stratum_planner
                    .recursion_feedback_collections
                    .push(collapse);
            }
        }

        // Phase 9 lists what enters the loop, then the static collections
        // the non-static part reads, after the transformations are
        // classified and the bindings built: both read both.
        if is_recursive {
            stratum_planner.build_recursion_enter_collections(
                stratified.available_relations(),
                preludes,
                bound_relations,
            );
        }
        stratum_planner.build_non_static_enter_collections();

        debug!("\n{}", stratum_planner);

        Ok(stratum_planner)
    }

    /// The preludes, then this stratum's own transformations: everything
    /// computed by the time this stratum's heads are, producers first.
    /// Complete between sharing and phase 7, while `transformations` holds
    /// this stratum's whole pipeline.
    fn pipeline<'a>(
        &'a self,
        preludes: &'a [Transformation],
    ) -> impl Iterator<Item = &'a Transformation> {
        preludes.iter().chain(&self.transformations)
    }

    /// The position and fingerprint of the collection standing for `head`'s output
    /// after sharing, among `relation`'s rule head outputs: its own when
    /// it was kept, else the one `merge_equal` made it. Those outputs are
    /// all rows, and `merge_equal` leaves one collection of each form and
    /// shape, so the output with `head`'s form is unique.
    fn standing_for(
        rule_head_outputs: &RuleHeadOutputs,
        relation: u64,
        head: &Transformation,
    ) -> (usize, u64) {
        // Searched among the relation's head outputs, not the whole
        // pipeline: an identity map over an unkeyed server has the
        // server's form and shape too (`cover_bodies`), and the server
        // comes first.
        rule_head_outputs
            .get(&relation)
            .and_then(|outputs| {
                outputs
                    .iter()
                    .enumerate()
                    .find(|(_, output)| output.canonical() == head.output().canonical())
                    .map(|(index, output)| (index, output.fingerprint()))
            })
            .expect("a relation's head outputs hold every head of its rules, merged or kept")
    }

    /// The transformations producing `collection`, transitively: its
    /// producer, the producers of that one's inputs, and so on down to the
    /// relations, in the pipeline's order. Each is recorded once as
    /// `((input, second input of a join), output)` fingerprints.
    fn producers_of(
        &self,
        collection: u64,
        preludes: &[Transformation],
    ) -> Vec<((u64, Option<u64>), u64)> {
        let producers: HashMap<u64, &Transformation> = self
            .pipeline(preludes)
            .map(|tx| (tx.output().fingerprint(), tx))
            .collect();
        let mut reached: HashSet<u64> = HashSet::new();
        let mut pending = vec![collection];
        while let Some(fingerprint) = pending.pop() {
            let Some(tx) = producers.get(&fingerprint) else {
                continue;
            };
            if reached.insert(fingerprint) {
                pending.extend(tx.input_fingerprints());
            }
        }
        self.pipeline(preludes)
            .filter(|tx| reached.contains(&tx.output().fingerprint()))
            .map(|tx| {
                let inputs = if tx.is_unary() {
                    (tx.unary_input().fingerprint(), None)
                } else {
                    let (left, right) = tx.binary_input();
                    (left.fingerprint(), Some(right.fingerprint()))
                };
                (inputs, tx.output().fingerprint())
            })
            .collect()
    }
}

// =========================================================================
// Getters
// =========================================================================
impl StratumPlanner {
    /// Returns the transformations outside any loop, in the order they
    /// run: the static ones, then the non-static ones.
    #[must_use = "consume the iterator to read the transformations"]
    pub fn non_recursive_transformations(
        &self,
    ) -> impl Iterator<Item = &Transformation> + Clone + '_ {
        self.non_recursive_static_transformations
            .iter()
            .chain(&self.non_recursive_non_static_transformations)
    }

    /// Returns the transformations outside any loop whose output is
    /// static, in planned order. A static transformation reads only static
    /// collections, so the static transformations of every stratum, taken
    /// in stratum order, read nothing non-static.
    #[must_use]
    pub fn non_recursive_static_transformations(&self) -> &[Transformation] {
        &self.non_recursive_static_transformations
    }

    /// Returns the transformations outside any loop whose output is not
    /// static, in planned order.
    #[must_use]
    pub fn non_recursive_non_static_transformations(&self) -> &[Transformation] {
        &self.non_recursive_non_static_transformations
    }

    /// Get dynamic transformations that depend on IDB collections.
    /// These transformations must be re-evaluated during recursion.
    #[inline]
    pub fn recursive_transformations(&self) -> &[Transformation] {
        &self.recursive_transformations
    }

    /// Returns the collections that enter the recursion, in fingerprint
    /// order, each at the mutability it has outside the loop. A relation
    /// the recursion binds does not enter: its seed does, the incomplete
    /// binding an earlier stratum or its input left, which can be static
    /// though the recursion is not.
    #[must_use]
    pub fn recursion_enter_collections(&self) -> &[Arc<Collection>] {
        &self.recursion_enter_collections
    }

    /// Returns the static collections that the stratum's non-static part
    /// reads, each once, in the order of its first reader: the inputs of
    /// its non-static transformations outside the loop, then the seed and
    /// rule results its non-static relation bindings union outside a loop,
    /// or what enters its loop when the loop is non-static and a relation
    /// leaves it.
    #[must_use]
    pub fn non_static_enter_collections(&self) -> &[Arc<Collection>] {
        &self.non_static_enter_collections
    }

    /// The collections that feed back into the recursion, in their
    /// relations' fingerprint order: each the collapse of its relation's
    /// binding, which a loop variable holds.
    #[inline]
    #[must_use]
    pub fn recursion_feedback_collections(&self) -> &[Arc<Collection>] {
        &self.recursion_feedback_collections
    }

    /// The bindings of the relations that leave the recursion, in
    /// fingerprint order: each leaves the loop as its
    /// [`collapse`](RelationBinding::collapse), which it then maps into its
    /// relation.
    #[must_use = "consume the iterator to read the leaving bindings"]
    pub fn recursion_leave_bindings(&self) -> impl Iterator<Item = &RelationBinding> + '_ {
        self.recursion_leave_relations
            .iter()
            .filter_map(|relation_fp| self.relation_bindings.get(relation_fp))
    }

    /// Output relation fingerprints produced by this stratum.
    #[must_use = "consume the iterator to read the produced relations"]
    pub fn output_relations(&self) -> impl Iterator<Item = u64> + '_ {
        self.relation_bindings.keys().copied()
    }

    /// Each relation's binding, in fingerprint order.
    #[must_use]
    pub fn relation_bindings(&self) -> &BTreeMap<u64, RelationBinding> {
        &self.relation_bindings
    }

    /// The bindings of the relations a later stratum has more rules for,
    /// each after its relation's fingerprint, in that fingerprint's order:
    /// each leaves part of its relation's rows, under a fingerprint that is
    /// not the relation's.
    #[must_use = "consume the iterator to read the incomplete bindings"]
    pub fn incomplete_relation_bindings(
        &self,
    ) -> impl Iterator<Item = (u64, &RelationBinding)> + '_ {
        self.incomplete_relations.iter().filter_map(|&relation| {
            let binding = self.relation_bindings.get(&relation)?;
            Some((relation, binding))
        })
    }

    /// Returns the relation bindings whose output is static, in
    /// fingerprint order. A recursive stratum's bindings share one
    /// mutability, so they are all static or none is.
    #[must_use]
    pub fn static_relation_bindings(&self) -> Vec<&RelationBinding> {
        let bindings = self.relation_bindings.values();
        bindings
            .filter(|binding| binding.output().mutability().is_static())
            .collect()
    }

    /// Returns the relation bindings whose output is not static, in
    /// fingerprint order.
    #[must_use]
    pub fn non_static_relation_bindings(&self) -> Vec<&RelationBinding> {
        let bindings = self.relation_bindings.values();
        bindings
            .filter(|binding| !binding.output().mutability().is_static())
            .collect()
    }

    /// Map of atom fingerprint to `"name(arg1, ..., argN)"` label for every
    /// positive/negative atom on any rule's rhs in this stratum. Used by
    /// codegen to annotate operator names with the EDB atom they consume so
    /// the profiler/visualizer can show `[Row -> KV] K:(V0) arc(x, y)` without
    /// any downstream knowledge of atoms.
    #[inline]
    pub fn atom_fps(&self) -> &HashSet<u64> {
        &self.atom_fps
    }

    /// Check if this stratum is recursive.
    #[inline]
    pub fn is_recursive(&self) -> bool {
        self.is_recursive
    }

    /// Returns `true` if a rule of this stratum reads the unit
    /// ([`Atom::UNIT_NAME`]).
    #[must_use]
    pub fn reads_unit(&self) -> bool {
        self.atom_fps.contains(&Atom::unit_fingerprint())
    }

    /// Returns the mutability of a relation this stratum reads or produces,
    /// or `None` for a relation it does not touch.
    ///
    /// A relation it reads has its final value. A relation it produces has
    /// the value of everything produced for it up to this stratum, so a
    /// relation whose rules span strata can have a lower value in an earlier
    /// one. Recursive relation bindings all have the same value.
    #[must_use]
    pub fn mutability(&self, relation_fp: u64) -> Option<Mutability> {
        self.mutabilities.get(&relation_fp).copied()
    }

    /// Per-rule transformations before cross-rule sharing and layout changes.
    #[must_use]
    pub(super) fn rule_planners(&self) -> &[RulePlanner] {
        &self.rule_planners
    }

    pub(super) fn non_recursive_static_transformations_mut(&mut self) -> &mut Vec<Transformation> {
        &mut self.non_recursive_static_transformations
    }

    pub(super) fn non_recursive_non_static_transformations_mut(
        &mut self,
    ) -> &mut Vec<Transformation> {
        &mut self.non_recursive_non_static_transformations
    }

    pub(super) fn recursive_transformations_mut(&mut self) -> &mut Vec<Transformation> {
        &mut self.recursive_transformations
    }

    pub(super) fn relation_bindings_mut(&mut self) -> &mut BTreeMap<u64, RelationBinding> {
        &mut self.relation_bindings
    }

    pub(super) fn recursion_enter_collections_mut(&mut self) -> &mut Vec<Arc<Collection>> {
        &mut self.recursion_enter_collections
    }

    pub(super) fn recursion_feedback_collections_mut(&mut self) -> &mut Vec<Arc<Collection>> {
        &mut self.recursion_feedback_collections
    }
}

impl fmt::Display for StratumPlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{}", SECTION_BAR)?;

        let stratum_name = if self.is_recursive {
            "Recursive Stratum"
        } else {
            "Non-Recursive Stratum"
        };
        writeln!(f, "[{stratum_name}] {} rules", self.rule_planners.len())?;
        writeln!(f, "\n{}", SUBSECTION_BAR)?;

        writeln!(f, "Rules:")?;
        for (idx, rule_planner) in self.rule_planners.iter().enumerate() {
            writeln!(f, "  ({:>2}) {:?}", idx, rule_planner.rule())?;
        }
        writeln!(f, "\n{}", SUBSECTION_BAR)?;

        writeln!(
            f,
            "Non-recursive transformations ({}):",
            self.non_recursive_transformations().count()
        )?;
        for (idx, tx) in self.non_recursive_transformations().enumerate() {
            write!(f, "  [N{:>3}] {}", idx, tx)?;
        }
        writeln!(f, "\n{}", SUBSECTION_BAR)?;

        if self.is_recursive {
            writeln!(
                f,
                "Recursive transformations ({}):",
                self.recursive_transformations.len()
            )?;
            for (idx, tx) in self.recursive_transformations.iter().enumerate() {
                write!(f, "  [R{:>3}] {}", idx, tx)?;
            }
        } else {
            writeln!(f, "(Non-recursive stratum: no recursive transformations)")?;
        }

        writeln!(f, "{}", SECTION_BAR)
    }
}

// =========================================================================
// Transformation Classification
// =========================================================================
impl StratumPlanner {
    /// Classifies each transformation by where it runs: inside the
    /// stratum's loop, or outside any loop, and there by whether its output
    /// is static.
    ///
    /// In recursive strata, a transformation is recursive when it consumes a
    /// relation in `produced` or another recursive transformation.
    fn classify_transformations(&mut self, is_recursive: bool, produced: &RuleHeadOutputs) {
        let mut dynamic_indices: HashSet<usize> = HashSet::new();
        if is_recursive {
            let mut dynamic_fingerprints: HashSet<u64> = produced.keys().copied().collect();
            for (i, transformation) in self.transformations.iter().enumerate() {
                let consumes_dynamic = if transformation.is_unary() {
                    let input_fp = transformation.unary_input().fingerprint();
                    dynamic_fingerprints.contains(&input_fp)
                } else {
                    let (left, right) = transformation.binary_input();
                    dynamic_fingerprints.contains(&left.fingerprint())
                        || dynamic_fingerprints.contains(&right.fingerprint())
                };

                if consumes_dynamic {
                    dynamic_indices.insert(i);
                    dynamic_fingerprints.insert(transformation.output().fingerprint());
                }
            }
        }

        for (i, transformation) in mem::take(&mut self.transformations).into_iter().enumerate() {
            if dynamic_indices.contains(&i) {
                self.recursive_transformations.push(transformation);
            } else if transformation.output().mutability().is_static() {
                let (first, second) = transformation.inputs();
                debug_assert!(
                    first.mutability().is_static()
                        && second.is_none_or(|input| input.mutability().is_static()),
                    "an output is as mutable as its most mutable input, yet static \
                     {transformation} reads a non-static collection"
                );
                self.non_recursive_static_transformations
                    .push(transformation);
            } else {
                self.non_recursive_non_static_transformations
                    .push(transformation);
            }
        }

        debug!(
            "Separated {} static, {} non-static and {} recursive transformations",
            self.non_recursive_static_transformations.len(),
            self.non_recursive_non_static_transformations.len(),
            self.recursive_transformations.len(),
        );
    }
}

// =========================================================================
// Metadata Mappings
// =========================================================================
impl StratumPlanner {
    /// Builds the static collections that the non-static part reads, from
    /// the classified transformations, the relation bindings and the
    /// recursion's entering collections, all built before it.
    pub(super) fn build_non_static_enter_collections(&mut self) {
        let epoch_outputs: HashSet<u64> = self
            .non_recursive_non_static_transformations
            .iter()
            .map(|step| step.output().fingerprint())
            .collect();
        let mut read: Vec<Arc<Collection>> = Vec::new();
        for tx in &self.non_recursive_non_static_transformations {
            let (first, second) = tx.inputs();
            read.extend(iter::once(first).chain(second).cloned());
        }
        let bindings: Vec<&RelationBinding> = self
            .relation_bindings
            .values()
            .filter(|binding| !binding.output().mutability().is_static())
            .collect();
        if !self.is_recursive {
            for binding in bindings {
                read.extend(binding.input_seed().cloned().map(Arc::new));
                read.extend(binding.input_contributors().iter().cloned());
            }
        } else if !bindings.is_empty() && self.recursion_leave_bindings().next().is_some() {
            // A loop no relation leaves is not computed, so nothing enters
            // it.
            read.extend(self.recursion_enter_collections.iter().cloned());
        }

        // A vector keeps the order of first readers; the set tells a
        // collection already listed without scanning it.
        let mut entering: Vec<Arc<Collection>> = Vec::new();
        let mut listed: HashSet<u64> = HashSet::new();
        for collection in read {
            let fingerprint = collection.fingerprint();
            if collection.mutability().is_static()
                && !epoch_outputs.contains(&fingerprint)
                && listed.insert(fingerprint)
            {
                entering.push(collection);
            }
        }
        self.non_static_enter_collections = entering;
    }

    /// Builds the collections that enter recursion: what the loop's steps
    /// read of the relations available to the stratum, its own prelude,
    /// and the preludes of the strata before it, and the seed of each
    /// relation the loop binds, which `bound_relations` holds. They are in
    /// fingerprint order. Requires the bindings built.
    fn build_recursion_enter_collections(
        &mut self,
        available_relations: &HashSet<u64>,
        preludes: &[Transformation],
        bound_relations: &HashMap<u64, Arc<Collection>>,
    ) {
        let mut recursion_inputs: BTreeMap<u64, &Arc<Collection>> = BTreeMap::new();
        let mut recursion_output_fps: BTreeSet<u64> = BTreeSet::new();
        let mut available_fps = available_relations.clone();

        for tx in self.non_recursive_transformations().chain(preludes) {
            available_fps.insert(tx.output().fingerprint());
        }

        for tx in &self.recursive_transformations {
            let (first, second) = tx.inputs();
            for input in iter::once(first).chain(second) {
                recursion_inputs.insert(input.fingerprint(), input);
            }
            recursion_output_fps.insert(tx.output().fingerprint());
        }

        // A value enters recursion only when no repeated transformation
        // produces it. A relation the loop binds is its feedback variable
        // there, so it does not enter either; its seed does.
        let read = recursion_inputs.into_iter().filter(|(fp, _)| {
            !recursion_output_fps.contains(fp)
                && available_fps.contains(fp)
                && !self.relation_bindings.contains_key(fp)
        });
        let mut entering: BTreeMap<u64, Arc<Collection>> =
            read.map(|(fp, input)| (fp, Arc::clone(input))).collect();
        for relation in self.relation_bindings.keys() {
            if let Some(seed) = bound_relations.get(relation) {
                entering.insert(seed.fingerprint(), Arc::clone(seed));
            }
        }
        self.recursion_enter_collections = entering.into_values().collect();
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::planner::program_planner::loaded_inputs;
    use crate::stratifier::Stratifier;
    use crate::test_harness::program_planner;

    /// Plans the first stratum of `source`, with every input bound.
    fn plan_first_stratum(source: &str) -> Result<StratumPlanner, PlanError> {
        let program = program(source);
        let stratifier = Stratifier::from_program(&program).expect("stratified");
        let declarations: HashMap<u64, &Relation> = program
            .relations()
            .iter()
            .map(|relation| (relation.fingerprint(), relation))
            .collect();
        let inputs: HashMap<u64, Arc<Collection>> = loaded_inputs(&program)
            .into_iter()
            .map(|(relation, loaded)| (relation.fingerprint(), loaded))
            .collect();
        StratumPlanner::from_stratum(
            &program,
            &stratifier.strata()[0],
            &mut Optimizer::new(),
            &mut None,
            &[],
            &declarations,
            &inputs,
        )
    }

    /// `R` is loaded and then derived, so the stratum deriving it is
    /// handed what is loaded, which seeds its binding.
    #[test]
    fn a_binding_is_seeded_with_what_its_relation_was_bound_as_before() {
        const SOURCE: &str = "
            .decl E(x: int32)
            .input E
            .decl R(x: int32)
            .input R
            .output R
            R(x) :- E(x).
        ";
        let stratum = plan_first_stratum(SOURCE).expect("planned");
        let program = program(SOURCE);
        let loaded = loaded_inputs(&program);
        let (_, bound) = loaded
            .iter()
            .find(|(relation, _)| relation.name() == "r")
            .expect("R is loaded");
        assert_eq!(
            stratum.relation_bindings()[&compute_fp("r")].input_seed(),
            Some(bound.as_ref())
        );
    }

    /// `Aux` separates the rules for `R` into two strata, the second of
    /// which holds all of `R`.
    const RULES_SPANNING_STRATA: &str = "
        .decl E(x: int32)
        .input E
        .decl F(x: int32)
        .input F
        .decl G(x: int32)
        .input G
        .decl Aux(x: int32)
        .decl R(x: int32)
        .output R
        Aux(x) :- G(x).
        R(x) :- E(x).
        R(x) :- Aux(x), F(x).
    ";

    /// Of the two strata deriving a relation, only the first lists its
    /// binding as incomplete, whether the second is a loop or not.
    // Cases: program, the relation its two strata derive.
    #[rstest]
    #[case::then_a_non_recursive_stratum(RULES_SPANNING_STRATA, "r")]
    #[case::then_a_loop(STATIC_LOOP, "path")]
    fn a_stratum_lists_the_bindings_a_later_stratum_adds_to(
        #[case] source: &str,
        #[case] relation: &str,
    ) {
        let plan = program_planner(source);
        let incomplete: Vec<Vec<u64>> = plan
            .strata()
            .iter()
            .map(|stratum| {
                let bindings = stratum.incomplete_relation_bindings();
                bindings.map(|(relation, _)| relation).collect()
            })
            .collect();
        assert_eq!(incomplete, [vec![compute_fp(relation)], vec![]]);
    }

    /// Returns a program joining a `left`-column relation to a
    /// `right`-column one on their first columns, then to `Link` on the
    /// second columns of both, so the first join carries the other
    /// `left - 2` and `right - 2` columns and one join key: a row of
    /// `left + right - 3` columns.
    fn join_of_widths(left: usize, right: usize) -> String {
        let decl = |width: usize| -> String {
            let columns: Vec<String> = (0..width).map(|i| format!("c{i}: int32")).collect();
            columns.join(", ")
        };
        let side = |prefix: &str, width: usize| -> String {
            let vars: Vec<String> = (1..width).map(|i| format!("{prefix}{i}")).collect();
            format!("a0, {}", vars.join(", "))
        };
        let sum: Vec<String> = (2..left)
            .map(|i| format!("a{i}"))
            .chain((2..right).map(|i| format!("b{i}")))
            .collect();
        format!(
            ".decl L({left_decl})\n.input L\n.decl R({right_decl})\n.input R\n\
             .decl Link(x: int32, y: int32)\n.input Link\n\
             .decl Out(s: int32)\n.output Out\n\
             Out({sum}) :- L({left_side}), R({right_side}), Link(a1, b1).\n",
            left_decl = decl(left),
            right_decl = decl(right),
            sum = sum.join(" + "),
            left_side = side("a", left),
            right_side = side("b", right),
        )
    }

    /// A row may hold exactly the limit: the widest row the plan carries is
    /// the `left + right - 3` columns of the first join.
    #[rstest]
    #[case::under_the_limit(33, 33, 63)]
    #[case::at_the_limit(33, 34, 64)]
    fn a_rule_carrying_a_row_within_the_limit_plans(
        #[case] left: usize,
        #[case] right: usize,
        #[case] expected: usize,
    ) {
        let planner = plan_first_stratum(&join_of_widths(left, right)).expect("plans");
        let widest = planner
            .non_recursive_transformations()
            .map(|transformation| {
                let (keys, values) = transformation.output().arity();
                keys.max(values)
            })
            .max();
        assert_eq!(widest, Some(expected));
    }

    #[test]
    fn a_rule_carrying_more_columns_than_a_row_holds_is_refused() {
        let result = plan_first_stratum(&join_of_widths(34, 34));
        assert!(
            matches!(result, Err(PlanError::RowTooWide { width: 65, .. })),
            "{:?}",
            result.err()
        );
    }

    /// A planned stratum carries the stratifier's value for each relation it
    /// reads or produces, and none for a relation it does not touch.
    #[test]
    fn stratum_reports_the_mutability_of_what_it_touches() {
        let pp = program_planner(
            "
            .decl E(x: int32) mutable
            .input E
            .decl S(x: int32)
            .input S
            .decl A(x: int32)
            A(x) :- S(x).
            .decl B(x: int32)
            B(x) :- A(x), E(x).
            .output B
            ",
        );
        let producing = |name: &str| {
            pp.strata()
                .iter()
                .find(|stratum| stratum.relation_bindings().contains_key(&compute_fp(name)))
                .expect("a stratum produces the relation")
        };
        let (a, b) = (producing("a"), producing("b"));
        let values = |stratum: &StratumPlanner| {
            ["a", "b", "e", "s"].map(|name| stratum.mutability(compute_fp(name)))
        };

        assert_eq!(
            values(a),
            [
                Some(Mutability::Static),
                None,
                None,
                Some(Mutability::Static)
            ]
        );
        assert_eq!(
            values(b),
            [
                Some(Mutability::Static),
                Some(Mutability::Mutable),
                Some(Mutability::Mutable),
                None
            ]
        );
    }

    /// A body that reads no rows reads the unit instead, which the stratum
    /// records as a static relation it reads; a body with rows does not.
    // Cases: rule, whether it reads the unit.
    #[rstest]
    #[case::negation("M(0) :- !On().", true)]
    #[case::rows("M(0) :- B(0, _), !On().", false)]
    fn only_a_body_without_rows_reads_the_static_unit(
        #[case] rule: &str,
        #[case] reads_unit: bool,
    ) {
        let pp = program_planner(&format!(
            "
            .decl On()
            .input On
            .decl B(x: int32, y: int32)
            .input B
            .decl M(x: int32)
            .output M
            {rule}
            "
        ));
        let [stratum] = pp.strata() else {
            panic!("one rule plans one stratum");
        };

        assert_eq!(stratum.reads_unit(), reads_unit);
        assert_eq!(
            stratum.mutability(Atom::unit_fingerprint()),
            reads_unit.then_some(Mutability::Static)
        );
    }

    /// A body of only a negation derives its head from an antijoin of the
    /// unit, which keeps the unit's one row exactly when the negated atom
    /// matches nothing.
    #[test]
    fn a_negation_only_body_antijoins_the_unit() {
        let pp = program_planner(
            "
            .decl On()
            .input On
            .decl M(x: int32)
            .output M
            M(0) :- !On().
            ",
        );
        let [stratum] = pp.strata() else {
            panic!("one rule plans one stratum");
        };
        let head = stratum
            .non_recursive_transformations()
            .last()
            .expect("the rule derives its head");

        assert_eq!(head.profile_operation_name(), "AntiJoin");
    }

    #[test]
    fn binding_contributors_are_the_producing_heads_themselves() {
        let plan = program_planner(
            ".decl A(a:symbol,b:int32,c:int64)\n.input A\n\
             .decl B(a:symbol,b:int32,c:int64)\n.input B\n\
             .decl Out(c:int64,a:symbol,b:int32)\n.output Out\n\
             Out(c,a,b) :- A(a,b,c).\nOut(c,a,b) :- B(a,b,c).\n",
        );
        let stratum = &plan.strata()[0];
        let contributors = stratum.relation_bindings()[&compute_fp("out")].input_contributors();
        assert_eq!(contributors.len(), 2);
        for contributor in contributors {
            let head = stratum
                .non_recursive_transformations()
                .find(|step| step.output().fingerprint() == contributor.fingerprint())
                .expect("each contributor is a head of this stratum");
            assert!(Arc::ptr_eq(contributor, head.output()));
        }
    }

    #[test]
    fn shared_rule_results_are_referenced_directly_by_each_binding() {
        let plan = program_planner(
            ".decl A(a:int32,b:int32)\n.input A\n\
             .decl Out(a:int32,b:int32)\n.output Out\n\
             .decl Other(a:int32,b:int32)\n.output Other\n\
             Out(b,a) :- A(a,b).\nOther(b,a) :- A(a,b).\n",
        );
        let bindings = plan.strata()[0].relation_bindings();
        let [out] = bindings[&compute_fp("out")].input_contributors() else {
            panic!("Out has one head");
        };
        let [other] = bindings[&compute_fp("other")].input_contributors() else {
            panic!("Other has one head");
        };
        assert!(Arc::ptr_eq(out, other));
    }

    #[test]
    fn a_recursive_seed_keeps_its_outer_static_weight() {
        let plan = program_planner(
            ".decl Base(x:int32,y:int32)\n.input Base\n\
             .decl Edge(x:int32,y:int32) mutable\n.input Edge\n\
             .decl Reach(x:int32,y:int32)\n.output Reach\n\
             Reach(x,y) :- Base(x,y).\nReach(x,z) :- Reach(x,y), Edge(y,z).\n",
        );
        let recursive = plan
            .strata()
            .iter()
            .find(|stratum| stratum.is_recursive())
            .expect("Reach recurses over Edge");
        let seed = recursive.relation_bindings()[&compute_fp("reach")]
            .input_seed()
            .expect("the base rule's binding seeds the recursion");
        assert_eq!(seed.mutability(), Mutability::Static);
    }

    #[test]
    fn a_recursive_binding_keeps_its_outer_seed_apart_from_feedback() {
        let plan = program_planner(
            r#"
            .decl Arc(x: int32, y: int32)
            .input Arc
            .decl Reach(x: int32, y: int32)
            .output Reach
            Reach(x,y) :- Arc(x,y).
            Reach(x,z) :- Reach(x,y), Arc(y,z).
            "#,
        );
        let [base, recursive] = plan.strata() else {
            panic!("Reach has a base stratum and a recursive stratum");
        };
        let relation = compute_fp("reach");
        let earlier = &base.relation_bindings()[&relation];
        assert_eq!(earlier.input_seed(), None);
        let binding = &recursive.relation_bindings()[&relation];
        assert_eq!(
            binding.input_seed().map(Collection::fingerprint),
            Some(earlier.output().fingerprint())
        );
        assert_ne!(earlier.output().fingerprint(), relation);
        assert!(
            !binding
                .input_contributor_fingerprints()
                .any(|contributor| contributor == relation)
        );
        assert!(
            recursive
                .recursion_feedback_collections()
                .iter()
                .any(|collection| collection.fingerprint() == relation)
        );
    }

    /// A loop variable holds its relation as the binding collapses it, so
    /// the feedback collection is that collapse itself.
    #[test]
    fn a_feedback_collection_is_its_bindings_collapse() {
        let plan = program_planner(
            r#"
            .decl Arc(x: int32, y: int32)
            .input Arc
            .decl Reach(x: int32, y: int32)
            .output Reach
            Reach(x,y) :- Arc(x,y).
            Reach(x,z) :- Reach(x,y), Arc(y,z).
            "#,
        );
        let [_, recursive] = plan.strata() else {
            panic!("Reach has a base stratum and a recursive stratum");
        };
        let binding = &recursive.relation_bindings()[&compute_fp("reach")];
        let [feedback] = recursive.recursion_feedback_collections() else {
            panic!("only Reach feeds back");
        };
        assert!(Arc::ptr_eq(feedback, binding.collapse()));
    }

    /// `Hop` is bound in the loop it shares with `Reach`, but nothing past
    /// that loop reads it, so only `Reach` leaves.
    #[test]
    fn only_a_relation_read_past_its_loop_leaves_it() {
        let plan = program_planner(
            r#"
            .decl Arc(x: int32, y: int32)
            .input Arc
            .decl Hop(x: int32, y: int32)
            .decl Reach(x: int32, y: int32)
            .output Reach
            Reach(x,y) :- Arc(x,y).
            Hop(x,z) :- Reach(x,y), Arc(y,z).
            Reach(x,z) :- Hop(x,z).
            "#,
        );
        let recursive = plan
            .strata()
            .iter()
            .find(|stratum| stratum.is_recursive())
            .expect("Reach and Hop recurse");
        assert!(
            recursive
                .relation_bindings()
                .contains_key(&compute_fp("hop"))
        );
        let leaving: Vec<u64> = recursive
            .recursion_leave_bindings()
            .map(|binding| binding.output().fingerprint())
            .collect();
        assert_eq!(leaving, [compute_fp("reach")]);
    }

    #[test]
    fn a_later_non_recursive_binding_keeps_the_earlier_binding() {
        let plan = program_planner(RULES_SPANNING_STRATA);
        let [base, later] = plan.strata() else {
            panic!("Aux separates the two rules for R into two strata");
        };
        let relation = compute_fp("r");
        assert!(!base.is_recursive());
        assert!(!later.is_recursive());
        let earlier = &base.relation_bindings()[&relation];
        assert_eq!(earlier.input_seed(), None);
        let binding = &later.relation_bindings()[&relation];
        assert_eq!(
            binding.input_seed().map(Collection::fingerprint),
            Some(earlier.output().fingerprint())
        );
        assert_eq!(binding.input_contributors().len(), 1);
        assert!(
            !binding
                .input_contributor_fingerprints()
                .any(|contributor| contributor == relation)
        );
    }

    /// Static links, mutable edges, and a rule over each: one stratum.
    const RULES_OF_BOTH_KINDS: &str = "
        .decl Link(x: int32, y: int32)
        .input Link
        .decl Edge(x: int32, y: int32) mutable
        .input Edge
        .decl Path(x: int32, y: int32)
        .output Path
        .decl Hop(x: int32, y: int32)
        .output Hop
        Path(x, y) :- Link(x, y).
        Hop(x, y) :- Edge(x, y).
    ";

    /// A non-static rule, which keys the static links for its join.
    const STATIC_STEP_OF_A_NON_STATIC_RULE: &str = "
        .decl Link(x: int32, y: int32)
        .input Link
        .decl Edge(x: int32, y: int32) mutable
        .input Edge
        .decl Hop(x: int32, z: int32)
        .output Hop
        Hop(x, z) :- Edge(x, y), Link(y, z).
    ";

    /// A loop over mutable edges, which keys the static links outside it.
    /// Its base rule is the stratum before it.
    const NON_STATIC_LOOP: &str = "
        .decl Link(x: int32, y: int32)
        .input Link
        .decl Edge(x: int32, y: int32) mutable
        .input Edge
        .decl Reach(x: int32, y: int32)
        .output Reach
        Reach(x, y) :- Edge(x, y).
        Reach(x, z) :- Reach(x, y), Link(y, z).
    ";

    /// A loop over static links alone. Its base rule is the stratum before
    /// it.
    const STATIC_LOOP: &str = "
        .decl Link(x: int32, y: int32)
        .input Link
        .decl Path(x: int32, y: int32)
        .output Path
        Path(x, y) :- Link(x, y).
        Path(x, z) :- Path(x, y), Link(y, z).
    ";

    /// Each step outside a loop and each relation binding is static
    /// exactly when its output is, so a non-static rule still has static
    /// steps, and a loop's bindings are all of the loop's mutability.
    // Cases: program, stratum, static steps, static relations, non-static
    // steps, non-static relations.
    #[rstest]
    #[case::rules_of_both_kinds(RULES_OF_BOTH_KINDS, 0, 1, &["path"], 1, &["hop"])]
    #[case::static_step_of_a_non_static_rule(
        STATIC_STEP_OF_A_NON_STATIC_RULE,
        0,
        1,
        &[],
        2,
        &["hop"]
    )]
    #[case::non_static_loop(NON_STATIC_LOOP, 1, 1, &[], 0, &["reach"])]
    #[case::static_loop(STATIC_LOOP, 1, 1, &["path"], 0, &[])]
    fn a_stratum_splits_its_steps_and_bindings_by_mutability(
        #[case] source: &str,
        #[case] stratum: usize,
        #[case] static_steps: usize,
        #[case] static_relations: &[&str],
        #[case] non_static_steps: usize,
        #[case] non_static_relations: &[&str],
    ) {
        let planner = program_planner(source);
        let stratum = &planner.strata()[stratum];
        let relations = |bindings: Vec<&RelationBinding>| -> Vec<u64> {
            let outputs = bindings.iter().map(|binding| binding.output());
            outputs.map(|output| output.fingerprint()).collect()
        };
        let fingerprints = |relations: &[&str]| -> Vec<u64> {
            relations.iter().copied().map(compute_fp).collect()
        };
        let mutabilities = |steps: &[Transformation]| -> Vec<Mutability> {
            let outputs = steps.iter().map(Transformation::output);
            outputs.map(|output| output.mutability()).collect()
        };

        assert_eq!(
            mutabilities(stratum.non_recursive_static_transformations()),
            vec![Mutability::Static; static_steps]
        );
        let non_static = mutabilities(stratum.non_recursive_non_static_transformations());
        assert_eq!(non_static.len(), non_static_steps);
        assert!(!non_static.contains(&Mutability::Static), "{non_static:?}");
        assert_eq!(
            relations(stratum.static_relation_bindings()),
            fingerprints(static_relations)
        );
        assert_eq!(
            relations(stratum.non_static_relation_bindings()),
            fingerprints(non_static_relations)
        );
    }

    /// A loop over mutable edges whose relation is first bound from static
    /// links, in the stratum before it.
    const NON_STATIC_LOOP_OVER_A_STATIC_SEED: &str = "
        .decl Link(x: int32, y: int32)
        .input Link
        .decl Edge(x: int32, y: int32) mutable
        .input Edge
        .decl Reach(x: int32, y: int32)
        .output Reach
        Reach(x, y) :- Link(x, y).
        Reach(x, z) :- Reach(x, y), Edge(y, z).
    ";

    /// A loop's seed enters as the stratum before the loop left it, static
    /// or not as that binding is, though the loop is non-static either way.
    // Cases: program, the mutability the seed of `Reach` enters at.
    #[rstest]
    #[case::static_seed(NON_STATIC_LOOP_OVER_A_STATIC_SEED, Mutability::Static)]
    #[case::non_static_seed(NON_STATIC_LOOP, Mutability::Mutable)]
    fn a_seed_enters_its_loop_at_the_mutability_it_was_bound_at(
        #[case] source: &str,
        #[case] entered: Mutability,
    ) {
        let planner = program_planner(source);
        let [base, recursive] = planner.strata() else {
            panic!("Reach has a base stratum and a recursive stratum");
        };
        let earlier = base.relation_bindings()[&compute_fp("reach")].output();
        let entering = recursive.recursion_enter_collections().iter();
        let seed: Vec<Mutability> = entering
            .filter(|collection| collection.fingerprint() == earlier.fingerprint())
            .map(|collection| collection.mutability())
            .collect();

        assert_eq!(seed, [entered]);
        assert!(recursive.static_relation_bindings().is_empty());
    }

    /// Inside its loop a relation is the loop's variable, which starts
    /// from the seed, so the seed enters and the relation itself does not.
    #[test]
    fn a_loop_enters_the_seed_of_the_relation_it_binds_in_its_place() {
        let planner = program_planner(STATIC_LOOP);
        let [base, recursive] = planner.strata() else {
            panic!("Path has a base stratum and a recursive stratum");
        };
        let relation = compute_fp("path");
        let seed = base.relation_bindings()[&relation].output().fingerprint();
        let entering: Vec<u64> = recursive
            .recursion_enter_collections()
            .iter()
            .map(|collection| collection.fingerprint())
            .collect();
        assert!(entering.contains(&seed));
        assert!(!entering.contains(&relation));
    }

    /// `Path` is loaded, and its one rule is a loop, so what is loaded
    /// enters the loop to seed it.
    #[test]
    fn a_loaded_seed_enters_its_loop() {
        let planner = program_planner(
            "
            .decl Link(x: int32, y: int32)
            .input Link
            .decl Path(x: int32, y: int32)
            .input Path
            .output Path
            Path(x, z) :- Path(x, y), Link(y, z).
            ",
        );
        let [recursive] = planner.strata() else {
            panic!("Path's one rule is one stratum");
        };
        let loaded = planner
            .input_fingerprint(compute_fp("path"))
            .expect("Path is loaded");
        let entering: Vec<u64> = recursive
            .recursion_enter_collections()
            .iter()
            .map(|collection| collection.fingerprint())
            .collect();
        assert!(entering.contains(&loaded));
    }

    /// A rule over static links and one over mutable edges, both deriving
    /// one relation.
    const UNION_OF_BOTH_KINDS: &str = "
        .decl Link(x: int32, y: int32)
        .input Link
        .decl Edge(x: int32, y: int32) mutable
        .input Edge
        .decl Both(x: int32, y: int32)
        .output Both
        Both(x, y) :- Link(x, y).
        Both(x, y) :- Edge(x, y).
    ";

    /// The non-static part reads a static collection where a non-static
    /// step outside the loop reads it, where a non-static relation unions
    /// it, and where it enters a non-static loop; a stratum with no
    /// non-static part, or one that reads nothing static, reads none.
    // Cases: program, stratum, keyed collections read, row collections
    // read.
    #[rstest]
    #[case::join_input(STATIC_STEP_OF_A_NON_STATIC_RULE, 0, 1, 0)]
    #[case::union_input(UNION_OF_BOTH_KINDS, 0, 0, 1)]
    #[case::loop_input(NON_STATIC_LOOP, 1, 1, 0)]
    #[case::loop_seed(NON_STATIC_LOOP_OVER_A_STATIC_SEED, 1, 0, 1)]
    #[case::static_loop(STATIC_LOOP, 1, 0, 0)]
    #[case::separate_rules(RULES_OF_BOTH_KINDS, 0, 0, 0)]
    fn the_non_static_part_reads_each_static_collection_it_uses(
        #[case] source: &str,
        #[case] stratum: usize,
        #[case] keyed: usize,
        #[case] rows: usize,
    ) {
        let planner = program_planner(source);
        let entering = planner.strata()[stratum].non_static_enter_collections();
        let is_keyed = |collection: &&Arc<Collection>| collection.arity().0 > 0;

        assert_eq!(entering.iter().filter(is_keyed).count(), keyed);
        assert_eq!(entering.len() - keyed, rows);
        assert!(
            entering
                .iter()
                .all(|collection| collection.mutability().is_static())
        );
    }

    #[test]
    fn epoch_enters_include_only_externally_produced_static_collections() {
        let mut stratum = plan_first_stratum(
            ".decl E(x:int32)\n.input E\n\
             .decl A(x:int32)\n.output A\n\
             A(x) :- E(x).",
        )
        .unwrap();
        let producer = stratum.non_recursive_static_transformations.pop().unwrap();
        let input = compute_fp("e");
        let mut reader = producer.clone();
        reader.swap_input(input, producer.output());

        // Normal classification puts both static maps outside the epoch.
        stratum.non_recursive_non_static_transformations =
            vec![producer, reader.fingerprinted(&HashMap::new())];
        stratum.build_non_static_enter_collections();

        let entering: Vec<_> = stratum
            .non_static_enter_collections()
            .iter()
            .map(|collection| collection.fingerprint())
            .collect();
        assert_eq!(entering, [input]);
    }
}
