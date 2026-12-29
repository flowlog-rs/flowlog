//! Rule planner for per-rule transformation planning.
//!
//! This component turns a single rule into a sequence of executable
//! transformations. The planning pipeline is split into phases:
//!
//! - `prepare`: applies local filters (var==var, var==const, placeholders), may
//!   perform (anti-)semijoins and comparison pushdown, and removes unused
//!   arguments to simplify the rule before joining.
//! - `join` and `aggregate`: the steps the optimizer orders, each ending
//!   in a fold of semijoin/pushdown and projection removal to a fixed
//!   point: a join of two positive atoms, or an aggregate planned as a body
//!   of its own and joined back as a column.
//! - `pushdown`: copies each folded original filter down to the deepest plan
//!   nodes that still cover its variables, skipping copies a join already
//!   enforces.
//! - `fuse`: merges compatible KV-to-KV map steps into their producers and
//!   propagates key/value layout requirements upstream, writing rows where
//!   only maps read.
//! - `post`: aligns the final pipeline output with the rule head (variables and
//!   arithmetic expressions).
//! - `materialize`: turns the infos into transformations.
//!
//! The planner maintains a vector of transformation descriptors along with
//! dependency analyses.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt;
use std::fmt::Write as _;
use std::sync::Arc;

use flowlog_common::MAX_ROW_WIDTH;
use flowlog_parser::Atom;
use flowlog_parser::FlowLogRule;
use flowlog_parser::HeadArg;
use flowlog_parser::Mutability;

use crate::catalog::Catalog;
use crate::optimizer::Optimizer;
use crate::optimizer::PlanDecision;
use crate::optimizer::join_order;
use crate::optimizer::join_order::Reduction;
use crate::planner::Collection;
use crate::planner::PlanError;
use crate::planner::Transformation;
use crate::planner::TransformationInfo;

mod aggregate; // the aggregate step: plan the braces, join the value back as a column
mod common; // small utilities shared by planner phases
mod fuse; // fuse KV-to-KV maps and propagate key/value layout constraints upstream
mod join; // the join step: join two positive atoms
mod post; // align final output to the rule head (vars and arithmetic)
mod prepare; // local filters, semi-join and comparison before the first step
mod pushdown; // copy folded original filters down the finished plan

pub use join::End;
pub use join::Range;
pub use join::Side;

/// Planner state for a single rule.
#[derive(Debug)]
pub struct RulePlanner {
    /// The original rule.
    rule: FlowLogRule,

    /// Linear list of planned transformation infos for the current rule.
    transformation_infos: Vec<TransformationInfo>,

    /// Materialized transformations; empty until
    /// [`RulePlanner::materialize`] runs after the post phase.
    transformations: Vec<Transformation>,

    /// Mapping from a fingerprint to its producer indices and optional
    /// list of consumer indices.
    ///
    /// Note:
    /// 1. final transformation outputs have no consumers.
    /// 2. original EDBs have no producers.
    /// 3. One collection could have multiple producers.
    ///    e.g. when an IDB is derived multiple times in a single rule,
    ///    galen: OutP(x,z) :- C(y,w,z),OutP(x,w), OutP(x,y).
    /// 4. One collection could have multiple consumers.
    ///    e.g. when an atom can be semijoined to multiple other atoms.
    producer_consumer: HashMap<u64, (Vec<usize>, Vec<usize>)>,

    /// Fingerprints of the body atoms that feed back into the stratum's
    /// fixpoint. Empty for a non-recursive stratum.
    recursive_relations: BTreeSet<u64>,

    /// Number of static output leaves joined after the rest of this body.
    pub(super) output_leaves: usize,
}

impl RulePlanner {
    /// Creates a new empty RulePlanner.
    pub(crate) fn new(rule: FlowLogRule, recursive_relations: &[u64]) -> Self {
        Self {
            rule,
            output_leaves: 0,
            transformation_infos: Vec::new(),
            transformations: Vec::new(),
            producer_consumer: HashMap::new(),
            recursive_relations: recursive_relations.iter().copied().collect(),
        }
    }

    /// Returns the planned transformations for this rule.
    #[inline]
    pub(crate) fn transformation_infos(&self) -> &Vec<TransformationInfo> {
        &self.transformation_infos
    }

    /// Returns the materialized transformations (empty before [`RulePlanner::materialize`]).
    #[inline]
    pub(crate) fn transformations(&self) -> &[Transformation] {
        &self.transformations
    }

    /// Plans `catalog`'s body to one atom: prepare, then the steps the
    /// optimizer decides on, each aggregate's braces through this same
    /// entry. Returns the fingerprint of the atom left, the body's rows.
    ///
    /// # Errors
    ///
    /// Returns the first error a step reports.
    pub(crate) fn plan_body(
        &mut self,
        catalog: &mut Catalog,
        optimizer: &mut Optimizer,
    ) -> Result<u64, PlanError> {
        // Only a whole positive rule can expand references at its head.
        // Aggregate braces share this planner with the enclosing rule.
        let references = optimizer.join_references
            && !self.recursive_relations.is_empty()
            && self.rule.rhs().len() >= 3
            && !self.rule.plan_pinned()
            && self.rule.positive_atom_count() == self.rule.rhs().len()
            && catalog
                .head_arguments()
                .iter()
                .all(|arg| matches!(arg, HeadArg::Var(_)));
        let reordered = self.plan_steps(catalog, optimizer, references)?;
        if reordered && self.output_leaves == 0 {
            // A static branch can lose its separator before reaching the
            // loop. Rebuild only that rule so its abandoned join order
            // cannot prevent sharing with another head.
            *catalog = Catalog::from_rule(&self.rule, &BTreeSet::new())?;
            self.transformation_infos.clear();
            self.producer_consumer.clear();
            self.plan_steps(catalog, optimizer, /* references */ false)?;
        }
        Ok(catalog.positive_atom_fingerprint(0)?)
    }

    /// Plans the body and returns whether a reference changed pair selection.
    fn plan_steps(
        &mut self,
        catalog: &mut Catalog,
        optimizer: &mut Optimizer,
        references: bool,
    ) -> Result<bool, PlanError> {
        // Preparation and every join exhaust semijoins and projection. Only
        // then can a private head column travel as a reference.
        self.prepare(catalog)?;
        let mut reordered = false;
        let mut attached = false;
        let mut probes = 0;
        while !catalog.is_planned() {
            let reduction = if references {
                self.next_reduction(catalog, attached || probes > 0)?
            } else {
                None
            };
            let pair = if let Some(step) = reduction {
                reordered = true;
                match step {
                    Reduction::Attach(pair) => {
                        attached = true;
                        pair
                    }
                    Reduction::Probe(pair) => {
                        probes += 1;
                        pair
                    }
                    Reduction::Join(pair) => pair,
                }
            } else {
                match optimizer.plan_rule(catalog)? {
                    Some(PlanDecision::Join(pair)) => pair,
                    Some(PlanDecision::Aggregate(index)) => {
                        self.aggregate(catalog, index, optimizer)?;
                        continue;
                    }
                    None => break,
                }
            };
            self.join(catalog, pair)?;
        }
        self.output_leaves = probes;
        Ok(reordered)
    }

    /// Finds the next static branch that can contribute deferred head values.
    fn next_reduction(
        &self,
        catalog: &Catalog,
        has_reference: bool,
    ) -> Result<Option<Reduction>, PlanError> {
        let mut recursive = Vec::with_capacity(catalog.positive_atom_number());
        for i in 0..catalog.positive_atom_number() {
            recursive.push(self.derives_from_recursive(catalog.positive_atom_fingerprint(i)?));
        }
        if !recursive.contains(&true) {
            return Ok(None);
        }
        Ok(join_order::next_reduction(
            catalog.positive_atom_variables(),
            &recursive,
            &catalog.head_variables(),
            has_reference,
        ))
    }

    /// Checks, in debug builds, what `phase` must leave behind: every info
    /// carries the fingerprint of its content, and reads only relations of
    /// the rule's body and outputs of the infos before it.
    ///
    /// # Panics
    ///
    /// Panics in a debug build if an info breaks either, naming `phase`
    /// and the info.
    pub(crate) fn debug_assert_wired_by_content(&self, phase: &str) {
        // The assertions compile away in a release build, but the set
        // they read would still be built.
        if !cfg!(debug_assertions) {
            return;
        }
        let mut readable = self.rhs_atom_fps();
        for info in &self.transformation_infos {
            debug_assert!(
                !info.has_stale_output_fp(),
                "{phase} left a stale output fingerprint on\n{info}"
            );
            let (left, right) = info.input_info_fp();
            let inputs = std::iter::once(left).chain(right);
            for input in inputs {
                debug_assert!(
                    readable.contains(&input),
                    "{phase} left an input {input:#018x} that no body relation or earlier \
                     info produces on\n{info}"
                );
            }
            readable.insert(info.output_info_fp());
        }
    }

    /// Materializes every info into a [`Transformation`] (see
    /// [`Transformation::from_info`]). `mutability_of` gives the mutability
    /// of each relation the rule reads, by fingerprint.
    ///
    /// # Errors
    ///
    /// Returns [`PlanError::RowTooWide`] if a transformation's key or value
    /// holds more than [`MAX_ROW_WIDTH`] columns, and an internal error if a
    /// transformation's canonical form cannot be derived from its inputs or
    /// a relation it reads has no mutability in `mutability_of`.
    pub(crate) fn materialize(
        &mut self,
        mutability_of: &impl Fn(u64) -> Option<Mutability>,
    ) -> Result<(), PlanError> {
        let mut produced: HashMap<u64, Arc<Collection>> = HashMap::new();
        let transformations: Vec<Transformation> = self
            .transformation_infos
            .iter()
            .map(|info| Transformation::from_info(info, &mut produced, mutability_of))
            .collect::<Result<_, _>>()?;
        // Each side of a keyed collection is a row of its own. Only the
        // outputs need checking: every input is another step's output or a
        // relation, whose width the parser bounds.
        for transformation in &transformations {
            let (keys, values) = transformation.output().arity();
            let width = keys.max(values);
            if width > MAX_ROW_WIDTH {
                return Err(PlanError::RowTooWide {
                    width,
                    rule_span: self.rule.span(),
                });
            }
        }
        self.transformations = transformations;
        Ok(())
    }

    /// Returns the original rule.
    #[inline]
    pub(crate) fn rule(&self) -> &FlowLogRule {
        &self.rule
    }
}

/// =========================================================================
/// Rule Plan Tree Debugging Information
/// ========================================================================
impl RulePlanner {
    pub(crate) fn generate_rule_plan_tree_debug_map(&self) -> BTreeMap<u64, (String, Vec<u64>)> {
        let mut debug_info_map: BTreeMap<u64, (String, Vec<u64>)> = BTreeMap::new();

        if self.transformations.is_empty() {
            return debug_info_map;
        }

        let atom_labels = self.rhs_atom_labels();
        let mut referenced_children = BTreeSet::new();

        for tx in &self.transformations {
            let (label, children) = Self::build_transformation_debug_entry(tx);
            referenced_children.extend(children.iter().copied());
            debug_info_map.insert(tx.output().fingerprint(), (label, children));
        }

        for child_fp in referenced_children {
            debug_info_map
                .entry(child_fp)
                .or_insert_with(|| (atom_labels[&child_fp].clone(), Vec::new()));
        }

        debug_info_map
    }

    /// Map of atom fingerprint → formatted `"name(arg1, ..., argN)"` label
    /// for every positive or negative atom on the rule's rhs, the braces of
    /// its aggregates included, derived from `Atom`'s `Display` impl.
    /// Consumed by the plan-tree developer-debug walker so the leaf nodes
    /// show full binding context.
    pub(crate) fn rhs_atom_labels(&self) -> HashMap<u64, String> {
        self.rhs_atom_map(Atom::to_string)
    }

    /// Fingerprints of every positive/negative atom on the rule's rhs, the
    /// braces of its aggregates included. Consumed by codegen to decide
    /// which transformation inputs are named atoms (label text comes from
    /// `display_name`).
    pub(crate) fn rhs_atom_fps(&self) -> HashSet<u64> {
        self.rhs_atom_map(|_| ()).into_keys().collect()
    }

    /// Build a `fingerprint → value` map over every positive/negative atom
    /// on the rule's rhs, with `value_of` deciding the value per atom.
    /// First occurrence wins on duplicate fingerprints.
    fn rhs_atom_map<T, F>(&self, mut value_of: F) -> HashMap<u64, T>
    where
        F: FnMut(&Atom) -> T,
    {
        let mut out = HashMap::new();
        for atom in self.rule.body_atoms() {
            out.entry(atom.fingerprint())
                .or_insert_with(|| value_of(atom));
        }
        out
    }

    fn build_transformation_debug_entry(tx: &Transformation) -> (String, Vec<u64>) {
        let children = tx.input_fingerprints();

        let mut label = tx.operation().to_string();
        if !label.is_empty() {
            label.push(' ');
        }
        label.push_str(&tx.flow().to_string());

        (label, children)
    }

    /// Render `self.transformation_infos` as an indexed list for trace output.
    /// `TransformationInfo::Display` terminates each block with `\n`; we add
    /// only the `[i]` prefix here.
    pub(crate) fn transformation_infos_dump(&self) -> String {
        if self.transformation_infos.is_empty() {
            return "  (none)".to_string();
        }
        let mut out = String::new();
        for (i, tx) in self.transformation_infos.iter().enumerate() {
            let _ = write!(out, "  [{:>3}] {}", i, tx);
        }
        out
    }
}

impl fmt::Display for RulePlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(last) = self.transformations.last() else {
            return writeln!(f, "Plan Tree: (empty)");
        };
        let root = last.output().fingerprint();
        let debug_map = self.generate_rule_plan_tree_debug_map();

        writeln!(f)?;
        writeln!(f, "Rule:\n{}", self.rule)?;
        writeln!(f)?;
        writeln!(f, "Plan Tree:")?;

        let mut walker = Walker {
            debug_info_map: &debug_map,
            ids: HashMap::new(),
            next_id: 1,
            expanded: HashSet::new(),
            stack: HashSet::new(),
        };
        let root_uid = walker.get_id(root);
        writeln!(f, "#{}  {}", root_uid, walker.node_title(root))?;
        walker.expanded.insert(root);
        walker.stack.insert(root);

        let rc: Vec<_> = walker.children(root).to_vec();
        for (i, cid) in rc.iter().enumerate() {
            walker.fmt_node(f, *cid, "", i + 1 == rc.len())?;
        }
        walker.stack.remove(&root);
        Ok(())
    }
}

struct Walker<'a> {
    debug_info_map: &'a BTreeMap<u64, (String, Vec<u64>)>,
    ids: HashMap<u64, usize>,
    next_id: usize,
    expanded: HashSet<u64>,
    stack: HashSet<u64>,
}

impl<'a> Walker<'a> {
    fn node_title(&self, id: u64) -> &str {
        self.debug_info_map
            .get(&id)
            .map_or("<unknown>", |(lbl, _)| lbl.as_str())
    }

    fn children(&self, id: u64) -> &[u64] {
        self.debug_info_map
            .get(&id)
            .map_or(&[], |(_, kids)| kids.as_slice())
    }

    fn get_id(&mut self, node: u64) -> usize {
        *self.ids.entry(node).or_insert_with(|| {
            let id = self.next_id;
            self.next_id += 1;
            id
        })
    }

    fn fmt_node(
        &mut self,
        f: &mut fmt::Formatter<'_>,
        node: u64,
        prefix: &str,
        is_last: bool,
    ) -> fmt::Result {
        let (branch, spacer) = if is_last {
            ("└── ", "    ")
        } else {
            ("├── ", "│   ")
        };
        let uid = self.get_id(node);
        let title = self.node_title(node);

        if self.stack.contains(&node) {
            writeln!(f, "{}{}⟲ #{} (cycle)", prefix, branch, uid)?;
            return Ok(());
        }

        if self.expanded.contains(&node) {
            writeln!(f, "{}{}↪ #{}", prefix, branch, uid)?;
            return Ok(());
        }

        writeln!(f, "{}{}#{}  {}", prefix, branch, uid, title)?;
        self.expanded.insert(node);
        self.stack.insert(node);

        let kids: Vec<_> = self.children(node).to_vec();
        let next_prefix = format!("{}{}", prefix, spacer);
        for (i, cid) in kids.iter().enumerate() {
            self.fmt_node(f, *cid, &next_prefix, i + 1 == kids.len())?;
        }
        self.stack.remove(&node);
        Ok(())
    }
}
