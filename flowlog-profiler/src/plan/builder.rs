//! The recording methods flowlog-codegen calls: each appends
//! one transformation's node to the plan graph, delegating id and address
//! allocation to [`crate::plan::manager::NodeManager`].

use flowlog_parser::AggregationOperator;
use flowlog_parser::Mutability;

use crate::PlanGraph;
use crate::ProfilerError;
use crate::plan::rule::Rule;
use crate::plan::steps;
use crate::plan::steps::Answers;
use crate::plan::steps::Groups;
use crate::plan::steps::Merge;
use crate::plan::steps::TimeOrder;

// =============================================================================
// PlanGraph: rules, scopes, and the shared node builder
// =============================================================================

impl PlanGraph {
    /// Insert a rule using raw plan tree info; the plan tree is rendered
    /// internally.
    pub fn insert_rule(
        &mut self,
        rule_text: String,
        plan_tree_info: Vec<((u64, Option<u64>), u64)>,
    ) {
        self.rules.push(Rule::new(rule_text, plan_tree_info));
    }

    /// Replaces a recorded rule's transformation DAG, preserving its text.
    ///
    /// # Errors
    ///
    /// Returns an internal error if `rule` has not been recorded.
    pub fn replace_rule_plan(
        &mut self,
        rule: usize,
        plan_tree_info: Vec<((u64, Option<u64>), u64)>,
    ) -> Result<(), ProfilerError> {
        let recorded = self.rules.get_mut(rule).ok_or_else(|| {
            ProfilerError::internal(format!("cannot replace unrecorded rule {rule}"))
        })?;
        *recorded = Rule::new(std::mem::take(&mut recorded.text), plan_tree_info);
        Ok(())
    }

    /// Switch to the input block.
    pub fn update_input_block(&mut self) {
        self.node_manager.update_input_block();
    }

    /// Switch to a stratum block.
    pub fn update_stratum_block(&mut self, stratum_id: usize) {
        self.node_manager.update_stratum_block(stratum_id);
    }

    /// Switch to the inspect block.
    pub fn update_inspect_block(&mut self) {
        self.node_manager.update_inspect_block();
    }

    /// Enter a nested scope for address generation.
    pub fn enter_scope(&mut self) {
        self.node_manager.enter_scope();
    }

    /// Leave the current scope for address generation. Errors on an
    /// unbalanced leave (a codegen bug), which would corrupt later
    /// addresses.
    pub fn leave_scope(&mut self) -> Result<(), ProfilerError> {
        self.node_manager.leave_scope()
    }

    /// Record a node with the given operator-step count, appending it to
    /// the plan graph.
    fn push_node(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: Option<String>,
        operator_steps: u32,
        fingerprint: Option<u64>,
    ) {
        let node = self.node_manager.build_node(
            name,
            input_variable_names,
            output_variable_name,
            operator_steps,
            fingerprint,
        );
        self.nodes.push(node);
    }
}

// =============================================================================
// Input block
// =============================================================================

impl PlanGraph {
    pub fn input_edb_operator(&mut self, edb_name: String, output_variable_name: String) {
        self.push_node(
            format!("{}: input", edb_name),
            vec![],
            Some(output_variable_name),
            1,
            None,
        );
    }

    /// Registers the dedup of an input whose weight is `mutability`.
    pub fn input_dedup_operator(
        &mut self,
        edb_name: String,
        input_variable_name: String,
        output_variable_name: String,
        mutability: Mutability,
    ) {
        self.push_node(
            format!("{}: input dedup", edb_name),
            vec![input_variable_name],
            Some(output_variable_name),
            steps::input_dedup(mutability),
            None,
        );
    }
}

// =============================================================================
// Stage block
// =============================================================================

impl PlanGraph {
    pub fn map_join_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            1,
            Some(fingerprint),
        );
    }

    /// Registers static batch sharing and union. Only a pair of leaves
    /// needs a separate step to expand its prefixes.
    pub fn expand_union_operator(
        &mut self,
        name: String,
        inputs: Vec<String>,
        output: String,
        fingerprint: u64,
        prefixes: bool,
    ) {
        self.push_node(
            name,
            inputs,
            Some(output),
            2 + u32::from(prefixes),
            Some(fingerprint),
        );
    }

    pub fn map_join_arrange_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
        is_key_only: bool,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            1 + steps::arrange(is_key_only),
            Some(fingerprint),
        );
    }

    /// Registers a join on no key run as a range lookup that produces the
    /// collection `fingerprint`, its rows `copied` out of their
    /// arrangement or read as they are streamed; then the arrangement of a
    /// keyed output, `arrange` saying whether it is key-only.
    pub fn range_lookup_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
        copied: bool,
        arrange: Option<bool>,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            steps::range_lookup(copied) + arrange.map_or(0, steps::arrange),
            Some(fingerprint),
        );
    }

    /// Arrangement of an identity-projected input: the `flat_map` was aliased
    /// away, so only the arrangement itself remains (one fewer op than
    /// [`Self::map_join_arrange_operator`]).
    pub fn arrange_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
        is_key_only: bool,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            steps::arrange(is_key_only),
            Some(fingerprint),
        );
    }

    /// A copy rule `B :- A` whose identity `flat_map` was elided entirely: no
    /// timely operator is emitted, but the output relation still needs a node
    /// so downstream references to its fingerprint resolve. Zero operator
    /// steps (nothing to attribute at runtime), so it does not advance the
    /// operator-address counter.
    pub fn identity_alias_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            0,
            Some(fingerprint),
        );
    }

    /// Registers an antijoin by a filter of weight `filter`, at times
    /// ordered as `order`.
    pub fn anti_join_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
        filter: Mutability,
        order: TimeOrder,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            steps::anti_join(filter, order),
            Some(fingerprint),
        );
    }

    /// Registers an antijoin, as [`Self::anti_join_operator`], whose output
    /// is then arranged.
    #[allow(clippy::too_many_arguments)]
    pub fn anti_join_arrange_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
        is_key_only: bool,
        filter: Mutability,
        order: TimeOrder,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            steps::anti_join(filter, order) + steps::arrange(is_key_only),
            Some(fingerprint),
        );
    }

    /// Registers the operator range of a `merge` over rows of weight
    /// `rows`, at times ordered as `order`, producing the collection
    /// `fingerprint`.
    #[allow(clippy::too_many_arguments)]
    pub fn merge_operator(
        &mut self,
        merge: Merge,
        name: String,
        input_variable_name: String,
        output_variable_name: String,
        fingerprint: u64,
        rows: Mutability,
        order: TimeOrder,
    ) {
        self.push_node(
            format!("{name}: {rows} {merge}"),
            vec![input_variable_name],
            Some(output_variable_name),
            steps::merge(merge, rows, order),
            Some(fingerprint),
        );
    }

    /// Registers an aggregate step that applies `operator` to `groups`
    /// along the path `answers` names and produces the collection
    /// `fingerprint`; then the map
    /// applying the step's filter when `filtered`; then the arrangement of
    /// a keyed output, `arrange` saying whether it is key-only.
    #[allow(clippy::too_many_arguments)]
    pub fn aggregate_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        fingerprint: u64,
        operator: AggregationOperator,
        answers: Answers,
        groups: Groups,
        filtered: bool,
        arrange: Option<bool>,
    ) {
        self.push_node(
            name,
            input_variable_names,
            Some(output_variable_name),
            steps::aggregate(operator, answers, groups)
                + u32::from(filtered)
                + arrange.map_or(0, steps::arrange),
            Some(fingerprint),
        );
    }
}

// =============================================================================
// Runtime block
// =============================================================================

impl PlanGraph {
    /// Registers a recursive-loop runtime operator that consumes one input,
    /// produces one output, and maps to a single timely step.
    fn push_recursive_runtime_step(&mut self, name: String, input: String, output: String) {
        self.push_node(name, vec![input], Some(output), 1, None);
    }

    /// Registers the union of a relation's parts: `lift_count` parts
    /// lifted to the relation's weight, one operator each, `concat_count`
    /// concatenations, and, with `dedup`, the dedup at the weight and
    /// order it names.
    pub fn union_operator(
        &mut self,
        name: String,
        input_variable_names: Vec<String>,
        output_variable_name: String,
        lift_count: u32,
        concat_count: u32,
        dedup: Option<(Mutability, TimeOrder)>,
    ) {
        let (label, dedup) = match dedup {
            Some((mutability, order)) => ("concat & dedup", steps::dedup(mutability, order)),
            None => ("concat", 0),
        };
        self.push_node(
            format!("{name}: {label}"),
            input_variable_names,
            Some(output_variable_name),
            lift_count + concat_count + dedup,
            None,
        );
    }

    /// Registers a binding entering a nested scope, a loop or an incremental
    /// engine's `Epoch` scope: one step either way. A binding entered under
    /// its own name shadows the outer one until the scope is left.
    pub fn enter_operator(&mut self, input_variable_name: String, output_variable_name: String) {
        if input_variable_name == output_variable_name {
            self.node_manager.shadow(&input_variable_name);
        }
        self.push_node(
            "enter".to_string(),
            vec![input_variable_name],
            Some(output_variable_name),
            1,
            None,
        );
    }

    pub fn recursive_feedback_operator(
        &mut self,
        name: String,
        input_variable_name: String,
        output_variable_name: String,
    ) {
        self.push_recursive_runtime_step(
            format!("{}: feedback", name),
            input_variable_name,
            output_variable_name,
        );
    }

    pub fn recursive_resultsin_operator(
        &mut self,
        name: String,
        input_variable_name: String,
        output_variable_name: String,
    ) {
        self.push_recursive_runtime_step(
            format!("{}: resultsin", name),
            input_variable_name,
            output_variable_name,
        );
    }

    pub fn recursive_pre_leave_lattice_operator(
        &mut self,
        name: String,
        input_variable_name: String,
        output_variable_name: String,
    ) {
        self.push_recursive_runtime_step(
            format!("{}: pre-leave lattice", name),
            input_variable_name,
            output_variable_name,
        );
    }

    pub fn recursive_leave_operator(
        &mut self,
        name: String,
        input_variable_name: String,
        output_variable_name: String,
    ) {
        self.push_recursive_runtime_step(
            format!("{}: leave", name),
            input_variable_name,
            output_variable_name,
        );
    }

    pub fn recursive_post_leave_lattice_operator(
        &mut self,
        name: String,
        input_variable_name: String,
        output_variable_name: String,
    ) {
        self.push_node(
            format!("{}: post-leave lattice", name),
            vec![input_variable_name],
            Some(output_variable_name),
            steps::POST_LEAVE_STATIC_LATTICE,
            None,
        );
    }
}

// =============================================================================
// Inspect block
// =============================================================================

impl PlanGraph {
    /// Registers an `inspect_content` sink (`terminal` or `file`); both share
    /// the same step count and only differ in the label woven into the node
    /// name.
    fn push_inspect_content(
        &mut self,
        kind: &str,
        input: String,
        name: String,
        mutability: Mutability,
    ) {
        self.push_node(
            format!("{}: inspect {}", name, kind),
            vec![input],
            None,
            steps::inspect_content(mutability, self.incremental),
            None,
        );
    }

    /// Registers the size report of a relation.
    pub fn inspect_size_operator(&mut self, input_variable_name: String, name: String) {
        self.push_node(
            format!("{}: inspect size", name),
            vec![input_variable_name],
            None,
            steps::inspect_size(self.incremental),
            None,
        );
    }

    /// Registers the terminal report of a relation with weight
    /// `mutability`.
    pub fn inspect_content_terminal_operator(
        &mut self,
        input_variable_name: String,
        name: String,
        mutability: Mutability,
    ) {
        self.push_inspect_content("terminal", input_variable_name, name, mutability);
    }

    /// Registers the file report of a relation with weight `mutability`.
    pub fn inspect_content_file_operator(
        &mut self,
        input_variable_name: String,
        name: String,
        mutability: Mutability,
    ) {
        self.push_inspect_content("file", input_variable_name, name, mutability);
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use crate::Addr;
    use crate::PlanGraph;

    /// The recording methods drive scope tracking through the aggregate:
    /// a node recorded after leaving a subscope must not reuse the subscope
    /// operator's own address slot.
    #[test]
    fn recording_across_a_scope_boundary_keeps_addresses_distinct() {
        let mut graph = PlanGraph::new(false);
        graph.map_join_operator("outer".into(), vec![], "a".into(), 1);
        graph.enter_scope();
        graph.map_join_operator("inner".into(), vec![], "b".into(), 1);
        graph.leave_scope().unwrap();
        graph.map_join_operator("after".into(), vec![], "c".into(), 1);
        let nodes = graph.nodes();
        assert_eq!(nodes[1].operators, vec![Addr(vec![1, 1])]);
        assert_eq!(nodes[2].operators, vec![Addr(vec![2])]);
    }

    /// A binding entered under its own name is the entered one inside the
    /// scope and the outer one after it, so an inspector recorded after the
    /// scope reads the step that computes the binding; a binding entered
    /// under another name, as a loop enters one, shadows nothing.
    // Cases: the entered binding's name, the inspector's parent.
    #[rstest]
    #[case::same_name("a", 0)]
    #[case::other_name("in_a", 0)]
    fn an_entered_binding_shadows_only_inside_its_scope(
        #[case] entered: &str,
        #[case] inspected_from: usize,
    ) {
        let mut graph = PlanGraph::new(true);
        graph.map_join_operator("outer".into(), vec![], "a".into(), 1);
        graph.enter_scope();
        graph.enter_operator("a".into(), entered.into());
        graph.map_join_operator("inner".into(), vec![entered.into()], "b".into(), 1);
        graph.leave_scope().unwrap();
        graph.inspect_size_operator("a".into(), "A".into());
        let nodes = graph.nodes();

        assert_eq!(
            nodes[2].parents,
            vec![1],
            "the inner step reads the entered binding"
        );
        assert_eq!(nodes[3].parents, vec![inspected_from]);
    }
}
