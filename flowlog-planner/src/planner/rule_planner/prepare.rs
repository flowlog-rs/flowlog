//! Prepare logic for rule planning.
//!
//! This module implements the prepare phase of rule planning, focusing on applying
//! local filters (variable equality, constant equality, and placeholders) to simplify
//! the rule before the first step, a join or an aggregate.
//!
//! It is socalled "alpha-elimination" because it eliminates variables by applying
//! constraints, similar GYO algorithm to determine acyclicity.
//!
//! Formally, this phase can be found at Wang, Qichen, et al. "Yannakakis+: Practical
//! Acyclic Query Evaluation with Theoretical Guarantees." Proceedings of the ACM on
//! Management of Data 3.3 (2025): 1-28, as part of algorithm 1.

use flowlog_parser::Constant;
use tracing::trace;

use super::RulePlanner;
use crate::catalog::ArithmeticPos;
use crate::catalog::AtomArgumentSignature;
use crate::catalog::AtomSignature;
use crate::catalog::Catalog;
use crate::catalog::KvPredicates;
use crate::catalog::PatternMatch;
use crate::planner::KeyValueLayout;
use crate::planner::PlanError;
use crate::planner::TransformationInfo;

// =========================================================================
// Prepare Planning
// =========================================================================
impl RulePlanner {
    /// Run the prepare phase for a single rule.
    ///
    /// Each atom with patterns first becomes one of plain columns
    /// ([`Self::apply_patterns`]): what comes after tells atoms by the
    /// variables they hold, and may reorder the comparisons that read them.
    ///
    /// Then this repeatedly applies (in order):
    /// 1) Local filters (var=var, var=const, placeholder)
    /// 2) (Anti-)semijoins and comparison pushdown
    /// 3) Projection that removes unused arguments
    ///
    /// The loop stops when a full iteration makes no changes.
    pub(crate) fn prepare(&mut self, catalog: &mut Catalog) -> Result<(), PlanError> {
        while let Some(atom_index) = catalog.first_atom_with_pattern() {
            self.apply_patterns(catalog, atom_index)?;
        }

        let mut step = 0;

        loop {
            // 1) Try filters first to maximize early pruning and simplify later steps.
            if self.apply_filter(catalog)? {
                step += 1;
                trace!("Prepare Step {}: filter applied", step);
                trace!("Catalog:\n{}", catalog);
                trace!("{}", "-".repeat(60));
                continue;
            }

            // 2) Then (anti-)semijoins and comparison pushdown.
            if self.apply_semijoin(catalog)? {
                step += 1;
                trace!("Prepare Step {}: semijoin applied", step);
                trace!("Catalog:\n{}", catalog);
                trace!("{}", "-".repeat(60));
                continue;
            }

            // 3) Finally, remove any arguments that no longer contribute to outputs.
            if self.remove_unused_arguments(catalog)? {
                step += 1;
                trace!("Prepare Step {}: unused arguments removed", step);
                trace!("Catalog:\n{}", catalog);
                trace!("{}", "-".repeat(60));
                continue;
            }

            // Nothing else to do in this phase.
            break;
        }
        Ok(())
    }
}

// =========================================================================
// Pattern pass (private)
// =========================================================================
impl RulePlanner {
    /// Reads positive atom `atom_index` through its patterns: keeps the rows
    /// they match, and makes each field a variable names a column. The atom
    /// left in the body holds its variables as any other does.
    fn apply_patterns(
        &mut self,
        catalog: &mut Catalog,
        atom_index: usize,
    ) -> Result<(), PlanError> {
        let current_transformation_index = self.transformation_infos.len();
        let atom_signature = AtomSignature::new(true, atom_index);
        let PatternMatch {
            filters,
            arguments,
            values,
        } = catalog.resolve_patterns(atom_index)?;
        let (args, atom_fp, _atom_id, input_name) = catalog.resolve_atom(&atom_signature)?;
        let input_name = input_name.to_string();
        let in_vals: Vec<_> = args
            .iter()
            .map(|&sig| ArithmeticPos::from_var_signature(sig))
            .collect();

        self.insert_consumer(
            catalog.original_atom_fingerprints(),
            atom_fp,
            current_transformation_index,
        )?;

        let rhs_index = catalog.rhs_index_from_signature(atom_signature)?;
        let new_name = format!("match[{}]", catalog.rule().rhs()[rhs_index]);
        let tx = TransformationInfo::kv_to_kv(
            atom_fp,
            input_name,
            new_name.clone(),
            catalog.original_atom_fingerprints().contains(&atom_fp),
            KeyValueLayout::new(Vec::new(), in_vals),
            KeyValueLayout::new(Vec::new(), values),
            KvPredicates {
                compare_exprs: filters,
                ..Default::default()
            },
        );
        let new_fp = tx.output_info_fp();
        self.insert_producer(new_fp, current_transformation_index);
        self.push_transformation(tx, catalog, "Pattern")?;

        catalog.replace_atom_modify(atom_signature, arguments, new_name, new_fp)?;
        Ok(())
    }
}

// =========================================================================
// Filter pass (private)
// =========================================================================
impl RulePlanner {
    /// Try to apply any available filter in priority order.
    fn apply_filter(&mut self, catalog: &mut Catalog) -> Result<bool, PlanError> {
        // (1) var == var
        if let Some((&left, &right)) = catalog.filters().var_eq_map().iter().next() {
            let rhs_index = catalog.rhs_index_from_signature(*left.atom_signature())?;
            trace!(
                "Variables equality filter:\n  Atom: {}\n  Arguments: {} == {}",
                rhs_index, left, right
            );
            return self.apply_var_equality_filter(catalog, left, right);
        }

        // (2) var == const
        if let Some((&var_sig, const_val)) = catalog.filters().const_map().iter().next() {
            let rhs_index = catalog.rhs_index_from_signature(*var_sig.atom_signature())?;
            trace!(
                "Constant equality filter:\n  Atom: {}\n  Arguments: {} == {}",
                rhs_index, var_sig, const_val
            );
            return self.apply_const_equality_filter(catalog, var_sig, const_val.clone());
        }

        // (3) placeholder
        if let Some(&var_sig) = catalog.filters().placeholder_set().iter().next() {
            let rhs_index = catalog.rhs_index_from_signature(*var_sig.atom_signature())?;
            trace!(
                "Placeholder filter:\n  Atom: {}\n  Arguments: {}",
                rhs_index, var_sig
            );
            return self.apply_placeholder_filter(catalog, var_sig);
        }

        Ok(false)
    }

    /// Apply a variable equality filter (var1 == var2) by filtering and projecting
    /// away one of the equal variables.
    fn apply_var_equality_filter(
        &mut self,
        catalog: &mut Catalog,
        left: AtomArgumentSignature,
        right: AtomArgumentSignature,
    ) -> Result<bool, PlanError> {
        // Canonicalize the kept/dropped order by argument id (lower-id slot survives).
        let (kept, dropped) = if left.argument_id() <= right.argument_id() {
            (left, right)
        } else {
            (right, left)
        };

        self.apply_drop_one_arg(
            catalog,
            dropped,
            KvPredicates {
                var_eq: vec![(kept, dropped)],
                ..Default::default()
            },
            "Var-eq",
        )
    }

    /// Apply a constant equality filter (var == const) and project away the filtered column.
    fn apply_const_equality_filter(
        &mut self,
        catalog: &mut Catalog,
        var_sig: AtomArgumentSignature,
        const_val: Constant,
    ) -> Result<bool, PlanError> {
        self.apply_drop_one_arg(
            catalog,
            var_sig,
            KvPredicates {
                const_eq: vec![(var_sig, const_val)],
                ..Default::default()
            },
            "Const-eq",
        )
    }

    /// Apply a placeholder filter and project away its column.
    fn apply_placeholder_filter(
        &mut self,
        catalog: &mut Catalog,
        var_sig: AtomArgumentSignature,
    ) -> Result<bool, PlanError> {
        self.apply_drop_one_arg(catalog, var_sig, KvPredicates::default(), "Placeholder")
    }

    /// Drop a single argument from one atom and record the resulting kv→kv
    /// transformation along with the supplied `predicates` payload.
    ///
    /// Shared scaffolding for the three filter passes above: each one
    /// projects exactly one column away and differs only in which
    /// `KvPredicates` it attaches and which trace label to log.
    fn apply_drop_one_arg(
        &mut self,
        catalog: &mut Catalog,
        drop_sig: AtomArgumentSignature,
        predicates: KvPredicates,
        label: &str,
    ) -> Result<bool, PlanError> {
        let current_transformation_index = self.transformation_infos.len();
        let atom_signature = drop_sig.atom_signature();
        let (args, atom_fp, _atom_id, input_name) = catalog.resolve_atom(atom_signature)?;
        let input_name = input_name.to_string();

        self.insert_consumer(
            catalog.original_atom_fingerprints(),
            atom_fp,
            current_transformation_index,
        )?;

        let in_vals: Vec<_> = args
            .iter()
            .map(|&sig| ArithmeticPos::from_var_signature(sig))
            .collect();

        let out_vals = Self::out_values_excluding(args, drop_sig);
        trace!("Output values after dropping {}: {:?}", drop_sig, out_vals);

        let kept_attrs = Self::attrs_from_positions(&out_vals, catalog)?;
        let new_name = Self::proj_name(&input_name, &kept_attrs);
        let is_original = catalog.original_atom_fingerprints().contains(&atom_fp);
        let tx = TransformationInfo::kv_to_kv(
            atom_fp,
            input_name,
            new_name.clone(),
            is_original,
            KeyValueLayout::new(vec![], in_vals),
            KeyValueLayout::new(vec![], out_vals),
            predicates,
        );

        let new_fp = tx.output_info_fp();
        self.insert_producer(new_fp, current_transformation_index);

        self.push_transformation(tx, catalog, label)?;
        catalog.projection_modify(*atom_signature, vec![drop_sig], new_name, new_fp)?;

        Ok(true)
    }

    /// Build output expressions excluding a specific argument signature.
    #[inline]
    fn out_values_excluding(
        args: &[AtomArgumentSignature],
        drop_sig: AtomArgumentSignature,
    ) -> Vec<ArithmeticPos> {
        args.iter()
            .filter(|&sig| *sig != drop_sig)
            .map(|&sig| ArithmeticPos::from_var_signature(sig))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::DataType;
    use flowlog_parser::Variable;

    use super::*;
    use crate::optimizer::Optimizer;
    use crate::test_harness::recursive_rule_planner;
    use crate::test_harness::rule_planner;
    use crate::test_harness::shown;

    /// Joins the planner emitted, in plan order.
    fn joins(planner: &RulePlanner) -> Vec<&TransformationInfo> {
        planner
            .transformation_infos()
            .iter()
            .filter(|tx| matches!(tx, TransformationInfo::JoinToKV { .. }))
            .collect()
    }

    /// Names of the positive atoms left in the catalog, in body order.
    fn positive_names(catalog: &Catalog) -> Vec<String> {
        (0..catalog.positive_atom_number())
            .map(|index| catalog.positive_atom_name(index).unwrap().to_string())
            .collect()
    }

    /// A field a pattern names is a column once the first step has read it,
    /// so a comparison over it is pushed down as one over any column is,
    /// and keeps its place among them: `10 / x` runs on no row `n != 0`
    /// rejects.
    #[test]
    fn comparisons_over_a_field_run_after_its_pattern_in_source_order() {
        let (mut planner, mut catalog) = rule_planner(
            ".type Val = Cst { v: int32 }\n\
             .decl In(x: int32)\n.input In\n\
             .decl Vals(x: int32, v: Val)\n\
             .decl Out(x: int32, n: int32)\n.output Out\n\
             Out(x, n) :- Vals(x, $Cst(n)), n != 0, 10 / x > 0.\n\
             Vals(x, $Cst(x)) :- In(x).\n",
        );

        planner.prepare(&mut catalog).unwrap();

        let steps = planner.transformation_infos();
        let comparisons: Vec<Vec<String>> = steps
            .iter()
            .map(|step| shown(&step.kv_predicates().compare_exprs))
            .collect();
        assert_eq!(
            comparisons,
            [
                ["[(0.1) is $Cst = True]"],
                ["[0.1 != 0]"],
                ["[10 / 0.0 > 0]"]
            ]
        );
    }

    #[test]
    fn same_variable_atoms_need_one_join_per_eliminated_atom() {
        let mut source = String::from(".decl Out(x: int32)\n.output Out\n");
        for index in 0..8 {
            source.push_str(&format!(".decl E{index}(x: int32)\n.input E{index}\n"));
        }
        source.push_str("Out(x) :- E0(x), E1(x), E2(x), E3(x), E4(x), E5(x), E6(x), E7(x).\n");
        let (mut planner, mut catalog) = rule_planner(&source);

        planner.prepare(&mut catalog).unwrap();

        let joins = planner
            .transformation_infos()
            .iter()
            .filter(|tx| matches!(tx, TransformationInfo::JoinToKV { .. }))
            .count();
        assert_eq!(joins, 7);
        assert!(catalog.is_planned());
    }

    #[test]
    fn equal_variable_atoms_fold_into_one_join() {
        let (mut planner, mut catalog) = rule_planner(
            ".decl A(x: int32)\n.input A\n\
             .decl B(x: int32, y: int32)\n.input B\n\
             .decl C(y: int32, x: int32)\n.input C\n\
             .decl Out(x: int32, y: int32)\n.output Out\n\
             Out(x, y) :- A(x), B(x, y), C(y, x).\n",
        );

        planner.prepare(&mut catalog).unwrap();

        let joins = joins(&planner);
        assert_eq!(joins.len(), 2);
        assert_eq!(joins[0].input_name(), ("a", Some("b")));
        assert_eq!(joins[1].output_kv_layout().key().len(), 2);
        assert!(joins[1].output_kv_layout().value().is_empty());
        assert!(catalog.is_planned());
    }

    const RECURSIVE_PATH: &str = ".decl path(x: int32, y: int32)\n.output path\n\
                                  .decl edge(x: int32, y: int32)\n.input edge\n\
                                  .decl A(x: int32)\n.input A\n\
                                  path(x, z) :- path(x, y), edge(y, z), A(y).\n";

    #[test]
    fn key_only_ears_filter_the_parent_before_output_ears_attach() {
        let (mut planner, mut catalog) = recursive_rule_planner(
            ".decl path(x: int32, y: int32)\n.output path\n\
             .decl edge(x: int32, y: int32)\n.input edge\n\
             .decl allowed(x: int32)\n.input allowed\n\
             path(x, z) :- path(x, a), edge(a, b), edge(b, z), allowed(b).\n",
            &["path"],
        );

        let mut optimizer = Optimizer::new();
        optimizer.join_references = true;
        planner.plan_body(&mut catalog, &mut optimizer).unwrap();

        assert_eq!(joins(&planner)[0].input_name(), ("allowed", Some("edge")));
    }

    // Cases: heads sharing the same recursive body.
    #[rstest::rstest]
    #[case("Reachable(t)")]
    #[case("Call(i,t)")]
    #[case("Points(h,x)")]
    fn feedback_filters_invocations_before_static_ears_attach(#[case] head: &str) {
        let (mut planner, mut catalog) = recursive_rule_planner(
            &format!(
                ".decl Reachable(m:int32)\n.input Reachable\n.output Reachable\n\
                 .decl Instr(i:int32,m:int32)\n.input Instr\n\
                 .decl Base(i:int32,b:int32)\n.input Base\n\
                 .decl Points(h:int32,b:int32)\n.input Points\n.output Points\n\
                 .decl Method(i:int32,t:int32)\n.input Method\n\
                 .decl Receiver(t:int32,x:int32)\n.input Receiver\n\
                 .decl Call(i:int32,t:int32)\n.output Call\n\
                 {head} :- Reachable(m), Instr(i,m), Base(i,b), Points(h,b), Method(i,t), Receiver(t,x).\n"
            ),
            &["reachable", "points"],
        );
        let mut optimizer = Optimizer::new();
        optimizer.join_references = true;
        planner.plan_body(&mut catalog, &mut optimizer).unwrap();

        let steps = joins(&planner);
        assert_eq!(steps[0].input_name(), ("reachable", Some("instr")));
        assert_eq!(steps[1].input_name().1, Some("base"));
    }

    #[test]
    fn static_candidate_wins_over_recursive_candidate() {
        let (mut planner, mut catalog) = recursive_rule_planner(RECURSIVE_PATH, &["path"]);

        planner.prepare(&mut catalog).unwrap();

        let joins = joins(&planner);
        assert_eq!(joins.len(), 1);
        assert_eq!(joins[0].input_name(), ("a", Some("edge")));
        assert_eq!(positive_names(&catalog)[0], "path");
    }

    #[test]
    fn body_order_breaks_ties_between_static_candidates() {
        let (mut planner, mut catalog) = rule_planner(RECURSIVE_PATH);

        planner.prepare(&mut catalog).unwrap();

        let joins = joins(&planner);
        assert_eq!(joins.len(), 1);
        assert_eq!(joins[0].input_name(), ("a", Some("path")));
        assert_eq!(positive_names(&catalog)[1], "edge");
    }

    #[test]
    fn fewer_arguments_win_among_static_candidates() {
        let (mut planner, mut catalog) = rule_planner(
            ".decl A(x: int32)\n.input A\n\
             .decl C(x: int32, z: int32, w: int32)\n.input C\n\
             .decl B(x: int32, y: int32)\n.input B\n\
             .decl Out(x: int32, y: int32, z: int32, w: int32)\n.output Out\n\
             Out(x, y, z, w) :- A(x), C(x, z, w), B(x, y).\n",
        );
        planner.prepare(&mut catalog).unwrap();

        let joins = joins(&planner);
        assert_eq!(joins.len(), 1);
        assert_eq!(joins[0].input_name(), ("a", Some("b")));
        assert_eq!(positive_names(&catalog)[0], "c");
    }

    #[test]
    fn output_variables_follow_the_output_layout() {
        let (mut planner, mut catalog) = rule_planner(
            ".decl A(x: int32)\n.input A\n\
             .decl B(x: int32, y: int32)\n.input B\n\
             .decl Out(x: int32, y: int32)\n.output Out\n\
             Out(x, y) :- A(x), B(x, y).\n",
        );

        planner.prepare(&mut catalog).unwrap();

        let semijoin = planner.transformation_infos().last().unwrap();
        assert_eq!(semijoin.input_name(), ("a", Some("b")));
        assert_eq!(
            semijoin.output_variables(),
            vec![Some(&Variable::from("x")), Some(&Variable::from("y"))]
        );
    }

    #[test]
    fn anti_semijoin_reaches_one_superset() {
        let (mut planner, mut catalog) = rule_planner(
            ".decl B(x: int32, y: int32)\n.input B\n\
             .decl C(x: int32, z: int32)\n.input C\n\
             .decl N(x: int32)\n.input N\n\
             .decl Out(x: int32, y: int32, z: int32)\n.output Out\n\
             Out(x, y, z) :- B(x, y), C(x, z), !N(x).\n",
        );
        planner.prepare(&mut catalog).unwrap();

        let antijoins: Vec<_> = planner
            .transformation_infos()
            .iter()
            .filter(|tx| matches!(tx, TransformationInfo::AntiJoinToKV { .. }))
            .collect();
        assert_eq!(antijoins.len(), 1);
        assert_eq!(antijoins[0].input_name(), ("n", Some("b")));
        assert_eq!(positive_names(&catalog)[1], "c");
    }

    /// `rule` over the relations of the assignment tests, and its planner.
    fn assignment_planner(rule: &str) -> (RulePlanner, Catalog) {
        rule_planner(&format!(
            ".decl A(x: int32, y: int32)\n.input A\n\
             .decl B(y: int32, z: int32)\n.input B\n\
             .decl N(t: int32)\n.input N\n\
             .decl Out(x: int32)\n.output Out\n\
             {rule}\n"
        ))
    }

    /// Asserts that the only premap computing a column reads `input`, and
    /// that the antijoin reads the premap's rows keyed on the assigned `t`.
    fn assert_t_computed_from(planner: &RulePlanner, input: &str) {
        let infos = planner.transformation_infos();
        let computes = |tx: &&TransformationInfo| {
            let layout = tx.output_kv_layout();
            let mut columns = layout.key().iter().chain(layout.value());
            columns.any(|column| column.plain_var().is_none())
        };
        let [premap] = infos.iter().filter(computes).collect::<Vec<_>>()[..] else {
            panic!("expected one premap computing a column");
        };
        assert_eq!(premap.input_name(), (input, None));

        let antijoin = infos
            .iter()
            .find(|tx| matches!(tx, TransformationInfo::AntiJoinToKV { .. }))
            .expect("antijoin missing");
        assert_eq!(antijoin.input_name(), ("n", Some(premap.output_name())));
        let (_, rows) = antijoin.input_kv_layout();
        let keys: Vec<&Variable> = rows
            .expect("an antijoin reads two inputs")
            .key()
            .iter()
            .map(|key| &antijoin.variables()[&key.plain_var().expect("a key is a column")])
            .collect();
        assert_eq!(keys, [&Variable::from("t")]);
    }

    /// `t = x + y` reads only `A`, which computes `t` as a column for the
    /// antijoin to key on, all in prepare.
    #[test]
    fn an_atom_holding_an_assigned_value_computes_it() {
        let (mut planner, mut catalog) = assignment_planner("Out(x) :- A(x, y), t = x + y, !N(t).");

        planner.prepare(&mut catalog).unwrap();

        assert_t_computed_from(&planner, "a");
        assert!(catalog.is_planned());
    }

    /// `t = x + z` reads both atoms, so their join computes it.
    #[test]
    fn an_assigned_value_over_two_atoms_waits_for_their_join() {
        let (mut planner, mut catalog) =
            assignment_planner("Out(x) :- A(x, y), B(y, z), t = x + z, !N(t).");

        planner.prepare(&mut catalog).unwrap();
        planner.join(&mut catalog, (0, 1)).unwrap();

        assert_t_computed_from(&planner, joins(&planner)[0].output_name());
        assert!(catalog.is_planned());
    }

    /// `A(x, x)` — var_eq canonicalization must keep the lower-argument-id
    /// slot (arg 0) and drop the higher (arg 1). If the `<=` flipped, the
    /// wrong slot survives and downstream indexes go stale silently.
    #[test]
    fn prepare_var_eq_drops_canonical_slot() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(a: int32, b: int32)\n\
            .decl Out(x: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- A(x, x).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");

        let tx = planner
            .transformation_infos()
            .iter()
            .find(|t| !t.kv_predicates().var_eq.is_empty())
            .expect("var_eq transformation missing");
        let (kept, dropped) = &tx.kv_predicates().var_eq[0];
        assert_eq!(kept.argument_id(), 0, "kept sig must be arg 0");
        assert_eq!(dropped.argument_id(), 1, "dropped sig must be arg 1");
        assert_eq!(
            tx.output_kv_layout().value().len(),
            1,
            "one slot must be dropped after var_eq projection"
        );

        // Post-state: the filter must be consumed from the catalog, not
        // just "processed". A broken projection_modify that left var_eq_map
        // populated would cause prepare to loop forever or re-emit the
        // same filter.
        assert!(
            catalog.filters().var_eq_map().is_empty(),
            "var_eq filter must be consumed from catalog"
        );
    }

    /// `A(x, 5)` — const_eq must route the literal verbatim (same value,
    /// same variant). A bug that swapped or truncated the constant would
    /// silently generate wrong filters at codegen.
    #[test]
    fn prepare_const_eq_preserves_constant_value() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(a: int32, b: int32)\n\
            .decl Out(x: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- A(x, 5).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");

        let tx = planner
            .transformation_infos()
            .iter()
            .find(|t| !t.kv_predicates().const_eq.is_empty())
            .expect("const_eq transformation missing");
        assert_eq!(
            tx.kv_predicates().const_eq[0].1,
            Constant::new(DataType::Int32, "5")
        );
        assert_eq!(tx.output_kv_layout().value().len(), 1);

        assert!(
            catalog.filters().const_map().is_empty(),
            "const_eq filter must be consumed from catalog"
        );
    }

    /// `A(_, y)` — placeholder filter runs via a distinct branch. It must
    /// drop the slot WITHOUT adding anything to var_eq or const_eq. A
    /// refactor that merged placeholder handling into one of the other
    /// filter branches would miscategorize the predicate.
    #[test]
    fn prepare_placeholder_filter_runs_without_eq_predicate() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(a: int32, b: int32)\n\
            .decl Out(y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(y) :- A(_, y).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");

        let tx = planner
            .transformation_infos()
            .iter()
            .find(|t| t.kv_predicates().is_empty() && t.output_kv_layout().value().len() == 1)
            .expect("placeholder transformation missing");
        assert!(tx.kv_predicates().var_eq.is_empty());
        assert!(tx.kv_predicates().const_eq.is_empty());

        assert!(
            catalog.filters().placeholder_set().is_empty(),
            "placeholder must be consumed from catalog"
        );
    }

    /// `A(x, x, 5)` triggers BOTH var_eq and const_eq. The fixed-point
    /// `loop { if ... apply_filter ... continue; ... }` must keep going
    /// until every filter has fired. A break-instead-of-continue bug
    /// would apply exactly one filter and stop.
    #[test]
    fn prepare_fixpoint_applies_all_filters() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(a: int32, b: int32, c: int32)\n\
            .decl Out(x: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- A(x, x, 5).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");

        let txs = planner.transformation_infos();
        let var_eq_hits = txs
            .iter()
            .filter(|t| !t.kv_predicates().var_eq.is_empty())
            .count();
        let const_eq_hits = txs
            .iter()
            .filter(|t| !t.kv_predicates().const_eq.is_empty())
            .count();
        assert_eq!(var_eq_hits, 1, "var_eq filter must fire once");
        assert_eq!(const_eq_hits, 1, "const_eq filter must fire once");

        assert!(
            catalog.filters().is_empty(),
            "all filters must be consumed after fixed-point prepare"
        );
        assert!(catalog.is_planned());
    }
}
