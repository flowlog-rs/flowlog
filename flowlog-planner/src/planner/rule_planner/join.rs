//! The join step: joins the two positive atoms the optimizer chose, then
//! folds to a fixpoint.
//!
//! - `range`: the range a join on no key is looked up by.

use flowlog_parser::ComparisonOperator;
use flowlog_parser::Variable;
use tracing::trace;

use super::RulePlanner;
use crate::catalog::ArithmeticPos;
use crate::catalog::AtomArgumentSignature;
use crate::catalog::AtomSignature;
use crate::catalog::Catalog;
use crate::catalog::ComparisonExprPos;
use crate::catalog::JoinPredicates;
use crate::planner::KeyValueLayout;
use crate::planner::PlanError;
use crate::planner::TransformationInfo;

mod range;

pub use range::End;
pub use range::Range;
pub use range::Side;

// =========================================================================
// Join
// =========================================================================
impl RulePlanner {
    /// Joins two positive atoms, then folds to a fixpoint.
    pub(crate) fn join(
        &mut self,
        catalog: &mut Catalog,
        join_tuple_index: (usize, usize),
    ) -> Result<(), PlanError> {
        let lhs_body_index = catalog.positive_atom_rhs_id(join_tuple_index.0)?;
        let rhs_body_index = catalog.positive_atom_rhs_id(join_tuple_index.1)?;
        let lhs_name = catalog.positive_atom_name(join_tuple_index.0)?;
        let rhs_name = catalog.positive_atom_name(join_tuple_index.1)?;
        trace!(
            "Join:\n  LHS atom: ({}, {})\n RHS atom: ({}, {})",
            lhs_name, lhs_body_index, rhs_name, rhs_body_index,
        );

        // Turn spanning equalities into shared join columns when the two
        // atoms would otherwise cross-product
        self.apply_equijoin_fusion(catalog, join_tuple_index)?;

        // Premap EDB atoms to match required key/value layouts
        self.apply_join_premaps(catalog, join_tuple_index)?;

        // Execute the initial join between the two selected atoms
        self.apply_join(catalog, join_tuple_index)?;
        trace!("Catalog:\n{}", catalog);
        trace!("{}", "-".repeat(60));

        self.fold_to_fixpoint(catalog)
    }

    /// Fuses spanning equalities between the two join atoms into
    /// shadow-column join keys, consuming the fused equalities. A value is
    /// a key once: an equality that reads it again filters the other atom,
    /// so `A(x, y), B(z), z = x, z = y` joins on `z = x` the rows of `A`
    /// where `x = y`.
    fn apply_equijoin_fusion(
        &mut self,
        catalog: &mut Catalog,
        join_tuple_index: (usize, usize),
    ) -> Result<(), PlanError> {
        // `A(x), B(y), x + 1 = y + 2` shares no variable, so the join would
        // be an empty-key cross product with the equality as a post-join
        // filter. Materializing each side as a column under one shared name
        // — `π⁺[x+1->k](A) ⋈[k] π⁺[y+2->k](B)` — turns it into a hash join,
        // and the equality is dropped: the shadow-column match *is* the
        // equality.
        let (lhs_idx, rhs_idx) = join_tuple_index;

        // Gate: only pairs with no shared variable (an otherwise-keyed join
        // is fine as-is; the equality stays a cheap post-join filter).
        if catalog.positive_atoms_share_variable(lhs_idx, rhs_idx)? {
            return Ok(());
        }

        let fusable = catalog.equijoin_keys_for_pair(lhs_idx, rhs_idx)?;
        if fusable.is_empty() {
            return Ok(());
        }

        // One shadow column per key side that needs it: when a side is
        // already a bare variable, the other side shadows *its name* (no new
        // column on the bare side); when both sides are computed, both shadow
        // a fresh name.
        let mut keys: Vec<ComparisonExprPos> = Vec::new();
        let mut lhs_shadows: Vec<(Variable, ArithmeticPos)> = Vec::new();
        let mut rhs_shadows: Vec<(Variable, ArithmeticPos)> = Vec::new();
        let mut lhs_filters: Vec<ComparisonExprPos> = Vec::new();
        let mut rhs_filters: Vec<ComparisonExprPos> = Vec::new();
        let consumed: Vec<usize> = fusable.iter().map(|&(comp_id, ..)| comp_id).collect();
        for (comp_id, l, r) in fusable {
            // Keying on a variable twice would give the other atom two
            // columns of its name, and a join matches one column per name.
            // A value that is already a key equals that key's other side,
            // so the second equality holds exactly where that side equals
            // the new value: a filter on the one atom that has both.
            let key = keys
                .iter()
                .find(|key| *key.left() == l || *key.right() == r);
            if let Some(key) = key {
                if *key.left() != l {
                    lhs_filters.push(ComparisonExprPos::from_parts(
                        key.left().clone(),
                        ComparisonOperator::Equal,
                        l,
                    ));
                }
                if *key.right() != r {
                    rhs_filters.push(ComparisonExprPos::from_parts(
                        key.right().clone(),
                        ComparisonOperator::Equal,
                        r,
                    ));
                }
                continue;
            }
            match (l.plain_var(), r.plain_var()) {
                (_, Some(sig)) => {
                    lhs_shadows.push((catalog.signature_to_variable(&sig)?.clone(), l.clone()));
                }
                (Some(sig), None) => {
                    rhs_shadows.push((catalog.signature_to_variable(&sig)?.clone(), r.clone()));
                }
                (None, None) => {
                    let name = Variable::EquijoinKey(comp_id);
                    lhs_shadows.push((name.clone(), l.clone()));
                    rhs_shadows.push((name, r.clone()));
                }
            }
            keys.push(ComparisonExprPos::from_parts(
                l,
                ComparisonOperator::Equal,
                r,
            ));
        }

        for (atom_idx, shadows, filters) in [
            (lhs_idx, lhs_shadows, lhs_filters),
            (rhs_idx, rhs_shadows, rhs_filters),
        ] {
            if !shadows.is_empty() || !filters.is_empty() {
                self.create_shadow_column_premap(catalog, atom_idx, shadows, filters)?;
            }
        }

        catalog.consume_comparisons(&consumed)?;
        Ok(())
    }

    /// Premaps EDB atoms to match required key/value layouts.
    fn apply_join_premaps(
        &mut self,
        catalog: &mut Catalog,
        join_tuple_index: (usize, usize),
    ) -> Result<(), PlanError> {
        let (lhs_idx, rhs_idx) = join_tuple_index;
        for idx in [lhs_idx, rhs_idx] {
            if catalog
                .original_atom_fingerprints()
                .contains(&catalog.positive_atom_fingerprint(idx)?)
            {
                self.create_edb_premap_transformations(catalog, idx, true)?;
            }
        }
        Ok(())
    }

    /// Applies a join transformation between two positive atoms.
    fn apply_join(
        &mut self,
        catalog: &mut Catalog,
        join_tuple_index: (usize, usize),
    ) -> Result<(), PlanError> {
        let current_transformation_index = self.transformation_infos.len();
        let (lhs_idx, rhs_idx) = join_tuple_index;

        // Extract LHS atom information and register as consumer
        let lhs_pos_fp = catalog.positive_atom_fingerprint(lhs_idx)?;
        let left_atom_signature = AtomSignature::new(true, lhs_idx);
        let left_atom_argument_signatures =
            catalog.positive_atom_argument_signature(lhs_idx)?.to_vec();

        self.insert_consumer(
            catalog.original_atom_fingerprints(),
            lhs_pos_fp,
            current_transformation_index,
        )?;

        // Extract RHS atom information and register as consumer
        let rhs_pos_fp = catalog.positive_atom_fingerprint(rhs_idx)?;
        let right_atom_signature = AtomSignature::new(true, rhs_idx);
        let right_atom_argument_signatures =
            catalog.positive_atom_argument_signature(rhs_idx)?.to_vec();

        self.insert_consumer(
            catalog.original_atom_fingerprints(),
            rhs_pos_fp,
            current_transformation_index,
        )?;

        // Partition arguments into join keys and payload values
        let (lhs_keys, lhs_vals, rhs_keys, rhs_vals) = Self::partition_shared_keys(
            catalog,
            &left_atom_argument_signatures,
            &right_atom_argument_signatures,
        )?;
        trace!("Join keys: {:?}", lhs_keys);
        trace!("Join LHS values: {:?}", lhs_vals);
        trace!("Join RHS values: {:?}", rhs_vals);

        // Construct output argument list: keys + LHS values + RHS values
        let new_arguments_list: Vec<AtomArgumentSignature> = lhs_keys
            .iter()
            .chain(lhs_vals.iter())
            .chain(rhs_vals.iter())
            .map(|pos| *pos.init().as_var_signature().unwrap())
            .collect();

        // Create the join transformation with proper key-value layouts
        let lhs_name = catalog.positive_atom_name(lhs_idx)?.to_string();
        let rhs_name = catalog.positive_atom_name(rhs_idx)?.to_string();
        let lhs_key_names = Self::attrs_from_positions(&lhs_keys, catalog)?;
        let new_name = Self::join_name(&lhs_name, &rhs_name, &lhs_key_names);
        let tx = TransformationInfo::join_to_kv(
            lhs_pos_fp,
            lhs_name,
            rhs_pos_fp,
            rhs_name,
            new_name.clone(),
            KeyValueLayout::new(lhs_keys.clone(), lhs_vals.clone()),
            KeyValueLayout::new(rhs_keys, rhs_vals.clone()),
            KeyValueLayout::new(
                lhs_keys,
                lhs_vals.iter().chain(rhs_vals.iter()).cloned().collect(),
            ),
            JoinPredicates::default(),
        );

        let new_fp = tx.output_info_fp();

        self.insert_producer(new_fp, current_transformation_index);

        self.push_transformation(tx, catalog, "Join")?;

        // Update catalog with the new joined atom
        catalog.join_modify(
            left_atom_signature,
            right_atom_signature,
            &new_arguments_list,
            &new_name,
            new_fp,
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::test_harness::rule_planner;

    /// The single `JoinToKV` a planned 2-atom join must contain.
    fn find_join(planner: &RulePlanner) -> &TransformationInfo {
        planner
            .transformation_infos()
            .iter()
            .find(|t| matches!(t, TransformationInfo::JoinToKV { .. }))
            .expect("JoinToKV transformation missing")
    }

    /// `Out(x, z) :- A(x, y), B(y, z).` — shared var `y` is the join key.
    /// Core must emit a `JoinToKV` whose output layout has `y` as the sole
    /// join key, `x` (from A) and `z` (from B) as values, and both input
    /// layouts keyed on `y`. A broken `partition_shared_keys` would route
    /// `x` or `z` to the key position (cross product with wrong semantics)
    /// or route `y` to values (no join at all, just stapling two streams).
    ///
    /// Signatures are captured before `join()` runs because the pass
    /// calls `update_rule` under the hood, rebuilding the catalog's
    /// sig→name map around the joined atom. We compare by sig identity,
    /// which pins each slot to the exact source-level argument regardless
    /// of any post-join name remapping.
    #[test]
    fn join_emits_join_to_kv_with_shared_key_as_join_key() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(a: int32, b: int32)\n\
            .decl B(a: int32, b: int32)\n\
            .decl Out(x: int32, z: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, z) :- A(x, y), B(y, z).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");

        // Pin each source var to its pre-join argument signature.
        let a_sigs = catalog
            .positive_atom_argument_signature(0)
            .expect("first atom")
            .to_vec();
        let b_sigs = catalog
            .positive_atom_argument_signature(1)
            .expect("second atom")
            .to_vec();
        let x_in_a = a_sigs[0];
        let y_in_a = a_sigs[1];
        let y_in_b = b_sigs[0];
        let z_in_b = b_sigs[1];

        planner.join(&mut catalog, (0, 1)).expect("join");

        let join = find_join(&planner);

        let sig_of = |pos: &ArithmeticPos| *pos.init().as_var_signature().expect("var signature");

        let out = join.output_kv_layout();
        assert_eq!(out.key().len(), 1, "exactly one join key");
        assert_eq!(
            sig_of(&out.key()[0]),
            y_in_a,
            "join key must be `y` from LHS (A's arg 1)"
        );
        assert_eq!(out.value().len(), 2, "two payload values");
        assert_eq!(
            sig_of(&out.value()[0]),
            x_in_a,
            "first output value must be `x` from LHS"
        );
        assert_eq!(
            sig_of(&out.value()[1]),
            z_in_b,
            "second output value must be `z` from RHS"
        );

        // Both input layouts must also be keyed on `y` — if either side
        // was keyed on its own local var, the join degenerates.
        let (left, right) = join.input_kv_layout();
        let right = right.expect("JoinToKV has a right input layout");
        assert_eq!(sig_of(&left.key()[0]), y_in_a, "LHS input keyed on `y`");
        assert_eq!(sig_of(&right.key()[0]), y_in_b, "RHS input keyed on `y`");
        assert_eq!(sig_of(&left.value()[0]), x_in_a, "LHS payload is `x`");
        assert_eq!(sig_of(&right.value()[0]), z_in_b, "RHS payload is `z`");

        // Post-state: the join step must leave the catalog reduced to one atom
        // (the join result) and flagged planned. A planner that emitted
        // the right JoinToKV but forgot to call `catalog.join_modify`
        // would fail here but pass the structural checks above.
        assert_eq!(
            catalog.positive_atom_number(),
            1,
            "two atoms must collapse into one after the join"
        );
        assert!(
            catalog.is_planned(),
            "catalog should be flagged planned after a complete 2-atom join"
        );
    }

    /// Shared body for the equi-join fusion tests: plan the single rule of
    /// `program`, then assert the join is keyed (`key_len` keys per side),
    /// `n_computed_cols` computed shadow columns were materialized, and the
    /// equality was consumed (catalog fully planned, no residual filter).
    fn assert_equijoin_fused(program: &str, key_len: usize, n_computed_cols: usize) {
        let (mut planner, mut catalog) = rule_planner(program);
        planner.prepare(&mut catalog).expect("prepare");
        planner.join(&mut catalog, (0, 1)).expect("join");

        let join = find_join(&planner);
        let (left, right) = join.input_kv_layout();
        let right = right.expect("JoinToKV has a right input layout");
        assert_eq!(left.key().len(), key_len, "LHS keyed, not cross product");
        assert_eq!(right.key().len(), key_len, "RHS keyed, not cross product");
        // Join keys are plain columns of the (premapped) atoms; the computed
        // expressions live in the premaps, not the join.
        assert!(left.key().iter().all(|p| p.plain_var().is_some()));
        assert!(right.key().iter().all(|p| p.plain_var().is_some()));

        let computed_cols: usize = planner
            .transformation_infos()
            .iter()
            .filter(|t| matches!(t, TransformationInfo::KVToKV { .. }))
            .map(|t| {
                t.output_kv_layout()
                    .value()
                    .iter()
                    .filter(|p| p.plain_var().is_none())
                    .count()
            })
            .sum();
        assert_eq!(
            computed_cols, n_computed_cols,
            "materialized computed columns"
        );

        assert!(
            catalog.is_planned(),
            "equality must be consumed by the fusion — planned, no residual"
        );
    }

    /// `Out(x, y) :- A(x), B(y), x + 1 = y + 2.` — no shared variable, but a
    /// spanning arithmetic equality. Both sides materialize a computed column
    /// under one fresh shared name and the join keys on it.
    #[test]
    fn join_fuses_spanning_arithmetic_equality() {
        assert_equijoin_fused(
            "\
            .decl A(x: int32)\n\
            .decl B(y: int32)\n\
            .decl Out(x: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, y) :- A(x), B(y), x + 1 = y + 2.\n",
            1,
            2,
        );
    }

    /// `x = y` with distinct names: one premap materializes `x` under the
    /// name `y` (a plain column copy — not computed), making it a shared var.
    #[test]
    fn join_fuses_plain_var_spanning_equality() {
        assert_equijoin_fused(
            "\
            .decl A(x: int32)\n\
            .decl B(y: int32)\n\
            .decl Out(x: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, y) :- A(x), B(y), x = y.\n",
            1,
            0,
        );
    }

    /// Tuple destructure `c = (v, w)` desugars to the spanning projection
    /// equality `c.0 = v` (the DOOP context shape). The lhs materializes the
    /// projection; the rhs keys on `v` directly.
    #[test]
    fn join_fuses_tuple_projection_equality() {
        assert_equijoin_fused(
            "\
            .type P = (a: int32, b: int32)\n\
            .decl Base(a: int32, b: int32)\n\
            .decl Mk(c: P)\n\
            .decl Val(v: int32, t: int32)\n\
            .decl Out(v: int32, t: int32)\n\
            .input Base(IO=\"file\", filename=\"Base.csv\", delimiter=\",\")\n\
            .input Val(IO=\"file\", filename=\"Val.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(v, t) :- Mk(c), Val(v, t), c = (v, w).\n\
            Mk(c) :- Base(a, b), c = (a, b).\n",
            1,
            1,
        );
    }

    /// Two spanning equalities between one pair → composite two-column key;
    /// also exercises descending-order comparison consumption.
    #[test]
    fn join_fuses_composite_equijoin_key() {
        assert_equijoin_fused(
            "\
            .decl A(x: int32, w: int32)\n\
            .decl B(y: int32, z: int32)\n\
            .decl Out(x: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, y) :- A(x, w), B(y, z), x + 1 = y + 2, w = z + 3.\n",
            2,
            3,
        );
    }

    /// A value two equalities read is one key, whichever atom has it, and
    /// the second equality filters the other atom.
    // Cases: equalities, keys of `[A, B]`, filters on `[A, B]`.
    #[rstest]
    #[case::value_of_the_right_atom("z = x, z = y", ["0.0", "1.0"], ["[0.0 = 0.1]", ""])]
    #[case::value_of_the_left_atom("x = z, x = w", ["0.0", "1.0"], ["", "[1.0 = 1.1]"])]
    #[case::value_of_each_atom(
        "x = z, x = w, y = z",
        ["0.0", "1.0"],
        ["[0.0 = 0.1]", "[1.0 = 1.1]"]
    )]
    #[case::computed_value("x + 1 = z, x + 1 = w", ["0.0 + 1", "1.0"], ["", "[1.0 = 1.1]"])]
    #[case::against_computed_values(
        "x = z + 1, x = w + 2",
        ["0.0", "1.0 + 1"],
        ["", "[1.0 + 1 = 1.1 + 2]"]
    )]
    #[case::equality_written_twice("x = z, z = x", ["0.0", "1.0"], ["", ""])]
    #[case::value_of_the_first_of_two_keys(
        "x = z, y = w, x = k",
        ["0.0, 0.1", "1.0, 1.1"],
        ["", "[1.0 = 1.2]"]
    )]
    #[case::value_of_the_second_of_two_keys(
        "x = z, y = w, y = k",
        ["0.0, 0.1", "1.0, 1.1"],
        ["", "[1.1 = 1.2]"]
    )]
    fn a_value_two_equalities_read_is_one_join_key(
        #[case] equalities: &str,
        #[case] expected_keys: [&str; 2],
        #[case] expected_filters: [&str; 2],
    ) {
        let (mut planner, mut catalog) = rule_planner(&format!(
            "\
            .decl A(x: int32, y: int32)\n\
            .decl B(z: int32, w: int32, k: int32)\n\
            .decl Out(x: int32, y: int32, z: int32, w: int32, k: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, y, z, w, k) :- A(x, y), B(z, w, k), {equalities}.\n"
        ));
        planner.prepare(&mut catalog).expect("prepare");
        let atom_fps = [0, 1].map(|idx| catalog.positive_atom_fingerprint(idx).expect("an atom"));
        planner.join(&mut catalog, (0, 1)).expect("join");

        let maps = atom_fps.map(|atom_fp| {
            planner
                .transformation_infos()
                .iter()
                .find(|info| info.input_info_fp() == (atom_fp, None))
                .expect("a map reads the atom")
        });
        let (left, right) = find_join(&planner).input_kv_layout();
        let inputs = [left, right.expect("right layout")];
        // The join keys on columns its inputs already hold, so the map that
        // writes such a column says what the key is.
        let keys = [0, 1].map(|side| {
            let columns = maps[side].output_kv_layout().value();
            let exprs: Vec<String> = inputs[side]
                .key()
                .iter()
                .map(|key| key.plain_var().expect("a key is a column"))
                .map(|column| columns[column.argument_id()].to_string())
                .collect();
            exprs.join(", ")
        });
        assert_eq!(keys, expected_keys);
        let filters = maps.map(|map| map.kv_predicates().to_string());
        assert_eq!(filters, expected_filters);
    }

    /// No connecting condition at all: the empty-key cross product must be
    /// preserved untouched — fusion only fires on a consumable equality.
    #[test]
    fn join_preserves_genuine_cross_product() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(x: int32)\n\
            .decl B(y: int32)\n\
            .decl Out(x: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, y) :- A(x), B(y).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");
        planner.join(&mut catalog, (0, 1)).expect("join");

        let join = find_join(&planner);
        let (left, right) = join.input_kv_layout();
        assert!(left.key().is_empty(), "no fabricated join key");
        assert!(right.expect("right layout").key().is_empty());
        assert!(catalog.is_planned());
    }
}
