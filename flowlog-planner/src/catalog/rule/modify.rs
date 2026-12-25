//! Catalog rewrites applied during planning.
//!
//! Each operation changes the rule body for one planning step, then
//! refreshes every derived catalog field through
//! [`Catalog::update_rule`].

use flowlog_parser::Atom;
use flowlog_parser::AtomArg;
use flowlog_parser::FlowLogRule;
use flowlog_parser::Predicate;
use flowlog_parser::Variable;

use super::Catalog;
use super::metadata_at;
use crate::catalog::AtomArgumentSignature;
use crate::catalog::AtomSignature;
use crate::catalog::CatalogError;

impl Catalog {
    /// Replaces an atom's name and fingerprint without changing its
    /// arguments or polarity.
    ///
    /// For example, mapping positive atom `0` to `A_mapped` rewrites
    /// `Out(x) :- A(x).` as `Out(x) :- A_mapped(x).`.
    pub(crate) fn map_modify(
        &mut self,
        atom_signature: AtomSignature,
        new_atom_name: String,
        new_atom_fingerprint: u64,
    ) -> Result<(), CatalogError> {
        let rhs_index = self.rhs_index_from_signature(atom_signature)?;

        let new_atom = match &self.rule.rhs()[rhs_index] {
            Predicate::PositiveAtom(atom) => Predicate::PositiveAtom(Atom::new(
                &new_atom_name,
                atom.arguments().to_vec(),
                new_atom_fingerprint,
            )),
            Predicate::NegativeAtom(atom) => Predicate::NegativeAtom(Atom::new(
                &new_atom_name,
                atom.arguments().to_vec(),
                new_atom_fingerprint,
            )),
            other @ (Predicate::Compare(_) | Predicate::Aggregate(_)) => {
                return Err(CatalogError::internal(format!(
                    "map_modify: target predicate at rhs index {rhs_index} is not an atom: {other}"
                )));
            }
        };

        self.update_rule_in_place(rhs_index, new_atom)
    }

    /// Replaces a positive atom by one of other arguments, name and
    /// fingerprint.
    ///
    /// For example, reading the field of a pattern rewrites
    /// `Out(x, n) :- A(x, $Cst(n)).` as `Out(x, n) :- A_matched(x, n).`.
    pub(crate) fn replace_atom_modify(
        &mut self,
        atom_signature: AtomSignature,
        new_arguments: Vec<AtomArg>,
        new_atom_name: String,
        new_atom_fingerprint: u64,
    ) -> Result<(), CatalogError> {
        let rhs_index = self.rhs_index_from_signature(atom_signature)?;
        if !atom_signature.is_positive() {
            return Err(CatalogError::internal(format!(
                "replace_atom_modify: target predicate at rhs index {rhs_index} is not a \
                 positive atom: {}",
                self.rule.rhs()[rhs_index]
            )));
        }
        let new_atom = Atom::new(&new_atom_name, new_arguments, new_atom_fingerprint);
        self.update_rule_in_place(rhs_index, Predicate::PositiveAtom(new_atom))
    }

    /// Appends named variable arguments to a positive atom and replaces
    /// its name and fingerprint.
    ///
    /// For example, appending `x_next` and renaming the atom to
    /// `A_with_x_next` rewrites `Out(x) :- A(x).` as
    /// `Out(x) :- A_with_x_next(x, x_next).`.
    pub(crate) fn append_arguments_modify(
        &mut self,
        atom_signature: AtomSignature,
        extra_arg_names: Vec<Variable>,
        new_atom_name: String,
        new_atom_fingerprint: u64,
    ) -> Result<(), CatalogError> {
        let rhs_index = self.rhs_index_from_signature(atom_signature)?;

        let new_atom = match &self.rule.rhs()[rhs_index] {
            Predicate::PositiveAtom(atom) => {
                let mut args = atom.arguments().to_vec();
                args.extend(extra_arg_names.into_iter().map(AtomArg::Var));
                Predicate::PositiveAtom(Atom::new(&new_atom_name, args, new_atom_fingerprint))
            }
            other @ (Predicate::NegativeAtom(_)
            | Predicate::Compare(_)
            | Predicate::Aggregate(_)) => {
                return Err(CatalogError::internal(format!(
                    "append_arguments_modify: target predicate at rhs index {rhs_index} \
                     is not a positive atom: {other}"
                )));
            }
        };

        self.update_rule_in_place(rhs_index, new_atom)
    }

    /// Drops the given arguments from an atom and replaces its name and
    /// fingerprint.
    ///
    /// For example, dropping `0.1` and renaming the atom to `A_without_y`
    /// rewrites `Out(x) :- A(x, y, z).` as
    /// `Out(x) :- A_without_y(x, z).`.
    pub(crate) fn projection_modify(
        &mut self,
        atom_signature: AtomSignature,
        arguments_to_delete: Vec<AtomArgumentSignature>,
        new_atom_name: String,
        new_atom_fingerprint: u64,
    ) -> Result<(), CatalogError> {
        for arg_sig in &arguments_to_delete {
            if *arg_sig.atom_signature() != atom_signature {
                return Err(CatalogError::internal(format!(
                    "projection_modify: argument signature {arg_sig} does not belong \
                     to target atom {atom_signature}"
                )));
            }
        }

        let rhs_index = self.rhs_index_from_signature(atom_signature)?;

        // Removing from the end keeps earlier indices stable.
        let mut arg_ids_to_delete: Vec<usize> = arguments_to_delete
            .iter()
            .map(|s| s.argument_id())
            .collect();
        arg_ids_to_delete.sort_unstable();
        arg_ids_to_delete.dedup();
        arg_ids_to_delete.reverse();

        let build_projected_atom = |atom: &Atom| -> Result<Atom, CatalogError> {
            for &arg_id in &arg_ids_to_delete {
                if arg_id >= atom.arity() {
                    return Err(CatalogError::internal(format!(
                        "projection_modify: argument id {arg_id} out of bounds for atom \
                         `{}` with arity {}",
                        atom.name(),
                        atom.arity()
                    )));
                }
            }
            let mut new_args = atom.arguments().to_vec();
            for &arg_id in &arg_ids_to_delete {
                new_args.remove(arg_id);
            }
            Ok(Atom::new(&new_atom_name, new_args, new_atom_fingerprint))
        };

        let new_atom = match &self.rule.rhs()[rhs_index] {
            Predicate::PositiveAtom(atom) => Predicate::PositiveAtom(build_projected_atom(atom)?),
            Predicate::NegativeAtom(atom) => Predicate::NegativeAtom(build_projected_atom(atom)?),
            other @ (Predicate::Compare(_) | Predicate::Aggregate(_)) => {
                return Err(CatalogError::internal(format!(
                    "projection_modify: target predicate at rhs index {rhs_index} \
                     is not an atom: {other}"
                )));
            }
        };

        self.update_rule_in_place(rhs_index, new_atom)
    }

    /// Removes the left atom and replaces the right atom with a positive
    /// joined atom using the requested arguments, name, and fingerprint.
    ///
    /// For example, joining left atom `0` with right atom `1`, using
    /// arguments `[0.0, 1.1]` and name `A_join_B`, rewrites
    /// `Out(x, z) :- A(x, y), B(y, z).` as
    /// `Out(x, z) :- A_join_B(x, z).`.
    pub(crate) fn join_modify(
        &mut self,
        left_atom_signature: AtomSignature,
        right_atom_signature: AtomSignature,
        new_arguments: &[AtomArgumentSignature],
        new_name: &str,
        new_fingerprint: u64,
    ) -> Result<(), CatalogError> {
        let left_rhs_index = self.rhs_index_from_signature(left_atom_signature)?;

        match &self.rule.rhs()[left_rhs_index] {
            Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) => {}
            other @ (Predicate::Compare(_) | Predicate::Aggregate(_)) => {
                return Err(CatalogError::internal(format!(
                    "join_modify: left predicate at rhs index {left_rhs_index} \
                     is not an atom: {other}"
                )));
            }
        }

        let right_indices =
            self.validate_atom_rhs_indices(&[right_atom_signature], "join_modify")?;
        let new_atom_args = self.lookup_arg_vars(new_arguments, "join_modify")?;
        let new_atom = Predicate::PositiveAtom(Atom::new(new_name, new_atom_args, new_fingerprint));

        self.remove_and_update_rule(left_rhs_index, right_indices, vec![new_atom])
    }

    /// Removes a comparison and replaces each target atom with a positive
    /// filtered copy using its supplied name and fingerprint.
    ///
    /// For example, atom `0` (`A`) absorbs comparison `0` (`x > 0`)
    /// and is renamed `A_with_x_gt_0`. This rewrites
    /// `Out(x) :- A(x), x > 0.` as `Out(x) :- A_with_x_gt_0(x).`.
    pub(crate) fn comparison_modify(
        &mut self,
        comparison_index: usize,
        right_atom_signatures: Vec<AtomSignature>,
        new_names: Vec<String>,
        new_fingerprints: Vec<u64>,
    ) -> Result<(), CatalogError> {
        let num_atoms = right_atom_signatures.len();
        if new_names.len() != num_atoms || new_fingerprints.len() != num_atoms {
            return Err(CatalogError::internal(format!(
                "comparison_modify: parameter length mismatch: right_atom_signatures={}, \
                 new_names={}, new_fingerprints={}",
                num_atoms,
                new_names.len(),
                new_fingerprints.len()
            )));
        }

        let comparison_rhs_index =
            self.comparison_rhs_index(comparison_index, "comparison_modify")?;

        let right_indices =
            self.validate_atom_rhs_indices(&right_atom_signatures, "comparison_modify")?;

        let new_filtered_atoms = self.build_renamed_atom_copies(
            &right_indices,
            &new_names,
            &new_fingerprints,
            "comparison_modify",
        )?;

        self.remove_and_update_rule(comparison_rhs_index, right_indices, new_filtered_atoms)
    }

    /// Removes an aggregate and adds the positive atom reading its
    /// answers, `arguments` wide, under `new_atom_name` and
    /// `new_atom_fingerprint`: in place of the atom `replaced`, or at the
    /// end of the body.
    ///
    /// For example, aggregate `0` answered in place of atom `0` (`A`) by
    /// `A_counted(x, @agg_0)` rewrites
    /// `Out(x, @agg_0) :- A(x), @agg_0 = count : { B(x, _) }.` as
    /// `Out(x, @agg_0) :- A_counted(x, @agg_0).`; answered beside it, as
    /// `Out(x, @agg_0) :- A(x), A_counted(x, @agg_0).`.
    ///
    /// # Errors
    ///
    /// Returns an internal error if `aggregate_index` is outside the
    /// aggregates or `replaced` is not a positive atom.
    pub(crate) fn aggregate_modify(
        &mut self,
        aggregate_index: usize,
        replaced: Option<AtomSignature>,
        arguments: Vec<Variable>,
        new_atom_name: String,
        new_atom_fingerprint: u64,
    ) -> Result<(), CatalogError> {
        let aggregate_rhs_index = *metadata_at(
            &self.aggregate_body_indices,
            aggregate_index,
            "aggregate body index",
        )?;
        let answers = Predicate::PositiveAtom(Atom::new(
            &new_atom_name,
            arguments.into_iter().map(AtomArg::Var).collect(),
            new_atom_fingerprint,
        ));
        let Some(replaced) = replaced else {
            let mut new_rhs = self.rule.rhs().to_vec();
            new_rhs.remove(aggregate_rhs_index);
            new_rhs.push(answers);
            let new_rule = FlowLogRule::new(self.rule.head().clone(), new_rhs);
            return self.update_rule(&new_rule);
        };
        let replaced_rhs_index = self.rhs_index_from_signature(replaced)?;
        match &self.rule.rhs()[replaced_rhs_index] {
            Predicate::PositiveAtom(_) => {}
            other @ (Predicate::NegativeAtom(_)
            | Predicate::Compare(_)
            | Predicate::Aggregate(_)) => {
                return Err(CatalogError::internal(format!(
                    "aggregate_modify: replaced predicate at rhs index {replaced_rhs_index} \
                     is not a positive atom: {other}"
                )));
            }
        }
        self.remove_and_update_rule(aggregate_rhs_index, vec![replaced_rhs_index], vec![answers])
    }

    /// Removes comparisons that a planning step has already enforced.
    ///
    /// For example, consuming comparison `0` rewrites
    /// `Out(x) :- A(x), x = 1, x < 10.` as
    /// `Out(x) :- A(x), x < 10.`.
    pub(crate) fn consume_comparisons(
        &mut self,
        comparison_indices: &[usize],
    ) -> Result<(), CatalogError> {
        // Resolve all RHS positions against the current rule, then remove in
        // descending order so removals don't shift the remaining positions;
        // one rule update recomputes the metadata once.
        let mut rhs_indices = comparison_indices
            .iter()
            .map(|&idx| self.comparison_rhs_index(idx, "consume_comparisons"))
            .collect::<Result<Vec<_>, _>>()?;
        rhs_indices.sort_unstable();
        rhs_indices.dedup();

        let mut new_rhs = self.rule.rhs().to_vec();
        for idx in rhs_indices.into_iter().rev() {
            new_rhs.remove(idx);
        }
        let new_rule = FlowLogRule::new(self.rule.head().clone(), new_rhs);
        self.update_rule(&new_rule)
    }

    // --- Helpers ---

    /// Returns the full-body index of the comparison at
    /// `comparison_index` in the catalog's comparison list.
    fn comparison_rhs_index(
        &self,
        comparison_index: usize,
        context: &str,
    ) -> Result<usize, CatalogError> {
        let comparison_predicate = self
            .comparison_predicates
            .get(comparison_index)
            .ok_or_else(|| {
                CatalogError::internal(format!(
                    "{context}: comparison index {comparison_index} out of bounds for length {}",
                    self.comparison_predicates.len()
                ))
            })?;
        self.rule
            .rhs()
            .iter()
            .enumerate()
            .find_map(|(idx, p)| match p {
                Predicate::Compare(expr) if expr == comparison_predicate => Some(idx),
                Predicate::Compare(_)
                | Predicate::PositiveAtom(_)
                | Predicate::NegativeAtom(_)
                | Predicate::Aggregate(_) => None,
            })
            .ok_or_else(|| {
                CatalogError::internal(format!(
                    "{context}: comparison predicate at index {comparison_index} \
                     not found in rule RHS"
                ))
            })
    }

    /// Returns the full-body index for each atom signature.
    ///
    /// # Errors
    ///
    /// Returns an internal error if a signature resolves to a non-atom
    /// predicate.
    fn validate_atom_rhs_indices(
        &self,
        signatures: &[AtomSignature],
        context: &str,
    ) -> Result<Vec<usize>, CatalogError> {
        signatures
            .iter()
            .map(|&sig| {
                let idx = self.rhs_index_from_signature(sig)?;
                match &self.rule.rhs()[idx] {
                    Predicate::PositiveAtom(_) | Predicate::NegativeAtom(_) => Ok(idx),
                    other @ (Predicate::Compare(_) | Predicate::Aggregate(_)) => {
                        Err(CatalogError::internal(format!(
                            "{context}: right predicate at rhs index {idx} is not an atom: {other}"
                        )))
                    }
                }
            })
            .collect()
    }

    /// Returns the variable argument at each signature.
    ///
    /// # Errors
    ///
    /// Returns an internal error if a signature has no variable mapping.
    fn lookup_arg_vars(
        &self,
        signatures: &[AtomArgumentSignature],
        context: &str,
    ) -> Result<Vec<AtomArg>, CatalogError> {
        signatures
            .iter()
            .map(|arg_sig| {
                self.argument_variables
                    .get(arg_sig)
                    .cloned()
                    .map(AtomArg::Var)
                    .ok_or_else(|| {
                        CatalogError::internal(format!(
                            "{context}: argument signature {arg_sig} not found in signature map"
                        ))
                    })
            })
            .collect()
    }

    /// Builds positive copies of the atoms at `indices`, applying the
    /// paired names and fingerprints.
    ///
    /// # Errors
    ///
    /// Returns an internal error if an index points to a non-atom
    /// predicate.
    fn build_renamed_atom_copies(
        &self,
        indices: &[usize],
        new_names: &[String],
        new_fingerprints: &[u64],
        context: &str,
    ) -> Result<Vec<Predicate>, CatalogError> {
        indices
            .iter()
            .enumerate()
            .map(|(i, &atom_idx)| {
                let args = match &self.rule.rhs()[atom_idx] {
                    Predicate::PositiveAtom(atom) | Predicate::NegativeAtom(atom) => {
                        atom.arguments().to_vec()
                    }
                    other @ (Predicate::Compare(_) | Predicate::Aggregate(_)) => {
                        return Err(CatalogError::internal(format!(
                            "{context}: expected atom predicate at rhs index {atom_idx}, got: {other}"
                        )));
                    }
                };
                let new_atom = Atom::new(&new_names[i], args, new_fingerprints[i]);
                Ok(Predicate::PositiveAtom(new_atom))
            })
            .collect()
    }

    fn update_rule_in_place(
        &mut self,
        global_rhs_idx: usize,
        new_predicate: Predicate,
    ) -> Result<(), CatalogError> {
        let mut new_rhs = self.rule.rhs().to_vec();
        new_rhs[global_rhs_idx] = new_predicate;
        let new_rule = FlowLogRule::new(self.rule.head().clone(), new_rhs);
        self.update_rule(&new_rule)
    }

    fn remove_and_update_rule(
        &mut self,
        global_rhs_index_to_remove: usize,
        global_rhs_indices_to_update: Vec<usize>,
        new_predicates: Vec<Predicate>,
    ) -> Result<(), CatalogError> {
        let mut new_rhs = self.rule.rhs().to_vec();

        for (idx, pred) in global_rhs_indices_to_update.into_iter().zip(new_predicates) {
            new_rhs[idx] = pred;
        }
        new_rhs.remove(global_rhs_index_to_remove);

        let new_rule = FlowLogRule::new(self.rule.head().clone(), new_rhs);
        self.update_rule(&new_rule)
    }
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;

    use super::*;
    use crate::test_harness::catalog;

    fn catalog_for_body(body: &str) -> Catalog {
        let source = format!(
            "\
.decl A(a: int32, b: int32, c: int32)
.decl B(a: int32, b: int32)
.decl Out()
.input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")
.input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")
.output Out
Out() :- {body}.
"
        );
        catalog(&source)
    }

    mod map_modify {
        use super::*;

        #[test]
        fn replaces_identity_without_changing_shape_or_polarity() {
            let mut catalog = catalog_for_body("A(x, y, z), !B(x, y)");
            let positive_fp = compute_fp("a_mapped");
            let negative_fp = compute_fp("b_mapped");

            catalog
                .map_modify(AtomSignature::new(true, 0), "A_mapped".into(), positive_fp)
                .expect("map positive atom");
            catalog
                .map_modify(AtomSignature::new(false, 0), "B_mapped".into(), negative_fp)
                .expect("map negative atom");

            assert_eq!(
                catalog.rule().to_string(),
                "out() :- A_mapped(x, y, z), !B_mapped(x, y)."
            );
            assert_eq!(
                catalog
                    .positive_atom_fingerprint(0)
                    .expect("positive fingerprint"),
                positive_fp
            );
            assert_eq!(
                catalog
                    .negative_atom_fingerprint(0)
                    .expect("negative fingerprint"),
                negative_fp
            );
        }
    }

    mod replace_atom_modify {
        use flowlog_parser::Variable;

        use super::*;

        #[test]
        fn replaces_the_arguments_and_identity_of_one_atom() {
            let mut catalog = catalog_for_body("A(x, y, _), B(x, y)");
            let fingerprint = compute_fp("b_matched");

            catalog
                .replace_atom_modify(
                    AtomSignature::new(true, 1),
                    vec![AtomArg::Var(Variable::from("z"))],
                    "B_matched".into(),
                    fingerprint,
                )
                .expect("replace the second atom");

            assert_eq!(
                catalog.rule().to_string(),
                "out() :- A(x, y, _), B_matched(z)."
            );
            assert_eq!(
                catalog.positive_atom_fingerprint(1).expect("fingerprint"),
                fingerprint
            );
        }

        #[test]
        fn rejects_a_negated_atom() {
            let mut catalog = catalog_for_body("A(x, y, _), !B(x, y)");
            let error = catalog
                .replace_atom_modify(AtomSignature::new(false, 0), Vec::new(), "B".into(), 0)
                .expect_err("a negated atom holds no pattern");
            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: replace_atom_modify: target \
                 predicate at rhs index 1 is not a positive atom: !B(x, y)"
            );
        }
    }

    mod append_arguments_modify {
        use super::*;

        #[test]
        fn appends_arguments_and_refreshes_argument_metadata() {
            let mut catalog = catalog_for_body("A(x, y, z)");
            let new_fp = compute_fp("a_with_x_next");

            catalog
                .append_arguments_modify(
                    AtomSignature::new(true, 0),
                    vec!["x_next".into()],
                    "A_with_x_next".into(),
                    new_fp,
                )
                .expect("append argument");

            assert_eq!(
                catalog.rule().to_string(),
                "out() :- A_with_x_next(x, y, z, x_next)."
            );
            assert_eq!(
                catalog
                    .signature_to_variable(&AtomArgumentSignature::new(
                        AtomSignature::new(true, 0),
                        3,
                    ))
                    .expect("appended argument metadata"),
                "x_next"
            );
            assert_eq!(
                catalog
                    .positive_atom_fingerprint(0)
                    .expect("positive fingerprint"),
                new_fp
            );
        }

        #[test]
        fn rejects_negative_atom() {
            let mut catalog = catalog_for_body("A(x, y, z), !B(x, y)");

            let error = catalog
                .append_arguments_modify(
                    AtomSignature::new(false, 0),
                    vec!["extra".into()],
                    "B_with_extra".into(),
                    compute_fp("b_with_extra"),
                )
                .expect_err("negative atom must be rejected");

            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: append_arguments_modify: target \
                 predicate at rhs index 1 is not a positive atom: !B(x, y)"
            );
        }
    }

    mod aggregate_modify {
        use super::*;

        #[test]
        fn answers_in_place_of_the_replaced_atom() {
            let mut catalog = catalog_for_body("A(x, y, z), c = count : { B(x, _) }, c > 0");
            let new_fp = compute_fp("a_counted");

            catalog
                .aggregate_modify(
                    0,
                    Some(AtomSignature::new(true, 0)),
                    vec!["x".into(), Variable::Aggregate(0)],
                    "A_counted".into(),
                    new_fp,
                )
                .expect("take aggregate");

            assert_eq!(
                catalog.rule().to_string(),
                "out() :- A_counted(x, @agg_0), @agg_0 > 0."
            );
            assert!(catalog.aggregate_supersets().is_empty());
            assert_eq!(catalog.comparison_supersets(), [vec![0]]);
            assert_eq!(
                catalog
                    .positive_atom_fingerprint(0)
                    .expect("positive fingerprint"),
                new_fp
            );
        }

        #[test]
        fn answers_beside_the_body_when_replacing_nothing() {
            let mut catalog = catalog_for_body("A(x, y, z), c = count : { B(x, _) }, c > 0");
            let new_fp = compute_fp("a_counted");

            catalog
                .aggregate_modify(
                    0,
                    None,
                    vec!["x".into(), Variable::Aggregate(0)],
                    "A_counted".into(),
                    new_fp,
                )
                .expect("take aggregate");

            assert_eq!(
                catalog.rule().to_string(),
                "out() :- A(x, y, z), @agg_0 > 0, A_counted(x, @agg_0)."
            );
            // The answers hold `@agg_0`, which no other atom covers.
            assert!(catalog.positive_supersets().iter().all(Vec::is_empty));
            assert_eq!(
                catalog
                    .positive_atom_fingerprint(1)
                    .expect("positive fingerprint"),
                new_fp
            );
        }

        #[test]
        fn rejects_replacing_a_negative_atom() {
            let mut catalog =
                catalog_for_body("A(x, y, z), !B(x, y), c = count : { B(x, _) }, c > 0");

            let error = catalog
                .aggregate_modify(
                    0,
                    Some(AtomSignature::new(false, 0)),
                    vec!["x".into(), Variable::Aggregate(0)],
                    "B_counted".into(),
                    compute_fp("b_counted"),
                )
                .expect_err("negative atom must be rejected");

            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: aggregate_modify: replaced \
                 predicate at rhs index 1 is not a positive atom: !B(x, y)"
            );
        }
    }

    mod projection_modify {
        use super::*;

        #[test]
        fn drops_arguments_and_reindexes_remaining_metadata() {
            let mut catalog = catalog_for_body("A(x, y, z)");
            let atom = AtomSignature::new(true, 0);

            catalog
                .projection_modify(
                    atom,
                    vec![AtomArgumentSignature::new(atom, 1)],
                    "A_without_y".into(),
                    compute_fp("a_without_y"),
                )
                .expect("project argument");

            assert_eq!(catalog.rule().to_string(), "out() :- A_without_y(x, z).");
            assert_eq!(
                catalog
                    .signature_to_variable(&AtomArgumentSignature::new(atom, 1))
                    .expect("reindexed argument metadata"),
                "z"
            );
        }

        #[test]
        fn duplicate_argument_signature_is_removed_once() {
            let mut catalog = catalog_for_body("A(x, y, z)");
            let atom = AtomSignature::new(true, 0);
            let y = AtomArgumentSignature::new(atom, 1);

            catalog
                .projection_modify(
                    atom,
                    vec![y, y],
                    "A_without_y".into(),
                    compute_fp("a_without_y"),
                )
                .expect("project duplicate signature");

            assert_eq!(catalog.rule().to_string(), "out() :- A_without_y(x, z).");
        }

        #[test]
        fn rejects_argument_from_another_atom() {
            let mut catalog = catalog_for_body("A(x, y, z), B(y, z)");

            let error = catalog
                .projection_modify(
                    AtomSignature::new(true, 0),
                    vec![AtomArgumentSignature::new(AtomSignature::new(true, 1), 0)],
                    "A_projected".into(),
                    compute_fp("a_projected"),
                )
                .expect_err("foreign argument signature must be rejected");

            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: projection_modify: argument \
                 signature 1.0 does not belong to target atom 0"
            );
        }

        #[test]
        fn rejects_argument_outside_atom_arity() {
            let mut catalog = catalog_for_body("A(x, y, z)");
            let atom = AtomSignature::new(true, 0);

            let error = catalog
                .projection_modify(
                    atom,
                    vec![AtomArgumentSignature::new(atom, 3)],
                    "A_projected".into(),
                    compute_fp("a_projected"),
                )
                .expect_err("out-of-bounds argument must be rejected");

            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: projection_modify: argument id 3 \
                 out of bounds for atom `a` with arity 3"
            );
        }
    }

    mod join_modify {
        use super::*;

        #[test]
        fn replaces_right_atom_for_each_left_polarity() {
            let mut positive = catalog_for_body("A(x, y, z), B(y, w)");
            let a = AtomSignature::new(true, 0);
            let b = AtomSignature::new(true, 1);
            positive
                .join_modify(
                    a,
                    b,
                    &[
                        AtomArgumentSignature::new(a, 0),
                        AtomArgumentSignature::new(b, 1),
                    ],
                    "A_join_B",
                    compute_fp("a_join_b"),
                )
                .expect("join positive left atom");
            assert_eq!(positive.rule().to_string(), "out() :- A_join_B(x, w).");

            let mut negative = catalog_for_body("A(x, y, z), !B(x, y)");
            let a = AtomSignature::new(true, 0);
            let b = AtomSignature::new(false, 0);
            negative
                .join_modify(
                    b,
                    a,
                    &[
                        AtomArgumentSignature::new(b, 1),
                        AtomArgumentSignature::new(a, 2),
                    ],
                    "A_without_B",
                    compute_fp("a_without_b"),
                )
                .expect("join negative left atom");
            assert_eq!(negative.rule().to_string(), "out() :- A_without_B(y, z).");
        }
    }

    mod comparison_modify {
        use super::*;

        #[test]
        fn removes_comparison_and_replaces_target_atom() {
            let mut catalog = catalog_for_body("A(x, y, z), x > 0");
            let new_fp = compute_fp("a_with_x_gt_0");

            catalog
                .comparison_modify(
                    0,
                    vec![AtomSignature::new(true, 0)],
                    vec!["A_with_x_gt_0".into()],
                    vec![new_fp],
                )
                .expect("fold comparison");

            assert_eq!(
                catalog.rule().to_string(),
                "out() :- A_with_x_gt_0(x, y, z)."
            );
            assert!(catalog.comparison_supersets().is_empty());
            assert_eq!(
                catalog
                    .positive_atom_fingerprint(0)
                    .expect("positive fingerprint"),
                new_fp
            );
        }

        #[test]
        fn rejects_mismatched_parameter_lengths() {
            let mut catalog = catalog_for_body("A(x, y, z), x > 0");

            let error = catalog
                .comparison_modify(
                    0,
                    vec![AtomSignature::new(true, 0)],
                    Vec::new(),
                    vec![compute_fp("a_with_x_gt_0")],
                )
                .expect_err("parallel parameters must have matching lengths");

            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: comparison_modify: parameter length \
                 mismatch: right_atom_signatures=1, new_names=0, new_fingerprints=1"
            );
        }

        #[test]
        fn rejects_comparison_index_outside_catalog() {
            let mut catalog = catalog_for_body("A(x, y, z), x > 0");

            let error = catalog
                .comparison_modify(1, Vec::new(), Vec::new(), Vec::new())
                .expect_err("unknown comparison must be rejected");

            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: comparison_modify: comparison index \
                 1 out of bounds for length 1"
            );
        }
    }

    mod consume_comparisons {
        use super::*;

        #[test]
        fn removes_only_requested_comparisons() {
            let mut catalog = catalog_for_body("A(x, y, z), x > 0, y < 10");

            catalog
                .consume_comparisons(&[0])
                .expect("consume comparison");

            assert_eq!(catalog.rule().to_string(), "out() :- A(x, y, z), y < 10.");
            assert_eq!(
                catalog
                    .comparison_predicate(0)
                    .expect("remaining comparison")
                    .to_string(),
                "y < 10"
            );
        }

        #[test]
        fn duplicate_index_is_consumed_once() {
            let mut catalog = catalog_for_body("A(x, y, z), x > 0, y < 10");

            catalog
                .consume_comparisons(&[0, 0])
                .expect("consume duplicate comparison index");

            assert_eq!(catalog.rule().to_string(), "out() :- A(x, y, z), y < 10.");
        }

        #[test]
        fn rejects_index_outside_catalog() {
            let mut catalog = catalog_for_body("A(x, y, z), x > 0, y < 10");

            let error = catalog
                .consume_comparisons(&[2])
                .expect_err("unknown comparison must be rejected");

            assert_eq!(
                error.to_string(),
                "internal compiler error at stage `catalog`: consume_comparisons: comparison \
                 index 2 out of bounds for length 2"
            );
        }
    }
}
