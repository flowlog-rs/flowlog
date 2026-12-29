//! Whole-program planner: plans the strata in order, each sharing work
//! with the ones before it.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use flowlog_common::BoxError;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use flowlog_profiler::PlanGraph;

use crate::optimizer::Optimizer;
use crate::planner::Collection;
use crate::planner::PlanError;
use crate::planner::PlanWarning;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::stratifier::Stratifier;

mod physical_layout;

/// Whole-program planning.
#[derive(Debug)]
pub struct ProgramPlanner {
    strata: Vec<StratumPlanner>,
    /// For each relation with an `.input` or inline facts, the fingerprint
    /// of the collection it is loaded as.
    input_fingerprints: BTreeMap<u64, u64>,
    /// For each relation with an `.input` or inline facts, where its
    /// declared columns sit in the rows it is loaded as.
    input_layouts: BTreeMap<u64, Vec<TransformationArgument>>,
    /// For each `.output` relation, where its declared columns sit in the
    /// rows it is output from.
    output_layouts: BTreeMap<u64, Vec<TransformationArgument>>,
    /// What planning warned about, in the order it found them.
    warnings: Vec<PlanWarning>,
}

impl ProgramPlanner {
    /// Runs the full planner pipeline against `program`: plans its strata,
    /// then rewrites the plan to column orders and join directions that
    /// cost less sorting. An input or an output then need not hold its
    /// columns in declared order: see [`Self::input_layout`] and
    /// [`Self::output_layout`]. Rows are also visited in another order,
    /// which can:
    ///
    /// - renumber the `ord` of a tuple, of a symbol a rule builds, or of a
    ///   symbol input loads after rules have run;
    /// - round a floating-point `sum` or `mean` another way;
    /// - change which of the rows that tie in `order_by` a `limit` keeps.
    ///
    /// A `.plan` still fixes which atoms each join of its rule adds, but not
    /// which input is the left one: the search can exchange them.
    ///
    /// The orders are selected by a heuristic search over a score that
    /// knows no row counts: it does not promise a faster program.
    ///
    /// # Errors
    ///
    /// Returns errors from stratification, rule planning or sharing, and an
    /// internal error when the plan cannot be scored, searched, or
    /// rewritten.
    pub fn from_program(
        program: &Program,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Self, BoxError> {
        Self::plan(program, plan_graph, /* join_references */ false)
    }

    /// Plans a program as in [`Self::from_program`], optionally reducing
    /// static branches from their leaves toward a recursive input.
    ///
    /// # Errors
    ///
    /// Returns the same planning errors as [`Self::from_program`].
    pub fn plan(
        program: &Program,
        plan_graph: &mut Option<PlanGraph>,
        join_references: bool,
    ) -> Result<Self, BoxError> {
        let mut plan = Self::plan_strata(program, plan_graph, join_references)?;
        physical_layout::optimize_layouts(
            &mut plan.strata,
            program,
            &mut plan.input_layouts,
            plan_graph,
        )
        .map_err(BoxError::from)?;
        // The rewrite moves the columns of what the outputs are read from.
        plan.output_layouts = infer_output_layouts(program, &plan.input_layouts, &plan.strata)
            .map_err(BoxError::from)?;
        Ok(plan)
    }

    /// Stratifies `program` and builds a [`StratumPlanner`] per stratum in
    /// order, each sharing the collections the preludes before it compute
    /// and seeding each relation it binds with what the relation's input or
    /// an earlier stratum left. The result is a whole plan in the layouts
    /// the strata were planned with.
    ///
    /// # Errors
    ///
    /// Returns errors from stratification, rule planning or sharing.
    #[cfg(test)]
    pub(crate) fn before_layout_search(
        program: &Program,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Self, BoxError> {
        Self::plan_strata(program, plan_graph, /* join_references */ false)
    }

    fn plan_strata(
        program: &Program,
        plan_graph: &mut Option<PlanGraph>,
        join_references: bool,
    ) -> Result<Self, BoxError> {
        // Index once because a relation can contribute to several strata.
        let declarations: HashMap<u64, &Relation> = program
            .relations()
            .iter()
            .map(|relation| (relation.fingerprint(), relation))
            .collect();
        let stratifier = Stratifier::from_program(program).map_err(BoxError::from)?;
        let mut optimizer = Optimizer::new();
        let mut preludes: Vec<Transformation> = Vec::new();
        let mut strata = Vec::with_capacity(stratifier.strata().len());
        let inputs = loaded_inputs(program);
        // What each relation holds so far: what it is loaded as, then what
        // the latest stratum binding it left, which seeds its next binding.
        let mut bound_relations: HashMap<u64, Arc<Collection>> = inputs
            .iter()
            .map(|(relation, loaded)| (relation.fingerprint(), Arc::clone(loaded)))
            .collect();
        for stratum in stratifier.strata() {
            optimizer.join_references = join_references
                && stratum.is_recursive()
                && stratum.recursive_relations().iter().all(|fp| {
                    stratum
                        .mutabilities()
                        .get(fp)
                        .is_some_and(|m| m.is_static())
                });
            let planned = StratumPlanner::from_stratum(
                program,
                stratum,
                &mut optimizer,
                plan_graph,
                &preludes,
                &declarations,
                &bound_relations,
            )
            .map_err(BoxError::from)?;
            for (&relation, binding) in planned.relation_bindings() {
                bound_relations.insert(relation, Arc::clone(binding.output()));
            }
            preludes.extend(planned.non_recursive_transformations().cloned());
            strata.push(planned);
        }

        let input_fingerprints = inputs
            .iter()
            .map(|(relation, loaded)| (relation.fingerprint(), loaded.fingerprint()))
            .collect();
        let input_layouts = infer_input_layouts(&inputs).map_err(BoxError::from)?;
        let output_layouts =
            infer_output_layouts(program, &input_layouts, &strata).map_err(BoxError::from)?;
        Ok(Self {
            strata,
            input_fingerprints,
            input_layouts,
            output_layouts,
            warnings: stratifier.into_warnings(),
        })
    }

    pub fn strata(&self) -> &[StratumPlanner] {
        &self.strata
    }

    /// What planning warned about, in the order it found them. None of
    /// them stopped it.
    #[must_use]
    pub fn warnings(&self) -> &[PlanWarning] {
        &self.warnings
    }

    /// Consumes the plan, retaining its strata in execution order.
    #[cfg(test)]
    #[must_use]
    pub(super) fn into_strata(self) -> Vec<StratumPlanner> {
        self.strata
    }

    /// The fingerprint of the collection `relation` is loaded as: the
    /// relation's own, or an incomplete binding's when rules add to what is
    /// loaded; `None` for a relation with neither an `.input` nor inline
    /// facts.
    #[must_use]
    pub fn input_fingerprint(&self, relation: u64) -> Option<u64> {
        self.input_fingerprints.get(&relation).copied()
    }

    /// Where each declared column of `relation` sits in the rows it is
    /// loaded as, as `KV((false, index))` at the column's declared
    /// position; `None` for a relation with neither an `.input` nor inline
    /// facts.
    #[must_use]
    pub fn input_layout(&self, relation: u64) -> Option<&[TransformationArgument]> {
        self.input_layouts.get(&relation).map(Vec::as_slice)
    }

    /// Where each declared column of `relation` sits in the rows it is
    /// output from, as `KV((is_key, index))` at the column's declared
    /// position; `None` for a relation that is not `.output`.
    #[must_use]
    pub fn output_layout(&self, relation: u64) -> Option<&[TransformationArgument]> {
        self.output_layouts.get(&relation).map(Vec::as_slice)
    }
}

/// Returns each relation of `program` with an `.input` or inline facts,
/// beside the collection it is loaded as: a row in declared order at the
/// input's mutability, holding all of the relation when no rule derives
/// it and an incomplete binding of it otherwise.
#[must_use]
pub(super) fn loaded_inputs(program: &Program) -> Vec<(&Relation, Arc<Collection>)> {
    let derived: HashSet<u64> = program
        .rules()
        .iter()
        .map(|rule| rule.head().head_fingerprint())
        .collect();
    program
        .edbs()
        .into_iter()
        .map(|relation| {
            let mutability = relation.input_mutability();
            let loaded = if derived.contains(&relation.fingerprint()) {
                Collection::incomplete_from_input(relation, mutability)
            } else {
                Collection::from_relation(relation, mutability)
            };
            (relation, Arc::new(loaded))
        })
        .collect()
}

/// Returns where each of `inputs`, a relation beside the collection it is
/// loaded as, holds the relation's declared columns: today every one as a
/// row in declared order.
///
/// # Errors
///
/// Returns an internal error if a loaded collection does not hold each
/// declared column of its relation once.
fn infer_input_layouts(
    inputs: &[(&Relation, Arc<Collection>)],
) -> Result<BTreeMap<u64, Vec<TransformationArgument>>, PlanError> {
    inputs
        .iter()
        .map(|(relation, loaded)| {
            Ok((
                relation.fingerprint(),
                loaded.relation_layout(relation.arity()).ok_or_else(|| {
                    PlanError::internal(format!(
                        "loaded input {loaded} does not hold each of its {} declared columns once",
                        relation.arity(),
                    ))
                })?,
            ))
        })
        .collect()
}

/// Returns where each `.output` relation of `program` holds its declared
/// columns once `strata` have run: an input's as `input_layouts` loads
/// it, a derived relation's as its last binding leaves them.
///
/// # Errors
///
/// Returns an internal error if an input has no input layout, a bound
/// relation has no declaration, or a final collection does not hold each
/// declared column of its relation once.
fn infer_output_layouts(
    program: &Program,
    input_layouts: &BTreeMap<u64, Vec<TransformationArgument>>,
    strata: &[StratumPlanner],
) -> Result<BTreeMap<u64, Vec<TransformationArgument>>, PlanError> {
    let declarations: HashMap<u64, &Relation> = program
        .relations()
        .iter()
        .map(|relation| (relation.fingerprint(), relation))
        .collect();
    let mut layouts = BTreeMap::new();
    for relation in program.edbs() {
        if relation.has_output() {
            let loaded = input_layouts.get(&relation.fingerprint()).ok_or_else(|| {
                PlanError::internal(format!(
                    "input `{}` has no input layout",
                    relation.raw_name()
                ))
            })?;
            layouts.insert(relation.fingerprint(), loaded.clone());
        }
    }
    // A later binding of a relation replaces what an earlier one or the
    // input left.
    let bindings = strata.iter().flat_map(StratumPlanner::relation_bindings);
    for (&relation, binding) in bindings {
        let declaration = declarations.get(&relation).ok_or_else(|| {
            PlanError::internal(format!(
                "bound relation 0x{relation:016x} has no declaration"
            ))
        })?;
        if declaration.has_output() {
            layouts.insert(
                relation,
                binding
                    .output()
                    .relation_layout(declaration.arity())
                    .ok_or_else(|| {
                        PlanError::internal(format!(
                            "bound output {} does not hold each of its {} declared columns once",
                            binding.output(),
                            declaration.arity(),
                        ))
                    })?,
            );
        }
    }
    Ok(layouts)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::collections::HashSet;

    use flowlog_common::compute_fp;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use super::*;
    use crate::planner::Operation;
    use crate::test_harness::program_planner;

    /// Dyck has three strata:
    ///   0: `Zero`, `One` rule heads from `Arc`.
    ///   1: `Dyck` base joins (`Zero join Zero`, `One join One`),
    ///      non-recursive.
    ///   2: `Dyck` recursive joins (`Zero join Dyck join Zero`, ...),
    ///      recursive.
    ///
    /// Stratum 2's prelude would otherwise re-key `Zero`/`One` the same way
    /// stratum 1 does. The prune drops those duplicate emissions; what
    /// survives across strata forms a partition over output fingerprints.
    const DYCK_SRC: &str = "\
        .decl Arc(x: int32, y: int32, l: int32)\n\
        .input Arc(IO=\"file\", filename=\"Arc.csv\", delimiter=\",\")\n\
        .decl Zero(x: int32, y: int32)\n\
        .printsize Zero\n\
        .decl One(x: int32, y: int32)\n\
        .printsize One\n\
        .decl Dyck(x: int32, y: int32)\n\
        .printsize Dyck\n\
        Zero(x, y) :- Arc(x, y, 0).\n\
        One(x, y) :- Arc(x, y, 1).\n\
        Dyck(x, y) :- Zero(x, z), Zero(z, y).\n\
        Dyck(x, y) :- One(x, z), One(z, y).\n\
        Dyck(x, y) :- Zero(x, z), Dyck(z, w), Zero(w, y).\n\
        Dyck(x, y) :- One(x, z), Dyck(z, w), One(w, y).\n\
        Dyck(x, y) :- Dyck(x, z), Dyck(z, y).\n";

    /// The recursive Dyck stratum arranges `zero` and `one` exactly as the
    /// base stratum before it did; it reads those arrangements instead.
    #[test]
    fn dyck_reads_the_base_stratum_arrangements_instead_of_rebuilding_them() {
        let pp = program_planner(DYCK_SRC);
        assert_eq!(pp.strata().len(), 3, "dyck should stratify into 3 strata");

        // No prelude collection is computed by two strata.
        let mut owner: HashMap<u64, usize> = HashMap::new();
        for (idx, stratum) in pp.strata().iter().enumerate() {
            for t in stratum.non_recursive_transformations() {
                let fp = t.output().fingerprint();
                if let Some(prev) = owner.insert(fp, idx) {
                    panic!("fp 0x{fp:016x} survives in both stratum {prev} and stratum {idx}");
                }
            }
        }

        // Twelve prelude collections as planned, eight once the recursive
        // stratum reads the four arrangements the base stratum built.
        assert_eq!(owner.len(), 8, "expected 8 prelude transformations");
    }

    /// `Q`'s join of `R` and `S` holds the rows `P` computed one stratum
    /// earlier, keyed differently, so the later stratum arranges `P`'s join
    /// instead of joining again.
    #[test]
    fn later_stratum_arranges_an_earlier_join_instead_of_recomputing_it() {
        let pp = program_planner(
            "\
            .decl R(x: int32, y: int32)\n\
            .decl S(y: int32, z: int32)\n\
            .decl P(x: int32, y: int32, z: int32)\n\
            .decl Q(x: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output P\n\
            .output Q\n\
            P(x, y, z) :- R(x, y), S(y, z).\n\
            Q(x) :- R(x, y), S(y, z), P(x, _, z).\n",
        );
        assert_eq!(
            pp.strata().len(),
            2,
            "Q reads P, so it plans one stratum later"
        );
        let [first, second] = pp.strata() else {
            unreachable!()
        };
        let joins = |stratum: &StratumPlanner| {
            stratum
                .non_recursive_transformations()
                .filter(|tx| !tx.is_unary())
                .map(|tx| tx.output().fingerprint())
                .collect::<Vec<u64>>()
        };
        let [p_join] = joins(first)[..] else {
            panic!("P's stratum computes one join")
        };
        assert_eq!(
            joins(second).len(),
            1,
            "Q's stratum joins once, against P, and reads P's join for R and S"
        );
        assert!(
            second
                .non_recursive_transformations()
                .any(|tx| tx.is_unary() && tx.unary_input().fingerprint() == p_join),
            "Q's stratum arranges P's join"
        );
    }

    /// `P` here drops `y`, which `Q`'s join of `R` and `S` needs to keep
    /// for its own join with `P`, so the earlier join cannot serve it and
    /// the later stratum joins `R` and `S` itself.
    #[test]
    fn later_stratum_recomputes_a_join_whose_columns_an_earlier_one_dropped() {
        let pp = program_planner(
            "\
            .decl R(x: int32, y: int32)\n\
            .decl S(y: int32, z: int32)\n\
            .decl P(x: int32, z: int32)\n\
            .decl Q(x: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output P\n\
            .output Q\n\
            P(x, z) :- R(x, y), S(y, z).\n\
            Q(x) :- R(x, y), S(y, z), P(x, z).\n",
        );
        let [_, second] = pp.strata() else {
            panic!("Q reads P, so it plans one stratum later")
        };
        let joins = second
            .non_recursive_transformations()
            .filter(|tx| !tx.is_unary())
            .count();
        assert_eq!(joins, 2, "Q's stratum joins R with S and the result with P");
    }

    /// [`DYCK_SRC`] and `Tail`, which joins `dyck` with itself one stratum
    /// after the loop that derives it.
    fn dyck_then_tail_src() -> String {
        format!(
            "{DYCK_SRC}.decl Tail(x: int32, y: int32)\n.output Tail\nTail(x, y) :- Dyck(x, z), Dyck(z, y).\n"
        )
    }

    /// The recursive Dyck stratum arranges `dyck` inside its fixpoint, where
    /// the collection holds only what has been derived so far. `Tail`, one
    /// stratum later, needs the same arrangement of the complete relation
    /// and builds it itself.
    #[test]
    fn later_stratum_rebuilds_an_arrangement_a_recursive_stratum_made() {
        let pp = program_planner(&dyck_then_tail_src());
        let tail = pp.strata().last().expect("Tail plans last");
        assert!(!tail.is_recursive());
        let arrangements = tail
            .non_recursive_transformations()
            .filter(|tx| tx.is_unary())
            .count();
        assert_eq!(
            arrangements, 2,
            "Tail arranges dyck on each join side itself"
        );
    }

    /// Both rules key `B` on its first column, but at different rhs
    /// positions (1 vs 0). Their fingerprints embed that position and
    /// differ; the canonical form does not, so the arrangements are one.
    const RHS_ID_SHARING_SRC: &str = "\
        .decl A(x: int32, y: int32)\n\
        .decl B(x: int32, y: int32)\n\
        .decl C(x: int32, y: int32)\n\
        .decl Out1(x: int32, y: int32)\n\
        .decl Out2(x: int32, y: int32)\n\
        .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
        .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
        .input C(IO=\"file\", filename=\"C.csv\", delimiter=\",\")\n\
        .output Out1\n\
        .output Out2\n\
        Out1(x, y) :- A(x, z), B(z, y).\n\
        Out2(x, y) :- B(z, y), C(x, z).\n";

    #[test]
    fn rhs_id_does_not_split_identical_arrangements() {
        let pp = program_planner(RHS_ID_SHARING_SRC);
        let b_fp = compute_fp("b");

        let b_arrangements: Vec<_> = pp
            .strata()
            .iter()
            .flat_map(|s| s.non_recursive_transformations())
            .filter(|t| t.is_unary() && t.unary_input().fingerprint() == b_fp)
            .collect();
        assert_eq!(
            b_arrangements.len(),
            1,
            "both rules key B on its first column; the arrangement must be shared"
        );

        // Sharing must be wired in: both joins consume the shared output.
        let shared_fp = b_arrangements[0].output().fingerprint();
        let consumers = pp
            .strata()
            .iter()
            .flat_map(|s| s.non_recursive_transformations())
            .filter(|t| !t.is_unary())
            .filter(|t| {
                let (left, right) = t.binary_input();
                left.fingerprint() == shared_fp || right.fingerprint() == shared_fp
            })
            .count();
        assert_eq!(
            consumers, 2,
            "both joins must consume the shared B arrangement"
        );
    }

    /// Tripwire against rhs_id-blind hashing: P and Q pair the same
    /// occurrences to swapped output slots. The positional flow preserves
    /// the pairing, so the heads must stay distinct (merging makes Q = P).
    #[test]
    fn swapped_output_columns_stay_distinct() {
        let pp = program_planner(
            "\
            .decl R(k: int32, v: int32)\n\
            .decl S(k: int32, v: int32)\n\
            .decl P(a: int32, b: int32)\n\
            .decl Q(a: int32, b: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output P\n\
            .output Q\n\
            P(a, b) :- R(k, a), S(k, b).\n\
            Q(a, b) :- R(k, b), S(k, a).\n",
        );

        let heads: Vec<u64> = pp
            .strata()
            .iter()
            .flat_map(|s| {
                s.relation_bindings()
                    .values()
                    .flat_map(|binding| binding.input_contributor_fingerprints())
            })
            .collect();
        assert_eq!(heads.len(), 2, "P and Q must each keep their own head");
        assert_ne!(
            heads[0], heads[1],
            "swapped output columns must not collapse into one head"
        );
    }

    /// One relation read three times, a filter that folds elsewhere, and a
    /// second rule with distinct projections: pushdown lands copies and
    /// fuse rewires inputs, the two phases that leave a reader hashing an
    /// input it no longer reads until fuse's own pass refreshes it.
    const PUSHDOWN_SRC: &str = "\
        .decl R(a: int32, b: int32, p: int32)\n\
        .decl S(c: int32, z: int32)\n\
        .decl F(c: int32)\n\
        .decl T(a: int32, b: int32, c: int32, z: int32)\n\
        .decl U(a: int32, b: int32, c: int32, z: int32)\n\
        .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
        .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
        .input F(IO=\"file\", filename=\"F.csv\", delimiter=\",\")\n\
        .output T\n\
        .output U\n\
        T(a, b, c, z) :- R(a, b, p), R(b, c, p), R(c, a, p), S(c, z), F(c).\n\
        U(a, b, c, z) :- R(a, b, p), R(b, c, q), R(c, a, r), S(c, z), F(c).\n";

    /// After planning, every fingerprint hashes the inputs its info reads
    /// now, so recomputing it changes nothing. Materialization takes the
    /// fingerprints as they stand, so a stale one would name a plan node
    /// by inputs it no longer has.
    #[test]
    fn planned_fingerprints_hash_the_inputs_actually_read() {
        for src in [DYCK_SRC, RHS_ID_SHARING_SRC, PUSHDOWN_SRC] {
            let pp = program_planner(src);
            for stratum in pp.strata() {
                for planner in stratum.rule_planners() {
                    for info in planner.transformation_infos() {
                        let mut recomputed = info.clone();
                        recomputed.refresh_output_fp();
                        assert_eq!(
                            recomputed.output_info_fp(),
                            info.output_info_fp(),
                            "stale fingerprint in {info}"
                        );
                    }
                }
            }
        }
    }

    /// Equal output fingerprint must imply equal content (operation, input
    /// fingerprints, flow) across all per-rule transformations: the plan
    /// graph is wired by fingerprint, so a collision would splice one
    /// collection's readers onto another.
    #[test]
    fn equal_fingerprint_implies_equal_content() {
        use crate::planner::TransformationFlow;

        for src in [DYCK_SRC, RHS_ID_SHARING_SRC, PUSHDOWN_SRC] {
            let pp = program_planner(src);
            let mut seen: HashMap<u64, (Operation, Vec<u64>, TransformationFlow)> = HashMap::new();
            for stratum in pp.strata() {
                for planner in stratum.rule_planners() {
                    for tx in planner.transformations() {
                        let fp = tx.output().fingerprint();
                        let content = (tx.operation(), tx.input_fingerprints(), tx.flow().clone());
                        match seen.get(&fp) {
                            None => {
                                seen.insert(fp, content);
                            }
                            Some(prev) => assert_eq!(
                                *prev, content,
                                "fingerprint 0x{fp:016x} maps to two different contents"
                            ),
                        }
                    }
                }
            }
        }
    }

    /// Both rules need `A intersect B`: `V` as its rows, `W` keyed to join
    /// with `C`.
    const KEYED_SERVER_SRC: &str = "\
        .decl A(x: int32)\n.decl B(x: int32)\n.decl C(x: int32)\n\
        .decl V(x: int32)\n.decl W(x: int32)\n\
        .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
        .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
        .input C(IO=\"file\", filename=\"C.csv\", delimiter=\",\")\n\
        .output V\n.output W\n\
        V(x) :- A(x), B(x), A(x).\n\
        W(x) :- B(x), A(x), C(x).\n";

    /// Both rules index `A` the same way, a step planned twice that equals
    /// an earlier arrangement of `A` under another fingerprint.
    const PLANNED_TWICE_SRC: &str = "\
        .decl A(x: int32)\n.decl B(x: int32)\n.decl C(x: int32)\n\
        .decl V(x: int32)\n.decl W(x: int32)\n\
        .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
        .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
        .input C(IO=\"file\", filename=\"C.csv\", delimiter=\",\")\n\
        .output V\n.output W\n\
        V(x) :- A(x), B(x), A(x).\n\
        W(x) :- C(x), B(x), A(x), B(x).\n";

    /// The first stratum holds `A intersect B` as rows for `V`; the second
    /// needs it arranged to join with `V`, under the same step.
    const ROWS_THEN_KEYED_SRC: &str = "\
        .decl A(x: int32)\n.decl B(x: int32)\n\
        .decl V(x: int32)\n.decl W(x: int32)\n\
        .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
        .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
        .output V\n.output W\n\
        V(x) :- A(x), B(x), A(x).\n\
        W(x) :- A(x), B(x), V(x).\n";

    /// `CountAB` counts a join, with no groups: its one group is answered
    /// whether or not the join holds a row.
    const UNGROUPED_AGGREGATE_SRC: &str = "\
        .decl T(a: int32, b: int32)\n\
        .decl U(b: int32)\n\
        .decl CountAB(n: int32)\n\
        .input T(IO=\"file\", filename=\"T.csv\", delimiter=\",\")\n\
        .input U(IO=\"file\", filename=\"U.csv\", delimiter=\",\")\n\
        .output CountAB\n\
        CountAB(n) :- n = count : { T(a, b), U(b) }.\n";

    /// `Out` counts per `d` of `K`, and its braces read `d`: the aggregate
    /// takes its groups from `K` beside the matches.
    const GROUPED_AGGREGATE_SRC: &str = "\
        .decl K(d: int32)\n\
        .decl T(a: int32)\n\
        .decl Out(d: int32, n: int32)\n\
        .input K(IO=\"file\", filename=\"K.csv\", delimiter=\",\")\n\
        .input T(IO=\"file\", filename=\"T.csv\", delimiter=\",\")\n\
        .output Out\n\
        Out(d, n) :- K(d), n = count : { T(a), d > 1 }.\n";

    /// Every step of every stratum, non-recursive and recursive.
    fn planned_steps(pp: &ProgramPlanner) -> impl Iterator<Item = &Transformation> {
        pp.strata().iter().flat_map(|stratum| {
            stratum
                .non_recursive_transformations()
                .chain(stratum.recursive_transformations())
        })
    }

    /// Materializing leaves each rule's steps named by their content.
    // Cases: program.
    #[rstest]
    #[case::dyck(DYCK_SRC)]
    #[case::rhs_id_sharing(RHS_ID_SHARING_SRC)]
    #[case::pushdown(PUSHDOWN_SRC)]
    #[case::keyed_server(KEYED_SERVER_SRC)]
    #[case::planned_twice(PLANNED_TWICE_SRC)]
    #[case::rows_then_keyed(ROWS_THEN_KEYED_SRC)]
    #[case::ungrouped_aggregate(UNGROUPED_AGGREGATE_SRC)]
    #[case::grouped_aggregate(GROUPED_AGGREGATE_SRC)]
    fn a_materialized_step_carries_its_content_fingerprint(#[case] src: &str) {
        let pp = program_planner(src);
        for stratum in pp.strata() {
            for planner in stratum.rule_planners() {
                for tx in planner.transformations() {
                    assert_eq!(
                        tx.output().fingerprint(),
                        tx.content_fingerprint(),
                        "stale fingerprint in {tx}"
                    );
                }
            }
        }
    }

    /// Sharing leaves every step named by its content, though it rewires
    /// steps and holds keyed ones as rows.
    // Cases: program.
    #[rstest]
    #[case::dyck(DYCK_SRC)]
    #[case::rhs_id_sharing(RHS_ID_SHARING_SRC)]
    #[case::pushdown(PUSHDOWN_SRC)]
    #[case::keyed_server(KEYED_SERVER_SRC)]
    #[case::planned_twice(PLANNED_TWICE_SRC)]
    #[case::rows_then_keyed(ROWS_THEN_KEYED_SRC)]
    #[case::ungrouped_aggregate(UNGROUPED_AGGREGATE_SRC)]
    #[case::grouped_aggregate(GROUPED_AGGREGATE_SRC)]
    fn a_shared_step_carries_its_content_fingerprint(#[case] src: &str) {
        let pp = program_planner(src);
        for tx in planned_steps(&pp) {
            assert_eq!(
                tx.output().fingerprint(),
                tx.content_fingerprint(),
                "stale fingerprint in {tx}"
            );
        }
    }

    /// A stratum reads its own steps and the non-recursive steps of the
    /// strata before it, and among those each fingerprint has one producer.
    /// A loop's steps hold only what the loop has derived so far and are
    /// not passed on: a later stratum may produce one of their fingerprints
    /// again, over the complete relation.
    // Cases: program.
    #[rstest]
    #[case::dyck(DYCK_SRC)]
    #[case::rebuilt_after_a_loop(&dyck_then_tail_src())]
    #[case::rhs_id_sharing(RHS_ID_SHARING_SRC)]
    #[case::pushdown(PUSHDOWN_SRC)]
    #[case::keyed_server(KEYED_SERVER_SRC)]
    #[case::planned_twice(PLANNED_TWICE_SRC)]
    #[case::rows_then_keyed(ROWS_THEN_KEYED_SRC)]
    #[case::ungrouped_aggregate(UNGROUPED_AGGREGATE_SRC)]
    #[case::grouped_aggregate(GROUPED_AGGREGATE_SRC)]
    fn no_stratum_produces_a_fingerprint_it_can_already_read(#[case] src: &str) {
        let pp = program_planner(src);
        let mut preludes: HashSet<u64> = HashSet::new();
        for stratum in pp.strata() {
            let mut produced = preludes.clone();
            let steps = stratum
                .non_recursive_transformations()
                .chain(stratum.recursive_transformations());
            for tx in steps {
                assert!(
                    produced.insert(tx.output().fingerprint()),
                    "produced twice: {}",
                    tx.output()
                );
            }
            let non_recursive = stratum
                .non_recursive_transformations()
                .map(|tx| tx.output().fingerprint());
            preludes.extend(non_recursive);
        }
    }

    /// A reader of a planned step reads it in the shape the reader takes:
    /// a join, a map over pairs, and an aggregate, for its matches and its
    /// groups alike, read it arranged; a map over rows reads rows.
    // Cases: program.
    #[rstest]
    #[case::dyck(DYCK_SRC)]
    #[case::rhs_id_sharing(RHS_ID_SHARING_SRC)]
    #[case::pushdown(PUSHDOWN_SRC)]
    #[case::keyed_server(KEYED_SERVER_SRC)]
    #[case::planned_twice(PLANNED_TWICE_SRC)]
    #[case::rows_then_keyed(ROWS_THEN_KEYED_SRC)]
    #[case::ungrouped_aggregate(UNGROUPED_AGGREGATE_SRC)]
    #[case::grouped_aggregate(GROUPED_AGGREGATE_SRC)]
    fn a_reader_reads_a_step_in_its_own_shape(#[case] src: &str) {
        let pp = program_planner(src);
        let arranged: HashMap<u64, bool> = planned_steps(&pp)
            .map(|tx| (tx.output().fingerprint(), tx.need_arrange()))
            .collect();
        for tx in planned_steps(&pp) {
            let reads_arranged = match tx.operation() {
                Operation::RowToRow | Operation::RowToKv => false,
                Operation::KvToRow
                | Operation::KvToKv
                | Operation::JoinToRow
                | Operation::JoinToKv
                | Operation::AntiJoinToRow
                | Operation::AntiJoinToKv
                | Operation::AggregateToRow
                | Operation::AggregateToKv => true,
            };
            for input in tx.input_fingerprints() {
                if let Some(&input_arranged) = arranged.get(&input) {
                    assert_eq!(input_arranged, reads_arranged, "{tx}");
                }
            }
        }
    }

    /// Today every input is loaded as a row in declared order, whether it
    /// has an `.input` or only inline facts, and whether or not it is output
    /// or has rules.
    // Cases: relation.
    #[rstest]
    #[case::output("e")]
    #[case::not_output("f")]
    #[case::with_rules("both")]
    #[case::inline_facts_only("facts")]
    fn every_input_is_loaded_in_declared_order(#[case] relation: &str) {
        let pp = program_planner(OUTPUT_LAYOUTS);
        let declared = [
            TransformationArgument::KV((false, 0)),
            TransformationArgument::KV((false, 1)),
        ];
        assert_eq!(
            pp.input_layout(compute_fp(relation)),
            Some(declared.as_slice())
        );
    }

    // Cases: relation that is not input.
    #[rstest]
    #[case::derived("r")]
    #[case::lattice("l")]
    #[case::never_held("unused")]
    fn a_relation_not_input_has_no_input_layout(#[case] relation: &str) {
        let pp = program_planner(OUTPUT_LAYOUTS);
        assert_eq!(pp.input_layout(compute_fp(relation)), None);
    }

    /// What is loaded is all of an input no rule derives, whether it has
    /// an `.input` or only inline facts.
    // Cases: relation.
    #[rstest]
    #[case::output("e")]
    #[case::not_output("f")]
    #[case::inline_facts_only("facts")]
    fn an_input_without_rules_is_loaded_under_its_relations_fingerprint(#[case] relation: &str) {
        let pp = program_planner(OUTPUT_LAYOUTS);
        let relation = compute_fp(relation);
        assert_eq!(pp.input_fingerprint(relation), Some(relation));
    }

    /// `Both`'s rule adds to what is loaded, so what is loaded is not all
    /// of `Both`.
    #[test]
    fn an_input_with_rules_is_loaded_under_a_fingerprint_of_its_own() {
        let pp = program_planner(OUTPUT_LAYOUTS);
        let relation = compute_fp("both");
        let loaded = pp.input_fingerprint(relation).expect("Both is loaded");
        assert_ne!(loaded, relation);
    }

    // Cases: relation that is not input.
    #[rstest]
    #[case::derived("r")]
    #[case::lattice("l")]
    #[case::never_held("unused")]
    fn a_relation_not_input_has_no_input_fingerprint(#[case] relation: &str) {
        let pp = program_planner(OUTPUT_LAYOUTS);
        assert_eq!(pp.input_fingerprint(compute_fp(relation)), None);
    }

    /// `R` is loaded, derived by two strata that `Aux` separates, and
    /// then by its loop: four bindings, the last of them all of `R`.
    const BOUND_FOUR_TIMES: &str = ".decl E(a: int32, b: int32)\n.input E\n\
        .decl Aux(a: int32, b: int32)\n\
        .decl R(a: int32, b: int32)\n.input R\n.output R\n\
        R(a, b) :- E(a, b).\nAux(a, b) :- E(b, a).\n\
        R(a, b) :- Aux(a, b), E(a, b).\n\
        R(a, c) :- R(a, b), E(b, c).\n";

    /// The fingerprint each binding of `R` in [`BOUND_FOUR_TIMES`] leaves
    /// it under, what is loaded first.
    fn bindings_of_r(pp: &ProgramPlanner) -> Vec<u64> {
        let relation = compute_fp("r");
        let loaded = pp.input_fingerprint(relation).expect("R is loaded");
        let strata = pp.strata().iter();
        let left = strata.map(|stratum| stratum.relation_bindings()[&relation].output());
        std::iter::once(loaded)
            .chain(left.map(|output| output.fingerprint()))
            .collect()
    }

    #[test]
    fn no_two_bindings_of_a_relation_share_a_fingerprint() {
        let pp = program_planner(BOUND_FOUR_TIMES);
        let bindings = bindings_of_r(&pp);
        let distinct: HashSet<u64> = bindings.iter().copied().collect();
        assert_eq!((bindings.len(), distinct.len()), (4, 4));
    }

    #[test]
    fn the_last_binding_of_a_relation_carries_its_fingerprint() {
        let pp = program_planner(BOUND_FOUR_TIMES);
        assert_eq!(bindings_of_r(&pp).last(), Some(&compute_fp("r")));
    }

    #[test]
    fn each_binding_of_a_relation_is_seeded_with_the_one_before_it() {
        let pp = program_planner(BOUND_FOUR_TIMES);
        let relation = compute_fp("r");
        let seeds: Vec<u64> = pp
            .strata()
            .iter()
            .map(|stratum| {
                let seed = stratum.relation_bindings()[&relation].input_seed();
                seed.expect("R is bound before every stratum").fingerprint()
            })
            .collect();
        assert_eq!(seeds, bindings_of_r(&pp)[..3]);
    }

    /// Today every output relation is output as a row in declared order: an
    /// input as loaded, a derived or lattice relation as its last binding
    /// leaves it, and an input with rules as its binding leaves it.
    // Cases: relation.
    #[rstest]
    #[case::input("e")]
    #[case::derived("r")]
    #[case::lattice("l")]
    #[case::input_with_rules("both")]
    fn every_output_relation_is_output_in_declared_order(#[case] relation: &str) {
        let pp = program_planner(OUTPUT_LAYOUTS);
        let declared = [
            TransformationArgument::KV((false, 0)),
            TransformationArgument::KV((false, 1)),
        ];
        assert_eq!(
            pp.output_layout(compute_fp(relation)),
            Some(declared.as_slice())
        );
    }

    // Cases: relation that is not output.
    #[rstest]
    #[case::input("f")]
    #[case::derived("s")]
    #[case::never_held("unused")]
    fn a_relation_not_output_has_no_output_layout(#[case] relation: &str) {
        let pp = program_planner(OUTPUT_LAYOUTS);
        assert_eq!(pp.output_layout(compute_fp(relation)), None);
    }

    /// The join reads `R` and `S` keyed by `k` and emits `(b, k, a)`.
    const REORDERED: &str = ".decl R(a:int32,k:symbol)\n.input R\n.output R\n\
         .decl S(k:symbol,b:int64)\n.input S\n\
         .decl P(b:int64,k:symbol,a:int32)\n.output P\n\
         P(b,k,a) :- R(a,k), S(k,b).";

    #[test]
    fn a_plan_can_move_the_columns_of_an_input_and_of_what_is_output() {
        let program = program(REORDERED);
        let plan = ProgramPlanner::from_program(&program, &mut None).unwrap();

        let row_slot = |index| TransformationArgument::KV((false, index));
        let r = compute_fp("r");
        let r_layout = [row_slot(1), row_slot(0)];
        let p_layout = [row_slot(2), row_slot(0), row_slot(1)];
        assert_eq!(plan.input_layout(r), Some(r_layout.as_slice()));
        assert_eq!(plan.output_layout(r), Some(r_layout.as_slice()));
        assert_eq!(
            plan.output_layout(compute_fp("p")),
            Some(p_layout.as_slice())
        );
    }

    #[test]
    fn a_plan_with_nothing_to_sort_keeps_its_layouts() {
        let program = program(
            ".decl E(a:int32,b:int32)\n.input E\n\
             .decl Out(a:int32,b:int32)\n.output Out\n\
             Out(a,b) :- E(a,b).",
        );
        let planned = ProgramPlanner::before_layout_search(&program, &mut None).unwrap();
        let optimized = ProgramPlanner::from_program(&program, &mut None).unwrap();

        assert_eq!(
            format!("{:?}", optimized.strata()),
            format!("{:?}", planned.strata())
        );
        assert_eq!(optimized.input_layouts, planned.input_layouts);
        assert_eq!(optimized.output_layouts, planned.output_layouts);
    }

    /// Output relations of every kind (`E`, `R`, `L`, `Both`), and relations
    /// that are not output (`F`, `Facts`, `S`, `Unused`).
    const OUTPUT_LAYOUTS: &str = ".decl E(a: int32, b: int32)\n.input E\n.output E\n\
        .decl F(a: int32, b: int32)\n.input F\n\
        .decl R(a: int32, b: int32)\n.output R\n\
        .decl L(a: int32, b: min<int32>)\n.output L\n\
        .decl Both(a: int32, b: int32)\n.input Both\n.output Both\n\
        .decl S(a: int32, b: int32)\n.printsize S\n\
        .decl Unused(a: int32)\n\
        .decl Facts(a: int32, b: int32)\n.printsize Facts\nFacts(1, 2).\n\
        R(a, b) :- E(a, b).\nL(a, b) :- F(a, b).\nBoth(b, a) :- E(a, b).\nS(a, b) :- F(a, b).\n";
}
