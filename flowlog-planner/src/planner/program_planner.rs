//! Whole-program planner: plans the strata in order, each sharing work
//! with the ones before it.

use std::collections::BTreeMap;
use std::collections::HashMap;

use flowlog_common::BoxError;
use flowlog_parser::Mutability;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use flowlog_profiler::PlanGraph;

use crate::optimizer::Optimizer;
use crate::planner::Collection;
use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::arity_order;
use crate::stratifier::Stratifier;

/// Whole-program planning.
#[derive(Debug)]
pub struct ProgramPlanner {
    strata: Vec<StratumPlanner>,
    /// For each relation with an `.input` or inline facts, where its
    /// declared columns sit in the rows it is loaded as.
    input_layouts: BTreeMap<u64, Vec<TransformationArgument>>,
    /// For each `.output` relation, where its declared columns sit in the
    /// rows it is output from.
    output_layouts: BTreeMap<u64, Vec<TransformationArgument>>,
}

impl ProgramPlanner {
    /// Builds a [`StratumPlanner`] per stratum in evaluation order with
    /// sharing, then optimizes physical field orders and join directions
    /// across the plan. Earlier bindings remain fully resolved relation seeds.
    ///
    /// # Errors
    ///
    /// Returns errors from stratification, rule planning, sharing, or physical
    /// layout optimization.
    pub fn from_program(
        program: &Program,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Self, BoxError> {
        Self::build(program, plan_graph, /* optimize_layouts */ true)
    }

    /// Runs the same planning and sharing pipeline while retaining its original
    /// physical field orders and join directions.
    ///
    /// # Errors
    ///
    /// Returns errors from stratification, rule planning or sharing.
    pub fn from_program_with_original_layouts(
        program: &Program,
        plan_graph: &mut Option<PlanGraph>,
    ) -> Result<Self, BoxError> {
        Self::build(program, plan_graph, /* optimize_layouts */ false)
    }

    fn build(
        program: &Program,
        plan_graph: &mut Option<PlanGraph>,
        optimize_layouts: bool,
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
        let mut bound_relations: HashMap<u64, Mutability> = program
            .edbs()
            .into_iter()
            .map(|relation| (relation.fingerprint(), relation.input_mutability()))
            .collect();
        for stratum in stratifier.strata() {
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
            for relation in planned.output_relations() {
                let mutability = planned.mutability(relation).ok_or_else(|| {
                    BoxError::from(PlanError::internal(format!(
                        "relation 0x{relation:016x} has no planned binding mutability"
                    )))
                })?;
                bound_relations.insert(relation, mutability);
            }
            preludes.extend(
                planned
                    .non_recursive_transformations()
                    .filter(|step| !step.is_binding_input())
                    .cloned(),
            );
            strata.push(planned);
        }

        let mut input_layouts = infer_input_layouts(program).map_err(BoxError::from)?;
        if optimize_layouts {
            arity_order::optimize(&mut strata, program, &mut input_layouts, plan_graph)
                .map_err(BoxError::from)?;
        }
        let output_layouts = infer_output_layouts(program, &declarations, &input_layouts, &strata)
            .map_err(BoxError::from)?;
        Ok(Self {
            strata,
            input_layouts,
            output_layouts,
        })
    }

    pub fn strata(&self) -> &[StratumPlanner] {
        &self.strata
    }

    /// Consumes the plan, retaining its strata in execution order.
    #[cfg(test)]
    #[must_use]
    pub(super) fn into_strata(self) -> Vec<StratumPlanner> {
        self.strata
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

/// Returns where each relation of `program` with an `.input` or inline
/// facts holds its declared columns as it is loaded: today every one as a
/// row in declared order.
///
/// # Errors
///
/// Returns an internal error if a loaded collection does not hold each
/// declared column of its relation once.
fn infer_input_layouts(
    program: &Program,
) -> Result<BTreeMap<u64, Vec<TransformationArgument>>, PlanError> {
    program
        .edbs()
        .into_iter()
        .map(|relation| {
            let loaded = Collection::from_relation(relation, relation.input_mutability());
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
    declarations: &HashMap<u64, &Relation>,
    input_layouts: &BTreeMap<u64, Vec<TransformationArgument>>,
    strata: &[StratumPlanner],
) -> Result<BTreeMap<u64, Vec<TransformationArgument>>, PlanError> {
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
            let shared = stratum
                .non_recursive_transformations()
                .filter(|step| !step.is_private_input());
            for t in shared {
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
            .filter(|tx| tx.need_arrange() && !tx.is_private_input())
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

        // Each join has its own view over the one shared arrangement.
        let shared_fp = b_arrangements[0].output().fingerprint();
        let views: HashSet<_> = pp
            .strata()
            .iter()
            .flat_map(|stratum| stratum.non_recursive_transformations())
            .filter(|step| step.is_private_input() && step.unary_input().fingerprint() == shared_fp)
            .map(|step| step.output().fingerprint())
            .collect();
        assert_eq!(views.len(), 2);
        let consumers = pp
            .strata()
            .iter()
            .flat_map(|s| s.non_recursive_transformations())
            .filter(|t| !t.is_unary())
            .filter(|t| {
                let (left, right) = t.binary_input();
                views.contains(&left.fingerprint()) || views.contains(&right.fingerprint())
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
            .flat_map(|stratum| {
                stratum
                    .relation_bindings()
                    .values()
                    .flat_map(|binding| binding.input_contributor_fingerprints())
                    .map(|fingerprint| {
                        stratum
                            .non_recursive_transformations()
                            .find(|step| step.output().fingerprint() == fingerprint)
                            .expect("each binding contributor has an input adapter")
                            .unary_input()
                            .fingerprint()
                    })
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
