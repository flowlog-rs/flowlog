//! Partition projections after physical attribute ordering. Backward demands
//! narrow compatible key domains; forward proofs select local arrangement
//! inputs without changing a collection's fields or equality.

use std::collections::HashMap;

use flowlog_parser::Mutability;
use flowlog_parser::Program;

use super::arrangement_graph::ArrangementGraph;
use super::arrangement_graph::ArrangementOrigin;
use super::arrangement_graph::AttributeLayout;
use super::arrangement_graph::Scope;
use super::arrangement_graph::Source;
use super::initialization::build_graph;
use crate::planner::ArithmeticArgument;
use crate::planner::FactorArgument;
use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;

/// An ordered projection of the physical key used only for worker routing.
/// Matching, sorting and deduplication still use the complete original key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partitioning {
    key_positions: Vec<usize>,
    local: bool,
}

impl Partitioning {
    /// Returns physical key positions in the exact order hashed. A dedup's
    /// full row is its physical key; an empty projection hashes the unit.
    #[must_use]
    pub fn key_positions(&self) -> &[usize] {
        &self.key_positions
    }

    /// Returns `true` if every input already obeys the selected partition.
    /// Unknown producers retain an exchange, including at feedback unions.
    #[must_use]
    pub fn local(&self) -> bool {
        self.local
    }
}

/// Worker-routing choices, scoped independently from relation fingerprints.
#[derive(Debug, Clone, Default)]
pub struct PartitionPlan {
    inputs: HashMap<u64, Partitioning>,
    transformations: HashMap<(usize, bool, u64), Partitioning>,
    bindings: HashMap<(usize, bool, u64), Partitioning>,
}

impl PartitionPlan {
    #[must_use]
    pub fn input(&self, relation: u64) -> Option<&Partitioning> {
        self.inputs.get(&relation)
    }

    #[must_use]
    pub fn transformation(
        &self,
        stratum: usize,
        recursive: bool,
        output: u64,
    ) -> Option<&Partitioning> {
        self.transformations.get(&(stratum, recursive, output))
    }

    #[must_use]
    pub fn binding(&self, stratum: usize, recursive: bool, relation: u64) -> Option<&Partitioning> {
        self.bindings.get(&(stratum, recursive, relation))
    }
}

pub(in crate::planner) fn plan(
    strata: &[StratumPlanner],
    program: &Program,
    input_orders: &HashMap<u64, Vec<usize>>,
) -> Result<PartitionPlan, PlanError> {
    let mut graph = build_graph(strata, program)?;
    connect_raw_collections(&mut graph);
    for arrangement in graph.arrangements_mut() {
        if let ArrangementOrigin::InputDedup {
            relation_fingerprint,
        } = arrangement.origin()
            && let Some(order) = input_orders.get(&relation_fingerprint)
        {
            *arrangement.layout_mut() = AttributeLayout::from_columns(order.clone(), Vec::new());
        }
    }
    let domains = Domains::new(&graph);
    let mut partitions: Vec<Vec<usize>> = graph
        .arrangements()
        .iter()
        .map(|boundary| (0..boundary.layout().key().len()).collect())
        .collect();

    // Every accepted change removes a key position. Feedback permutations
    // can conflict, but cannot make this process oscillate.
    loop {
        let mut demands: Vec<Vec<Vec<usize>>> = vec![Vec::new(); partitions.len()];
        for (index, boundary) in graph.arrangements().iter().enumerate() {
            if domains.fixed[domains.roots[index]] {
                continue;
            }
            for &source in boundary.inputs() {
                let fields = incoming_fields(&graph, index, source, &partitions[index]);
                collect_demands(&graph, source, fields, &domains.roots, &mut demands);
            }
        }
        let mut changed = false;
        for (index, partition) in partitions.iter_mut().enumerate() {
            let root = domains.roots[index];
            let Some(candidate) = demands[root].first() else {
                continue;
            };
            if domains.fixed[root]
                || candidate.len() >= partition.len()
                || !candidate
                    .iter()
                    .all(|position| partition.contains(position))
                || !demands[root].iter().all(|demand| demand == candidate)
            {
                continue;
            }
            *partition = candidate.clone();
            changed = true;
        }
        if !changed {
            break;
        }
    }

    let feeds = feed_partitions(&graph, &partitions);
    let mut result = PartitionPlan::default();
    for (index, boundary) in graph.arrangements().iter().enumerate() {
        let local = !boundary.inputs().is_empty()
            && !domains.fixed[domains.roots[index]]
            && boundary.inputs().iter().all(|&source| {
                let required = incoming_fields(&graph, index, source, &partitions[index]);
                source_partition(&graph, source, &partitions, &feeds).as_ref() == Some(&required)
            });
        let partitioning = Partitioning {
            key_positions: partitions[index].clone(),
            local,
        };
        match boundary.origin() {
            ArrangementOrigin::InputDedup {
                relation_fingerprint,
            } => {
                result.inputs.insert(relation_fingerprint, partitioning);
            }
            ArrangementOrigin::Transformation(location) => {
                let scope = location.scope();
                let transformations = match scope {
                    Scope::NonRecursive => {
                        strata[location.stratum_index()].non_recursive_transformations()
                    }
                    Scope::Recursive => {
                        strata[location.stratum_index()].recursive_transformations()
                    }
                };
                let output = transformations[location.transformation_index()]
                    .output()
                    .fingerprint();
                result.transformations.insert(
                    (location.stratum_index(), scope == Scope::Recursive, output),
                    partitioning,
                );
            }
            ArrangementOrigin::Dedup {
                stratum_index,
                scope,
                relation_fingerprint,
            }
            | ArrangementOrigin::Aggregation {
                stratum_index,
                scope,
                relation_fingerprint,
            } => {
                result.bindings.insert(
                    (
                        stratum_index,
                        scope == Scope::Recursive,
                        relation_fingerprint,
                    ),
                    partitioning,
                );
            }
            ArrangementOrigin::AggregationExit { .. } => {}
        }
    }
    Ok(result)
}

/// Keeps raw collection readers separate from consumers of an arranged trace.
/// A keyed transformation creates both; only the latter sees its exchange.
fn connect_raw_collections(graph: &mut ArrangementGraph<'_>) {
    let raw_sources: Vec<_> = graph
        .arrangements()
        .iter()
        .map(|boundary| match boundary.origin() {
            ArrangementOrigin::Transformation(_) => boundary.inputs().first().copied(),
            ArrangementOrigin::InputDedup { .. }
            | ArrangementOrigin::Dedup { .. }
            | ArrangementOrigin::Aggregation { .. }
            | ArrangementOrigin::AggregationExit { .. } => None,
        })
        .collect();
    for feed in graph.feeds_mut() {
        if feed.step().is_map() {
            for source in feed.inputs_mut() {
                if let Source::Arrangement(id) = *source
                    && let Some(raw) = raw_sources[id.index()]
                {
                    *source = raw;
                }
            }
        }
    }
    for boundary in graph.arrangements_mut() {
        if matches!(
            boundary.origin(),
            ArrangementOrigin::Dedup { .. } | ArrangementOrigin::Aggregation { .. }
        ) {
            for source in boundary.inputs_mut() {
                if let Source::Arrangement(id) = *source
                    && let Some(raw) = raw_sources[id.index()]
                {
                    *source = raw;
                }
            }
        }
    }
}

#[derive(Debug)]
struct Domains {
    roots: Vec<usize>,
    fixed: Vec<bool>,
}

impl Domains {
    fn new(graph: &ArrangementGraph<'_>) -> Self {
        let count = graph.arrangements().len();
        let mut parents: Vec<_> = (0..count).collect();
        let mut fixed = vec![false; count];
        for feed in graph.feeds() {
            let step = feed.step().as_ref();
            match step {
                Transformation::JnToRow { .. }
                | Transformation::JnToKv { .. }
                | Transformation::NJnToRow { .. }
                | Transformation::NJnToKv { .. } => {
                    if let [Source::Arrangement(left), Source::Arrangement(right)] = feed.inputs() {
                        let left = root(&parents, left.index());
                        let right = root(&parents, right.index());
                        parents[left.max(right)] = left.min(right);
                    }
                }
                Transformation::AggToRow { .. } | Transformation::AggToKv { .. } => {
                    for source in feed.inputs() {
                        if let Source::Arrangement(id) = source {
                            fixed[id.index()] = true;
                        }
                    }
                }
                Transformation::RowToRow { .. }
                | Transformation::RowToKv { .. }
                | Transformation::KvToRow { .. }
                | Transformation::KvToKv { .. } => {}
            }
        }
        for (index, boundary) in graph.arrangements().iter().enumerate() {
            if matches!(
                boundary.origin(),
                ArrangementOrigin::Aggregation { .. } | ArrangementOrigin::AggregationExit { .. }
            ) {
                fixed[index] = true;
            }
        }
        let roots: Vec<_> = (0..count).map(|index| root(&parents, index)).collect();
        for index in 0..count {
            if fixed[index] {
                fixed[roots[index]] = true;
            }
        }
        Self { roots, fixed }
    }
}

fn root(parents: &[usize], mut index: usize) -> usize {
    while parents[index] != index {
        index = parents[index];
    }
    index
}

fn incoming_fields(
    graph: &ArrangementGraph<'_>,
    boundary: usize,
    source: Source,
    positions: &[usize],
) -> Vec<usize> {
    if matches!(
        graph.arrangements()[boundary].origin(),
        ArrangementOrigin::Dedup { .. }
    ) && matches!(source, Source::Feed(_))
    {
        // Rule results already emit the binding's physical row order.
        positions.to_vec()
    } else {
        let key = graph.arrangements()[boundary].layout().key();
        positions.iter().map(|&position| key[position]).collect()
    }
}

fn collect_demands(
    graph: &ArrangementGraph<'_>,
    source: Source,
    fields: Vec<usize>,
    roots: &[usize],
    demands: &mut [Vec<Vec<usize>>],
) {
    let mut pending = vec![(source, fields)];
    while let Some((source, fields)) = pending.pop() {
        match source {
            Source::Unit => {}
            Source::Arrangement(id) => {
                let key = graph.arrangements()[id.index()].layout().key();
                let positions: Option<Vec<_>> = fields
                    .iter()
                    .map(|field| key.iter().position(|column| column == field))
                    .collect();
                if let Some(positions) = positions {
                    demands[roots[id.index()]].push(positions);
                }
            }
            Source::Feed(id) => {
                let feed = &graph.feeds()[id.index()];
                let step = feed.step().as_ref();
                if unknown_partition(step) {
                    continue;
                }
                let output: Vec<_> = step
                    .flow()
                    .key()
                    .iter()
                    .chain(step.flow().value().iter())
                    .collect();
                let expressions: Option<Vec<_>> = fields
                    .iter()
                    .map(|&field| {
                        output
                            .get(field)
                            .and_then(|expression| plain_argument(expression))
                    })
                    .collect();
                let Some(expressions) = expressions else {
                    continue;
                };
                if step.is_unary() {
                    let mapped: Option<Vec<_>> = expressions
                        .iter()
                        .map(|argument| unary_column(graph, feed.inputs()[0], step, *argument))
                        .collect();
                    if let Some(mapped) = mapped {
                        pending.push((feed.inputs()[0], mapped));
                    }
                } else {
                    let keys: Option<Vec<_>> = expressions
                        .iter()
                        .map(|argument| common_key(*argument))
                        .collect();
                    if let Some(keys) = keys {
                        for &source in feed.inputs() {
                            if let Some(fields) = input_key_fields(graph, source, &keys) {
                                pending.push((source, fields));
                            }
                        }
                    }
                }
            }
        }
    }
}

fn plain_argument(expression: &ArithmeticArgument) -> Option<TransformationArgument> {
    if !expression.rest.is_empty() {
        return None;
    }
    match &expression.init {
        FactorArgument::Var(argument) => Some(*argument),
        FactorArgument::Const(_)
        | FactorArgument::FnCall { .. }
        | FactorArgument::Builtin { .. }
        | FactorArgument::Group(_)
        | FactorArgument::Tuple { .. }
        | FactorArgument::TupleProj { .. } => None,
    }
}

fn unary_column(
    graph: &ArrangementGraph<'_>,
    source: Source,
    step: &Transformation,
    argument: TransformationArgument,
) -> Option<usize> {
    let TransformationArgument::KV((is_key, index)) = argument else {
        return None;
    };
    match step {
        Transformation::RowToRow { .. } | Transformation::RowToKv { .. } => Some(index),
        Transformation::KvToRow { .. } | Transformation::KvToKv { .. } => match source {
            Source::Arrangement(id) => {
                let layout = graph.arrangements()[id.index()].layout();
                let region = if is_key { layout.key() } else { layout.value() };
                region.get(index).copied()
            }
            Source::Feed(_) => Some(if is_key {
                index
            } else {
                step.unary_input().arity().0 + index
            }),
            Source::Unit => None,
        },
        Transformation::JnToRow { .. }
        | Transformation::JnToKv { .. }
        | Transformation::NJnToRow { .. }
        | Transformation::NJnToKv { .. }
        | Transformation::AggToRow { .. }
        | Transformation::AggToKv { .. } => None,
    }
}

fn input_key_fields(
    graph: &ArrangementGraph<'_>,
    source: Source,
    positions: &[usize],
) -> Option<Vec<usize>> {
    match source {
        Source::Arrangement(id) => {
            let key = graph.arrangements()[id.index()].layout().key();
            positions
                .iter()
                .map(|&position| key.get(position).copied())
                .collect()
        }
        Source::Feed(_) => Some(positions.to_vec()),
        Source::Unit => None,
    }
}

fn input_key_positions(
    graph: &ArrangementGraph<'_>,
    source: Source,
    fields: &[usize],
) -> Option<Vec<usize>> {
    match source {
        Source::Arrangement(id) => {
            let key = graph.arrangements()[id.index()].layout().key();
            fields
                .iter()
                .map(|field| key.iter().position(|column| column == field))
                .collect()
        }
        Source::Feed(_) => Some(fields.to_vec()),
        Source::Unit => None,
    }
}

fn common_key(argument: TransformationArgument) -> Option<usize> {
    match argument {
        TransformationArgument::Jn((_, true, index))
        | TransformationArgument::KV((true, index)) => Some(index),
        TransformationArgument::Jn((_, false, _)) | TransformationArgument::KV((false, _)) => None,
    }
}

fn unknown_partition(step: &Transformation) -> bool {
    match step {
        Transformation::AggToRow { .. } | Transformation::AggToKv { .. } => true,
        Transformation::NJnToRow {
            input: (left, _), ..
        }
        | Transformation::NJnToKv {
            input: (left, _), ..
        } => left.mutability() != Mutability::Static,
        Transformation::RowToRow { .. }
        | Transformation::RowToKv { .. }
        | Transformation::KvToRow { .. }
        | Transformation::KvToKv { .. }
        | Transformation::JnToRow { .. }
        | Transformation::JnToKv { .. } => false,
    }
}

fn source_partition(
    graph: &ArrangementGraph<'_>,
    source: Source,
    partitions: &[Vec<usize>],
    feeds: &[Option<Vec<usize>>],
) -> Option<Vec<usize>> {
    match source {
        Source::Unit => None,
        Source::Arrangement(id) => {
            let boundary = &graph.arrangements()[id.index()];
            if matches!(
                boundary.origin(),
                ArrangementOrigin::Aggregation { .. } | ArrangementOrigin::AggregationExit { .. }
            ) {
                return None;
            }
            let key = boundary.layout().key();
            Some(
                partitions[id.index()]
                    .iter()
                    .map(|&position| key[position])
                    .collect(),
            )
        }
        Source::Feed(id) => feeds[id.index()].clone(),
    }
}

fn feed_partitions(
    graph: &ArrangementGraph<'_>,
    partitions: &[Vec<usize>],
) -> Vec<Option<Vec<usize>>> {
    let mut result = Vec::with_capacity(graph.feeds().len());
    for feed in graph.feeds() {
        let step = feed.step().as_ref();
        if unknown_partition(step) {
            result.push(None);
            continue;
        }
        let input_partition = if step.is_unary() {
            source_partition(graph, feed.inputs()[0], partitions, &result)
        } else {
            let left = source_partition(graph, feed.inputs()[0], partitions, &result)
                .and_then(|fields| input_key_positions(graph, feed.inputs()[0], &fields));
            let right = source_partition(graph, feed.inputs()[1], partitions, &result)
                .and_then(|fields| input_key_positions(graph, feed.inputs()[1], &fields));
            if left == right { left } else { None }
        };
        let Some(input_partition) = input_partition else {
            result.push(None);
            continue;
        };
        let output: Vec<_> = step
            .flow()
            .key()
            .iter()
            .chain(step.flow().value().iter())
            .collect();
        let columns: Vec<_> = output
            .iter()
            .map(|expression| {
                let argument = plain_argument(expression)?;
                if step.is_unary() {
                    unary_column(graph, feed.inputs()[0], step, argument)
                } else {
                    common_key(argument)
                }
            })
            .collect();
        let projected: Option<Vec<_>> = input_partition
            .iter()
            .map(|&field| columns.iter().position(|&column| column == Some(field)))
            .collect();
        result.push(projected);
    }
    result
}

#[cfg(test)]
mod tests {
    use flowlog_common::compute_fp;

    use super::*;
    use crate::test_harness::program_planner;

    #[test]
    fn ungrouped_aggregates_keep_their_arranged_trace_input() {
        let program = flowlog_parser::test_harness::program(
            ".decl R(x:int32,y:int32)\n.input R\n\
             .decl Largest(n:int32)\n.output Largest\n\
             Largest(n) :- n = max y : { R(_,y) }.\n",
        );
        let planner = crate::planner::ProgramPlanner::from_program(&program, &mut None).unwrap();
        let mut graph = build_graph(planner.strata(), &program).unwrap();
        let aggregate = graph
            .feeds()
            .iter()
            .position(|feed| {
                matches!(
                    feed.step().as_ref(),
                    Transformation::AggToRow {
                        input: (_, None),
                        ..
                    } | Transformation::AggToKv {
                        input: (_, None),
                        ..
                    }
                )
            })
            .unwrap();
        let [Source::Arrangement(input)] = graph.feeds()[aggregate].inputs() else {
            panic!("an ungrouped aggregate must read its matches trace");
        };
        let input = *input;
        assert!(matches!(
            graph.arrangements()[input.index()].origin(),
            ArrangementOrigin::Transformation(_)
        ));

        connect_raw_collections(&mut graph);

        assert_eq!(
            graph.feeds()[aggregate].inputs(),
            [Source::Arrangement(input)]
        );
        let domains = Domains::new(&graph);
        assert!(domains.fixed[domains.roots[input.index()]]);
    }

    #[test]
    fn raw_collection_readers_do_not_inherit_the_arrangement_exchange() {
        use std::borrow::Cow;

        use super::super::arrangement_graph::Arrangement;
        use super::super::arrangement_graph::Feed;
        use super::super::arrangement_graph::TransformationLocation;
        use crate::catalog::ArithmeticPos;
        use crate::catalog::AtomArgumentSignature;
        use crate::catalog::AtomSignature;
        use crate::catalog::KvPredicates;
        use crate::planner::KeyValueLayout;
        use crate::planner::TransformationInfo;

        let column = |argument| {
            ArithmeticPos::from_var_signature(AtomArgumentSignature::new(
                AtomSignature::new(true, 0),
                argument,
            ))
        };
        let row = KeyValueLayout::new(vec![], vec![column(0), column(1)]);
        let keyed = KeyValueLayout::new(vec![column(0), column(1)], vec![]);
        let mut produced = HashMap::new();
        let mutability = |_| Some(Mutability::Static);
        let arrange_info = TransformationInfo::kv_to_kv(
            compute_fp("r"),
            "r".into(),
            "keyed".into(),
            true,
            row.clone(),
            keyed.clone(),
            KvPredicates::default(),
        );
        let arranged =
            Transformation::from_info(&arrange_info, &mut produced, &mutability).unwrap();
        let mut project_info = TransformationInfo::kv_to_kv(
            arranged.output().fingerprint(),
            "keyed".into(),
            "rows".into(),
            false,
            keyed,
            row,
            KvPredicates::default(),
        );
        project_info.update_row_output(true);
        let projected =
            Transformation::from_info(&project_info, &mut produced, &mutability).unwrap();
        let location = |index| TransformationLocation::new(0, Scope::NonRecursive, index);
        let mut graph = ArrangementGraph::default();
        let input = graph.add_arrangement(Arrangement::new(
            ArrangementOrigin::InputDedup {
                relation_fingerprint: compute_fp("r"),
            },
            AttributeLayout::new(2, 0),
            vec![],
        ));
        let arrange_feed = graph.add_feed(Feed::new(
            location(0),
            Cow::Borrowed(&arranged),
            vec![Source::Arrangement(input)],
            None,
        ));
        let arrangement = graph.add_arrangement(Arrangement::new(
            ArrangementOrigin::Transformation(location(0)),
            AttributeLayout::new(2, 0),
            vec![Source::Feed(arrange_feed)],
        ));
        let projection_feed = graph.add_feed(Feed::new(
            location(1),
            Cow::Borrowed(&projected),
            vec![Source::Arrangement(arrangement)],
            None,
        ));
        let binding = graph.add_arrangement(Arrangement::new(
            ArrangementOrigin::Dedup {
                stratum_index: 0,
                scope: Scope::NonRecursive,
                relation_fingerprint: compute_fp("out"),
            },
            AttributeLayout::new(2, 0),
            vec![Source::Arrangement(arrangement)],
        ));

        connect_raw_collections(&mut graph);

        assert_eq!(
            graph.feeds()[projection_feed.index()].inputs(),
            [Source::Feed(arrange_feed)]
        );
        assert_eq!(
            graph.arrangements()[binding.index()].inputs(),
            [Source::Feed(arrange_feed)]
        );
        let partitions = vec![vec![1], vec![0], vec![0]];
        let actual = feed_partitions(&graph, &partitions);
        assert_eq!(actual[projection_feed.index()], Some(vec![1]));
        assert_eq!(
            source_partition(
                &graph,
                graph.arrangements()[binding.index()].inputs()[0],
                &partitions,
                &actual
            ),
            Some(vec![1])
        );
    }

    #[test]
    fn tc_feedback_reads_inherit_the_join_partition() {
        let planner = program_planner(
            ".decl Arc(x:int32,y:int32)\n.input Arc\n\
             .decl Tc(x:int32,y:int32)\n.output Tc\n\
             Tc(x,y) :- Arc(x,y).\nTc(x,y) :- Tc(x,z), Arc(z,y).\n",
        );
        let partition = planner
            .partition_plan()
            .binding(1, true, compute_fp("tc"))
            .unwrap();
        assert_eq!(partition.key_positions().len(), 1);
        assert!(!partition.local());
        let feedback = planner.strata()[1]
            .recursive_transformations()
            .iter()
            .find(|step| matches!(step, Transformation::RowToKv { .. }))
            .unwrap();
        let partition = planner
            .partition_plan()
            .transformation(1, true, feedback.output().fingerprint())
            .unwrap();
        assert_eq!(partition.key_positions(), [0]);
        assert!(partition.local());
    }

    #[test]
    fn swapped_feedback_does_not_claim_a_local_dedup() {
        let planner =
            program_planner(".decl R(x:int32,y:int32)\n.input R\n.output R\nR(x,y) :- R(y,x).\n");
        let partition = planner
            .partition_plan()
            .binding(0, true, compute_fp("r"))
            .unwrap();
        assert_eq!(partition.key_positions(), [0, 1]);
        assert!(!partition.local());
    }

    #[test]
    fn joined_keys_compare_physical_slots_across_different_column_ids() {
        let source = flowlog_parser::test_harness::program(
            ".decl R(a:int32,b:int32,c:int32)\n.input R\n\
             .decl S(a:int32,b:int32,d:int32)\n.input S\n\
             .decl Out(a:int32,b:int32,c:int32,d:int32)\n.output Out\n\
             Out(a,b,c,d) :- R(a,b,c), S(a,b,d).\n",
        );
        let planner = crate::planner::ProgramPlanner::from_program(&source, &mut None).unwrap();
        let mut graph = build_graph(planner.strata(), &source).unwrap();
        let (join, left) = graph
            .feeds()
            .iter()
            .enumerate()
            .find_map(|(index, feed)| {
                if matches!(feed.step().as_ref(), Transformation::JnToRow { .. })
                    && let [Source::Arrangement(left), Source::Arrangement(_)] = feed.inputs()
                {
                    Some((index, *left))
                } else {
                    None
                }
            })
            .unwrap();
        *graph.arrangements_mut()[left.index()].layout_mut() =
            AttributeLayout::from_columns(vec![1, 0], vec![2]);
        let partitions: Vec<Vec<usize>> = graph
            .arrangements()
            .iter()
            .map(|boundary| (0..boundary.layout().key().len()).collect())
            .collect();
        let actual = feed_partitions(&graph, &partitions);
        assert_eq!(actual[join].as_ref().map(Vec::len), Some(2));
    }

    #[test]
    fn conflicting_consumers_keep_the_full_input_partition() {
        let planner = program_planner(
            ".decl R(x:int32,y:int32)\n.input R\n\
             .decl X(x:int32)\n.input X\n.decl Y(y:int32)\n.input Y\n\
             .decl A(x:int32,y:int32)\n.output A\n\
             .decl B(x:int32,y:int32)\n.output B\n\
             A(x,y) :- R(x,y), X(x).\nB(x,y) :- R(x,y), Y(y).\n",
        );
        let partition = planner.partition_plan().input(compute_fp("r")).unwrap();
        assert_eq!(partition.key_positions(), [0, 1]);
        assert!(!partition.local());
    }

    #[test]
    fn union_requires_every_branch_to_obey_the_partition() {
        let planner = program_planner(
            ".decl A(x:int32,y:int32)\n.input A\n\
             .decl B(x:int32,y:int32)\n.input B\n\
             .decl R(x:int32,y:int32)\n.output R\n\
             R(x,y) :- A(x,y).\nR(x,y+1) :- B(x,y).\n",
        );
        let partition = planner
            .partition_plan()
            .binding(0, false, compute_fp("r"))
            .unwrap();
        assert_eq!(partition.key_positions(), [0, 1]);
        assert!(!partition.local());
    }
}
