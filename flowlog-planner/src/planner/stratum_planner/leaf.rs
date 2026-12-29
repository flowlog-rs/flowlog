//! Locate the static leaves that can keep their values in their
//! arrangements until the head. Use physical slots after layout search
//! and sharing, since both can change a join's readers and column order.

use std::collections::HashMap;
use std::collections::HashSet;

use super::StratumPlanner;
use crate::planner::ArithmeticArgument;
use crate::planner::FactorArgument;
use crate::planner::Operation;
use crate::planner::ProgramPlanner;
use crate::planner::Side;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;

/// A value slot whose data still lives in a static leaf. All columns
/// of one leaf must be expanded together to preserve row correlations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeafColumn {
    pub leaf: usize,
    pub arrangement: u64,
    pub column: usize,
}

/// One step from a recursive rule's joined rows to its head.
#[derive(Debug, PartialEq, Eq)]
pub struct LeafJoin {
    /// The final expansion can merge equal answers by prefix.
    pub merge: bool,
    /// The input derived from one or more feedback relations.
    pub rows: Side,
    /// The static arrangement this step probes.
    pub arrangement: u64,
    /// Positions in the incoming value tuple occupied by references.
    pub input: Vec<Option<LeafColumn>>,
    /// Positions in the outgoing value tuple occupied by references.
    pub output: Vec<Option<LeafColumn>>,
}

/// A column from a group attached by an earlier static join. The
/// producer distinguishes two occurrences of the same arrangement.
#[derive(Clone, Copy, Debug)]
pub struct AttachedColumn {
    pub producer: u64,
    pub column: usize,
}

/// A static join that keeps one row per parent and matching child group.
#[derive(Debug)]
pub struct Attachment {
    pub rows: Side,
    pub parent: u64,
    pub child: u64,
    /// Slots from the same producer share one physical handle.
    pub columns: Vec<Option<AttachedColumn>>,
}

impl ProgramPlanner {
    /// Work back from the recursive lookups after sharing and layout
    /// selection. A shared branch needs a scalar representation if any
    /// reader uses it outside a reference path.
    #[must_use]
    pub fn static_attachments(&self, leaves: &HashMap<u64, LeafJoin>) -> HashMap<u64, Attachment> {
        let mut readers: HashMap<_, Vec<_>> = HashMap::new();
        for stratum in self.strata() {
            for step in stratum
                .non_recursive_transformations()
                .chain(stratum.recursive_transformations())
            {
                for input in step.input_fingerprints() {
                    readers.entry(input).or_default().push(step);
                }
            }
        }

        let mut selected = HashSet::new();
        let mut required: HashMap<u64, HashSet<usize>> = HashMap::new();
        let mut branches = Vec::new();
        for step in self
            .strata()
            .iter()
            .rev()
            .flat_map(|s| s.non_recursive_static_transformations().iter().rev())
        {
            let output = step.output();
            let fp = output.fingerprint();
            if step.operation() != Operation::JoinToKv || output.is_k_only() || !plain_join(step) {
                continue;
            }
            let Some(uses) = readers.get(&fp) else {
                continue;
            };
            if !uses.iter().all(|reader| {
                let id = reader.output().fingerprint();
                selected.contains(&id) || leaves.get(&id).is_some_and(|leaf| leaf.arrangement == fp)
            }) {
                continue;
            }
            let (left, right) = step.binary_input();
            if left.arity().0 == 0 || left.is_k_only() || right.is_k_only() {
                continue;
            }
            // A scalar may travel through several projections before
            // becoming a key. Follow those slots back to the parent.
            let flow = step.flow();
            let needed = required.remove(&fp).unwrap_or_default();
            let keys: Vec<_> = flow
                .key()
                .iter()
                .chain(needed.iter().map(|&i| &flow.value()[i]))
                .filter_map(column)
                .filter(|&(_, key, _)| !key)
                .collect();
            let Some(rows) = [Side::Left, Side::Right].into_iter().find(|&side| {
                keys.iter().all(|&(left, ..)| left == (side == Side::Left))
                    && flow
                        .value()
                        .iter()
                        .filter_map(column)
                        .any(|(left, key, _)| !key && left != (side == Side::Left))
            }) else {
                continue;
            };
            let (parent, child) = match rows {
                Side::Left => (left.fingerprint(), right.fingerprint()),
                Side::Right => (right.fingerprint(), left.fingerprint()),
            };
            required
                .entry(parent)
                .or_default()
                .extend(keys.iter().map(|&(_, _, i)| i));
            selected.insert(fp);
            branches.push((step, rows, parent, child));
        }

        // Walk forward once to carry existing handles through rekeying.
        let mut result: HashMap<u64, Attachment> = HashMap::new();
        for (step, rows, parent, child) in branches.into_iter().rev() {
            let producer = step.output().fingerprint();
            let columns = step
                .flow()
                .value()
                .iter()
                .map(|arg| {
                    let (left, key, column) = column(arg)?;
                    if key {
                        None
                    } else if left == (rows == Side::Left) {
                        result.get(&parent)?.columns[column]
                    } else {
                        Some(AttachedColumn { producer, column })
                    }
                })
                .collect();
            result.insert(
                producer,
                Attachment {
                    rows,
                    parent,
                    child,
                    columns,
                },
            );
        }
        result
    }
}

impl StratumPlanner {
    /// Plans the reductions available in a static loop. A shared
    /// intermediate keeps its ordinary representation if another reader
    /// could require its values before expansion.
    #[must_use]
    pub fn leaf_joins(&self) -> HashMap<u64, LeafJoin> {
        if self.leaf_counts.is_empty() || self.static_relation_bindings().is_empty() {
            return HashMap::new();
        }
        let steps = self.recursive_transformations();
        let settled: HashSet<_> = self
            .recursion_enter_collections()
            .iter()
            .filter(|input| input.mutability().is_static())
            .map(|input| input.fingerprint())
            .collect();
        let mut readers: HashMap<_, Vec<_>> = HashMap::new();
        let mut producers = HashMap::new();
        for step in steps {
            producers.insert(step.output().fingerprint(), step);
            for input in step.input_fingerprints() {
                readers.entry(input).or_default().push(step);
            }
        }
        let mut paths = Vec::new();
        for (&(relation, index), &count) in &self.leaf_counts {
            let contributor = &self.relation_bindings[&relation].input_contributors()[index];
            let Some(mut head) = producers.get(&contributor.fingerprint()).copied() else {
                continue;
            };
            // Layout selection can put a final column permutation after
            // the join. It still receives ordinary rows after expansion.
            while head.operation() == Operation::RowToRow
                && let Some(&input) = producers.get(&head.unary_input().fingerprint())
            {
                head = input;
            }
            if head.operation() != Operation::JoinToRow {
                continue;
            }
            let mut path = Vec::with_capacity(count);
            let mut join = head;
            while path.len() < count {
                let (left, right) = join.binary_input();
                let (rows, parent, leaf) = match (
                    settled.contains(&left.fingerprint()),
                    settled.contains(&right.fingerprint()),
                ) {
                    (true, false) => (Side::Right, right, left),
                    (false, true) => (Side::Left, left, right),
                    (true, true) | (false, false) => break,
                };
                if parent.arity().0 == 0 || leaf.is_k_only() || !plain_join(join) {
                    break;
                }
                let fp = parent.fingerprint();
                let Some(&producer) = producers.get(&fp) else {
                    break;
                };
                path.push((join, rows, leaf.fingerprint()));
                if path.len() == count {
                    // A scalar keying can feed several lookups. Keep its
                    // arrangement if a consumer needs an ordinary join.
                    let lookups = readers[&fp].iter().all(|reader| {
                        reader.operation().is_join()
                            && reader
                                .input_fingerprints()
                                .iter()
                                .any(|id| settled.contains(id))
                    });
                    if lookups
                        && matches!(
                            producer.operation(),
                            Operation::RowToKv | Operation::JoinToKv
                        )
                    {
                        path.reverse();
                        if let Some(plan) = plan_path(&path) {
                            paths.push(plan);
                        }
                    }
                    break;
                }
                if producer.operation() != Operation::JoinToKv {
                    break;
                }
                join = producer;
            }
        }
        compatible_paths(paths, &readers)
    }
}

/// A shared reference must have one layout and every reader must know
/// how to expand it. Dropping one path can uncover another scalar reader.
fn compatible_paths(
    mut paths: Vec<HashMap<u64, LeafJoin>>,
    readers: &HashMap<u64, Vec<&Transformation>>,
) -> HashMap<u64, LeafJoin> {
    loop {
        let mut plans = HashMap::new();
        let mut conflicts = HashSet::new();
        for (&fp, plan) in paths.iter().flatten() {
            if plans.insert(fp, plan).is_some_and(|old| old != plan) {
                conflicts.insert(fp);
            }
        }
        for (&fp, plan) in &plans {
            if plan.output.iter().any(Option::is_some)
                && readers[&fp].iter().any(|reader| {
                    let id = reader.output().fingerprint();
                    !plans
                        .get(&id)
                        .is_some_and(|next| next.input == plan.output && next.merge == plan.merge)
                })
            {
                conflicts.insert(fp);
            }
        }
        if conflicts.is_empty() {
            return paths.into_iter().flatten().collect();
        }
        paths.retain(|path| !path.keys().any(|fp| conflicts.contains(fp)));
    }
}

fn plain_join(step: &Transformation) -> bool {
    let flow = step.flow();
    flow.compares().is_empty()
        && flow
            .key()
            .iter()
            .chain(flow.value().iter())
            .all(|arg| column(arg).is_some())
}

fn column(arg: &ArithmeticArgument) -> Option<(bool, bool, usize)> {
    if arg.rest().is_empty()
        && let FactorArgument::Var(TransformationArgument::Jn(slot)) = arg.init()
    {
        Some(*slot)
    } else {
        None
    }
}

/// Trace each output column back to the static input that introduced
/// it. After layout selection, every leaf must still reach the head
/// without supplying a later join key.
fn plan_path(path: &[(&Transformation, Side, u64)]) -> Option<HashMap<u64, LeafJoin>> {
    let mut origins = Vec::new();
    let mut layouts = Vec::new();
    for (leaf, &(step, rows, arrangement)) in path.iter().enumerate() {
        let source = |arg: &ArithmeticArgument| {
            let (left, key, column) = column(arg)?;
            if key {
                None
            } else if left == (rows == Side::Left) {
                origins.get(column).copied().flatten()
            } else {
                Some(LeafColumn {
                    leaf,
                    arrangement,
                    column,
                })
            }
        };
        if step.flow().key().iter().any(|arg| source(arg).is_some()) {
            return None;
        }
        let values = step.flow().value().iter().map(source).collect();
        layouts.push(std::mem::replace(&mut origins, values));
    }
    let head: HashSet<_> = origins.iter().flatten().map(|slot| slot.leaf).collect();
    if head.len() != path.len() {
        return None;
    }
    let (first, side, _) = path[0];
    let (left, right) = first.binary_input();
    let (rows, leaf) = match side {
        Side::Left => (left, right),
        Side::Right => (right, left),
    };
    let forwarded = |fields: &[ArithmeticArgument], from: Side, width| {
        fields.len() == width
            && fields
                .iter()
                .enumerate()
                .all(|(i, arg)| column(arg) == Some((from == Side::Left, false, i)))
    };
    let merge = if path.len() == 1 {
        origins.iter().any(Option::is_none)
            && first
                .flow()
                .value()
                .iter()
                .all(|arg| matches!(column(arg), Some((_, false, _))))
    } else {
        path.len() == 2
            && forwarded(first.flow().key(), side, rows.arity().1)
            && forwarded(first.flow().value(), side.other(), leaf.arity().1)
            && origins.iter().all(Option::is_some)
    };
    // Expansion emits scalar head columns, including the deferred values.
    layouts.push(vec![None; origins.len()]);
    let mut result = HashMap::new();
    for (index, &(step, rows, arrangement)) in path.iter().enumerate() {
        result.insert(
            step.output().fingerprint(),
            LeafJoin {
                merge,
                rows,
                arrangement,
                input: layouts[index].clone(),
                output: layouts[index + 1].clone(),
            },
        );
    }
    Some(result)
}
