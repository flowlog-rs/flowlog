//! Fuse logic for rule planner.
//!
//! Warning: you should not modify this file unless you are very sure about what you are doing.
//!
//! This module implements the logic to fuse map transformations into their producers
//! to reduce the number of transformation steps and improve performance.
//! It also ensures that key-value layout requirements are correctly propagated
//! through the transformation pipeline, and that a collection only maps read
//! is written as rows.
//!
//! Between fusing the maps and propagating the layouts, the column a
//! range lookup seeks by moves to the front of its input's values, in
//! every join on no key whose input a range lookup can seek among.
//!
//! Recommended rules when reasoning about fusion order:
//! 1. Always apply base filters before any further operations.
//! 2. Always perform possible comparisons before any semijoins.
//!
//! Not following these rules might introduce subtle bugs.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;

use flowlog_parser::Constant;
use flowlog_parser::DataType;
use flowlog_parser::Variable;
use tracing::trace;

use super::RulePlanner;
use crate::catalog::ArithmeticPos;
use crate::catalog::AtomArgumentSignature;
use crate::catalog::ComparisonExprPos;
use crate::catalog::KvPredicates;
use crate::planner::KeyValueLayout;
use crate::planner::PlanError;
use crate::planner::Range;
use crate::planner::Side;
use crate::planner::TransformationInfo;

/// Ordered consumer indices alongside their key/value index selections.
/// (minimum consumer id, consumer ids, key indices, value indices)
type ConsumerLayout = (usize, Vec<usize>, Vec<usize>, Vec<usize>);
/// Assigned producer indices with their consumers and key/value index selections.
/// (assigned producer ids, consumer ids, key indices, value indices)
type LayoutAssignment = (Vec<usize>, Vec<usize>, Vec<usize>, Vec<usize>);

// =========================================================================
// Fusion
// =========================================================================
impl RulePlanner {
    /// Run fusion passes (map fusion and KV-layout fusion) on
    /// the planned transformation infos. `seekable` holds the relations a
    /// range lookup can seek among, by fingerprint, each with its
    /// columns' types in declared order: the static relations outside
    /// their stratum's fixpoint, every update of which each row reading
    /// them sees.
    pub(crate) fn fuse(
        &mut self,
        original_atom_fp: &BTreeSet<u64>,
        seekable: &HashMap<u64, Vec<DataType>>,
    ) -> Result<(), PlanError> {
        trace!(
            "Transformation infos before fusion:\n{}",
            self.transformation_infos_dump()
        );
        self.fuse_map(original_atom_fp)?;
        // A join has its comparisons only once the maps are fused into
        // it, and its input layouts reach its producers next, so the
        // points are put first between the two.
        self.put_range_points_first(seekable);
        self.fuse_kv_layout(original_atom_fp)?;
        // `fuse_kv_layout` refreshes only the infos something reads.
        self.refresh_fingerprints(original_atom_fp)?;
        trace!(
            "Transformation infos after fusion:\n{}",
            self.transformation_infos_dump()
        );
        Ok(())
    }
}

impl RulePlanner {
    /// Fuse map transformation infos.
    ///
    /// Map transformations that directly consume the output of other transformations
    /// (and are not neg joins) can be fused into their producers.
    fn fuse_map(&mut self, original_atom_fp: &BTreeSet<u64>) -> Result<(), PlanError> {
        let mut fused_map_indices = Vec::new();

        // Iterate in reverse order so consumers are processed before their producers.
        for index in (0..self.transformation_infos.len()).rev() {
            let Some(TransformationInfo::KVToKV {
                input_info_fp,
                output_info_fp,
                output_name,
                output_kv_layout,
                predicates,
                ..
            }) = self.transformation_infos.get(index)
            else {
                continue;
            };

            // Do not fuse if the input is from an EDB
            if original_atom_fp.contains(input_info_fp) {
                trace!(
                    "[fuse_map] skip at idx {}: input is original atom {:#018x}",
                    index, *input_info_fp
                );
                continue;
            }
            // Nor if another transformation reads the input too: fusing
            // the map into the producer would change what that one reads.
            // The keys an aggregate's braces start from and the join back
            // of its answers share the atom they read.
            if self.consumer_indices(*input_info_fp)?.len() > 1 {
                trace!(
                    "[fuse_map] skip at idx {}: input {:#018x} has other consumers",
                    index, *input_info_fp
                );
                continue;
            }
            // Nor if it compares the columns of an antijoin, which takes no
            // comparison of its own. Prepare applies a rule's comparisons
            // before any antijoin, but a join step can derive another: of
            // `z = x, z = y` it keys on `z = x` and filters by `x = y`.
            let reads_antijoin = self
                .producer_indices(*input_info_fp)?
                .iter()
                .any(|&producer| self.transformation_infos[producer].is_neg_join());
            if reads_antijoin && !predicates.compare_exprs.is_empty() {
                trace!(
                    "[fuse_map] skip at idx {}: input {:#018x} comes from an antijoin",
                    index, *input_info_fp
                );
                continue;
            }

            let input_fp = *input_info_fp;
            let output_fp = *output_info_fp;
            let fused_map_name = output_name.clone();
            let out_kv_layout = output_kv_layout.clone();
            let predicates = predicates.clone();

            let input_producer_indices = self.producer_indices(input_fp)?;
            let mut input_producer_output_fp = 0u64;
            for &input_producer_index in &input_producer_indices {
                let producer_tx = &self.transformation_infos[input_producer_index];
                // Prepare applies base filters, a constant or a repeated
                // variable in an atom, before any semijoin or antijoin
                // (rule 1 above), and a join takes none. A map carrying one
                // and reading a join means a later pass broke that order;
                // naming both sides points at the pass.
                let base_filter = !predicates.const_eq.is_empty() || !predicates.var_eq.is_empty();
                if base_filter && !producer_tx.is_map() {
                    return Err(PlanError::internal(format!(
                        "fuse_map: {fused_map_name} filters with {predicates} but reads {} {}; \
                         a base filter applies before any join or antijoin",
                        producer_tx.operation(),
                        producer_tx.output_name(),
                    )));
                }

                trace!(
                    "[fuse_map] fuse at idx {}: input {:#018x} -> output {:#018x}; producer idx {}",
                    index, input_fp, output_fp, input_producer_index
                );

                trace!(
                    "[fuse_map]   -> keys: {:?}, values: {:?}",
                    out_kv_layout.key(),
                    out_kv_layout.value()
                );

                // Apply fused layout + comparisons + fn_call predicates to producer, and get new output fp
                input_producer_output_fp = self.apply_fused_layout_filters_cmps(
                    input_producer_index,
                    &out_kv_layout,
                    &predicates,
                    fused_map_name.clone(),
                )?;
            }

            let output_consumer_indices = self.consumer_indices(output_fp)?;

            // Update all consumers to point to the producer's new output
            for &output_consumer_index in &output_consumer_indices {
                let consumer_tx = &mut self.transformation_infos[output_consumer_index];
                consumer_tx.update_input_fp(input_producer_output_fp, output_fp);

                // Update the producer-consumer mapping
                self.insert_consumer(
                    original_atom_fp,
                    input_producer_output_fp,
                    output_consumer_index,
                )?;
                trace!(
                    "[fuse_map]   -> updated consumer idx {} to input {:#018x}",
                    output_consumer_index, input_producer_output_fp
                );
                // Note: No need to update the input key-value layout of consumers here.
                // They will be updated when processed as join producers in later iterations.
            }

            // Update the producer_consumer map
            fused_map_indices.push(index);
        }

        // Remove fused maps in reverse order to avoid shifting indices
        for index in fused_map_indices {
            self.transformation_infos.remove(index);
        }

        trace!(
            "Transformation infos after map fusion:\n{}",
            self.transformation_infos_dump()
        );

        // After removing fused maps, rebuild the producer-consumer
        self.rebuild_producer_consumer(original_atom_fp)?;
        Ok(())
    }

    /// Moves the column a range lookup seeks by to the front of its
    /// input's values, in every join on no key: for
    /// `A(x), B(tag, y), x < y` the join reads `B` as `(y, tag)`, not
    /// `(tag, y)`. That column is the point of the range the join's
    /// comparisons hold the input in ([`Range::of`]), among the columns
    /// not known to be anything but an integer, nor to sit beside a
    /// column that holds an algebraic data type. The other columns keep
    /// their order. A join on a key is left as it is, and so is an input
    /// whose comparisons give it no such range, that reads a relation
    /// outside `seekable`, which no range lookup seeks among, or that
    /// another step reads too.
    ///
    /// Reshapes the joins without refreshing them, so their fingerprints
    /// are stale until [`Self::refresh_fingerprints`] runs.
    // An arrangement keeps a key's values sorted, their first column
    // deciding first, so an input read with its point first is sorted by
    // the point, and a lookup seeks a bound where it would otherwise read
    // and sort all of the input's values. Each input that reads only
    // seekable relations is ordered, whichever a range lookup comes to
    // read: which of them is arranged where its join runs is known only
    // once code is generated. The layout also names the arrangement, so
    // an input ordered for its point no longer shares one with a step
    // that reads the same columns in another order. An input no lookup
    // can seek among keeps its order, and with it the arrangements it
    // shares.
    fn put_range_points_first(&mut self, seekable: &HashMap<u64, Vec<DataType>>) {
        let types = self.variable_types(seekable);
        let mut reordered: Vec<(usize, Side, KeyValueLayout)> = Vec::new();
        for (index, info) in self.transformation_infos.iter().enumerate() {
            let inputs = match info {
                TransformationInfo::JoinToKV {
                    left_input_info_fp,
                    left_input_kv_layout,
                    right_input_info_fp,
                    right_input_kv_layout,
                    ..
                } => [
                    (Side::Left, *left_input_info_fp, left_input_kv_layout),
                    (Side::Right, *right_input_info_fp, right_input_kv_layout),
                ],
                TransformationInfo::KVToKV { .. }
                | TransformationInfo::AntiJoinToKV { .. }
                | TransformationInfo::AggregateToKV { .. } => continue,
            };
            if inputs.iter().any(|(_, _, layout)| !layout.key().is_empty()) {
                continue;
            }
            let flow = info.flow();
            for (side, input, layout) in inputs {
                if !self.reads_only(input, seekable) || self.has_other_readers(input) {
                    continue;
                }
                let type_of = |column: &ArithmeticPos| {
                    let variable = column
                        .plain_var()
                        .and_then(|column| info.variables().get(&column));
                    variable.and_then(|variable| types.get(variable).copied())
                };
                // The flow numbers a side's value columns as this layout
                // holds them, so a point is one of them. A column whose
                // type is not found may still be one a lookup can seek
                // by or beside, which the generated lookup checks.
                let range = Range::of(flow.compares(), |points, point| {
                    let may_seek = || {
                        let mut columns = layout.value().iter().enumerate();
                        columns.all(|(column, held)| {
                            type_of(held).is_none_or(|found| {
                                if column == point {
                                    found.is_integer()
                                } else {
                                    !holds_adt(found)
                                }
                            })
                        })
                    };
                    points == side && may_seek()
                });
                let Some(range) = range else {
                    continue;
                };
                let mut value = layout.value().to_vec();
                value[..=range.point].rotate_right(1);
                let layout = KeyValueLayout::new(layout.key().to_vec(), value);
                reordered.push((index, side, layout));
            }
        }
        for (index, side, layout) in reordered {
            match &mut self.transformation_infos[index] {
                TransformationInfo::JoinToKV {
                    left_input_kv_layout,
                    right_input_kv_layout,
                    ..
                } => match side {
                    Side::Left => *left_input_kv_layout = layout,
                    Side::Right => *right_input_kv_layout = layout,
                },
                TransformationInfo::KVToKV { .. }
                | TransformationInfo::AntiJoinToKV { .. }
                | TransformationInfo::AggregateToKV { .. } => {}
            }
        }
    }

    /// Returns the type of each variable that names a column of a
    /// relation in `seekable` where a step of the rule reads that
    /// relation alone.
    // A variable has one type throughout its rule and keeps its name
    // through every step, where a column is numbered anew after each
    // join and projection, so a point's type is looked up by its name.
    #[must_use]
    fn variable_types<'a>(
        &self,
        seekable: &'a HashMap<u64, Vec<DataType>>,
    ) -> HashMap<&Variable, &'a DataType> {
        let mut types: HashMap<&Variable, &'a DataType> = HashMap::new();
        for info in &self.transformation_infos {
            let (input, variables) = match info {
                TransformationInfo::KVToKV {
                    input_info_fp,
                    variables,
                    ..
                } => (input_info_fp, variables),
                TransformationInfo::JoinToKV { .. }
                | TransformationInfo::AntiJoinToKV { .. }
                | TransformationInfo::AggregateToKV { .. } => continue,
            };
            let Some(declared) = seekable.get(input) else {
                continue;
            };
            // The step reads the relation as its atom wrote it, so an
            // argument's place is its column's place in the declaration.
            for (column, variable) in variables {
                if let Some(found) = declared.get(column.argument_id()) {
                    types.insert(variable, found);
                }
            }
        }
        types
    }

    /// Returns `true` if a step produces the collection `fingerprint`
    /// names and more than one step reads it.
    // A producer writes its collection in one layout, which every reader
    // shares, so a join may reorder an input only when it alone reads it:
    // the collection an aggregate takes both its matches and its groups
    // from is read in the groups' order too.
    #[must_use]
    fn has_other_readers(&self, fingerprint: u64) -> bool {
        self.producer_consumer
            .get(&fingerprint)
            .is_some_and(|(producers, readers)| !producers.is_empty() && readers.len() > 1)
    }

    /// Returns `true` if every relation the collection `fingerprint`
    /// names is computed from is in `seekable`.
    #[must_use]
    fn reads_only(&self, fingerprint: u64, seekable: &HashMap<u64, Vec<DataType>>) -> bool {
        let Some(producer) = self.producer(fingerprint) else {
            return seekable.contains_key(&fingerprint);
        };
        let (left, right) = self.transformation_infos[producer].input_info_fp();
        self.reads_only(left, seekable)
            && right.is_none_or(|right| self.reads_only(right, seekable))
    }

    /// Fuse correct key-value layout requirements from downstream transformation infos
    /// to upstream transformations. A producer only maps read writes rows
    /// instead, and those maps read them key columns first.
    ///
    /// Walking the pipeline in order and refreshing each producer after its
    /// inputs settled also leaves every read fingerprint hashing the inputs
    /// actually read. An info nothing reads, the plan's root, is not
    /// refreshed here.
    fn fuse_kv_layout(&mut self, original_atom_fp: &BTreeSet<u64>) -> Result<(), PlanError> {
        // Collect output fingerprints in transformation order, keeping only
        // the first occurrence of each. Order matters for sharing
        // optimization: a different processing order may yield different
        // fingerprints for the same plan operations.
        let mut seen: HashSet<u64> = HashSet::new();
        let tx_fps: Vec<u64> = self
            .transformation_infos
            .iter()
            .map(|tx| tx.output_info_fp())
            .filter(|fp| seen.insert(*fp))
            .collect();

        for tx_fp in tx_fps {
            // Copy out the producer index and current consumers (if any), then mutate
            let Some((producer_indices, consumers)) = self.producer_consumer.get(&tx_fp).cloned()
            else {
                // No producer found - likely an original atom; ignore
                continue;
            };

            if consumers.is_empty() {
                // No consumers - likely a final output; ignore
                continue;
            }

            // A keyed output is the shape a join, an antijoin, or an
            // aggregate reads, and codegen arranges each one. A producer
            // that only maps read writes rows instead. Fuse leaves one
            // where several maps read it, as the keys an aggregate's braces
            // start from and the groups taken beside them, and where a map
            // compares the columns of an antijoin.
            let rows = consumers
                .iter()
                .all(|&consumer| self.transformation_infos[consumer].is_map());
            if rows {
                for &consumer in &consumers {
                    self.transformation_infos[consumer].read_input_as_rows()?;
                }
            }

            let consumer_layouts = self.collect_consumer_layout_indices(&consumers, tx_fp)?;
            let producer_consumer_assignments =
                Self::assign_layout_to_producer(tx_fp, &producer_indices, &consumer_layouts)?;

            for (producers, consumers, key_indices, value_indices) in producer_consumer_assignments
            {
                trace!(
                    "[fuse_kv_layout] fuse at producer fp {:#018x} -> consumers {:?}; key ids: {:?}, value ids: {:?}",
                    tx_fp, consumers, key_indices, value_indices
                );
                // Update producer layout and fingerprint
                let mut new_output_fp = 0u64;
                for producer_idx in producers {
                    new_output_fp = {
                        let producer_tx = &mut self.transformation_infos[producer_idx];
                        producer_tx.refactor_output_key_value_layout(&key_indices, &value_indices);
                        if rows {
                            producer_tx.update_row_output(true);
                        }
                        producer_tx.refresh_output_fp();
                        producer_tx.output_info_fp()
                    };
                }

                // Update consumers to use new fingerprint
                for consumer_idx in consumers {
                    self.transformation_infos[consumer_idx].update_input_fp(new_output_fp, tx_fp);
                }
            }
        }

        // After updating kv-layouts, rebuild the producer-consumer
        self.rebuild_producer_consumer(original_atom_fp)?;
        Ok(())
    }
}

/// Returns `true` for an algebraic data type, and for a tuple that holds
/// one at any depth: the types whose least value a range lookup's bounds
/// cannot give for a column beside the point.
#[must_use]
fn holds_adt(column: &DataType) -> bool {
    match column {
        DataType::Adt(_) => true,
        DataType::FixedTuple(fields) => fields.iter().any(holds_adt),
        DataType::IntLit
        | DataType::FloatLit
        | DataType::VariantLit
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::String
        | DataType::Bool => false,
    }
}

// -----------------------------
// Small helpers (private)
// -----------------------------
impl RulePlanner {
    /// Rebuild the fused map's output layout over the producer's positions,
    /// update the producer's layout and comparisons, then return the new
    /// output fingerprint.
    #[inline]
    fn apply_fused_layout_filters_cmps(
        &mut self,
        producer_idx: usize,
        fused_out_layout: &KeyValueLayout,
        predicates: &KvPredicates,
        fused_map_output_name: String,
    ) -> Result<u64, PlanError> {
        // Build the new output layout by transferring the fused map's
        // positions onto the current producer output
        let all_positions = self.collect_output_positions(producer_idx);
        let new_out_kv_layout = Self::transfer_layout(&all_positions, fused_out_layout)?;

        let remapped_const_eq =
            Self::remap_const_eq_constraints(&all_positions, &predicates.const_eq)?;
        let remapped_var_eq = Self::remap_var_eq_constraints(&all_positions, &predicates.var_eq)?;
        let remapped_cmps = Self::remap_comparisons(&all_positions, &predicates.compare_exprs)?;

        // Update producer output layout, predicates, name and fingerprint.
        // The producer now semantically emits what the fused map used to emit,
        // so its output_name inherits the map's.
        {
            let producer_tx = &mut self.transformation_infos[producer_idx];
            producer_tx.update_output_key_value_layout(new_out_kv_layout);
            if !predicates.const_eq.is_empty() || !predicates.var_eq.is_empty() {
                producer_tx
                    .update_const_eq_and_var_eq_constraints(remapped_const_eq, remapped_var_eq)?;
            }
            if !predicates.compare_exprs.is_empty() {
                producer_tx.update_comparisons(remapped_cmps)?;
            }
            producer_tx.update_output_name(fused_map_output_name);
            producer_tx.refresh_output_fp();
        }

        // Return the new output fingerprint
        let new_fp = self.transformation_infos[producer_idx].output_info_fp();
        self.insert_producer(new_fp, producer_idx);
        Ok(new_fp)
    }

    // Collect all output positions (keys + values) from an upstream transformation.
    #[inline]
    fn collect_output_positions(&self, producer_idx: usize) -> Vec<ArithmeticPos> {
        let layout = self.transformation_infos[producer_idx].output_kv_layout();
        layout
            .key()
            .iter()
            .chain(layout.value().iter())
            .cloned()
            .collect()
    }

    // Rebuild a fused map's output layout over its producer's output positions.
    #[inline]
    fn transfer_layout(
        positions: &[ArithmeticPos],
        layout: &KeyValueLayout,
    ) -> Result<KeyValueLayout, PlanError> {
        // A plain column selects the producer position wholesale (it may
        // itself be computed); a computed position instead substitutes the
        // producer's factors for its variables.
        let transfer = |pos: &ArithmeticPos| -> Result<ArithmeticPos, PlanError> {
            match pos.plain_var() {
                Some(sig) => {
                    let id = sig.argument_id();
                    positions.get(id).cloned().ok_or_else(|| {
                        PlanError::internal(format!(
                            "transfer_layout: missing argument id {id} in producer output ({} positions)",
                            positions.len()
                        ))
                    })
                }
                None => Self::remap_arithmetic(positions, pos),
            }
        };
        Ok(KeyValueLayout::new(
            layout
                .key()
                .iter()
                .map(transfer)
                .collect::<Result<Vec<_>, _>>()?,
            layout
                .value()
                .iter()
                .map(transfer)
                .collect::<Result<Vec<_>, _>>()?,
        ))
    }

    /// Remap comparison expressions by converting each variable signature to the
    /// corresponding ArithmeticPos from the provided positions and rebuilding.
    fn remap_comparisons(
        positions: &[ArithmeticPos],
        cmps: &[ComparisonExprPos],
    ) -> Result<Vec<ComparisonExprPos>, PlanError> {
        cmps.iter()
            .map(|c| {
                let left = Self::remap_arithmetic(positions, c.left())?;
                let right = Self::remap_arithmetic(positions, c.right())?;
                Ok(ComparisonExprPos::from_parts(
                    left,
                    c.operator().clone(),
                    right,
                ))
            })
            .collect()
    }

    /// Remap an ArithmeticPos by resolving each variable signature through `positions`.
    fn remap_arithmetic(
        positions: &[ArithmeticPos],
        expr: &ArithmeticPos,
    ) -> Result<ArithmeticPos, PlanError> {
        for sig in expr.signatures() {
            let id = sig.argument_id();
            let pos = positions.get(id).ok_or_else(|| {
                PlanError::internal(format!(
                    "remap_arithmetic: missing argument id {id} in positions"
                ))
            })?;
            if !pos.rest().is_empty() {
                return Err(PlanError::internal(format!(
                    "remap_arithmetic: expected single-factor position for argument id {id}, got compound expression"
                )));
            }
        }
        Ok(expr.map_vars(&|sig| positions[sig.argument_id()].init().clone()))
    }

    fn remap_const_eq_constraints(
        positions: &[ArithmeticPos],
        constraints: &[(AtomArgumentSignature, Constant)],
    ) -> Result<Vec<(AtomArgumentSignature, Constant)>, PlanError> {
        constraints
            .iter()
            .map(|(sig, constant)| {
                let remapped = Self::remap_atom_signature(positions, sig)?;
                Ok((remapped, constant.clone()))
            })
            .collect()
    }

    fn remap_var_eq_constraints(
        positions: &[ArithmeticPos],
        constraints: &[(AtomArgumentSignature, AtomArgumentSignature)],
    ) -> Result<Vec<(AtomArgumentSignature, AtomArgumentSignature)>, PlanError> {
        constraints
            .iter()
            .map(|(left, right)| {
                Ok((
                    Self::remap_atom_signature(positions, left)?,
                    Self::remap_atom_signature(positions, right)?,
                ))
            })
            .collect()
    }

    fn remap_atom_signature(
        positions: &[ArithmeticPos],
        sig: &AtomArgumentSignature,
    ) -> Result<AtomArgumentSignature, PlanError> {
        let idx = sig.argument_id();
        let pos = positions.get(idx).ok_or_else(|| {
            PlanError::internal(format!(
                "remap_atom_signature: missing argument id {idx} in output layout ({} positions)",
                positions.len()
            ))
        })?;

        let signatures = pos.signatures();
        signatures.first().copied().copied().ok_or_else(|| {
            PlanError::internal(format!(
                "remap_atom_signature: no variable signature found for argument id {idx} during fusion"
            ))
        })
    }

    /// Groups consumers by their own input layouts, ordered by first use.
    fn collect_consumer_layout_indices(
        &self,
        consumer_indices: &[usize],
        input_fp: u64,
    ) -> Result<Vec<ConsumerLayout>, PlanError> {
        let mut layouts: BTreeMap<(Vec<usize>, Vec<usize>), Vec<usize>> = BTreeMap::new();

        for &consumer_idx in consumer_indices {
            let consumer = &self.transformation_infos[consumer_idx];
            let (left_fp, right_fp) = consumer.input_info_fp();
            let (left_layout, right_layout) = consumer.input_kv_layout();
            let layout = if left_fp == input_fp {
                Some(left_layout)
            } else if right_fp == Some(input_fp) {
                right_layout
            } else {
                None
            }
            .ok_or_else(|| {
                PlanError::internal(format!(
                    "collect_consumer_layout_indices: consumer idx {consumer_idx} has no input layout for producer fp {input_fp:#018x}"
                ))
            })?;

            let (key_indices, value_indices) = layout.extract_argument_ids_from_layout();
            layouts
                .entry((key_indices, value_indices))
                .or_default()
                .push(consumer_idx);
        }

        let mut consumer_collection: Vec<ConsumerLayout> = layouts
            .into_iter()
            .map(|((key_ids, value_ids), mut consumers)| {
                consumers.sort_unstable();
                (consumers[0], consumers, key_ids, value_ids)
            })
            .collect();
        consumer_collection.sort_by_key(|(first_consumer, ..)| *first_consumer);
        Ok(consumer_collection)
    }

    /// Assign producer indices to consumer layout kinds.
    /// Ensures that each consumer layout kind is assigned at least one producer index
    /// that appears before its first consumer index.
    fn assign_layout_to_producer(
        tx_fp: u64,
        producer_indices: &[usize],
        consumer_layouts: &[ConsumerLayout],
    ) -> Result<Vec<LayoutAssignment>, PlanError> {
        // Check feasibility.
        if consumer_layouts.len() > producer_indices.len() {
            return Err(PlanError::internal(format!(
                "assign_layout_to_producer: {tx_fp:#018x} has {} consumer layout kinds but only {} producers available",
                consumer_layouts.len(),
                producer_indices.len()
            )));
        }

        let mut available: VecDeque<_> = producer_indices.iter().copied().collect();
        available.make_contiguous().sort_unstable();

        let mut assignments = Vec::with_capacity(consumer_layouts.len());

        for (first_consumer, consumers, key_ids, value_ids) in consumer_layouts {
            // Feasibility check above guarantees at least one producer candidate.
            let producer_idx = available.pop_front().ok_or_else(|| {
                PlanError::internal(
                    "assign_layout_to_producer: no available producer despite feasibility check",
                )
            })?;

            if producer_idx >= *first_consumer {
                return Err(PlanError::internal(format!(
                    "assign_layout_to_producer: no producer index found before consumer idx {first_consumer}"
                )));
            }

            assignments.push((
                vec![producer_idx],
                consumers.clone(),
                key_ids.clone(),
                value_ids.clone(),
            ));
        }

        // If there are any remaining available producers, assign them to the first consumer layout kind.
        // Randomly assign also works, for simplify code we just push to the first one.
        if !available.is_empty() {
            match assignments.first_mut() {
                Some((producer_ids, ..)) => {
                    producer_ids.extend(available);
                    producer_ids.sort_unstable();
                }
                None => {
                    return Err(PlanError::internal(
                        "assign_layout_to_producer: no consumer layout kinds to receive extra producers",
                    ));
                }
            }
        }

        Ok(assignments)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use flowlog_parser::DataType;
    use flowlog_parser::test_harness::program;
    use rstest::rstest;

    use crate::catalog::ArithmeticPos;
    use crate::optimizer::Optimizer;
    use crate::planner::KeyValueLayout;
    use crate::planner::PlanError;
    use crate::planner::TransformationInfo;
    use crate::test_harness::rule_planner;

    /// A filter whose input is an EDB atom must survive fuse — the EDB
    /// guard at fuse.rs:84 blocks fusion into something that has no
    /// upstream producer. A broken guard would error out or silently
    /// drop the filter.
    #[test]
    fn fuse_map_skips_edb_input() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(a: int32, b: int32)\n\
            .decl Out(x: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x) :- A(x, 5).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");
        let before = planner.transformation_infos().len();
        assert!(
            before >= 1,
            "prepare must emit at least the const_eq filter"
        );

        planner
            .fuse(catalog.original_atom_fingerprints(), &HashMap::new())
            .expect("fuse");
        let after = planner.transformation_infos().len();
        assert_eq!(
            before, after,
            "EDB-input filter must not be fused into its (absent) producer"
        );
    }

    /// A map whose input another transformation reads too stays: fusing
    /// it into the producer would change what the other reads. The
    /// projection of an atom's keys, read beside the join back to that
    /// atom, is the shape that needs it.
    #[test]
    fn a_map_reading_a_shared_input_is_not_fused() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(x: int32, y: int32)\n\
            .decl Edge(x: int32, y: int32)\n\
            .decl Out(x: int32, c: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, c, y) :- A(x, y), c = count : Edge(x, _).\n",
        );
        planner
            .plan_body(&mut catalog, &mut Optimizer::new())
            .expect("plan");
        planner
            .fuse(catalog.original_atom_fingerprints(), &HashMap::new())
            .expect("fuse");
        let keys = planner
            .transformation_infos()
            .iter()
            .find(|t| t.output_name() == "keys[x](a)")
            .expect("the keys projection survives");
        let (input, _) = keys.input_kv_layout();
        assert_eq!((input.key().len(), input.value().len()), (1, 1));
    }

    /// After equi-join fusion, fuse must key each side's arrangement on the
    /// *materialized* computed expression (`x + 1` / `y + 2`) — collapsing it
    /// to the base column would join on the wrong value.
    #[test]
    fn fuse_keys_arrangement_on_materialized_equijoin_column() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(x: int32)\n\
            .decl B(y: int32)\n\
            .decl Out(x: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, y) :- A(x), B(y), x + 1 = y + 2.\n",
        );
        planner.prepare(&mut catalog).expect("prepare");
        planner.join(&mut catalog, (0, 1)).expect("join");
        planner
            .fuse(catalog.original_atom_fingerprints(), &HashMap::new())
            .expect("fuse");

        let computed_keys = planner
            .transformation_infos()
            .iter()
            .filter(|t| matches!(t, TransformationInfo::KVToKV { .. }))
            .filter(|t| {
                t.output_kv_layout()
                    .key()
                    .iter()
                    .any(|p| p.plain_var().is_none())
            })
            .count();
        assert_eq!(
            computed_keys, 2,
            "each side keys on its computed expression"
        );
    }

    /// Fuse re-keys both arrangements and rewires the join onto them, the
    /// join itself being read by nothing. Each info is named by its
    /// content when fuse returns.
    #[test]
    fn fuse_leaves_every_info_named_by_its_content() {
        let (mut planner, mut catalog) = rule_planner(
            "\
            .decl A(x: int32)\n\
            .decl B(y: int32)\n\
            .decl Out(x: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Out\n\
            Out(x, y) :- A(x), B(y), x + 1 = y + 2.\n",
        );
        planner.prepare(&mut catalog).expect("prepare");
        planner.join(&mut catalog, (0, 1)).expect("join");

        planner
            .fuse(catalog.original_atom_fingerprints(), &HashMap::new())
            .expect("fuse");

        let stale: Vec<&str> = planner
            .transformation_infos()
            .iter()
            .filter(|info| info.has_stale_output_fp())
            .map(TransformationInfo::output_name)
            .collect();
        assert_eq!(stale, Vec::<&str>::new());
    }

    /// A constant filter reading an antijoin is an internal error naming
    /// the filter and the antijoin, where the merge itself would fail
    /// deeper with no hint of the pass that broke the order. Prepare
    /// applies filters before any join, so the shape is built by hand: a
    /// second application of `!U` between the two filters on `P`, where
    /// pushdown once placed its copy (issue #409).
    #[test]
    fn a_constant_filter_reading_an_antijoin_is_an_internal_error() {
        let (mut planner, mut catalog) = rule_planner(
            ".decl P(x: symbol, t: symbol, k: symbol, d: symbol)\n.input P\n\
             .decl A(x: symbol)\n.input A\n\
             .decl U(x: symbol, k: symbol, v: symbol)\n.input U\n\
             .decl V(x: symbol)\n.output V\n\
             V(x) :- P(x, \"a\", \"b\", _), A(x), !U(x, _, _).\n",
        );
        planner.prepare(&mut catalog).expect("prepare");
        let originals = catalog.original_atom_fingerprints();

        let (copy, target_fp, reader) = {
            let infos = &planner.transformation_infos;
            let filters: Vec<usize> = (0..infos.len())
                .filter(|&index| {
                    matches!(
                        &infos[index],
                        TransformationInfo::KVToKV { predicates, .. } if !predicates.const_eq.is_empty()
                    )
                })
                .collect();
            let [target, reader] = filters[..] else {
                panic!("two constant filters on P");
            };
            let fold = infos
                .iter()
                .find(|tx| matches!(tx, TransformationInfo::AntiJoinToKV { .. }))
                .expect("the fold of !U");
            let (filter_layout, _) = fold.input_kv_layout();
            let (reader_layout, _) = infos[reader].input_kv_layout();
            let positions: Vec<ArithmeticPos> = reader_layout
                .key()
                .iter()
                .chain(reader_layout.value())
                .cloned()
                .collect();
            let copy = TransformationInfo::anti_join_to_kv(
                fold.input_info_fp().0,
                fold.input_name().0.to_string(),
                infos[target].output_info_fp(),
                infos[target].output_name().to_string(),
                "copy".to_string(),
                filter_layout.clone(),
                KeyValueLayout::new(vec![positions[0].clone()], positions[1..].to_vec()),
                KeyValueLayout::new(Vec::new(), positions),
            );
            (copy, infos[target].output_info_fp(), reader)
        };
        let copy_fp = copy.output_info_fp();
        planner.transformation_infos.push(copy);
        planner.transformation_infos[reader].update_input_fp(copy_fp, target_fp);
        planner
            .rebuild_producer_consumer(originals)
            .expect("rebuild");

        let err = planner
            .fuse(originals, &HashMap::new())
            .expect_err("a filter reads an antijoin");
        assert!(matches!(err, PlanError::Internal(_)), "got {err}");
        let message = err.to_string();
        assert!(
            message.contains("fuse_map") && message.contains("[AntiJoin -> KV]"),
            "got {message}"
        );
    }

    /// A keyed output is the shape a join, an antijoin, or an aggregate
    /// reads. When an aggregate's braces read an outer variable, fuse
    /// leaves the collection their keys come from unmerged, and only maps
    /// read it: the braces' first step and the groups taken beside it. It
    /// is written as rows, whether an atom or a join produces it. So is an
    /// antijoin that fuse leaves unmerged for a map comparing its columns.
    /// A collection a join reads stays keyed.
    // Cases: rule, collection, written as rows.
    #[rstest]
    #[case::atom_only_maps_read("Out(d, n) :- K(d), n = count : { T(a), d > 1 }.", "k", true)]
    #[case::join_only_maps_read(
        "Out(d, n) :- K(d), J(d, _), n = count : { T(a), d > 1 }.",
        "(k \u{22c9}[d] \u{3c0}[d](j))",
        true
    )]
    #[case::antijoin_a_comparison_filters(
        "Out(d, e) :- J(d, e), !K(d), T(a), a = d, a = e.",
        "(k \u{25b7}[d] j)",
        true
    )]
    #[case::read_by_a_join("Out(d, n) :- K(d), n = count : { J(d, _) }.", "k", false)]
    fn a_collection_only_maps_read_is_written_as_rows(
        #[case] rule: &str,
        #[case] collection: &str,
        #[case] rows: bool,
    ) {
        let (mut planner, mut catalog) = rule_planner(&format!(
            "\
            .decl K(d: int32)\n\
            .decl T(a: int32)\n\
            .decl J(d: int32, e: int32)\n\
            .decl Out(d: int32, n: int32)\n\
            .input K(IO=\"file\", filename=\"K.csv\", delimiter=\",\")\n\
            .input T(IO=\"file\", filename=\"T.csv\", delimiter=\",\")\n\
            .input J(IO=\"file\", filename=\"J.csv\", delimiter=\",\")\n\
            .output Out\n\
            {rule}\n"
        ));
        planner
            .plan_body(&mut catalog, &mut Optimizer::new())
            .expect("plan");
        planner
            .fuse(catalog.original_atom_fingerprints(), &HashMap::new())
            .expect("fuse");
        let info = planner
            .transformation_infos()
            .iter()
            .find(|t| t.output_name() == collection)
            .expect("the collection survives fuse");
        assert_eq!(info.is_row_output(), rows);
    }

    /// Returns the layouts the join of `rule` reads its inputs in once
    /// the rule is fused, the left one first, each column as its atom and
    /// argument. `rule` reads `A(a0, a1, a2)` and `B(b0, b1)` and has a
    /// head of five columns, the second and the fifth of the type `middle`
    /// as `a1` and `b1` are, every other column an `int32`. Of the
    /// atoms `A`, numbered 0, and `B`, numbered 1, those in `seekable`
    /// are relations a range lookup can seek among.
    fn join_inputs(rule: &str, middle: &DataType, seekable: &[usize]) -> [String; 2] {
        let source = format!(
            ".decl A(a0: int32, a1: {middle}, a2: int32)\n.input A\n\
             .decl B(b0: int32, b1: {middle})\n.input B\n\
             .decl Out(v: int32, w: {middle}, x: int32, y: int32, z: {middle})\n.output Out\n\
             {rule}\n"
        );
        let (mut planner, mut catalog) = rule_planner(&source);
        let columns = [
            vec![DataType::Int32, middle.clone(), DataType::Int32],
            vec![DataType::Int32, middle.clone()],
        ];
        let seekable: HashMap<u64, Vec<DataType>> = (0..2)
            .zip(columns)
            .filter(|(atom, _)| seekable.contains(atom))
            .map(|(atom, columns)| {
                let relation = catalog.positive_atom_fingerprint(atom).expect("an atom");
                (relation, columns)
            })
            .collect();
        planner
            .plan_body(&mut catalog, &mut Optimizer::new())
            .expect("the body plans");
        planner
            .fuse(catalog.original_atom_fingerprints(), &seekable)
            .expect("the plan fuses");
        let join = planner
            .transformation_infos()
            .iter()
            .find(|info| matches!(info, TransformationInfo::JoinToKV { .. }))
            .expect("the rule joins its two atoms");
        let (left, right) = join.input_kv_layout();
        let right = right.expect("a join reads a right input");
        [left.to_string(), right.to_string()]
    }

    // Cases: rule, left input, right input.
    #[rstest]
    #[case::each_side_has_a_point(
        "Out(a0, a1, a2, b0, b1) :- A(a0, a1, a2), B(b0, b1), a1 < b1.",
        "key:(), value:(0.1, 0.0, 0.2)",
        "key:(), value:(1.1, 1.0)"
    )]
    #[case::one_side_has_a_point(
        "Out(a0, a1, a2, b0, b1) :- A(a0, a1, a2), B(b0, b1), a2 < b0 + b1.",
        "key:(), value:(0.2, 0.0, 0.1)",
        "key:(), value:(1.0, 1.1)"
    )]
    fn a_join_on_no_key_reads_each_input_with_its_point_first(
        #[case] rule: &str,
        #[case] left: &str,
        #[case] right: &str,
    ) {
        let inputs = join_inputs(rule, &DataType::Int32, &[0, 1]);

        assert_eq!(inputs, [left, right]);
    }

    // Cases: rule, left input, right input.
    #[rstest]
    #[case::that_bounds_no_point(
        "Out(a0, a1, a2, b0, b1) :- A(a0, a1, a2), B(b0, b1), a1 != b1.",
        "key:(), value:(0.0, 0.1, 0.2)",
        "key:(), value:(1.0, 1.1)"
    )]
    #[case::on_a_key(
        "Out(a0, a1, a2, a0, b1) :- A(a0, a1, a2), B(a0, b1), a2 < b1.",
        "key:(0.0), value:(0.1, 0.2)",
        "key:(1.0), value:(1.1)"
    )]
    fn any_other_join_reads_its_inputs_in_their_order(
        #[case] rule: &str,
        #[case] left: &str,
        #[case] right: &str,
    ) {
        let inputs = join_inputs(rule, &DataType::Int32, &[0, 1]);

        assert_eq!(inputs, [left, right]);
    }

    /// A range lookup seeks among a seekable relation's rows only, so an
    /// input that reads any other keeps the order its arrangement may
    /// share with other steps.
    // Cases: seekable atoms, left input, right input.
    #[rstest]
    #[case::the_left_input(
        &[1],
        "key:(), value:(0.0, 0.1, 0.2)",
        "key:(), value:(1.1, 1.0)"
    )]
    #[case::the_right_input(
        &[0],
        "key:(), value:(0.1, 0.0, 0.2)",
        "key:(), value:(1.0, 1.1)"
    )]
    #[case::both_inputs(
        &[],
        "key:(), value:(0.0, 0.1, 0.2)",
        "key:(), value:(1.0, 1.1)"
    )]
    fn an_input_no_lookup_can_seek_among_keeps_its_order(
        #[case] seekable: &[usize],
        #[case] left: &str,
        #[case] right: &str,
    ) {
        let rule = "Out(a0, a1, a2, b0, b1) :- A(a0, a1, a2), B(b0, b1), a1 < b1.";

        let inputs = join_inputs(rule, &DataType::Int32, seekable);

        assert_eq!(inputs, [left, right]);
    }

    /// `a1 < b1` comes first and bounds `a1` and `b1`, and `a2 < b0`
    /// bounds `a2` and `b0`: an input leads with the first of its points
    /// that an integer lookup can seek by.
    // Cases: type of `a1` and `b1`, left input, right input.
    #[rstest]
    #[case::an_integer(
        DataType::Int32,
        "key:(), value:(0.1, 0.0, 0.2)",
        "key:(), value:(1.1, 1.0)"
    )]
    #[case::a_float(
        DataType::Float32,
        "key:(), value:(0.2, 0.0, 0.1)",
        "key:(), value:(1.0, 1.1)"
    )]
    fn a_point_that_is_no_integer_is_passed_over(
        #[case] middle: DataType,
        #[case] left: &str,
        #[case] right: &str,
    ) {
        let rule = "Out(a0, a1, a2, b0, b1) :- A(a0, a1, a2), B(b0, b1), a1 < b1, a2 < b0.";

        let inputs = join_inputs(rule, &middle, &[0, 1]);

        assert_eq!(inputs, [left, right]);
    }

    /// Returns the layouts the joins on no key of `source`'s one rule read
    /// their left inputs in once the rule is fused. `seekable` names the
    /// relations a range lookup can seek among.
    fn left_inputs(source: &str, seekable: &[&str]) -> Vec<String> {
        let (mut planner, mut catalog) = rule_planner(source);
        let seekable: HashMap<u64, Vec<DataType>> = program(source)
            .relations()
            .iter()
            .filter(|relation| seekable.contains(&relation.raw_name()))
            .map(|relation| (relation.fingerprint(), relation.data_type()))
            .collect();
        planner
            .plan_body(&mut catalog, &mut Optimizer::new())
            .expect("the body plans");
        planner
            .fuse(catalog.original_atom_fingerprints(), &seekable)
            .expect("the plan fuses");
        planner
            .transformation_infos()
            .iter()
            .filter(|info| matches!(info, TransformationInfo::JoinToKV { .. }))
            .map(|info| info.input_kv_layout())
            .filter(|(left, _)| left.key().is_empty())
            .map(|(left, _)| left.to_string())
            .collect()
    }

    /// `A` and `B` join on `k` before the join on no key against `C`,
    /// whose comparisons bound the float `f` first and the integer `i`
    /// second. A column keeps its relation's type through the earlier
    /// join, so `f` is passed over and the input leads with `i`.
    #[test]
    fn a_point_is_judged_by_its_relations_column_through_a_join() {
        let source = ".decl A(k: int32, f: f32)\n.input A\n\
                      .decl B(k: int32, i: int32)\n.input B\n\
                      .decl C(c: f32, d: int32)\n.input C\n\
                      .decl Out(f: f32, i: int32, c: f32, d: int32)\n.output Out\n\
                      Out(f, i, c, d) :- A(k, f), B(k, i), C(c, d), f < c, i < d.\n";

        let layouts = left_inputs(source, &["A", "B", "C"]);

        assert_eq!(layouts, ["key:(), value:(0.1, 0.0)"]);
    }

    /// The braces of the aggregate start from `A`, which its groups read
    /// too, in the order `(x, y)`. One producer writes `A` for both, so
    /// the join reads it in that order, where alone it would lead with
    /// `y`.
    #[test]
    fn an_input_another_step_reads_keeps_its_order() {
        let source = ".decl A(x: int32, y: int32)\n.input A\n\
                      .decl B(z: int32)\n.input B\n\
                      .decl Out(x: int32, y: int32, c: int64)\n.output Out\n\
                      Out(x, y, c) :- A(x, y), c = count : { B(z), y < z, x < z }.\n";

        let layouts = left_inputs(source, &["A"]);

        assert_eq!(layouts, ["key:(), value:(0.0, 0.1)"]);
    }

    /// `x < y` bounds `x`, which sits after `s` in `A`. A range lookup's
    /// bounds give the least value of each column beside the point, and
    /// none is written for an algebraic data type, so `x` moves ahead of
    /// a string and stays behind an algebraic data type or a tuple that
    /// holds one.
    // Cases: type of `s`, left input.
    #[rstest]
    #[case::a_string("string", "key:(), value:(0.1, 0.0)")]
    #[case::an_algebraic_data_type("Sign", "key:(), value:(0.0, 0.1)")]
    #[case::a_tuple_that_holds_one("Signs", "key:(), value:(0.0, 0.1)")]
    fn a_point_beside_an_algebraic_data_type_is_passed_over(
        #[case] declared: &str,
        #[case] left: &str,
    ) {
        let source = format!(
            ".type Sign = Neg {{}} | Pos {{}}\n\
             .type Signs = (sign: Sign)\n\
             .decl A(s: {declared}, x: int32)\n\
             .decl B(y: int32)\n.input B\n\
             .decl Out(s: {declared}, x: int32, y: int32)\n.output Out\n\
             Out(s, x, y) :- A(s, x), B(y), x < y.\n"
        );

        let layouts = left_inputs(&source, &["A"]);

        assert_eq!(layouts, [left]);
    }
}
