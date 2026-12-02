//! Sharing by canonical form within one stratum and with the preludes of
//! the strata before it.
//!
//! Every rule plans on its own, so the stratum's transformations repeat
//! work, their own and the earlier strata's. `merge_equal` makes
//! collections with the same form and shape one collection. `cover_bodies`
//! then takes each set of collections that hold the same rows, largest
//! bodies first, and picks which of them to compute so that every one the
//! rest of the plan needs is computed or a map over a computed one, with
//! the fewest joins. A computed collection left with no join reading it
//! is held as rows there. `drop_unread` and `sort_producers_first` tidy
//! the result. Each step arrives named by its content fingerprint;
//! sharing rewires steps and changes their shapes, so
//! `fingerprint_by_content` names them by content again at the end, and
//! `drop_repeats` keeps one producer of each name.
//!
//! The preludes of earlier strata take part as collections computed
//! already: they may serve this stratum's collections but are never
//! served, and they are not in the stratum's own list, so nothing here
//! drops or reorders them. They hold the same rows for this stratum as for
//! their own: the stratifier places a rule after every rule writing a
//! relation it reads, so a prelude reads only relations that are complete
//! and stay so.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;

use flowlog_common::MAX_ROW_WIDTH;
use tracing::trace;

use crate::planner::ArithmeticArgument;
use crate::planner::CanonicalForm;
use crate::planner::Collection;
use crate::planner::Constraints;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::StratumPlanner;
use crate::planner::Transformation;
use crate::planner::TransformationFlow;
use crate::planner::stratum_planner::RuleHeadOutputs;

impl StratumPlanner {
    /// Folds the rules' transformations into one pipeline where equal
    /// work runs once: equal collections are merged, and of the
    /// collections holding the same rows only as many are computed as the
    /// rest of the plan needs, the others becoming maps over them. The
    /// collections in `preludes` count as computed already.
    /// `rule_head_outputs` follows: when a rule head's output is merged,
    /// its relation uses the surviving collection.
    ///
    /// # Errors
    ///
    /// Returns [`PlanError::RowTooWide`] if a shared collection held as rows
    /// would hold more than [`MAX_ROW_WIDTH`] columns, and an internal
    /// error if the result has a cycle, or if a map the rule planner built
    /// reads a keyed collection. Neither happens:
    /// a map is only ever placed over a computed collection of the same
    /// body, and the rule planner writes a collection only maps read as
    /// rows.
    pub(super) fn dedup_transformations(
        &mut self,
        preludes: &[Transformation],
        rule_head_outputs: &mut RuleHeadOutputs,
    ) -> Result<(), PlanError> {
        self.transformations = self
            .rule_planners
            .iter()
            .flat_map(|planner| planner.transformations())
            .cloned()
            .collect();
        // Until the steps are fingerprinted again below, a rewritten step
        // keeps the fingerprint it had, so these passes use fingerprints
        // as names only, never to compare content. Renaming as each step
        // is rewritten would rename every reader downstream too, under
        // the indices `cover_bodies` keeps by fingerprint.
        self.merge_equal(preludes, rule_head_outputs);
        self.cover_bodies(preludes, rule_head_outputs)?;
        self.drop_unread(rule_head_outputs);
        self.sort_producers_first()?;
        self.fingerprint_by_content(rule_head_outputs)?;
        self.drop_repeats(preludes, rule_head_outputs);
        Transformation::debug_assert_named_by_content(&self.transformations, "sharing");
        self.debug_assert_one_producer_each(preludes);
        Ok(())
    }

    /// The transformation at `index` when the preludes are numbered first
    /// and this stratum's own transformations after them.
    fn member<'a>(&'a self, preludes: &'a [Transformation], index: usize) -> &'a Transformation {
        match index.checked_sub(preludes.len()) {
            Some(own) => &self.transformations[own],
            None => &preludes[index],
        }
    }

    // --- Fingerprints ---

    /// Checks, in debug builds, that no fingerprint has two producers
    /// among `preludes` and this stratum's steps, as sharing must leave
    /// them.
    ///
    /// # Panics
    ///
    /// Panics in a debug build on a second producer, naming its output.
    fn debug_assert_one_producer_each(&self, preludes: &[Transformation]) {
        // The assertion compiles away in a release build, but the set it
        // reads would still be built.
        if !cfg!(debug_assertions) {
            return;
        }
        let mut produced: HashSet<u64> = HashSet::new();
        for tx in self.pipeline(preludes) {
            let first = produced.insert(tx.output().fingerprint());
            debug_assert!(first, "sharing left a second producer of {}", tx.output());
        }
    }

    /// Keeps one producer of each fingerprint, a prelude's before any of
    /// this stratum's and an earlier one before a later: steps with equal
    /// fingerprints compute the same collection in the same shape (see
    /// [`Transformation::content_fingerprint`]), so the readers of a
    /// dropped one read the survivor. A relation unions the survivor's
    /// own output, once. Requires every fingerprint to be its step's
    /// content fingerprint.
    fn drop_repeats(
        &mut self,
        preludes: &[Transformation],
        rule_head_outputs: &mut RuleHeadOutputs,
    ) {
        let mut produced: HashMap<u64, Arc<Collection>> = preludes
            .iter()
            .map(|tx| (tx.output().fingerprint(), Arc::clone(tx.output())))
            .collect();
        self.transformations
            .retain(|tx| match produced.entry(tx.output().fingerprint()) {
                Entry::Occupied(_) => {
                    trace!("[dedup] {} is produced already", tx.output());
                    false
                }
                Entry::Vacant(slot) => {
                    slot.insert(Arc::clone(tx.output()));
                    true
                }
            });
        for contributors in rule_head_outputs.values_mut() {
            for contributor in contributors.iter_mut() {
                if let Some(output) = produced.get(&contributor.fingerprint()) {
                    *contributor = Arc::clone(output);
                }
            }
            let mut seen = HashSet::new();
            contributors.retain(|contributor| seen.insert(contributor.fingerprint()));
        }
    }

    /// Gives every transformation of this stratum its content fingerprint
    /// (see [`Transformation::content_fingerprint`]), producers first so
    /// each hashes its inputs' new fingerprints, and renames each
    /// relation's contributors with them. Two steps may come out under
    /// one fingerprint; [`Self::drop_repeats`] keeps one.
    ///
    /// # Errors
    ///
    /// Returns an internal error if the transformations form a cycle, or
    /// one fingerprint named two steps that hash apart.
    fn fingerprint_by_content(
        &mut self,
        rule_head_outputs: &mut RuleHeadOutputs,
    ) -> Result<(), PlanError> {
        let mut renamed: HashMap<u64, u64> = HashMap::new();
        for index in self.producers_first()? {
            let tx = self.transformations[index].fingerprinted(&renamed);
            let (before, after) = (
                self.transformations[index].output().fingerprint(),
                tx.output().fingerprint(),
            );
            match renamed.entry(before) {
                Entry::Occupied(earlier) if *earlier.get() != after => {
                    return Err(PlanError::internal(format!(
                        "dedup: 0x{before:016x} names two steps, now 0x{:016x} and 0x{after:016x}",
                        earlier.get()
                    )));
                }
                Entry::Occupied(_) => {}
                Entry::Vacant(slot) => {
                    slot.insert(after);
                }
            }
            self.transformations[index] = tx;
        }
        let contributors = rule_head_outputs.values_mut().flatten();
        for contributor in contributors {
            if let Some(&fingerprint) = renamed.get(&contributor.fingerprint()) {
                *contributor = Arc::new(contributor.renamed(fingerprint));
            }
        }
        Ok(())
    }

    // --- Equal collections ---

    /// Makes every collection with the same form and shape as an earlier
    /// one that earlier collection: its producer goes, its readers read
    /// the earlier one through their unchanged flows, and a relation it
    /// fed unions the earlier one instead. Shape counts because a join
    /// reads only arranged input and a map only one shape. The preludes
    /// come first, so they only ever stand for others. Mutability needs no
    /// place in the key: equal forms have equal mutability (see
    /// `docs/design/mutability.md`, "Sharing collections by canonical
    /// form").
    fn merge_equal(
        &mut self,
        preludes: &[Transformation],
        rule_head_outputs: &mut RuleHeadOutputs,
    ) {
        let mut first: HashMap<(&CanonicalForm, bool), &Arc<Collection>> = HashMap::new();
        for tx in preludes {
            if tx.is_private_input() {
                continue;
            }
            first
                .entry((tx.output().canonical(), tx.need_arrange()))
                .or_insert_with(|| tx.output());
        }
        let mut merges: Vec<(usize, Arc<Collection>)> = Vec::new();
        for (index, tx) in self.transformations.iter().enumerate() {
            if tx.is_private_input() {
                continue;
            }
            match first.entry((tx.output().canonical(), tx.need_arrange())) {
                Entry::Occupied(earlier) => merges.push((index, Arc::clone(earlier.get()))),
                Entry::Vacant(slot) => {
                    slot.insert(tx.output());
                }
            }
        }
        for (later, earlier) in &merges {
            self.alias(*later, earlier, rule_head_outputs);
        }
        let merged: HashSet<usize> = merges.iter().map(|&(later, _)| later).collect();
        let mut index = 0;
        self.transformations.retain(|_| {
            let keep = !merged.contains(&index);
            index += 1;
            keep
        });
    }

    /// Makes `earlier` stand for `later`'s output: every reader of it
    /// reads `earlier` through its unchanged flow, and a relation it fed
    /// unions `earlier` once instead. The two have the same columns in the
    /// same positions, so the flows keep meaning what they did.
    fn alias(
        &mut self,
        later: usize,
        earlier: &Arc<Collection>,
        rule_head_outputs: &mut RuleHeadOutputs,
    ) {
        let from = self.transformations[later].output().fingerprint();
        trace!(
            "[dedup] {} is {}",
            self.transformations[later].output(),
            earlier
        );
        for tx in &mut self.transformations {
            tx.swap_input(from, earlier);
        }
        for contributors in rule_head_outputs.values_mut() {
            if contributors
                .iter()
                .any(|contributor| contributor.fingerprint() == from)
            {
                contributors.retain(|contributor| contributor.fingerprint() != from);
                if !contributors
                    .iter()
                    .any(|contributor| contributor.fingerprint() == earlier.fingerprint())
                {
                    contributors.push(Arc::clone(earlier));
                }
            }
        }
    }

    // --- Covered collections ---

    /// Decides, for each set of collections holding the same rows, which
    /// are computed and which are maps over a computed one. Sets are taken
    /// largest body first, so what a set must provide to the rest of the
    /// plan is settled before the set is decided: a collection is needed
    /// when a relation unions it or a transformation outside its set reads
    /// it, and a collection nothing needs is left for `drop_unread`, its
    /// inputs losing a reader at once. A prelude is computed already and
    /// takes part only as a server. Collections with the same body have
    /// the same mutability, so a server never changes what a reader
    /// receives (see `docs/design/mutability.md`).
    ///
    /// A keyed output is the shape a join or an aggregate reads. A server
    /// whose joins and aggregates are all served here is read by maps
    /// alone afterwards, so it is held as rows before the maps over it are
    /// built, and a served member whose form then equals its server's is
    /// an identity map over it.
    ///
    /// # Errors
    ///
    /// Returns an internal error if a map this pass did not build reads a
    /// keyed collection. The rule planner produces none: it writes a
    /// collection only maps read as rows.
    fn cover_bodies(
        &mut self,
        preludes: &[Transformation],
        rule_head_outputs: &RuleHeadOutputs,
    ) -> Result<(), PlanError> {
        let unioned: HashSet<u64> = rule_head_outputs
            .values()
            .flatten()
            .map(|output| output.fingerprint())
            .collect();
        // Readers by input fingerprint, as indices into this stratum's own
        // transformations; a prelude reads nothing of this stratum.
        let mut readers: HashMap<u64, Vec<usize>> = HashMap::new();
        for (reader, tx) in self.transformations.iter().enumerate() {
            for input in tx.input_fingerprints() {
                readers.entry(input).or_default().push(reader);
            }
        }
        let own = |member: usize| member.checked_sub(preludes.len());
        for group in self.body_groups(preludes) {
            let members: HashSet<usize> = group.iter().filter_map(|&member| own(member)).collect();
            let needed: Vec<bool> = group
                .iter()
                .map(|&member| {
                    own(member).is_some_and(|index| {
                        let output = self.transformations[index].output().fingerprint();
                        unioned.contains(&output)
                            || readers.get(&output).is_some_and(|who| {
                                who.iter().any(|reader| !members.contains(reader))
                            })
                    })
                })
                .collect();
            let cover = self.cover(preludes, &group, &needed)?;

            // A served member no longer reads its inputs: it becomes a map
            // over its server.
            for &member in &group {
                let Some(index) = own(member) else {
                    continue;
                };
                if cover.computed.contains(&member) {
                    continue;
                }
                for input in self.transformations[index].input_fingerprints() {
                    if let Some(who) = readers.get_mut(&input) {
                        who.retain(|reader| *reader != index);
                    }
                }
            }

            // A server no join or aggregate reads any more is held as rows
            // before the maps over it are built, so their flows read rows.
            for &member in &cover.computed {
                let Some(index) = own(member) else {
                    continue;
                };
                let tx = &self.transformations[index];
                if !tx.need_arrange() || !cover.served.values().any(|&server| server == member) {
                    continue;
                }
                let remaining = readers
                    .get(&tx.output().fingerprint())
                    .map_or(&[][..], Vec::as_slice);
                if remaining
                    .iter()
                    .any(|&reader| !self.transformations[reader].is_map())
                {
                    continue;
                }
                if let Some(&reader) = remaining.first() {
                    return Err(PlanError::internal(format!(
                        "dedup: map {} reads keyed {}, which only a join, an aggregate, or a \
                         map built here may read",
                        self.transformations[reader].output(),
                        tx.output()
                    )));
                }
                // Rows hold the key and the value side by side, so a server
                // each of whose sides fits a row may still not fit one. No
                // program the optimizer plans today is known to reach this:
                // a body that shares a server this wide orders its joins so
                // that nothing is left to unkey. The check keeps codegen
                // from naming a row type the runtime lacks if one does.
                let (keys, values) = tx.output().arity();
                if keys + values > MAX_ROW_WIDTH {
                    let fingerprint = tx.output().fingerprint();
                    let rule = self
                        .rule_planners
                        .iter()
                        .find(|planner| {
                            planner
                                .transformations()
                                .iter()
                                .any(|planned| planned.output().fingerprint() == fingerprint)
                        })
                        .ok_or_else(|| {
                            PlanError::internal(format!("dedup: no rule plans {}", tx.output()))
                        })?;
                    return Err(PlanError::RowTooWide {
                        width: keys + values,
                        rule_span: rule.rule().span(),
                    });
                }
                trace!(
                    "[dedup] {} is rows: no join or aggregate reads it",
                    tx.output()
                );
                self.transformations[index] = tx.unkeyed();
            }

            // A member whose form and shape equal its server's by now stays
            // an identity map rather than an alias of the server: every
            // served member keeps its own transformation, so a later pass
            // can rewrite its flow, at the cost of one plan node. The map
            // costs nothing at run time because codegen emits no operator
            // for an identity map over rows, and it is over rows:
            // `merge_equal` left no two members with the same form and
            // shape, so both can only match once the unkeying above has
            // made the server rows.
            for (position, &member) in group.iter().enumerate() {
                let Some(index) = own(member) else {
                    continue;
                };
                let Some(&server) = cover.served.get(&position) else {
                    continue;
                };
                let (server_fp, map) = {
                    let server = self.member(preludes, server);
                    let served = &self.transformations[index];
                    let (key, value) = served
                        .output()
                        .canonical()
                        .flow_over(server.output().canonical())
                        .ok_or_else(|| {
                            PlanError::internal(format!(
                                "dedup: {} has no flow over {}, which the cover chose to serve it",
                                served.output(),
                                server.output()
                            ))
                        })?;
                    trace!(
                        "[dedup] {} is a map over {}",
                        served.output(),
                        server.output()
                    );
                    (
                        server.output().fingerprint(),
                        Self::map_over(server, served, key, value)?,
                    )
                };
                readers.entry(server_fp).or_default().push(index);
                self.transformations[index] = map;
            }
        }
        Ok(())
    }

    /// The transformations grouped by the body of their output, numbered
    /// as [`Self::member`] does and each group in that order, keeping the
    /// groups that hold at least one of this stratum's own; the groups by
    /// body rank from the most constrained down. Bodies depend only on
    /// forms, which sharing never changes.
    fn body_groups(&self, preludes: &[Transformation]) -> Vec<Vec<usize>> {
        let count = preludes.len() + self.transformations.len();
        let mut by_hash: HashMap<u64, Vec<Vec<usize>>> = HashMap::new();
        for index in 0..count {
            let member = self.member(preludes, index);
            if member.is_private_input() {
                continue;
            }
            let form = member.output().canonical();
            let bucket = by_hash.entry(form.body_hash()).or_default();
            match bucket
                .iter_mut()
                .find(|group| form.same_body(self.member(preludes, group[0]).output().canonical()))
            {
                Some(group) => group.push(index),
                None => bucket.push(vec![index]),
            }
        }
        let mut groups: Vec<Vec<usize>> = by_hash
            .into_values()
            .flatten()
            .filter(|group| group.last().is_some_and(|&member| member >= preludes.len()))
            .collect();
        groups.sort_by_key(|group| {
            let (relations, filters) = self
                .member(preludes, group[0])
                .output()
                .canonical()
                .body_rank();
            (
                std::cmp::Reverse(relations),
                std::cmp::Reverse(filters),
                group[0],
            )
        });
        groups
    }

    /// The cheapest way to provide the needed members of one body group:
    /// which members to compute and, for each needed member left out, the
    /// computed member serving it. A computed member keeps the members it
    /// reads computed, and a prelude is computed in every choice: it is
    /// paid for already, so it weighs the same in each and never decides
    /// between them. Cost is joins computed, then maps (computed maps and
    /// served members alike), then members served rather than kept, then
    /// the width of the servers read, then the earliest members; exact up
    /// to [`EXACT_COVER_LIMIT`] members of this stratum in the group,
    /// greedy beyond.
    ///
    /// # Errors
    ///
    /// Returns an internal error if no choice is valid or the chosen one
    /// leaves a needed member without a server. Neither happens: computing
    /// every member is valid, and a valid choice serves every needed
    /// member.
    fn cover(
        &self,
        preludes: &[Transformation],
        group: &[usize],
        needed: &[bool],
    ) -> Result<Cover, PlanError> {
        let n = group.len();
        let tx = |member: usize| self.member(preludes, group[member]);
        let fixed: Vec<bool> = group.iter().map(|&index| index < preludes.len()).collect();
        let covers: Vec<Vec<bool>> = (0..n)
            .map(|served| {
                (0..n)
                    .map(|server| {
                        served != server
                            && !fixed[served]
                            && tx(served)
                                .output()
                                .canonical()
                                .flow_over(tx(server).output().canonical())
                                .is_some()
                    })
                    .collect()
            })
            .collect();
        let inputs: Vec<Vec<usize>> = (0..n)
            .map(|member| {
                let read = tx(member).input_fingerprints();
                (0..n)
                    .filter(|&input| read.contains(&tx(input).output().fingerprint()))
                    .collect()
            })
            .collect();
        let width = |member: usize| {
            let (keys, values) = tx(member).output().arity();
            keys + values
        };
        let server_for = |member: usize, computed: &[bool]| {
            (0..n)
                .filter(|&server| computed[server] && covers[member][server])
                .min_by_key(|&server| (width(server), server))
        };
        let valid = |computed: &[bool]| {
            (0..n).all(|member| {
                if computed[member] {
                    inputs[member].iter().all(|&input| computed[input])
                } else {
                    !fixed[member] && (!needed[member] || server_for(member, computed).is_some())
                }
            })
        };
        let cost = |computed: &[bool]| {
            let chosen: Vec<usize> = (0..n).filter(|&member| computed[member]).collect();
            let joins = chosen
                .iter()
                .filter(|&&member| !tx(member).is_unary())
                .count();
            let served: Vec<usize> = (0..n)
                .filter(|&member| !computed[member] && needed[member])
                .collect();
            let read: usize = served
                .iter()
                .filter_map(|&member| server_for(member, computed))
                .map(width)
                .sum();
            (
                joins,
                chosen.len() - joins + served.len(),
                served.len(),
                read,
                chosen,
            )
        };

        // Only the members of this stratum are choices; the search is over
        // their subsets, with the fixed members computed in every one.
        let free: Vec<usize> = (0..n).filter(|&member| !fixed[member]).collect();
        let computed = if free.len() <= EXACT_COVER_LIMIT {
            (0..1u32 << free.len())
                .map(|mask| {
                    let mut computed = fixed.clone();
                    for (bit, &member) in free.iter().enumerate() {
                        computed[member] = mask & (1 << bit) != 0;
                    }
                    computed
                })
                .filter(|computed| valid(computed))
                .min_by_key(|computed| cost(computed))
                .ok_or_else(|| {
                    PlanError::internal(
                        "dedup: no valid cover, though computing every member is one",
                    )
                })?
        } else {
            greedy_cover(&covers, &inputs, needed, &fixed)?
        };
        let served = (0..n)
            .filter(|&member| !computed[member] && needed[member])
            .map(|member| {
                let server = server_for(member, &computed).ok_or_else(|| {
                    PlanError::internal(format!(
                        "dedup: {} is needed but the cover computes neither it nor a server \
                         for it",
                        tx(member).output()
                    ))
                })?;
                Ok((member, group[server]))
            })
            .collect::<Result<_, PlanError>>()?;
        Ok(Cover {
            computed: (0..n)
                .filter(|&member| computed[member])
                .map(|member| group[member])
                .collect(),
            served,
        })
    }

    /// The map that produces `served`'s output collection from `server`'s,
    /// with `key` and `value` read from `server`'s positions. Its operation
    /// follows whether each side is rows or arranged pairs, so the output
    /// keeps the shape its readers expect.
    ///
    /// # Errors
    ///
    /// Returns the internal error of [`Transformation::map`], which does
    /// not happen: the operation chosen here is always a map.
    fn map_over(
        server: &Transformation,
        served: &Transformation,
        key: Vec<ArithmeticArgument>,
        value: Vec<ArithmeticArgument>,
    ) -> Result<Transformation, PlanError> {
        let input = Arc::clone(server.output());
        let output = Arc::clone(served.output());
        let flow = TransformationFlow::KVToKV {
            key: Arc::new(key),
            value: Arc::new(value),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        };
        let operation = match (server.need_arrange(), served.need_arrange()) {
            (false, false) => Operation::RowToRow,
            (false, true) => Operation::RowToKv,
            (true, false) => Operation::KvToRow,
            (true, true) => Operation::KvToKv,
        };
        Transformation::map(operation, input, output, flow)
    }

    // --- Cleanup ---

    /// Removes every transformation whose output no transformation reads
    /// and that no relation unions, repeating until none is left: a
    /// replaced join's private inputs fall in the second round.
    fn drop_unread(&mut self, rule_head_outputs: &RuleHeadOutputs) {
        let unioned: HashSet<u64> = rule_head_outputs
            .values()
            .flatten()
            .map(|output| output.fingerprint())
            .collect();
        loop {
            let read: HashSet<u64> = self
                .transformations
                .iter()
                .flat_map(Transformation::input_fingerprints)
                .collect();
            let before = self.transformations.len();
            self.transformations.retain(|tx| {
                let output = tx.output().fingerprint();
                unioned.contains(&output) || read.contains(&output)
            });
            if self.transformations.len() == before {
                return;
            }
        }
    }

    /// Reorders the transformations so that every input is produced before
    /// it is read, keeping the current relative order otherwise. An input
    /// no transformation here produces is available from the start.
    ///
    /// # Errors
    ///
    /// Returns an internal error if the transformations form a cycle.
    fn sort_producers_first(&mut self) -> Result<(), PlanError> {
        let sorted = self
            .producers_first()?
            .iter()
            .map(|&index| self.transformations[index].clone())
            .collect();
        self.transformations = sorted;
        Ok(())
    }

    /// The indices of the transformations in an order where every input
    /// is produced before it is read, keeping their current relative
    /// order otherwise. An input no transformation here produces is
    /// available from the start.
    ///
    /// # Errors
    ///
    /// Returns an internal error if the transformations form a cycle.
    fn producers_first(&self) -> Result<Vec<usize>, PlanError> {
        let produced_here: HashSet<u64> = self
            .transformations
            .iter()
            .map(|tx| tx.output().fingerprint())
            .collect();
        let count = self.transformations.len();
        let mut produced = HashSet::new();
        let mut placed = vec![false; count];
        let mut order = Vec::with_capacity(count);
        while order.len() < count {
            let next = (0..count)
                .find(|&index| {
                    !placed[index]
                        && self.transformations[index]
                            .input_fingerprints()
                            .iter()
                            .all(|fp| !produced_here.contains(fp) || produced.contains(fp))
                })
                .ok_or_else(|| {
                    let unplaced: Vec<String> = (0..count)
                        .filter(|&index| !placed[index])
                        .map(|index| self.transformations[index].output().to_string())
                        .collect();
                    PlanError::internal(format!(
                        "dedup: transformations form a cycle: {}",
                        unplaced.join(", ")
                    ))
                })?;
            placed[next] = true;
            produced.insert(self.transformations[next].output().fingerprint());
            order.push(next);
        }
        Ok(order)
    }
}

/// Up to this many members of this stratum in a body group, the group is
/// covered by trying every subset of them; beyond it [`greedy_cover`]
/// runs. Preludes do not count, since they are computed in every
/// subset. Picked so the exact search stays under a few thousand subsets
/// per group; DOOP's largest group has ten members.
const EXACT_COVER_LIMIT: usize = 12;

/// One body group's decision: the transformations to keep computing, and
/// for each member served instead, keyed by its position in the group,
/// the index of the transformation serving it.
struct Cover {
    computed: HashSet<usize>,
    served: HashMap<usize, usize>,
}

/// A valid choice of computed members for a group too large to search:
/// every fixed member, then every needed member nothing covers, then
/// repeatedly the member covering the most needed members still without a
/// computed server, each closed over the members it reads.
/// `covers[served][server]` says a map over `server` can produce `served`;
/// `inputs[member]` lists the members `member` reads.
///
/// # Errors
///
/// Returns an internal error if a needed member is left uncovered with
/// nothing to compute for it, which cannot happen: the member itself is
/// not computed yet, and computing it covers it.
fn greedy_cover(
    covers: &[Vec<bool>],
    inputs: &[Vec<usize>],
    needed: &[bool],
    fixed: &[bool],
) -> Result<Vec<bool>, PlanError> {
    let n = needed.len();
    let mut computed = vec![false; n];
    let close = |computed: &mut Vec<bool>, member: usize| {
        let mut pending = vec![member];
        while let Some(member) = pending.pop() {
            if !computed[member] {
                computed[member] = true;
                pending.extend(inputs[member].iter().copied());
            }
        }
    };
    for member in (0..n).filter(|&member| fixed[member]) {
        close(&mut computed, member);
    }
    for member in (0..n).filter(|&member| needed[member]) {
        if !covers[member].iter().any(|&covered| covered) {
            close(&mut computed, member);
        }
    }
    loop {
        let uncovered: Vec<usize> = (0..n)
            .filter(|&member| {
                needed[member]
                    && !computed[member]
                    && !(0..n).any(|server| computed[server] && covers[member][server])
            })
            .collect();
        if uncovered.is_empty() {
            return Ok(computed);
        }
        let best = (0..n)
            .filter(|&server| !computed[server])
            .max_by_key(|&server| {
                let covered = uncovered.iter().filter(|&&m| covers[m][server]).count();
                (covered, std::cmp::Reverse(server))
            })
            .ok_or_else(|| {
                PlanError::internal(
                    "dedup: a needed member is uncovered with nothing left to compute",
                )
            })?;
        close(&mut computed, best);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use flowlog_common::compute_fp;
    use flowlog_parser::test_harness::program;
    use flowlog_profiler::PlanGraph;

    use crate::planner::ArithmeticArgument;
    use crate::planner::Collection;
    use crate::planner::FactorArgument;
    use crate::planner::Operation;
    use crate::planner::ProgramPlanner;
    use crate::planner::StratumPlanner;
    use crate::planner::Transformation;
    use crate::planner::TransformationArgument;
    use crate::test_harness::program_planner;

    const WIDE_NARROW: &str = "\
        .decl R(k: int32, a: int32)\n\
        .decl S(k: int32, b: int32, c: int32)\n\
        .decl Wide(a: int32, b: int32, c: int32)\n\
        .decl Narrow(a: int32, b: int32)\n\
        .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
        .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
        .output Wide\n\
        .output Narrow\n\
        Wide(a, b, c) :- R(k, a), S(k, b, c).\n\
        Narrow(a, b) :- R(k, a), S(k, b, _).\n";

    /// A plain read of slot `index` on the key (`true`) or value side of a
    /// map's input.
    fn slot(is_key: bool, index: usize) -> ArithmeticArgument {
        ArithmeticArgument {
            init: FactorArgument::Var(TransformationArgument::KV((is_key, index))),
            rest: vec![],
        }
    }

    /// The shared rule result before its binding-private input adapter.
    fn rule_result<'plan>(
        stratum: &'plan StratumPlanner,
        relation: &str,
    ) -> &'plan Arc<Collection> {
        let [contributor] = stratum.relation_bindings()[&compute_fp(relation)].input_contributors()
        else {
            panic!("{relation} has one rule result after sharing");
        };
        stratum
            .non_recursive_transformations()
            .chain(stratum.recursive_transformations())
            .find(|step| step.output().fingerprint() == contributor.fingerprint())
            .expect("the binding input adapter is produced in this stratum")
            .unary_input()
    }

    /// The shared arrangement behind a consumer's private input, or the
    /// collection itself when it is not a private operator input.
    fn arrangement_source<'plan>(
        stratum: &'plan StratumPlanner,
        input: &'plan Arc<Collection>,
    ) -> &'plan Arc<Collection> {
        stratum
            .non_recursive_transformations()
            .chain(stratum.recursive_transformations())
            .find(|step| {
                step.is_private_input()
                    && !step.is_binding_input()
                    && step.output().fingerprint() == input.fingerprint()
            })
            .map_or(input, Transformation::unary_input)
    }

    /// Returns `true` if every input of a stratum's transformation is
    /// produced earlier in the list or read directly from a relation.
    fn producers_precede_readers(stratum: &StratumPlanner) -> bool {
        let produced_here: HashSet<u64> = stratum
            .non_recursive_transformations()
            .map(|tx| tx.output().fingerprint())
            .collect();
        let mut produced = HashSet::new();
        stratum.non_recursive_transformations().all(|tx| {
            let ready = tx
                .input_fingerprints()
                .iter()
                .all(|fp| !produced_here.contains(fp) || produced.contains(fp));
            produced.insert(tx.output().fingerprint());
            ready
        })
    }

    /// Narrow's join reads the same rows as Wide's and needs two of its
    /// three columns, so it becomes a map over Wide's head. The join and
    /// the arrangement of `S` that only it read are gone, and the map
    /// reads Wide's first two value columns.
    #[test]
    fn a_join_covered_by_a_wider_join_becomes_a_map_over_it() {
        let pp = program_planner(WIDE_NARROW);
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let wide_head = rule_result(stratum, "wide").fingerprint();
        let narrow_head = rule_result(stratum, "narrow").fingerprint();

        let binary: Vec<_> = txs.iter().filter(|tx| !tx.is_unary()).collect();
        assert_eq!(binary.len(), 1);
        assert_eq!(binary[0].output().fingerprint(), wide_head);

        let narrow = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == narrow_head)
            .expect("Narrow's head is still produced");
        assert!(narrow.is_unary());
        assert_eq!(narrow.unary_input().fingerprint(), wide_head);
        assert_eq!(
            **narrow.flow().value(),
            vec![slot(false, 0), slot(false, 1)]
        );

        let s_arrangements = txs
            .iter()
            .filter(|tx| tx.is_unary() && tx.unary_input().fingerprint() == compute_fp("s"))
            .count();
        assert_eq!(s_arrangements, 1);
        assert!(producers_precede_readers(stratum));
    }

    /// The narrow rule comes first here, so its server sits later in the
    /// list. The narrow join is still the one replaced, its private
    /// arrangement of `S` still goes, and the sort moves the wide join
    /// ahead of the map that reads it.
    #[test]
    fn a_later_wider_join_serves_an_earlier_narrow_one() {
        let pp = program_planner(
            "\
            .decl R(k: int32, a: int32)\n\
            .decl S(k: int32, b: int32, c: int32)\n\
            .decl Narrow(a: int32, b: int32)\n\
            .decl Wide(a: int32, b: int32, c: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output Narrow\n\
            .output Wide\n\
            Narrow(a, b) :- R(k, a), S(k, b, _).\n\
            Wide(a, b, c) :- R(k, a), S(k, b, c).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let wide_head = rule_result(stratum, "wide").fingerprint();
        let narrow_head = rule_result(stratum, "narrow").fingerprint();

        let binary: Vec<_> = txs.iter().filter(|tx| !tx.is_unary()).collect();
        assert_eq!(binary.len(), 1);
        assert_eq!(binary[0].output().fingerprint(), wide_head);
        let position = |fp| txs.iter().position(|tx| tx.output().fingerprint() == fp);
        assert!(position(wide_head) < position(narrow_head));
        let s_arrangements = txs
            .iter()
            .filter(|tx| tx.is_unary() && tx.unary_input().fingerprint() == compute_fp("s"))
            .count();
        assert_eq!(s_arrangements, 1);
        assert!(producers_precede_readers(stratum));
    }

    /// `P` and `Q` join the same two relations with the body written in
    /// either order. Their joins have different fingerprints, since the
    /// plan puts a different relation on the left, but equal forms, so
    /// `Q`'s join is dropped; the independent binding adapters read one join.
    #[test]
    fn a_commuted_join_is_the_same_collection() {
        let pp = program_planner(
            "\
            .decl E(x: int32, y: int32)\n\
            .decl F(x: int32, y: int32)\n\
            .decl P(x: int32, z: int32)\n\
            .decl Q(x: int32, z: int32)\n\
            .input E(IO=\"file\", filename=\"E.csv\", delimiter=\",\")\n\
            .input F(IO=\"file\", filename=\"F.csv\", delimiter=\",\")\n\
            .output P\n\
            .output Q\n\
            P(x, z) :- E(x, y), F(y, z).\n\
            Q(x, z) :- F(y, z), E(x, y).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();

        let q_inputs: Vec<u64> = stratum.relation_bindings()[&compute_fp("q")]
            .input_contributor_fingerprints()
            .collect();
        let p_inputs: Vec<u64> = stratum.relation_bindings()[&compute_fp("p")]
            .input_contributor_fingerprints()
            .collect();
        assert_ne!(q_inputs, p_inputs);
        assert!(Arc::ptr_eq(
            rule_result(stratum, "q"),
            rule_result(stratum, "p")
        ));
        assert_eq!(txs.iter().filter(|tx| !tx.is_unary()).count(), 1);
        assert_eq!(txs.len(), 3);
        assert!(producers_precede_readers(stratum));
    }

    /// `Out` and `Again` have identical pipelines.
    const IDENTICAL_RULES: &str = "\
        .decl R(x: int32, y: int32)\n\
        .decl S(y: int32, z: int32)\n\
        .decl Out(x: int32, z: int32)\n\
        .decl Again(x: int32, z: int32)\n\
        .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
        .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
        .output Out\n\
        .output Again\n\
        Out(x, z) :- R(x, y), S(y, z).\n\
        Again(x, z) :- R(x, y), S(y, z).\n";

    /// Identical rule results share a producer behind independent binding
    /// adapters.
    #[test]
    fn identical_rules_share_one_head() {
        let pp = program_planner(IDENTICAL_RULES);
        let stratum = &pp.strata()[0];

        let again_inputs: Vec<u64> = stratum.relation_bindings()[&compute_fp("again")]
            .input_contributor_fingerprints()
            .collect();
        let out_inputs: Vec<u64> = stratum.relation_bindings()[&compute_fp("out")]
            .input_contributor_fingerprints()
            .collect();
        assert_ne!(again_inputs, out_inputs);
        assert!(Arc::ptr_eq(
            rule_result(stratum, "again"),
            rule_result(stratum, "out"),
        ));
        assert_eq!(
            stratum
                .non_recursive_transformations()
                .filter(|step| !step.is_private_input())
                .count(),
            3,
        );
    }

    /// Commuted joins have different fingerprints before sharing, so recording
    /// their original plans would leave a reference to the removed join.
    #[test]
    fn a_merged_rule_is_recorded_with_the_surviving_plan() {
        let mut plan_graph = Some(PlanGraph::new(false));
        let source = "\
            .decl R(x: int32, y: int32)\n\
            .decl S(y: int32, z: int32)\n\
            .decl Out(x: int32, z: int32)\n\
            .decl Again(x: int32, z: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output Out\n\
            .output Again\n\
            Out(x, z) :- R(x, y), S(y, z).\n\
            Again(x, z) :- S(y, z), R(x, y).\n";
        let pp =
            ProgramPlanner::from_program_with_original_layouts(&program(source), &mut plan_graph)
                .expect("plans");
        let bindings = pp.strata()[0].relation_bindings();
        let out_adapter = bindings[&compute_fp("out")].input_contributors()[0].fingerprint();
        let again_adapter = bindings[&compute_fp("again")].input_contributors()[0].fingerprint();
        let plan_graph = plan_graph.expect("set above");
        let [out, again] = plan_graph.rules() else {
            panic!("two rules recorded");
        };
        let out_tree: Vec<&str> = out
            .plan_tree
            .iter()
            .map(|node| node.fingerprint.as_str())
            .collect();
        let again_tree: Vec<&str> = again
            .plan_tree
            .iter()
            .map(|node| node.fingerprint.as_str())
            .collect();
        assert_eq!(out_tree.len(), 6);
        assert_eq!(again_tree.len(), 6);
        assert_eq!(again_tree[..5], out_tree[..5]);
        assert_eq!(out_tree[5], format!("0x{out_adapter:016x}"));
        assert_eq!(again_tree[5], format!("0x{again_adapter:016x}"));
        assert_ne!(out_tree[5], again_tree[5]);
        assert_eq!(out.plan_tree[5].parents, [out_tree[4]]);
        assert_eq!(again.plan_tree[5].parents, [again_tree[4]]);
    }

    #[test]
    fn a_covered_rules_tree_contains_the_serving_join_and_projection() {
        let mut plan_graph = Some(PlanGraph::new(false));
        let pp = ProgramPlanner::from_program_with_original_layouts(
            &program(WIDE_NARROW),
            &mut plan_graph,
        )
        .expect("plans");
        let wide_head = format!(
            "0x{:016x}",
            rule_result(&pp.strata()[0], "wide").fingerprint()
        );
        let narrow_head = format!(
            "0x{:016x}",
            rule_result(&pp.strata()[0], "narrow").fingerprint()
        );
        let bindings = pp.strata()[0].relation_bindings();
        let wide_adapter = bindings[&compute_fp("wide")].input_contributors()[0].fingerprint();
        let narrow_adapter = bindings[&compute_fp("narrow")].input_contributors()[0].fingerprint();
        let plan_graph = plan_graph.expect("set above");
        let [wide, narrow] = plan_graph.rules() else {
            panic!("two rules recorded");
        };
        let wide_tree: Vec<_> = wide
            .plan_tree
            .iter()
            .map(|node| (&node.fingerprint, &node.parents))
            .collect();
        let narrow_tree: Vec<_> = narrow
            .plan_tree
            .iter()
            .map(|node| (&node.fingerprint, &node.parents))
            .collect();

        assert_eq!(wide_tree.len(), 6);
        assert_eq!(narrow_tree.len(), 7);
        assert_eq!(narrow_tree[..5], wide_tree[..5]);
        assert_eq!(wide.plan_tree[4].fingerprint, wide_head);
        assert_eq!(narrow.plan_tree[5].fingerprint, narrow_head);
        assert_eq!(
            narrow.plan_tree[5].parents.as_slice(),
            std::slice::from_ref(&wide_head)
        );
        assert_eq!(
            wide.plan_tree[5].fingerprint,
            format!("0x{wide_adapter:016x}")
        );
        assert_eq!(wide.plan_tree[5].parents, [wide_head]);
        assert_eq!(
            narrow.plan_tree[6].fingerprint,
            format!("0x{narrow_adapter:016x}")
        );
        assert_eq!(narrow.plan_tree[6].parents, [narrow_head]);
    }

    #[test]
    fn a_rules_tree_contains_the_prelude_join_and_its_producers() {
        let source = "\
            .decl R(x: int32, y: int32)\n\
            .decl S(y: int32, z: int32)\n\
            .decl P(x: int32, y: int32, z: int32)\n\
            .decl Q(x: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output P\n\
            .output Q\n\
            P(x, y, z) :- R(x, y), S(y, z).\n\
            Q(x) :- R(x, y), S(y, z), P(x, _, z).\n";
        let mut plan_graph = Some(PlanGraph::new(false));
        let pp =
            ProgramPlanner::from_program_with_original_layouts(&program(source), &mut plan_graph)
                .expect("plans");
        let [first, second] = pp.strata() else {
            panic!("Q reads P in a later stratum");
        };
        let p_head = rule_result(first, "p").fingerprint();
        let p_adapter =
            first.relation_bindings()[&compute_fp("p")].input_contributors()[0].fingerprint();
        let q_adapter =
            second.relation_bindings()[&compute_fp("q")].input_contributors()[0].fingerprint();
        let q_head = rule_result(second, "q").fingerprint();
        let arrangement = second
            .non_recursive_transformations()
            .find(|tx| tx.is_unary() && tx.unary_input().fingerprint() == p_head)
            .expect("Q arranges the prelude join");
        let plan_graph = plan_graph.expect("set above");
        let [p, q] = plan_graph.rules() else {
            panic!("two rules recorded");
        };
        let p_tree: Vec<_> = p
            .plan_tree
            .iter()
            .map(|node| (&node.fingerprint, &node.parents))
            .collect();
        let q_tree: Vec<_> = q
            .plan_tree
            .iter()
            .map(|node| (&node.fingerprint, &node.parents))
            .collect();

        assert_eq!(p_tree.len(), 6);
        assert_eq!(q_tree.len(), 11, "P: {p_tree:?}; Q: {q_tree:?}");
        assert_eq!(q_tree[..5], p_tree[..5]);
        assert_eq!(p.plan_tree[4].fingerprint, format!("0x{p_head:016x}"));
        assert_eq!(p.plan_tree[5].fingerprint, format!("0x{p_adapter:016x}"));
        assert_eq!(p.plan_tree[5].parents, [format!("0x{p_head:016x}")]);
        assert_eq!(q.plan_tree[10].fingerprint, format!("0x{q_adapter:016x}"));
        assert_eq!(q.plan_tree[10].parents, [format!("0x{q_head:016x}")]);
        let arrangement_fp = format!("0x{:016x}", arrangement.output().fingerprint());
        let recorded_arrangement = q
            .plan_tree
            .iter()
            .find(|node| node.fingerprint == arrangement_fp)
            .expect("Q records its arrangement");
        assert_eq!(recorded_arrangement.parents, [format!("0x{p_head:016x}")]);
    }

    /// A lattice relation's rule plans as a plain rule: the merge belongs
    /// to the relation, applied once over its heads by codegen, so the
    /// rows the rule derives are shared like any other. Deg and Pair have
    /// independent input adapters over the same join.
    #[test]
    fn a_lattice_relations_rule_plans_as_a_plain_rule() {
        let pp = program_planner(
            "\
            .decl Edge(x: int32, y: int32)\n\
            .decl Node(x: int32)\n\
            .decl Deg(x: int32, n: min<int32>)\n\
            .decl Pair(x: int32, y: int32)\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .input Node(IO=\"file\", filename=\"Node.csv\", delimiter=\",\")\n\
            .output Deg\n\
            .output Pair\n\
            Deg(x, y) :- Edge(x, y), Node(x).\n\
            Pair(x, y) :- Edge(x, y), Node(x).\n",
        );
        let stratum = &pp.strata()[0];
        let [deg_head] = stratum.relation_bindings()[&compute_fp("deg")].input_contributors()
        else {
            panic!("Deg has one head");
        };
        let [pair_head] = stratum.relation_bindings()[&compute_fp("pair")].input_contributors()
        else {
            panic!("Pair has one head");
        };
        assert!(!Arc::ptr_eq(deg_head, pair_head));
        assert!(Arc::ptr_eq(
            rule_result(stratum, "deg"),
            rule_result(stratum, "pair"),
        ));
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        assert_eq!(txs.iter().filter(|tx| !tx.is_unary()).count(), 1);
        assert!(producers_precede_readers(stratum));
    }

    /// A recursive lattice relation plans as plain recursion: the base
    /// rule's stratum comes first, and the recursive rule's stratum holds
    /// one head and one join in its loop. The merge is codegen's.
    #[test]
    fn a_recursive_lattice_relation_plans_as_plain_recursion() {
        let pp = program_planner(
            "\
            .decl Source(n: int32)\n\
            .decl Edge(x: int32, y: int32, w: int32)\n\
            .decl Dist(n: int32, d: min<int32>)\n\
            .input Source(IO=\"file\", filename=\"Source.csv\", delimiter=\",\")\n\
            .input Edge(IO=\"file\", filename=\"Edge.csv\", delimiter=\",\")\n\
            .output Dist\n\
            Dist(s, 0) :- Source(s).\n\
            Dist(y, d + w) :- Dist(x, d), Edge(x, y, w).\n",
        );
        let stratum = pp
            .strata()
            .iter()
            .find(|stratum| stratum.is_recursive())
            .expect("the recursive rule's stratum");
        assert_eq!(
            stratum.relation_bindings()[&compute_fp("dist")]
                .input_contributors()
                .len(),
            1
        );
        assert_eq!(
            stratum
                .recursive_transformations()
                .iter()
                .filter(|tx| !tx.is_unary())
                .count(),
            1
        );
    }

    /// Both rules output the same computed string over the same join, and
    /// Label also carries a column the string is built from. Full has no
    /// plain column that spells the string, but Label outputs that very
    /// expression, so Full reads it from Label's first value position and
    /// the second join is gone.
    #[test]
    fn a_computed_output_is_read_from_the_server_that_outputs_it() {
        let pp = program_planner(
            "\
            .decl R(k: int32, a: string)\n\
            .decl S(k: int32, b: string)\n\
            .decl Label(l: string, a: string)\n\
            .decl Full(l: string)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output Label\n\
            .output Full\n\
            Label(cat(a, b), a) :- R(k, a), S(k, b).\n\
            Full(cat(a, b)) :- R(k, a), S(k, b).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let label_head = rule_result(stratum, "label").fingerprint();
        let full_head = rule_result(stratum, "full").fingerprint();

        assert_eq!(txs.iter().filter(|tx| !tx.is_unary()).count(), 1);
        let full = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == full_head)
            .expect("Full's head is still produced");
        assert!(full.is_unary());
        assert_eq!(full.unary_input().fingerprint(), label_head);
        assert_eq!(**full.flow().value(), vec![slot(false, 0)]);
        assert!(producers_precede_readers(stratum));
    }

    /// Copy's head and the product's arrangement of `A` compute the same
    /// rows, but one is rows and the other is arranged under an empty key.
    /// Neither may stand for the other: the join must still read an
    /// arranged input, so both stay.
    #[test]
    fn a_row_head_does_not_stand_for_an_arrangement_with_an_empty_key() {
        let pp = program_planner(
            "\
            .decl A(x: int32)\n\
            .decl B(y: int32)\n\
            .decl Copy(x: int32)\n\
            .decl Product(x: int32, y: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Copy\n\
            .output Product\n\
            Copy(x) :- A(x).\n\
            Product(x, y) :- A(x), B(y).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let copy_head = rule_result(stratum, "copy").fingerprint();

        let [product] = txs.iter().filter(|tx| !tx.is_unary()).collect::<Vec<_>>()[..] else {
            panic!("the product is the only join");
        };
        let (left, right) = product.binary_input();
        for input in [left, right] {
            let input = arrangement_source(stratum, input);
            let producer = txs
                .iter()
                .find(|tx| tx.output().fingerprint() == input.fingerprint())
                .expect("a join input is produced in the stratum");
            assert!(producer.need_arrange());
            assert_ne!(input.fingerprint(), copy_head);
        }
        let copy = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == copy_head)
            .expect("Copy's head is still produced");
        assert!(!copy.need_arrange());
        assert_eq!(txs.len(), 4);
    }

    /// Both's join of `R` and `S` is arranged under `k` alone, with no
    /// value, to meet `T`. Same's head holds the same rows, so it becomes
    /// a map over that key-only arrangement and reads `k` from the key.
    #[test]
    fn a_row_head_is_served_by_a_key_only_arrangement() {
        let pp = program_planner(
            "\
            .decl R(k: int32)\n\
            .decl S(k: int32)\n\
            .decl T(k: int32, x: int32)\n\
            .decl Both(k: int32, x: int32)\n\
            .decl Same(k: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .input T(IO=\"file\", filename=\"T.csv\", delimiter=\",\")\n\
            .output Both\n\
            .output Same\n\
            Both(k, x) :- R(k), S(k), T(k, x).\n\
            Same(k) :- R(k), S(k).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let same_head = rule_result(stratum, "same").fingerprint();

        assert_eq!(txs.iter().filter(|tx| !tx.is_unary()).count(), 2);
        let same = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == same_head)
            .expect("Same's head is still produced");
        assert!(same.is_unary());
        let server = same.unary_input();
        assert!(server.is_k_only());
        assert_eq!(server.arity(), (1, 0));
        let producer = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == server.fingerprint())
            .expect("the server is produced in the stratum");
        assert!(!producer.is_unary());
        assert_eq!(**same.flow().value(), vec![slot(true, 0)]);
        assert!(producers_precede_readers(stratum));
    }

    /// Three rules keep different columns of one join and none covers the
    /// other two, but Wide covers both, so one join is computed and the
    /// two others are maps over it: the cover minimizes joins across the
    /// whole group, not pair by pair.
    #[test]
    fn one_join_serves_every_projection_of_its_rows() {
        let pp = program_planner(
            "\
            .decl R(k: int32, a: int32)\n\
            .decl S(k: int32, b: int32, c: int32)\n\
            .decl Left(a: int32, b: int32)\n\
            .decl Right(b: int32, c: int32)\n\
            .decl Wide(a: int32, b: int32, c: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output Left\n\
            .output Right\n\
            .output Wide\n\
            Left(a, b) :- R(k, a), S(k, b, _).\n\
            Right(b, c) :- R(k, _), S(k, b, c).\n\
            Wide(a, b, c) :- R(k, a), S(k, b, c).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let wide_head = rule_result(stratum, "wide").fingerprint();
        assert_eq!(txs.iter().filter(|tx| !tx.is_unary()).count(), 1);
        for name in ["left", "right"] {
            let head = rule_result(stratum, name).fingerprint();
            let tx = txs
                .iter()
                .find(|tx| tx.output().fingerprint() == head)
                .expect("the head is still produced");
            assert!(tx.is_unary());
            assert_eq!(tx.unary_input().fingerprint(), wide_head);
        }
        assert!(producers_precede_readers(stratum));
    }

    /// Both's join of `R` and `S` is read by Both's own join with `T` and
    /// by nothing else, and Same's head holds the same rows wider. Serving
    /// Same from it would keep two joins; computing Same's head and
    /// serving Both's intermediate from it keeps one, so the cover picks
    /// the head as the computed member although it comes later.
    #[test]
    fn a_head_serves_an_earlier_intermediate_when_that_saves_a_join() {
        let pp = program_planner(
            "\
            .decl R(k: int32, a: int32)\n\
            .decl S(k: int32, b: int32)\n\
            .decl T(k: int32, x: int32)\n\
            .decl Both(k: int32, x: int32)\n\
            .decl Same(k: int32, a: int32, b: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .input T(IO=\"file\", filename=\"T.csv\", delimiter=\",\")\n\
            .output Both\n\
            .output Same\n\
            Both(k, x) :- R(k, _), S(k, _), T(k, x).\n\
            Same(k, a, b) :- R(k, a), S(k, b).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let same_head = rule_result(stratum, "same").fingerprint();
        let joins: Vec<_> = txs.iter().filter(|tx| !tx.is_unary()).collect();
        assert_eq!(joins.len(), 2);
        assert!(
            joins
                .iter()
                .any(|tx| tx.output().fingerprint() == same_head)
        );
        let both_join = joins
            .iter()
            .find(|tx| tx.output().fingerprint() != same_head)
            .expect("Both's join with T stays");
        let (left, right) = both_join.binary_input();
        let left = arrangement_source(stratum, left);
        let right = arrangement_source(stratum, right);
        let served = txs.iter().find(|tx| {
            [left.fingerprint(), right.fingerprint()].contains(&tx.output().fingerprint())
                && tx.is_unary()
                && tx.unary_input().fingerprint() == same_head
        });
        assert!(
            served.is_some(),
            "Both's R-S intermediate is a map over Same's head"
        );
        assert!(producers_precede_readers(stratum));
    }

    /// Both heads project the relation `S` directly, and the narrower one
    /// is covered by the wider. Serving it would trade one map over `S`
    /// for one map over the other head and free nothing, so both stay
    /// maps over `S` and no transformation reads another.
    #[test]
    fn a_map_over_a_relation_is_not_served() {
        let pp = program_planner(
            "\
            .decl S(k: int32, b: int32, c: int32)\n\
            .decl Wide(k: int32, b: int32, c: int32)\n\
            .decl Narrow(k: int32, b: int32)\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output Wide\n\
            .output Narrow\n\
            Wide(k, b, c) :- S(k, b, c).\n\
            Narrow(k, b) :- S(k, b, _).\n",
        );
        let txs: Vec<&Transformation> = pp.strata()[0]
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();

        assert_eq!(txs.len(), 2);
        assert!(
            txs.iter()
                .all(|tx| tx.is_unary() && tx.unary_input().fingerprint() == compute_fp("s"))
        );
    }

    /// `T1(x, z)` and `T2(x, w)` read the same rows but each needs a
    /// column the other dropped, so neither can serve the other and both
    /// joins stay.
    #[test]
    fn joins_neither_of_which_covers_the_other_both_stay() {
        let pp = program_planner(
            "\
            .decl R(x: int32, y: int32)\n\
            .decl S(y: int32, z: int32, w: int32)\n\
            .decl T1(x: int32, z: int32)\n\
            .decl T2(x: int32, w: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output T1\n\
            .output T2\n\
            T1(x, z) :- R(x, y), S(y, z, w).\n\
            T2(x, w) :- R(x, y), S(y, z, w).\n",
        );

        let binary = pp.strata()[0]
            .non_recursive_transformations()
            .filter(|tx| !tx.is_unary())
            .count();
        assert_eq!(binary, 2);
    }

    /// Two heads with the same columns in another order cover each other;
    /// the later rule's join becomes a map over the earlier rule's head,
    /// swapping the two columns.
    #[test]
    fn equal_outputs_in_another_order_are_served_by_the_earlier_rule() {
        let pp = program_planner(
            "\
            .decl R(x: int32, y: int32)\n\
            .decl S(y: int32, z: int32)\n\
            .decl Out(x: int32, z: int32)\n\
            .decl Swapped(z: int32, x: int32)\n\
            .input R(IO=\"file\", filename=\"R.csv\", delimiter=\",\")\n\
            .input S(IO=\"file\", filename=\"S.csv\", delimiter=\",\")\n\
            .output Out\n\
            .output Swapped\n\
            Out(x, z) :- R(x, y), S(y, z).\n\
            Swapped(z, x) :- R(x, y), S(y, z).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let out_head = rule_result(stratum, "out").fingerprint();
        let swapped_head = rule_result(stratum, "swapped").fingerprint();

        let binary: Vec<_> = txs.iter().filter(|tx| !tx.is_unary()).collect();
        assert_eq!(binary.len(), 1);
        assert_eq!(binary[0].output().fingerprint(), out_head);
        let swapped = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == swapped_head)
            .expect("Swapped's head is still produced");
        assert_eq!(swapped.unary_input().fingerprint(), out_head);
        assert_eq!(
            **swapped.flow().value(),
            vec![slot(false, 1), slot(false, 0)]
        );
        assert!(producers_precede_readers(stratum));
    }

    /// `A(x), B(x), A(x)`: the second read of `A` adds nothing, so the
    /// root semijoin holds the rows of the semijoin below it and is served
    /// by it. That semijoin was keyed for the root alone, so it is held as
    /// rows. The root, equal to it by then, is an identity map over it, and
    /// no keyed output is left without a join.
    #[test]
    fn a_server_no_join_reads_is_rows_and_serves_an_identity_map() {
        let pp = program_planner(
            "\
            .decl A(x: int32)\n\
            .decl B(x: int32)\n\
            .decl V(x: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output V\n\
            V(x) :- A(x), B(x), A(x).\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();
        let head = rule_result(stratum, "v").fingerprint();

        let [semijoin] = txs.iter().filter(|tx| !tx.is_unary()).collect::<Vec<_>>()[..] else {
            panic!("one semijoin of A and B");
        };
        assert_eq!(semijoin.operation(), Operation::JoinToRow);
        let map = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == head)
            .expect("V unions a planned collection");
        assert_eq!(map.operation(), Operation::RowToRow);
        assert_eq!(map.input_fingerprints(), [semijoin.output().fingerprint()]);
        assert_eq!(
            map.flow().value().as_slice(),
            [ArithmeticArgument {
                init: FactorArgument::Var(TransformationArgument::KV((false, 0))),
                rest: Vec::new(),
            }],
            "the map copies the semijoin's one column"
        );
        assert_eq!(txs.len(), 4, "two arrangements, the semijoin, and the map");
        assert!(producers_precede_readers(stratum));
    }

    /// The shared semijoin, its identity map, and the binding adapter have
    /// the same form and shape; profiling must retain the full path to the
    /// collection the relation unions.
    #[test]
    fn a_rules_tree_ends_at_the_identity_map_its_relation_unions() {
        let mut plan_graph = Some(PlanGraph::new(false));
        let pp = ProgramPlanner::from_program_with_original_layouts(
            &program(
                "\
                .decl A(x: int32)\n\
                .decl B(x: int32)\n\
                .decl V(x: int32)\n\
                .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
                .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
                .output V\n\
                V(x) :- A(x), B(x), A(x).\n",
            ),
            &mut plan_graph,
        )
        .expect("plans");
        let stratum = &pp.strata()[0];
        let head = rule_result(stratum, "v").fingerprint();
        let adapter =
            stratum.relation_bindings()[&compute_fp("v")].input_contributors()[0].fingerprint();
        let semijoin = stratum
            .non_recursive_transformations()
            .find(|tx| !tx.is_unary())
            .expect("one semijoin of A and B")
            .output()
            .fingerprint();
        let plan_graph = plan_graph.expect("set above");
        let [rule] = plan_graph.rules() else {
            panic!("one rule recorded");
        };
        assert_eq!(rule.plan_tree.len(), 7);
        assert_eq!(rule.plan_tree[5].fingerprint, format!("0x{head:016x}"));
        assert_eq!(rule.plan_tree[5].parents, [format!("0x{semijoin:016x}")]);
        assert_eq!(rule.plan_tree[6].fingerprint, format!("0x{adapter:016x}"));
        assert_eq!(rule.plan_tree[6].parents, [format!("0x{head:016x}")]);
    }

    /// `CountB` counts the `b` column of the join `CountAB` counts, so
    /// its matches become a map over that join. The join has no other
    /// join reading it but still keeps its key: `CountAB`'s aggregate
    /// reads it arranged, and having no groups makes that aggregate unary,
    /// not a map.
    #[test]
    fn a_server_an_aggregate_reads_stays_keyed() {
        let pp = program_planner(
            "\
            .decl T(a: int32, b: int32)\n\
            .decl U(b: int32)\n\
            .decl CountB(n: int32)\n\
            .decl CountAB(n: int32)\n\
            .input T(IO=\"file\", filename=\"T.csv\", delimiter=\",\")\n\
            .input U(IO=\"file\", filename=\"U.csv\", delimiter=\",\")\n\
            .output CountB\n\
            .output CountAB\n\
            CountB(n) :- n = count : { T(_, b), U(b) }.\n\
            CountAB(n) :- n = count : { T(a, b), U(b) }.\n",
        );
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();

        let [join] = txs.iter().filter(|tx| !tx.is_unary()).collect::<Vec<_>>()[..] else {
            panic!("one join of T and U");
        };
        assert_eq!(join.operation(), Operation::JoinToKv);
        let reads_join = |tx: &Transformation| {
            tx.is_unary()
                && arrangement_source(stratum, tx.unary_input()).fingerprint()
                    == join.output().fingerprint()
        };
        assert!(
            txs.iter()
                .any(|tx| tx.operation() == Operation::KvToKv && reads_join(tx)),
            "CountB's matches are a map over the join"
        );
        assert!(
            txs.iter()
                .any(|tx| tx.operation() == Operation::AggregateToRow && reads_join(tx)),
            "CountAB's aggregate reads the join"
        );
        assert!(producers_precede_readers(stratum));
    }

    /// Past `EXACT_COVER_LIMIT` members the greedy cover picks the
    /// servers, and it too keeps a server keyed while an aggregate reads
    /// it: the twelve copies of `K` are served from the sum's matches,
    /// which the sum still reads arranged.
    #[test]
    fn a_greedy_server_an_aggregate_reads_stays_keyed() {
        let copies: String = (1..=12).map(|n| format!("W({n}) :- K(_).\n")).collect();
        let pp = program_planner(&format!(
            ".decl K(x: int32)\n\
             .decl W(n: int32)\n\
             .input K(IO=\"file\", filename=\"K.csv\", delimiter=\",\")\n\
             .output W\n\
             {copies}\
             W(s) :- s = sum x : {{ K(x) }}.\n"
        ));
        let stratum = &pp.strata()[0];
        let txs: Vec<&Transformation> = stratum
            .non_recursive_transformations()
            .filter(|step| !step.is_private_input())
            .collect();

        let [aggregate] = txs
            .iter()
            .filter(|tx| tx.operation() == Operation::AggregateToRow)
            .collect::<Vec<_>>()[..]
        else {
            panic!("one sum");
        };
        let matches = arrangement_source(stratum, aggregate.unary_input()).fingerprint();
        let producer = txs
            .iter()
            .find(|tx| tx.output().fingerprint() == matches)
            .expect("the sum's matches are built in this stratum");
        assert!(producer.need_arrange(), "the sum's matches stay keyed");
        assert!(producers_precede_readers(stratum));
    }

    #[test]
    fn two_joins_read_private_adapters_over_one_shared_arrangement() {
        let pp = program_planner(
            "\
            .decl A(k: int32, l: int32, a: int32)\n\
            .decl B(k: int32, l: int32, b: int32)\n\
            .decl C(k: int32, l: int32, c: int32)\n\
            .decl AB(k: int32, l: int32, a: int32, b: int32)\n\
            .decl AC(k: int32, l: int32, a: int32, c: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .input C(IO=\"file\", filename=\"C.csv\", delimiter=\",\")\n\
            .output AB\n\
            .output AC\n\
            AB(k, l, a, b) :- A(k, l, a), B(k, l, b).\n\
            AC(k, l, a, c) :- A(k, l, a), C(k, l, c).\n",
        );
        let stratum = &pp.strata()[0];
        let steps: Vec<_> = stratum.non_recursive_transformations().collect();
        let joins: Vec<_> = steps.iter().filter(|step| !step.is_unary()).collect();
        assert_eq!(joins.len(), 2);
        let mut a_inputs = Vec::new();
        let mut a_sources = Vec::new();
        for join in joins {
            let (left, right) = join.binary_input();
            for input in [left, right] {
                let adapter = steps
                    .iter()
                    .find(|step| step.output().fingerprint() == input.fingerprint())
                    .unwrap();
                assert!(adapter.is_private_input());
                assert!(!adapter.is_binding_input());
                assert_eq!(adapter.operation(), Operation::KvToKv);
                assert_eq!(
                    adapter.output().kv_layout(),
                    adapter.unary_input().kv_layout()
                );
                assert_eq!(
                    adapter.output().canonical(),
                    adapter.unary_input().canonical()
                );
                assert_eq!(
                    adapter.flow().key().as_slice(),
                    [slot(true, 0), slot(true, 1)]
                );
                assert_eq!(adapter.flow().value().as_slice(), [slot(false, 0)]);
                let source = steps
                    .iter()
                    .find(|step| step.output().fingerprint() == adapter.unary_input().fingerprint())
                    .unwrap();
                assert_eq!(source.operation(), Operation::RowToKv);
                assert_eq!(
                    source.flow().key().as_slice(),
                    [slot(false, 0), slot(false, 1)]
                );
                if source.unary_input().fingerprint() == compute_fp("a") {
                    a_inputs.push(adapter.output());
                    a_sources.push(adapter.unary_input());
                }
            }
        }
        assert_eq!(a_inputs.len(), 2);
        assert_ne!(a_inputs[0].fingerprint(), a_inputs[1].fingerprint());
        assert_eq!(a_sources[0].fingerprint(), a_sources[1].fingerprint());
        assert!(producers_precede_readers(stratum));
    }

    #[test]
    fn exact_duplicate_rules_keep_one_producer_and_private_binding_inputs() {
        let pp = program_planner(IDENTICAL_RULES);
        let stratum = &pp.strata()[0];
        let steps: Vec<_> = stratum.non_recursive_transformations().collect();
        let mut produced = HashSet::new();
        for step in &steps {
            assert!(produced.insert(step.output().fingerprint()), "{step:?}");
        }
        assert_eq!(steps.iter().filter(|step| !step.is_unary()).count(), 1);
        assert!(producers_precede_readers(stratum));

        let out = &stratum.relation_bindings()[&compute_fp("out")].input_contributors()[0];
        let again = &stratum.relation_bindings()[&compute_fp("again")].input_contributors()[0];
        assert_ne!(out.fingerprint(), again.fingerprint());
        for contributor in [out, again] {
            let adapter = steps
                .iter()
                .find(|step| step.output().fingerprint() == contributor.fingerprint())
                .unwrap();
            assert!(adapter.is_binding_input());
            assert!(adapter.is_private_input());
            assert!(Arc::ptr_eq(
                adapter.unary_input(),
                rule_result(stratum, "out")
            ));
        }
    }

    #[test]
    fn antijoins_and_unary_aggregates_read_private_keyed_inputs() {
        let pp = program_planner(
            "\
            .decl A(k: int32)\n\
            .decl B(k: int32)\n\
            .decl Missing(k: int32)\n\
            .decl Total(n: int32)\n\
            .input A(IO=\"file\", filename=\"A.csv\", delimiter=\",\")\n\
            .input B(IO=\"file\", filename=\"B.csv\", delimiter=\",\")\n\
            .output Missing\n\
            .output Total\n\
            Missing(k) :- A(k), !B(k).\n\
            Total(n) :- n = count : { A(k) }.\n",
        );
        let steps: Vec<_> = pp
            .strata()
            .iter()
            .flat_map(StratumPlanner::non_recursive_transformations)
            .collect();
        let antijoin = steps
            .iter()
            .find(|step| step.operation() == Operation::AntiJoinToRow)
            .unwrap();
        let aggregate = steps
            .iter()
            .find(|step| step.operation() == Operation::AggregateToRow)
            .unwrap();
        assert!(aggregate.is_unary());
        let (absent, present) = antijoin.binary_input();
        let mut private_inputs = HashSet::new();
        for input in [absent, present, aggregate.unary_input()] {
            let adapter = steps
                .iter()
                .find(|step| step.output().fingerprint() == input.fingerprint())
                .unwrap();
            assert!(adapter.is_private_input());
            assert!(!adapter.is_binding_input());
            assert_eq!(adapter.operation(), Operation::KvToKv);
            assert!(private_inputs.insert(input.fingerprint()));
        }
        assert_eq!(absent.arity(), (1, 0));
        assert_eq!(present.arity(), (1, 0));
        assert_eq!(aggregate.unary_input().arity(), (0, 1));
    }
}
