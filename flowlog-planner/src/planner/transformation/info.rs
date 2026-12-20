//! Transformation information used during query planning.
//!
//! A transformation info describes how to transform input collections
//! (with their key/value layouts) into an output collection (with its
//! key/value layout), along with any constraints (constant/variable
//! equalities, comparisons) that must hold for the transformation to
//! produce an output tuple.
//!
//! An info is the planner's working copy of a step: the planning phases
//! rewrite its layouts and inputs in place, and its output fingerprint is
//! recomputed from those fields, so a fingerprint is final only once the
//! pipeline is.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt;

use flowlog_parser::AggregationOperator;
use flowlog_parser::Constant;
use flowlog_parser::DataType;
use flowlog_parser::Variable;

use crate::catalog::ArithmeticPos;
use crate::catalog::AtomArgumentSignature;
use crate::catalog::ComparisonExprPos;
use crate::catalog::JoinPredicates;
use crate::catalog::KvPredicates;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::TransformationFlow;
use crate::planner::transformation::step_fingerprint;

/// Key/Value layout of a collection: which positions form the key-value.
#[derive(PartialEq, Clone, Eq, Hash, Debug)]
pub(crate) struct KeyValueLayout {
    key: Vec<ArithmeticPos>,
    value: Vec<ArithmeticPos>,
}

impl KeyValueLayout {
    /// Construct a new Key-Value layout.
    #[inline]
    pub(crate) fn new(key: Vec<ArithmeticPos>, value: Vec<ArithmeticPos>) -> Self {
        Self { key, value }
    }

    /// Reference to key positions.
    #[inline]
    pub(crate) fn key(&self) -> &[ArithmeticPos] {
        &self.key
    }

    /// Reference to value positions.
    #[inline]
    pub(crate) fn value(&self) -> &[ArithmeticPos] {
        &self.value
    }

    /// Extract argument IDs from key/value positions in the layout.
    ///
    /// This method flattens all signatures within the key and value positions
    /// and extracts their argument IDs. It returns a tuple of (key_arg_ids, value_arg_ids).
    ///
    /// # Returns
    ///
    /// A tuple containing:
    /// - `Vec<usize>`: Argument IDs from all key positions
    /// - `Vec<usize>`: Argument IDs from all value positions
    #[inline]
    pub(crate) fn extract_argument_ids_from_layout(&self) -> (Vec<usize>, Vec<usize>) {
        let extract = |positions: &[ArithmeticPos]| -> Vec<usize> {
            positions
                .iter()
                .flat_map(|pos| pos.signatures())
                .map(|sig| sig.argument_id())
                .collect()
        };
        (extract(self.key()), extract(self.value()))
    }

    /// Returns this layout, which reads the columns `producer` outputs,
    /// rebuilt over what `producer` reads. An argument id counts the
    /// producer's positions, key before value. A plain column becomes the
    /// producer's position whole, computed or not; a computed position
    /// takes the producer's for each column it reads
    /// ([`ArithmeticPos::remap`]).
    ///
    /// # Errors
    ///
    /// Returns an internal error if this layout reads a column `producer`
    /// does not output, or if a computed position reads one the producer
    /// computes from several factors, which cannot stand as a single term.
    /// A plain column may read any position.
    pub(crate) fn rebuilt_over(&self, producer: &Self) -> Result<Self, PlanError> {
        let columns = producer.key.iter().chain(&producer.value);
        let positions: Vec<ArithmeticPos> = columns.cloned().collect();
        let rebuild = |pos: &ArithmeticPos| -> Result<ArithmeticPos, PlanError> {
            match pos.plain_var() {
                Some(sig) => {
                    let id = sig.argument_id();
                    positions.get(id).cloned().ok_or_else(|| {
                        PlanError::internal(format!(
                            "layout `{self}` reads column {id} of a producer that outputs \
                             `{producer}`"
                        ))
                    })
                }
                None => Ok(pos.remap(&positions)?),
            }
        };
        let key: Vec<ArithmeticPos> = self.key.iter().map(rebuild).collect::<Result<_, _>>()?;
        let value: Vec<ArithmeticPos> = self.value.iter().map(rebuild).collect::<Result<_, _>>()?;
        Ok(Self::new(key, value))
    }
}

impl fmt::Display for KeyValueLayout {
    /// `key:(..), value:(..)`, each side comma-separated.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let list = |positions: &[ArithmeticPos]| {
            positions
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        };
        write!(
            f,
            "key:({}), value:({})",
            list(&self.key),
            list(&self.value)
        )
    }
}

/// Transformation information, describing how to transform input collection(s)
/// into an output collection, along with any constraints that must hold.
///
/// `output_info_fp` wires the per-rule pipeline and becomes the output
/// collection's fingerprint (see [`crate::planner::Collection`]).
#[derive(Clone, Debug)]
pub(crate) enum TransformationInfo {
    /// Unary Key-Value to Key-Value transformation (filter, map, projection, etc.).
    KVToKV {
        /// Upstream (input) collection fingerprint.
        input_info_fp: u64,
        /// Upstream collection's hierarchical name (e.g. `π[x](reach)`).
        input_name: String,
        /// Output collection fingerprint.
        output_info_fp: u64,
        /// Output collection's hierarchical name.
        output_name: String,
        /// Whether row input
        is_row_input: bool,
        /// Whether row output
        is_row_output: bool,
        /// Input layout (key/value positions).
        input_kv_layout: KeyValueLayout,
        /// Output layout (key/value positions).
        output_kv_layout: KeyValueLayout,
        /// Filter predicates (equality constraints, comparisons, UDF predicates).
        predicates: KvPredicates,
        /// Variable name behind each argument position the layouts mention;
        /// see [`Self::variables`].
        variables: BTreeMap<AtomArgumentSignature, Variable>,
    },

    /// Binary Join to Key-Value transformation.
    JoinToKV {
        /// Left input collection fingerprint.
        left_input_info_fp: u64,
        /// Left input's hierarchical name.
        left_input_name: String,
        /// Right input collection fingerprint.
        right_input_info_fp: u64,
        /// Right input's hierarchical name.
        right_input_name: String,
        /// Output collection fingerprint.
        output_info_fp: u64,
        /// Output collection's hierarchical name (e.g. `(reach ⋈[y] arc)`).
        output_name: String,
        /// Whether row output
        is_row_output: bool,
        /// Left input layout (its key is the join key).
        left_input_kv_layout: KeyValueLayout,
        /// Right input layout (its value contributes to output value).
        right_input_kv_layout: KeyValueLayout,
        /// Output layout (key/value positions).
        output_kv_layout: KeyValueLayout,
        /// Filter predicates (comparisons and UDF predicates).
        predicates: JoinPredicates,
        /// Variable name behind each argument position the layouts mention;
        /// see [`Self::variables`].
        variables: BTreeMap<AtomArgumentSignature, Variable>,
    },

    /// Binary Anti-Join to Key-Value transformation.
    AntiJoinToKV {
        /// Left input collection fingerprint.
        left_input_info_fp: u64,
        /// Left input's hierarchical name.
        left_input_name: String,
        /// Right input collection fingerprint.
        right_input_info_fp: u64,
        /// Right input's hierarchical name.
        right_input_name: String,
        /// Output collection fingerprint.
        output_info_fp: u64,
        /// Output collection's hierarchical name (e.g. `(reach ▷[y] arc)`).
        output_name: String,
        /// Whether row output
        is_row_output: bool,
        /// Left input layout (its key is the anti-join key).
        left_input_kv_layout: KeyValueLayout,
        /// Right input layout (its value is ignored in the output, but key participates).
        right_input_kv_layout: KeyValueLayout,
        /// Output layout (key/value positions).
        output_kv_layout: KeyValueLayout,
        /// Variable name behind each argument position the layouts mention;
        /// see [`Self::variables`].
        variables: BTreeMap<AtomArgumentSignature, Variable>,
    },

    /// Aggregate: one answer per group, the aggregate of the matches
    /// input's rows under that group's key, for every group the groups
    /// input holds; with no groups input, one answer over all the rows.
    ///
    /// For `R(x, c) :- Node(x), c = count : { Edge(x, y) }`, the matches
    /// input is `Edge(x, y)` restricted to `Node`'s `x`, keyed by `x`, and
    /// the groups input is `Node`'s `x`: a key with no match answers `0`
    /// for `count` and `sum`, and nothing for the other operators.
    ///
    /// ```text
    /// matches: (1 | 10), (1 | 20), (2 | 30)      key | value
    /// groups : (1), (2), (4)
    /// count  : (1 | 2), (2 | 1), (4 | 0)
    /// ```
    AggregateToKV {
        /// The braces' matches, one row each, keyed by the group key.
        matches_input_info_fp: u64,
        /// Matches input's hierarchical name.
        matches_input_name: String,
        /// The groups to answer for, read as their keys alone; `None`,
        /// with the name and layout below, for an aggregate reading
        /// nothing of the body, whose one group is the empty key.
        groups_input_info_fp: Option<u64>,
        /// Groups input's hierarchical name.
        groups_input_name: Option<String>,
        /// Groups input layout (its key is the group key, its value empty).
        groups_input_kv_layout: Option<KeyValueLayout>,
        /// Output collection fingerprint.
        output_info_fp: u64,
        /// Output collection's hierarchical name.
        output_name: String,
        /// Whether row output
        is_row_output: bool,
        /// Matches input layout (its key is the group key).
        matches_input_kv_layout: KeyValueLayout,
        /// Output layout (key/value positions), over the group key
        /// positions of the matches input and `answer`.
        output_kv_layout: KeyValueLayout,
        operator: AggregationOperator,
        /// The matches input's column holding the value aggregated per
        /// match, which the braces' plan computed; `None` for `count`.
        target: Option<AtomArgumentSignature>,
        /// The answer's type.
        ty: DataType,
        /// The position the output layout and predicates name the answer
        /// by: the argument the atom carrying the answer gains.
        answer: AtomArgumentSignature,
        /// Filter predicates on the answer row (comparisons).
        predicates: JoinPredicates,
        /// Variable name behind each argument position the layouts mention;
        /// see [`Self::variables`].
        variables: BTreeMap<AtomArgumentSignature, Variable>,
    },
}

// ========================
// Constructors
// ========================
impl TransformationInfo {
    /// Builds a Key-Value to Key-Value transformation.
    pub(crate) fn kv_to_kv(
        input_fp: u64,
        input_name: String,
        output_name: String,
        is_row_input: bool,
        input_kv_layout: KeyValueLayout,
        output_kv_layout: KeyValueLayout,
        predicates: KvPredicates,
    ) -> Self {
        let mut info = Self::KVToKV {
            input_info_fp: input_fp,
            input_name,
            output_info_fp: 0,
            output_name,
            is_row_input,
            is_row_output: false,
            input_kv_layout,
            output_kv_layout,
            predicates,
            variables: BTreeMap::new(),
        };
        info.refresh_output_fp();
        info
    }

    /// Builds a Join to Key-Value transformation.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn join_to_kv(
        left_fp: u64,
        left_input_name: String,
        right_fp: u64,
        right_input_name: String,
        output_name: String,
        left_kv_layout: KeyValueLayout,
        right_kv_layout: KeyValueLayout,
        output_kv_layout: KeyValueLayout,
        predicates: JoinPredicates,
    ) -> Self {
        let mut info = Self::JoinToKV {
            left_input_info_fp: left_fp,
            left_input_name,
            right_input_info_fp: right_fp,
            right_input_name,
            output_info_fp: 0,
            output_name,
            is_row_output: false,
            left_input_kv_layout: left_kv_layout,
            right_input_kv_layout: right_kv_layout,
            output_kv_layout,
            predicates,
            variables: BTreeMap::new(),
        };
        info.refresh_output_fp();
        info
    }

    /// Builds an AntiJoin to Key-Value transformation.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn anti_join_to_kv(
        left_fp: u64,
        left_input_name: String,
        right_fp: u64,
        right_input_name: String,
        output_name: String,
        left_kv_layout: KeyValueLayout,
        right_kv_layout: KeyValueLayout,
        output_kv_layout: KeyValueLayout,
    ) -> Self {
        let mut info = Self::AntiJoinToKV {
            left_input_info_fp: left_fp,
            left_input_name,
            right_input_info_fp: right_fp,
            right_input_name,
            output_info_fp: 0,
            output_name,
            is_row_output: false,
            left_input_kv_layout: left_kv_layout,
            right_input_kv_layout: right_kv_layout,
            output_kv_layout,
            variables: BTreeMap::new(),
        };
        info.refresh_output_fp();
        info
    }

    /// Builds an Aggregate to Key-Value transformation; `groups` is the
    /// groups input's fingerprint, name and layout, or `None`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn aggregate_to_kv(
        matches_fp: u64,
        matches_input_name: String,
        groups: Option<(u64, String, KeyValueLayout)>,
        output_name: String,
        matches_kv_layout: KeyValueLayout,
        output_kv_layout: KeyValueLayout,
        operator: AggregationOperator,
        target: Option<AtomArgumentSignature>,
        ty: DataType,
        answer: AtomArgumentSignature,
        predicates: JoinPredicates,
    ) -> Self {
        let (groups_input_info_fp, groups_input_name, groups_input_kv_layout) = match groups {
            Some((fp, name, layout)) => (Some(fp), Some(name), Some(layout)),
            None => (None, None, None),
        };
        let mut info = Self::AggregateToKV {
            matches_input_info_fp: matches_fp,
            matches_input_name,
            groups_input_info_fp,
            groups_input_name,
            groups_input_kv_layout,
            output_info_fp: 0,
            output_name,
            is_row_output: false,
            matches_input_kv_layout: matches_kv_layout,
            output_kv_layout,
            operator,
            target,
            ty,
            answer,
            predicates,
            variables: BTreeMap::new(),
        };
        info.refresh_output_fp();
        info
    }
}

// ========================
// Getters
// ========================
impl TransformationInfo {
    // Type checking methods

    /// Whether this is a neg join transformation info.
    #[inline]
    pub(crate) fn is_neg_join(&self) -> bool {
        matches!(self, Self::AntiJoinToKV { .. })
    }

    /// Returns `true` for a map, which reads one collection as it is. A
    /// join, an antijoin, or an aggregate reads its inputs arranged.
    pub(crate) fn is_map(&self) -> bool {
        match self {
            Self::KVToKV { .. } => true,
            Self::JoinToKV { .. } | Self::AntiJoinToKV { .. } | Self::AggregateToKV { .. } => false,
        }
    }

    // Fingerprint getters

    /// Input fingerprint(s); for joins/anti-joins returns
    /// `(left, Some(right))`, for aggregates `(matches, groups)`.
    #[inline]
    pub(crate) fn input_info_fp(&self) -> (u64, Option<u64>) {
        match self {
            Self::KVToKV { input_info_fp, .. } => (*input_info_fp, None),
            Self::JoinToKV {
                left_input_info_fp,
                right_input_info_fp,
                ..
            }
            | Self::AntiJoinToKV {
                left_input_info_fp,
                right_input_info_fp,
                ..
            } => (*left_input_info_fp, Some(*right_input_info_fp)),
            Self::AggregateToKV {
                matches_input_info_fp,
                groups_input_info_fp,
                ..
            } => (*matches_input_info_fp, *groups_input_info_fp),
        }
    }

    /// Output fingerprint.
    #[inline]
    pub(crate) fn output_info_fp(&self) -> u64 {
        match self {
            Self::KVToKV { output_info_fp, .. }
            | Self::JoinToKV { output_info_fp, .. }
            | Self::AntiJoinToKV { output_info_fp, .. }
            | Self::AggregateToKV { output_info_fp, .. } => *output_info_fp,
        }
    }

    /// Input hierarchical name(s); for joins/anti-joins returns
    /// `(left, Some(right))`, for aggregates `(matches, groups)`.
    #[inline]
    pub(crate) fn input_name(&self) -> (&str, Option<&str>) {
        match self {
            Self::KVToKV { input_name, .. } => (input_name.as_str(), None),
            Self::JoinToKV {
                left_input_name,
                right_input_name,
                ..
            }
            | Self::AntiJoinToKV {
                left_input_name,
                right_input_name,
                ..
            } => (left_input_name.as_str(), Some(right_input_name.as_str())),
            Self::AggregateToKV {
                matches_input_name,
                groups_input_name,
                ..
            } => (matches_input_name.as_str(), groups_input_name.as_deref()),
        }
    }

    /// Output hierarchical name.
    #[inline]
    pub(crate) fn output_name(&self) -> &str {
        match self {
            Self::KVToKV { output_name, .. }
            | Self::JoinToKV { output_name, .. }
            | Self::AntiJoinToKV { output_name, .. }
            | Self::AggregateToKV { output_name, .. } => output_name.as_str(),
        }
    }

    /// Whether the output is row-based.
    #[inline]
    pub(crate) fn is_row_output(&self) -> bool {
        match self {
            Self::KVToKV { is_row_output, .. }
            | Self::JoinToKV { is_row_output, .. }
            | Self::AntiJoinToKV { is_row_output, .. }
            | Self::AggregateToKV { is_row_output, .. } => *is_row_output,
        }
    }

    // Layout getters

    /// Input layout(s); for joins/anti-joins returns `(left, Some(right))`,
    /// for aggregates `(matches, groups)`.
    #[inline]
    pub(crate) fn input_kv_layout(&self) -> (&KeyValueLayout, Option<&KeyValueLayout>) {
        match self {
            Self::KVToKV {
                input_kv_layout, ..
            } => (input_kv_layout, None),
            Self::JoinToKV {
                left_input_kv_layout,
                right_input_kv_layout,
                ..
            }
            | Self::AntiJoinToKV {
                left_input_kv_layout,
                right_input_kv_layout,
                ..
            } => (left_input_kv_layout, Some(right_input_kv_layout)),
            Self::AggregateToKV {
                matches_input_kv_layout,
                groups_input_kv_layout,
                ..
            } => (matches_input_kv_layout, groups_input_kv_layout.as_ref()),
        }
    }

    /// Output layout (key/value positions).
    #[inline]
    pub(crate) fn output_kv_layout(&self) -> &KeyValueLayout {
        match self {
            Self::KVToKV {
                output_kv_layout, ..
            }
            | Self::JoinToKV {
                output_kv_layout, ..
            }
            | Self::AntiJoinToKV {
                output_kv_layout, ..
            }
            | Self::AggregateToKV {
                output_kv_layout, ..
            } => output_kv_layout,
        }
    }

    /// How the output's columns and filters read the input columns.
    pub(crate) fn flow(&self) -> TransformationFlow {
        match self {
            Self::KVToKV {
                input_kv_layout,
                output_kv_layout,
                predicates,
                ..
            } => TransformationFlow::kv_to_kv(input_kv_layout, output_kv_layout, predicates),
            Self::JoinToKV {
                left_input_kv_layout,
                right_input_kv_layout,
                output_kv_layout,
                predicates,
                ..
            } => TransformationFlow::join_to_kv(
                left_input_kv_layout,
                right_input_kv_layout,
                output_kv_layout,
                predicates,
            ),
            // An antijoin only matches keys; every filter of the rule
            // sits on its inputs.
            Self::AntiJoinToKV {
                left_input_kv_layout,
                right_input_kv_layout,
                output_kv_layout,
                ..
            } => TransformationFlow::join_to_kv(
                left_input_kv_layout,
                right_input_kv_layout,
                output_kv_layout,
                &JoinPredicates::default(),
            ),
            Self::AggregateToKV {
                matches_input_kv_layout,
                output_kv_layout,
                operator,
                target,
                ty,
                answer,
                predicates,
                ..
            } => TransformationFlow::aggregate_to_kv(
                matches_input_kv_layout,
                *operator,
                *target,
                ty.clone(),
                *answer,
                output_kv_layout,
                predicates,
            ),
        }
    }

    /// Variable name of each output column, in layout order (key columns
    /// first), or `None` for a column that holds no variable: an arithmetic
    /// expression, a constant, or a placeholder.
    ///
    /// The names come from the catalog at the time the transformation was
    /// planned. Later phases permute or drop output positions but never
    /// invent new ones, so the answer stays correct after fuse and post.
    pub(crate) fn output_variables(&self) -> Vec<Option<&Variable>> {
        let variables = match self {
            Self::KVToKV { variables, .. }
            | Self::JoinToKV { variables, .. }
            | Self::AntiJoinToKV { variables, .. }
            | Self::AggregateToKV { variables, .. } => variables,
        };
        let layout = self.output_kv_layout();
        layout
            .key()
            .iter()
            .chain(layout.value())
            .map(|position| {
                if !position.rest().is_empty() {
                    return None;
                }
                position
                    .init()
                    .as_var_signature()
                    .and_then(|signature| variables.get(signature))
            })
            .collect()
    }

    /// Variable name behind each argument position the input and output
    /// layouts mention. An input position names a column of the producer
    /// as this transformation reads it, which can differ from how another
    /// reader of the same collection names that column.
    pub(crate) fn variables(&self) -> &BTreeMap<AtomArgumentSignature, Variable> {
        match self {
            Self::KVToKV { variables, .. }
            | Self::JoinToKV { variables, .. }
            | Self::AntiJoinToKV { variables, .. }
            | Self::AggregateToKV { variables, .. } => variables,
        }
    }

    /// Records the variable names behind the layouts' positions.
    pub(crate) fn set_variables(&mut self, names: BTreeMap<AtomArgumentSignature, Variable>) {
        match self {
            Self::KVToKV { variables, .. }
            | Self::JoinToKV { variables, .. }
            | Self::AntiJoinToKV { variables, .. }
            | Self::AggregateToKV { variables, .. } => *variables = names,
        }
    }

    /// Test-only: predicate filters of a KVToKV transformation.
    #[cfg(test)]
    pub(crate) fn kv_predicates(&self) -> &KvPredicates {
        match self {
            Self::KVToKV { predicates, .. } => predicates,
            _ => panic!("Planner error: kv_predicates is only available for KVToKV"),
        }
    }
}

// ========================
// Mutating Methods
// ========================
impl TransformationInfo {
    /// Points every input that reads `old` at `new` instead. A join may
    /// read the same collection on both sides, and both then move. Calls
    /// apply in turn, so a later one moves an input an earlier one put on
    /// its `old`; [`Self::rename_inputs`] applies several renames at once.
    /// The output fingerprint hashes the inputs and is stale until
    /// [`Self::refresh_output_fp`] runs.
    pub(crate) fn update_input_fp(&mut self, new: u64, old: u64) {
        for input in self.input_fps_mut() {
            if *input == old {
                *input = new;
            }
        }
    }

    /// Points each input `renamed` maps at its new fingerprint. Every
    /// input is looked up once, by the fingerprint it reads now, so an
    /// input moved onto a fingerprint that `renamed` also maps stays
    /// there. The output fingerprint hashes the inputs and is stale until
    /// [`Self::refresh_output_fp`] runs.
    pub(crate) fn rename_inputs(&mut self, renamed: &HashMap<u64, u64>) {
        for input in self.input_fps_mut() {
            if let Some(&fingerprint) = renamed.get(input) {
                *input = fingerprint;
            }
        }
    }

    /// The fingerprint of each input, left then right; an aggregate's
    /// matches then its groups.
    fn input_fps_mut(&mut self) -> impl Iterator<Item = &mut u64> {
        let (left, right) = match self {
            Self::KVToKV { input_info_fp, .. } => (input_info_fp, None),
            Self::JoinToKV {
                left_input_info_fp,
                right_input_info_fp,
                ..
            }
            | Self::AntiJoinToKV {
                left_input_info_fp,
                right_input_info_fp,
                ..
            } => (left_input_info_fp, Some(right_input_info_fp)),
            Self::AggregateToKV {
                matches_input_info_fp,
                groups_input_info_fp,
                ..
            } => (matches_input_info_fp, groups_input_info_fp.as_mut()),
        };
        std::iter::once(left).chain(right)
    }

    /// Update whether the output is row-based.
    pub(crate) fn update_row_output(&mut self, is_row_output: bool) {
        match self {
            Self::KVToKV {
                is_row_output: row_out,
                ..
            }
            | Self::JoinToKV {
                is_row_output: row_out,
                ..
            }
            | Self::AntiJoinToKV {
                is_row_output: row_out,
                ..
            }
            | Self::AggregateToKV {
                is_row_output: row_out,
                ..
            } => {
                *row_out = is_row_output;
            }
        }
    }

    /// Update the hierarchical output name.
    ///
    /// Used by the fuse phase when a map transformation is absorbed into its
    /// producer: the producer now semantically emits what the fused map used
    /// to emit, so its `output_name` must reflect that.
    pub(crate) fn update_output_name(&mut self, new_output_name: String) {
        match self {
            Self::KVToKV { output_name, .. }
            | Self::JoinToKV { output_name, .. }
            | Self::AntiJoinToKV { output_name, .. }
            | Self::AggregateToKV { output_name, .. } => {
                *output_name = new_output_name;
            }
        }
    }

    /// Sets the output layout. The output fingerprint hashes it and is
    /// stale until [`Self::refresh_output_fp`] runs.
    pub(crate) fn update_output_key_value_layout(&mut self, new_output_kv_layout: KeyValueLayout) {
        match self {
            Self::KVToKV {
                output_kv_layout, ..
            }
            | Self::JoinToKV {
                output_kv_layout, ..
            }
            | Self::AntiJoinToKV {
                output_kv_layout, ..
            }
            | Self::AggregateToKV {
                output_kv_layout, ..
            } => {
                *output_kv_layout = new_output_kv_layout;
            }
        }
    }

    /// Refactor the output key/value layout by splitting at a given key offset.
    ///
    /// Necessary when the actual key/value split is known, e.g., after downstream
    /// join operators determine the key-value layout.
    pub(crate) fn refactor_output_key_value_layout(
        &mut self,
        real_key_indices: &[usize],
        real_value_indices: &[usize],
    ) {
        match self {
            Self::KVToKV {
                output_kv_layout,
                output_info_fp,
                ..
            }
            | Self::JoinToKV {
                output_kv_layout,
                output_info_fp,
                ..
            }
            | Self::AntiJoinToKV {
                output_kv_layout,
                output_info_fp,
                ..
            }
            | Self::AggregateToKV {
                output_kv_layout,
                output_info_fp,
                ..
            } => {
                let all_positions: Vec<ArithmeticPos> = output_kv_layout
                    .key()
                    .iter()
                    .chain(output_kv_layout.value().iter())
                    .cloned()
                    .collect();

                let remap = |indices: &[usize]| -> Vec<ArithmeticPos> {
                    indices
                        .iter()
                        .map(|idx| {
                            all_positions.get(*idx).cloned().unwrap_or_else(|| {
                                panic!(
                                    "Planner error: 0x{:016x} output layout index {} out of bounds (len {})",
                                    output_info_fp,
                                    idx,
                                    all_positions.len()
                                )
                            })
                        })
                        .collect()
                };

                *output_kv_layout =
                    KeyValueLayout::new(remap(real_key_indices), remap(real_value_indices));
            }
        }
    }

    /// Update comparison expressions for transformations that support them.
    ///
    /// Comparison expressions should be added incrementally.
    pub(crate) fn update_comparisons(
        &mut self,
        new_compare_exprs: Vec<ComparisonExprPos>,
    ) -> Result<(), PlanError> {
        match self {
            Self::KVToKV { predicates, .. } => {
                predicates.compare_exprs.extend(new_compare_exprs);
                Ok(())
            }
            Self::JoinToKV { predicates, .. } | Self::AggregateToKV { predicates, .. } => {
                predicates.compare_exprs.extend(new_compare_exprs);
                Ok(())
            }
            Self::AntiJoinToKV { .. } => Err(PlanError::internal(
                "update_comparisons: AntiJoinToKV has no comparisons to update",
            )),
        }
    }

    /// Update constant equality constraints, avoiding duplicates.
    pub(crate) fn update_const_eq_and_var_eq_constraints(
        &mut self,
        const_eq: Vec<(AtomArgumentSignature, Constant)>,
        var_eq: Vec<(AtomArgumentSignature, AtomArgumentSignature)>,
    ) -> Result<(), PlanError> {
        match self {
            Self::KVToKV { predicates, .. } => {
                predicates.const_eq.extend(const_eq);
                predicates.var_eq.extend(var_eq);
                Ok(())
            }
            Self::JoinToKV { .. } | Self::AntiJoinToKV { .. } | Self::AggregateToKV { .. } => {
                Err(PlanError::internal(
                    "update_const_eq_and_var_eq_constraints: only applicable to unary (KVToKV) transformations",
                ))
            }
        }
    }

    /// Makes this map read its input as rows: the input's key positions
    /// move to the front of its values. The output fingerprint hashes the
    /// input layout and is stale until [`Self::refresh_output_fp`] runs.
    ///
    /// # Errors
    ///
    /// Returns an internal error for a join, an antijoin, or an aggregate,
    /// which read their inputs arranged.
    pub(crate) fn read_input_as_rows(&mut self) -> Result<(), PlanError> {
        match self {
            Self::KVToKV {
                is_row_input,
                input_kv_layout,
                ..
            } => {
                let positions = input_kv_layout
                    .key()
                    .iter()
                    .chain(input_kv_layout.value())
                    .cloned()
                    .collect();
                *input_kv_layout = KeyValueLayout::new(Vec::new(), positions);
                *is_row_input = true;
                Ok(())
            }
            Self::JoinToKV { .. } | Self::AntiJoinToKV { .. } | Self::AggregateToKV { .. } => {
                Err(PlanError::internal(format!(
                    "read_input_as_rows: {} reads its inputs arranged",
                    self.output_name()
                )))
            }
        }
    }

    /// Recomputes the output fingerprint by [`step_fingerprint`], the one
    /// recipe a step is named by before and after it is materialized. The
    /// fingerprint is stale exactly when the operation, an input
    /// fingerprint, a layout, or the flow changed since the last call.
    pub(crate) fn refresh_output_fp(&mut self) {
        let fingerprint = self.content_fingerprint();
        match self {
            Self::KVToKV { output_info_fp, .. }
            | Self::JoinToKV { output_info_fp, .. }
            | Self::AntiJoinToKV { output_info_fp, .. }
            | Self::AggregateToKV { output_info_fp, .. } => *output_info_fp = fingerprint,
        }
    }
}

impl TransformationInfo {
    /// Returns `true` if the output fingerprint is stale: a field it
    /// hashes changed since [`Self::refresh_output_fp`] last ran.
    #[must_use]
    pub(crate) fn has_stale_output_fp(&self) -> bool {
        self.output_info_fp() != self.content_fingerprint()
    }

    /// The fingerprint of this info as it stands (see
    /// [`step_fingerprint`]).
    fn content_fingerprint(&self) -> u64 {
        let (left_fp, right_fp) = self.input_info_fp();
        let (left_layout, right_layout) = self.input_kv_layout();
        let inputs: Vec<(u64, &KeyValueLayout)> = std::iter::once((left_fp, left_layout))
            .chain(right_fp.zip(right_layout))
            .collect();
        step_fingerprint(
            self.operation(),
            &inputs,
            &self.flow(),
            self.output_kv_layout(),
        )
    }

    /// The operation of the [`crate::planner::Transformation`] this info
    /// materializes as.
    pub(crate) fn operation(&self) -> Operation {
        match self {
            Self::KVToKV { is_row_input, .. } => match (is_row_input, self.is_row_output()) {
                (true, true) => Operation::RowToRow,
                (true, false) => Operation::RowToKv,
                (false, true) => Operation::KvToRow,
                (false, false) => Operation::KvToKv,
            },
            Self::JoinToKV { .. } => {
                if self.is_row_output() {
                    Operation::JoinToRow
                } else {
                    Operation::JoinToKv
                }
            }
            Self::AntiJoinToKV { .. } => {
                if self.is_row_output() {
                    Operation::AntiJoinToRow
                } else {
                    Operation::AntiJoinToKv
                }
            }
            Self::AggregateToKV { .. } => {
                if self.is_row_output() {
                    Operation::AggregateToRow
                } else {
                    Operation::AggregateToKv
                }
            }
        }
    }
}

impl fmt::Display for TransformationInfo {
    /// Multi-line block form:
    /// ```text
    /// [Join -> KV]
    ///     Left : (reach ⋈[y] arc) [0x....], key:(..), value:(..)
    ///     Right: arc [0x....], key:(..), value:(..)
    ///     Out  : ((reach ⋈[y] arc) ⋈[y] arc) [0x....], key:(..), value:(..), vars:(x, y)
    ///     F    : (if x = 5 and y > 0)
    /// ```
    ///
    /// Each collection is rendered as `<hierarchical-name> [0x<fingerprint>], key:(..), value:(..)`.
    /// The name encodes the full construction path from EDBs (composed by
    /// each phase's constructor); the fingerprint is the disambiguating
    /// identity. `vars` lists the output columns by variable name, with `_`
    /// for a column that holds no variable (see
    /// [`TransformationInfo::output_variables`]). Unlike [`crate::planner::Transformation`], there is no `Flow` line —
    /// the `TransformationFlow` is only materialized when a `Transformation`
    /// is built from this info. The `F` line is omitted when no predicates
    /// apply.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let vars = self
            .output_variables()
            .iter()
            .map(|name| name.map_or_else(|| "_".to_string(), ToString::to_string))
            .collect::<Vec<_>>()
            .join(", ");

        writeln!(f, "{}", self.operation())?;
        match self {
            Self::KVToKV {
                input_info_fp,
                input_name,
                output_info_fp,
                output_name,
                input_kv_layout,
                output_kv_layout,
                predicates,
                ..
            } => {
                writeln!(
                    f,
                    "    In   : {} [0x{:016x}], {}",
                    input_name, input_info_fp, input_kv_layout
                )?;
                write!(
                    f,
                    "    Out  : {} [0x{:016x}], {}",
                    output_name, output_info_fp, output_kv_layout
                )?;
                writeln!(f, ", vars:({vars})")?;
                if !predicates.is_empty() {
                    writeln!(f, "    F    : (if {})", predicates)?;
                }
            }
            Self::JoinToKV {
                left_input_info_fp,
                left_input_name,
                right_input_info_fp,
                right_input_name,
                output_info_fp,
                output_name,
                left_input_kv_layout,
                right_input_kv_layout,
                output_kv_layout,
                predicates,
                ..
            } => {
                writeln!(
                    f,
                    "    Left : {} [0x{:016x}], {}",
                    left_input_name, left_input_info_fp, left_input_kv_layout
                )?;
                writeln!(
                    f,
                    "    Right: {} [0x{:016x}], {}",
                    right_input_name, right_input_info_fp, right_input_kv_layout
                )?;
                write!(
                    f,
                    "    Out  : {} [0x{:016x}], {}",
                    output_name, output_info_fp, output_kv_layout
                )?;
                writeln!(f, ", vars:({vars})")?;
                if !predicates.is_empty() {
                    writeln!(f, "    F    : (if {})", predicates)?;
                }
            }
            Self::AntiJoinToKV {
                left_input_info_fp,
                left_input_name,
                right_input_info_fp,
                right_input_name,
                output_info_fp,
                output_name,
                left_input_kv_layout,
                right_input_kv_layout,
                output_kv_layout,
                ..
            } => {
                writeln!(
                    f,
                    "    Left : {} [0x{:016x}], {}",
                    left_input_name, left_input_info_fp, left_input_kv_layout
                )?;
                writeln!(
                    f,
                    "    Right: {} [0x{:016x}], {}",
                    right_input_name, right_input_info_fp, right_input_kv_layout
                )?;
                write!(
                    f,
                    "    Out  : {} [0x{:016x}], {}",
                    output_name, output_info_fp, output_kv_layout
                )?;
                writeln!(f, ", vars:({vars})")?;
            }
            Self::AggregateToKV {
                matches_input_info_fp,
                matches_input_name,
                groups_input_info_fp,
                groups_input_name,
                groups_input_kv_layout,
                output_info_fp,
                output_name,
                matches_input_kv_layout,
                output_kv_layout,
                operator,
                target,
                ty,
                predicates,
                ..
            } => {
                writeln!(
                    f,
                    "    Match: {} [0x{:016x}], {}",
                    matches_input_name, matches_input_info_fp, matches_input_kv_layout
                )?;
                if let (Some(name), Some(fp), Some(layout)) = (
                    groups_input_name,
                    groups_input_info_fp,
                    groups_input_kv_layout,
                ) {
                    writeln!(f, "    Group: {name} [0x{fp:016x}], {layout}")?;
                }
                write!(
                    f,
                    "    Out  : {} [0x{:016x}], {}",
                    output_name, output_info_fp, output_kv_layout
                )?;
                writeln!(f, ", vars:({vars})")?;
                match target {
                    Some(target) => writeln!(f, "    Agg  : {operator} {target} as {ty}")?,
                    None => writeln!(f, "    Agg  : {operator} as {ty}")?,
                }
                if !predicates.is_empty() {
                    writeln!(f, "    F    : (if {})", predicates)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::ArithmeticOperator;

    use super::*;
    use crate::catalog::AtomSignature;
    use crate::catalog::FactorPos;

    /// Column `id` of the first atom, alone.
    fn column(id: usize) -> ArithmeticPos {
        ArithmeticPos::from_var_signature(AtomArgumentSignature::new(
            AtomSignature::new(true, 0),
            id,
        ))
    }

    /// `left + right`, each a column of the first atom.
    fn sum_of_columns(left: usize, right: usize) -> ArithmeticPos {
        let var = |id| FactorPos::Var(AtomArgumentSignature::new(AtomSignature::new(true, 0), id));
        ArithmeticPos::new(var(left), vec![(ArithmeticOperator::Plus, var(right))])
    }

    /// A layout over a producer's output reads what the producer reads: a
    /// plain column is the producer's position whole, computed or not,
    /// and a computed position takes the producer's for each column.
    #[test]
    fn a_layout_is_rebuilt_over_what_its_producer_outputs() {
        // Columns of the producer's output: 0 is `0.7`, 1 is `0.8`, and 2
        // is `0.4 + 0.5`.
        let producer = KeyValueLayout::new(vec![column(7)], vec![column(8), sum_of_columns(4, 5)]);
        let layout = KeyValueLayout::new(vec![column(2)], vec![sum_of_columns(1, 0), column(0)]);
        assert_eq!(
            layout.rebuilt_over(&producer).unwrap().to_string(),
            "key:(0.4 + 0.5), value:(0.8 + 0.7, 0.7)"
        );
    }

    #[test]
    fn a_layout_that_reads_a_column_its_producer_lacks_is_an_internal_error() {
        let producer = KeyValueLayout::new(vec![column(7)], Vec::new());
        let layout = KeyValueLayout::new(Vec::new(), vec![column(1)]);
        assert_eq!(
            layout.rebuilt_over(&producer).unwrap_err().to_string(),
            "internal compiler error at stage `planner`: layout `key:(), value:(0.1)` reads \
             column 1 of a producer that outputs `key:(0.7), value:()`"
        );
    }
}
