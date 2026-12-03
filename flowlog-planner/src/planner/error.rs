//! Planner errors: user errors that need the strata or a rule's plan, ICEs,
//! and catalog errors.
//!
//! The parser owns errors within one rule as written; the planner reports
//! those that depend on how rules form recursion or how a rule is planned.
//! Catalog errors pass through the planner unchanged, and invariant
//! violations use [`PlanError::internal`].

use codespan_reporting::diagnostic::Diagnostic as CsDiagnostic;
use flowlog_common::BUG_URL;
use flowlog_common::Diagnostic;
use flowlog_common::FileId;
use flowlog_common::InternalError;
use flowlog_common::MAX_ROW_WIDTH;
use flowlog_common::Span;
use flowlog_common::primary_label;
use flowlog_common::secondary_label;
use flowlog_parser::Mutability;
use thiserror::Error;

use crate::catalog::CatalogError;

#[non_exhaustive]
#[derive(Debug, Error)]
pub(crate) enum PlanError {
    /// An aggregate reads `relation`, which its own recursive stratum
    /// derives, at the atom `read_span` covers. An aggregate over a changing
    /// input has no fixpoint to settle on; only a lattice column may merge
    /// values across recursion.
    #[error("aggregate reads `{relation}`, which its own recursion derives")]
    AggregateInRecursion {
        relation: String,
        read_span: Span,
        rule_span: Span,
    },

    /// A rule reads the lattice value of `relation`, which its own
    /// recursive stratum derives, at the atom `read_span` covers, and uses
    /// it at `use_span` outside a lattice column of its head and outside a
    /// comparison, while it may still improve.
    #[error(
        "lattice value of `{relation}` is used inside its own recursion, where it may still \
         improve"
    )]
    LatticeValueUseInRecursion {
        relation: String,
        read_span: Span,
        use_span: Span,
        rule_span: Span,
    },

    /// `choice`, a relation with a choice domain declared at
    /// `choice_span`, and `lattice`, a lattice relation declared at
    /// `lattice_span`, feed back into one recursion over append or mutable
    /// input. There the lattice retracts each value it improves on in a
    /// later round, so the choice's candidates no longer only grow from
    /// round to round, and the round no longer finds the choice a batch run
    /// makes.
    #[error(
        "relations `{choice}`, which declares a choice domain, and `{lattice}`, which declares \
         a lattice column, share a recursion over append or mutable input"
    )]
    ChoiceBesideLatticeInChangingRecursion {
        choice: String,
        choice_span: Span,
        lattice: String,
        lattice_span: Span,
    },

    /// The `.output` of `relation`, declared at `span`, has a `limit`, but
    /// `relation` is `mutability`. A limit keeps the first rows of a whole
    /// relation, and after the first epoch an output writes only the rows
    /// that changed, so the first of those say nothing of how the first
    /// rows of `relation` changed.
    #[error(
        "`limit` on relation `{relation}` needs a static relation, but `{relation}` is \
         {mutability}"
    )]
    LimitOnChangingOutput {
        relation: String,
        mutability: Mutability,
        span: Span,
    },

    /// The rule at `rule_span` plans to a collection whose key or value holds
    /// `width` columns, more than a row holds: the rule carries that many
    /// variables from one step of its plan to the next.
    #[error("rule carries {width} columns in one row, more than the {MAX_ROW_WIDTH} a row holds")]
    RowTooWide { width: usize, rule_span: Span },

    /// Catalog errors bubble through the planner unchanged.
    #[error(transparent)]
    Catalog(#[from] CatalogError),

    /// Planner/optimizer invariant violation. Rendered as a "please file a
    /// bug" ICE; optimizer sites share the `"planner"` stage label.
    #[error(transparent)]
    Internal(#[from] InternalError),
}

impl PlanError {
    pub fn internal(detail: impl Into<String>) -> Self {
        Self::Internal(InternalError::new("planner", detail, BUG_URL))
    }
}

impl Diagnostic for PlanError {
    fn to_diagnostic(&self) -> CsDiagnostic<FileId> {
        match self {
            PlanError::AggregateInRecursion {
                relation,
                read_span,
                rule_span,
            } => {
                let labels = [
                    primary_label(*read_span)
                        .map(|l| l.with_message(format!("`{relation}` changes every round"))),
                    secondary_label(*rule_span).map(|l| l.with_message("in this recursive rule")),
                ];
                CsDiagnostic::error()
                    .with_message(self.to_string())
                    .with_labels(labels.into_iter().flatten().collect())
                    .with_notes(vec![
                        "an aggregate may read only relations computed before the recursion; \
                         to keep the least or greatest value per key across the recursion, \
                         declare a lattice column instead: `.decl R(k: T, v: min<U>)`"
                            .into(),
                    ])
            }
            PlanError::LatticeValueUseInRecursion {
                relation,
                read_span,
                use_span,
                rule_span,
            } => {
                let labels = [
                    primary_label(*use_span)
                        .map(|l| l.with_message("uses a value that may still improve")),
                    secondary_label(*read_span).map(|l| {
                        l.with_message(format!("reads the lattice value of `{relation}`"))
                    }),
                    secondary_label(*rule_span).map(|l| l.with_message("in this recursive rule")),
                ];
                CsDiagnostic::error()
                    .with_message(self.to_string())
                    .with_labels(labels.into_iter().flatten().collect())
                    .with_notes(vec![
                        "inside its recursion a lattice value may go only into a lattice column \
                         of the head, declared as in `d: min<T>`, or a comparison; a rule after \
                         the recursion reads the final value and may use it anywhere"
                            .into(),
                    ])
            }
            PlanError::ChoiceBesideLatticeInChangingRecursion {
                choice_span,
                lattice_span,
                ..
            } => {
                let labels = [
                    primary_label(*choice_span).map(|l| l.with_message("declares a choice domain")),
                    secondary_label(*lattice_span)
                        .map(|l| l.with_message("declares a lattice column in the same recursion")),
                ];
                CsDiagnostic::error()
                    .with_message(self.to_string())
                    .with_labels(labels.into_iter().flatten().collect())
                    .with_notes(vec![
                        "a choice may share a recursion with a lattice only over input that \
                         never changes: derive one of them outside the recursion, or from \
                         static input"
                            .into(),
                    ])
            }
            PlanError::LimitOnChangingOutput { relation, span, .. } => {
                let label =
                    primary_label(*span).map(|l| l.with_message("changes after the first epoch"));
                CsDiagnostic::error()
                    .with_message(self.to_string())
                    .with_labels(label.into_iter().collect())
                    .with_notes(vec![format!(
                        "after the first epoch an output writes only the rows that changed, so \
                         a `limit` would keep the first changes, not the first rows of \
                         `{relation}`; drop the `limit`, or derive `{relation}` from static \
                         input only"
                    )])
            }
            PlanError::RowTooWide { width, rule_span } => {
                let label = primary_label(*rule_span).map(|l| {
                    l.with_message(format!("carries {width} variables between two steps"))
                });
                CsDiagnostic::error()
                    .with_message(self.to_string())
                    .with_labels(label.into_iter().collect())
                    .with_notes(vec![
                        "derive part of the body in a rule of its own, so fewer variables travel \
                         together"
                            .into(),
                    ])
            }
            PlanError::Catalog(e) => e.to_diagnostic(),
            PlanError::Internal(ie) => ie.to_diagnostic(),
        }
    }

    fn is_internal(&self) -> bool {
        match self {
            PlanError::AggregateInRecursion { .. }
            | PlanError::LatticeValueUseInRecursion { .. }
            | PlanError::ChoiceBesideLatticeInChangingRecursion { .. }
            | PlanError::LimitOnChangingOutput { .. }
            | PlanError::RowTooWide { .. } => false,
            PlanError::Internal(_) => true,
            PlanError::Catalog(e) => e.is_internal(),
        }
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_common::SourceMap;

    use super::*;

    #[test]
    fn internal_error_is_flagged_internal() {
        assert!(PlanError::internal("broken invariant").is_internal());
    }

    /// An aggregate in a recursive rule is the user's to fix, not an ICE.
    #[test]
    fn aggregate_in_recursion_is_not_internal() {
        let err = PlanError::AggregateInRecursion {
            relation: "R".into(),
            read_span: Span::DUMMY,
            rule_span: Span::DUMMY,
        };
        assert!(!err.is_internal());
    }

    /// The recursive atom the aggregate reads gets the primary label and the
    /// enclosing rule the secondary one.
    #[test]
    fn aggregate_in_recursion_labels_the_read_and_the_rule() {
        let mut sm = SourceMap::new();
        let file = sm.add(
            "test.dl".into(),
            "R(x, c) :- R(x, _), c = count : R(_, _).".into(),
        );
        let err = PlanError::AggregateInRecursion {
            relation: "R".into(),
            read_span: Span::new(file, 32, 39),
            rule_span: Span::new(file, 0, 40),
        };
        let labels = err.to_diagnostic().labels;
        assert_eq!(labels.len(), 2);
        assert_eq!(labels[0].message, "`R` changes every round");
        assert_eq!(labels[1].message, "in this recursive rule");
    }

    /// The use of the lattice value gets the primary label; the atom that
    /// reads it and the enclosing rule get the secondary ones.
    #[test]
    fn lattice_value_use_in_recursion_labels_the_use_the_read_and_the_rule() {
        let mut sm = SourceMap::new();
        let file = sm.add("test.dl".into(), "S(n, d) :- L(n, d), S(n, _).".into());
        let err = PlanError::LatticeValueUseInRecursion {
            relation: "L".into(),
            read_span: Span::new(file, 11, 18),
            use_span: Span::new(file, 0, 7),
            rule_span: Span::new(file, 0, 28),
        };
        assert!(!err.is_internal());
        let labels = err.to_diagnostic().labels;
        assert_eq!(labels.len(), 3);
        assert_eq!(labels[0].message, "uses a value that may still improve");
        assert_eq!(labels[1].message, "reads the lattice value of `L`");
        assert_eq!(labels[2].message, "in this recursive rule");
    }

    /// A rule too wide to plan is the user's to fix, not an ICE, and its
    /// one label is the rule.
    #[test]
    fn row_too_wide_labels_the_rule() {
        let mut sm = SourceMap::new();
        let file = sm.add("test.dl".into(), "O(x) :- R(x).".into());
        let err = PlanError::RowTooWide {
            width: 65,
            rule_span: Span::new(file, 0, 13),
        };
        assert!(!err.is_internal());
        let labels = err.to_diagnostic().labels;
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].message, "carries 65 variables between two steps");
    }

    /// The choice's declaration gets the primary label and the lattice's
    /// the secondary one.
    #[test]
    fn choice_beside_lattice_labels_both_declarations() {
        let mut sm = SourceMap::new();
        let source =
            ".decl C(k: int32, v: int32) choice-domain k\n.decl A(k: int32, v: min<int32>)";
        let file = sm.add("test.dl".into(), source.into());
        let err = PlanError::ChoiceBesideLatticeInChangingRecursion {
            choice: "C".into(),
            choice_span: Span::new(file, 0, 43),
            lattice: "A".into(),
            lattice_span: Span::new(file, 44, 76),
        };
        assert!(!err.is_internal());
        let labels = err.to_diagnostic().labels;
        assert_eq!(labels.len(), 2);
        assert_eq!(labels[0].message, "declares a choice domain");
        assert_eq!(
            labels[1].message,
            "declares a lattice column in the same recursion"
        );
    }

    /// A `limit` on a changing output is the user's to fix, not an ICE, and
    /// its one label is the relation's declaration.
    #[test]
    fn limit_on_changing_output_labels_the_declaration() {
        let mut sm = SourceMap::new();
        let file = sm.add("test.dl".into(), ".decl Best(x: int32)".into());
        let err = PlanError::LimitOnChangingOutput {
            relation: "Best".into(),
            mutability: Mutability::Mutable,
            span: Span::new(file, 0, 20),
        };
        assert!(!err.is_internal());
        let diagnostic = err.to_diagnostic();
        assert_eq!(
            diagnostic.message,
            "`limit` on relation `Best` needs a static relation, but `Best` is mutable"
        );
        assert_eq!(diagnostic.labels.len(), 1);
        assert_eq!(
            diagnostic.labels[0].message,
            "changes after the first epoch"
        );
    }
}
