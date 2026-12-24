//! Planner warnings: what a program that plans may still not mean, when
//! saying so needs the strata.
//!
//! A [`PlanWarning`] does not stop planning. It is recorded on the
//! [`ProgramPlanner`](crate::planner::ProgramPlanner), and whoever asked
//! for the plan decides how to show it.

use codespan_reporting::diagnostic::Diagnostic as CsDiagnostic;
use flowlog_common::Diagnostic;
use flowlog_common::FileId;
use flowlog_common::Span;
use flowlog_common::primary_label;
use flowlog_common::secondary_label;
use thiserror::Error;

/// Warnings raised while planning a FlowLog program.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Error)]
pub enum PlanWarning {
    /// The rule at `negating` negates a relation that the rule at
    /// `negated` derives, and both run in one recursion. The two are the
    /// same rule when a rule negates its own head.
    #[error("negation inside a recursion: its fixpoint may never converge")]
    NegationInRecursion { negating: Span, negated: Span },
}

impl Diagnostic for PlanWarning {
    fn to_diagnostic(&self) -> CsDiagnostic<FileId> {
        let base = CsDiagnostic::warning().with_message(self.to_string());
        match self {
            PlanWarning::NegationInRecursion { negating, negated } => {
                let labels = if negating == negated {
                    vec![primary_label(*negating).map(|l| l.with_message("negates its own head"))]
                } else {
                    vec![
                        primary_label(*negating)
                            .map(|l| l.with_message("negates a relation of its own recursion")),
                        secondary_label(*negated)
                            .map(|l| l.with_message("derived here, in the same recursion")),
                    ]
                };
                base.with_labels(labels.into_iter().flatten().collect())
                    .with_notes(vec![
                        "negation is not monotone: a row one round derives can retract \
                         a row of an earlier round"
                            .to_string(),
                    ])
            }
        }
    }
}
