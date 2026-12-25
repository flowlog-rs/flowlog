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

#[cfg(test)]
mod tests {
    use codespan_reporting::diagnostic::LabelStyle;

    use super::*;

    /// Each label of `warning`, as its style, byte range, and message.
    fn labels_of(warning: &PlanWarning) -> Vec<(LabelStyle, std::ops::Range<usize>, String)> {
        let labels = warning.to_diagnostic().labels;
        labels
            .into_iter()
            .map(|label| (label.style, label.range, label.message))
            .collect()
    }

    /// A rule negating its own head is one place, so it gets one label,
    /// not the same span twice.
    #[test]
    fn self_negation_labels_the_rule_once() {
        let rule = Span::new(FileId::new(0), 0, 30);
        let warning = PlanWarning::NegationInRecursion {
            negating: rule,
            negated: rule,
        };
        assert_eq!(
            labels_of(&warning),
            [(
                LabelStyle::Primary,
                0..30,
                "negates its own head".to_string()
            )]
        );
    }

    #[test]
    fn negation_between_two_rules_labels_the_negating_rule_first() {
        let file = FileId::new(0);
        let warning = PlanWarning::NegationInRecursion {
            negating: Span::new(file, 40, 70),
            negated: Span::new(file, 0, 30),
        };
        assert_eq!(
            labels_of(&warning),
            [
                (
                    LabelStyle::Primary,
                    40..70,
                    "negates a relation of its own recursion".to_string()
                ),
                (
                    LabelStyle::Secondary,
                    0..30,
                    "derived here, in the same recursion".to_string()
                ),
            ]
        );
    }

    #[test]
    fn negation_in_recursion_says_why_it_may_not_converge() {
        let rule = Span::new(FileId::new(0), 0, 30);
        let diagnostic = PlanWarning::NegationInRecursion {
            negating: rule,
            negated: rule,
        }
        .to_diagnostic();
        assert_eq!(
            diagnostic.message,
            "negation inside a recursion: its fixpoint may never converge"
        );
        assert_eq!(
            diagnostic.notes,
            [
                "negation is not monotone: a row one round derives can retract a row of an \
              earlier round"
            ]
        );
    }
}
