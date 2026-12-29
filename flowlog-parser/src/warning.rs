//! Parse warnings: what a program that parses may still not mean.
//!
//! A [`ParseWarning`] does not stop the pipeline. The stage that finds one
//! records it on the [`Program`](crate::Program), and whoever asked for the
//! program decides how to show it.

use std::path::PathBuf;

use codespan_reporting::diagnostic::Diagnostic as CsDiagnostic;
use flowlog_common::Diagnostic;
use flowlog_common::FileId;
use flowlog_common::Span;
use flowlog_common::labels;
use thiserror::Error;

/// A relation that pruning dropped, as its `.decl` spells and places it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrunedRelation {
    pub name: String,
    pub span: Span,
}

/// Warnings raised while parsing a FlowLog program.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ParseWarning {
    /// Pruning dropped `.output` or `.printsize` relations that no rule,
    /// fact, or `.input` fills.
    #[error("pruned outputs that are always empty")]
    EmptyOutputs { relations: Vec<PrunedRelation> },

    /// Pruning dropped relations and rules that no output needs.
    #[error("pruned dead components")]
    DeadComponents {
        relations: Vec<PrunedRelation>,
        rules: Vec<Span>,
    },

    /// An `.include` named a file already included, and was skipped.
    #[error("`{}` is already included; this `.include` is skipped", path.display())]
    DuplicateInclude { span: Span, path: PathBuf },
}

impl Diagnostic for ParseWarning {
    fn to_diagnostic(&self) -> CsDiagnostic<FileId> {
        let base = CsDiagnostic::warning().with_message(self.to_string());
        match self {
            ParseWarning::EmptyOutputs { relations } => {
                let empty = relations.iter().flat_map(|relation| {
                    labels(
                        relation.span,
                        format!("no rule, fact, or input fills `{}`", relation.name),
                    )
                });
                base.with_labels(empty.collect())
            }

            ParseWarning::DeadComponents { relations, rules } => {
                let relations = relations.iter().flat_map(|relation| {
                    labels(
                        relation.span,
                        format!("no output needs `{}`", relation.name),
                    )
                });
                let rules = rules
                    .iter()
                    .flat_map(|&span| labels(span, "no output needs this rule"));
                base.with_labels(relations.chain(rules).collect())
            }

            ParseWarning::DuplicateInclude { span, .. } => {
                base.with_labels(labels(*span, "included again here"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use codespan_reporting::diagnostic::Label;

    use super::*;

    fn pruned(name: &str, span: Span) -> PrunedRelation {
        PrunedRelation {
            name: name.to_string(),
            span,
        }
    }

    /// Each label of `warning`, as its byte range and message.
    fn labels_of(warning: &ParseWarning) -> Vec<(std::ops::Range<usize>, String)> {
        let labels: Vec<Label<FileId>> = warning.to_diagnostic().labels;
        labels
            .into_iter()
            .map(|label| (label.range, label.message))
            .collect()
    }

    #[test]
    fn empty_outputs_labels_each_relation_in_order() {
        let file = FileId::new(0);
        let warning = ParseWarning::EmptyOutputs {
            relations: vec![
                pruned("A", Span::new(file, 0, 17)),
                pruned("B", Span::new(file, 18, 35)),
            ],
        };
        assert_eq!(
            warning.to_diagnostic().message,
            "pruned outputs that are always empty"
        );
        assert_eq!(
            labels_of(&warning),
            [
                (0..17, "no rule, fact, or input fills `A`".to_string()),
                (18..35, "no rule, fact, or input fills `B`".to_string()),
            ]
        );
    }

    #[test]
    fn dead_components_labels_relations_before_rules() {
        let file = FileId::new(0);
        let warning = ParseWarning::DeadComponents {
            relations: vec![pruned("Unused", Span::new(file, 40, 62))],
            rules: vec![Span::new(file, 0, 20)],
        };
        assert_eq!(warning.to_diagnostic().message, "pruned dead components");
        assert_eq!(
            labels_of(&warning),
            [
                (40..62, "no output needs `Unused`".to_string()),
                (0..20, "no output needs this rule".to_string()),
            ]
        );
    }

    #[test]
    fn duplicate_include_names_the_file_and_labels_the_directive() {
        let warning = ParseWarning::DuplicateInclude {
            span: Span::new(FileId::new(0), 5, 23),
            path: PathBuf::from("lib.dl"),
        };
        assert_eq!(
            warning.to_diagnostic().message,
            "`lib.dl` is already included; this `.include` is skipped"
        );
        assert_eq!(
            labels_of(&warning),
            [(5..23, "included again here".to_string())]
        );
    }
}
