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
