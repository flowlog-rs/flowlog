mod argument;
mod arithmetic;
mod canonical;
mod collection;
mod compare;
mod constraint;
mod error;
mod program_planner;
mod rule_planner;
mod stratum_planner;
mod transformation;
mod warning;

// External API: the planner entry point plus the plan types that
// flowlog-codegen reads.
pub use argument::TransformationArgument;
pub use arithmetic::ArithmeticArgument;
pub use arithmetic::FactorArgument;
pub(crate) use canonical::CanonicalForm;
pub use collection::Collection;
pub use compare::ComparisonExprArgument;
pub use constraint::Constraints;
// Intra-crate shortcuts.
pub(crate) use error::PlanError;
pub use program_planner::ProgramPlanner;
pub use rule_planner::End;
pub use rule_planner::Range;
pub(crate) use rule_planner::RulePlanner;
pub use rule_planner::Side;
pub use stratum_planner::AttachedColumn;
pub use stratum_planner::Attachment;
pub use stratum_planner::LeafColumn;
pub use stratum_planner::LeafJoin;
pub use stratum_planner::RelationBinding;
pub use stratum_planner::StratumPlanner;
pub(crate) use transformation::KeyValueLayout;
pub use transformation::Operation;
pub use transformation::Transformation;
pub use transformation::TransformationFlow;
pub(crate) use transformation::TransformationInfo;
pub use warning::PlanWarning;

pub use crate::stratifier::aggregate_mutability;
