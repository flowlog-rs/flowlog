mod argument;
mod arithmetic;
mod arity_order;
mod canonical;
mod collection;
mod compare;
mod constraint;
mod error;
mod program_planner;
mod rule_planner;
mod stratum_planner;
mod transformation;

// External API: the planner entry point plus the plan types that
// flowlog-codegen reads.
pub use argument::TransformationArgument;
pub use arithmetic::ArithmeticArgument;
pub use arithmetic::FactorArgument;
pub use arity_order::PartitionPlan;
pub use arity_order::Partitioning;
pub(crate) use canonical::CanonicalForm;
pub use collection::Collection;
pub use compare::ComparisonExprArgument;
pub use constraint::Constraints;
// Intra-crate shortcuts.
pub(crate) use error::PlanError;
pub use program_planner::ProgramPlanner;
pub(crate) use rule_planner::RulePlanner;
pub use stratum_planner::BindingOperation;
pub use stratum_planner::RelationBindingPlan;
pub use stratum_planner::StratumPlanner;
pub(crate) use transformation::KeyValueLayout;
pub use transformation::Transformation;
pub use transformation::TransformationFlow;
pub(crate) use transformation::TransformationInfo;

pub use crate::stratifier::aggregate_mutability;
