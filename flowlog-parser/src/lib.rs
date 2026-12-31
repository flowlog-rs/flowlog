//! FlowLog Parser Library
//!
//! A parser for FlowLog, an efficient, scalable, and extensible Datalog
//! language engine. The crate is laid out as the compilation story:
//!
//! - `types`: the type vocabulary ([`DataType`], the registry).
//! - `syntax`: what the user wrote; grammar, string decoding, and the
//!   AST node layers (`ast`, `declaration`).
//! - `pipeline`: what happens to it; the stages from source text to a
//!   checked, optimized [`Program`], in execution order.
//! - `program`: what comes out; the [`Program`] container.
//!
//! [`parse_file`] runs the whole pipeline over a file and [`parse_str`]
//! over text held in memory; [`check_program`], [`fold_constants`], and
//! [`prune`] expose the individual stages.

mod error;
mod pipeline;
mod program;
mod syntax;
mod types;
mod warning;

#[cfg(any(test, feature = "_test-harness"))]
pub mod test_harness;

// The node layers keep their crate-root spelling (`crate::ast::...`)
// while living under `syntax/`; the alias saves every consumer from
// carrying the extra path segment.
// Public API: the parsed AST.
pub use ast::AggregateExpr;
pub use ast::AggregationOperator;
pub use ast::Arithmetic;
pub use ast::ArithmeticOperator;
pub use ast::Atom;
pub use ast::AtomArg;
pub use ast::BuiltinCall;
pub use ast::BuiltinOperator;
pub use ast::Cast;
pub use ast::ComparisonExpr;
pub use ast::ComparisonOperator;
pub use ast::Constant;
pub use ast::Factor;
pub use ast::FlowLogRule;
pub use ast::FnCall;
pub use ast::Head;
pub use ast::HeadArg;
pub use ast::Predicate;
pub use ast::Variable;
pub use ast::VariantExpr;
pub use ast::VariantPart;
pub use ast::VariantRead;
pub use declaration::Attribute;
pub use declaration::ExternFn;
pub use declaration::ExternSemilattice;
pub use declaration::InputSource;
pub use declaration::Mutability;
pub use declaration::OrderKey;
pub use declaration::OutputSink;
pub use declaration::Relation;
pub use declaration::Semilattice;
pub use error::DirectiveKind;
pub use error::ParseError;
pub use error::UnsafePredicateKind;
pub use pipeline::fold::fold_constants;
pub use pipeline::parse_file;
pub use pipeline::parse_str;
pub use pipeline::prune::prune;
pub use pipeline::typecheck::check_program;
pub use program::InlineFact;
pub use program::Program;
pub(crate) use syntax::ast;
pub(crate) use syntax::declaration;
// The pest bridge is crate-internal: downstream crates consume the AST,
// never raw pairs.
pub(crate) use syntax::grammar::FlowLogParser;
pub(crate) use syntax::grammar::Rule;
pub(crate) use syntax::grammar::decode_string;
pub(crate) use syntax::grammar::span_of;
pub(crate) use syntax::item::Item;
pub(crate) use syntax::lexeme::Lexeme;
pub(crate) use syntax::node::Node;
pub use types::AdtType;
pub use types::DataType;
pub(crate) use types::TypeId;
pub(crate) use types::TypeRegistry;
pub use types::Variant;
pub use warning::ParseWarning;
pub use warning::PrunedRelation;
