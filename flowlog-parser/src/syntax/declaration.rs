//! Schema-layer declarations parsed from `.dl` source.
//!
//! - [`Attribute`]: one `name: type` relation column, and the
//!   [`Semilattice`] merge of a semilattice column.
//! - [`Relation`]: a relation `.decl` with its attributes and I/O config.
//! - [`Mutability`]: the `static` / `mutable` keyword on a `.decl`.
//! - [`ExternFn`]: an `.extern fn` signature.
//! - [`ExternSemilattice`]: an `.extern semilattice` declaration.
//! - [`InputDirective`] / [`OutputDirective`] / [`PrintSizeDirective`]:
//!   `.input` / `.output` / `.printsize`, each folded into its `Relation`
//!   as an [`InputSource`] / [`OutputSink`].
//! - `comp`: `.comp` / `.init` / `.override` as written, expanded and
//!   discarded before typechecking.
//! - `type_decl`: a `.type` declaration as written.

mod attribute;
mod comp;
mod directive;
mod extern_fn;
mod extern_semilattice;
mod relation;
mod type_decl;

pub use attribute::Attribute;
pub use attribute::Semilattice;
pub(crate) use comp::CompDecl;
pub(crate) use comp::InitDecl;
pub(crate) use comp::OverrideDecl;
pub(crate) use directive::InputDirective;
pub use directive::InputSource;
pub use directive::OrderKey;
pub(crate) use directive::OutputDirective;
pub use directive::OutputSink;
pub(crate) use directive::PrintSizeDirective;
pub use extern_fn::ExternFn;
pub use extern_semilattice::ExternSemilattice;
pub use relation::Mutability;
pub use relation::Relation;
pub(crate) use type_decl::AdtVariant;
pub(crate) use type_decl::TypeDecl;
pub(crate) use type_decl::TypeDeclKind;
