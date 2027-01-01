//! Declaration lookups for type checking, gathered once from the program.
//!
//! Checking a rule repeatedly needs a relation's declared column types (to
//! bind and check its variables) and a UDF's signature (to check its call
//! arguments). [`PrimitiveEnv`] holds both as by-name maps built up front, so
//! no checker re-walks the program's declarations. [`SubtypeEnv`] holds the
//! column types and the UDF declarations the subtype pass reads, which keep
//! the names the primitive types erase.

use std::collections::HashMap;

use crate::DataType;
use crate::ExternFn;
use crate::Program;
use crate::TypeId;
use crate::TypeRegistry;

/// Relation name -> its declared column primitive types.
pub(crate) type DeclTypes = HashMap<String, Vec<DataType>>;

/// UDF name -> (declared params `(name, type)`, return type).
pub(crate) type UdfSigs = HashMap<String, (Vec<(String, DataType)>, DataType)>;

/// The relation and UDF lookups, keyed by name.
pub(crate) struct PrimitiveEnv {
    pub(crate) decls: DeclTypes,
    pub(crate) udfs: UdfSigs,
}

impl PrimitiveEnv {
    /// Snapshots `program`'s relation column types and UDF signatures into
    /// the lookup maps.
    #[must_use]
    pub(crate) fn from_program(program: &Program) -> Self {
        let decls: DeclTypes = program
            .relations()
            .iter()
            .map(|r| (r.name().to_string(), r.data_type()))
            .collect();
        let udfs: UdfSigs = program
            .udfs()
            .iter()
            .map(|u| {
                (
                    u.name().to_string(),
                    (
                        u.params()
                            .iter()
                            .map(|p| (p.name().to_string(), p.data_type().clone()))
                            .collect(),
                        u.ret_type(),
                    ),
                )
            })
            .collect();
        Self { decls, udfs }
    }
}

/// Relation name -> its declared column types, by [`TypeId`].
pub(crate) type DeclTypeIds = HashMap<String, Vec<TypeId>>;

/// UDF name -> its declaration.
pub(crate) type UdfDecls<'reg> = HashMap<&'reg str, &'reg ExternFn>;

/// Each relation's declared column types and each UDF's declaration, keyed
/// by name, and the registry that relates those types.
pub(crate) struct SubtypeEnv<'reg> {
    pub(crate) decls: DeclTypeIds,
    pub(crate) udfs: UdfDecls<'reg>,
    pub(crate) registry: &'reg TypeRegistry,
}

impl<'reg> SubtypeEnv<'reg> {
    /// Snapshots `program`'s relation column types and UDF declarations
    /// into the lookup maps, beside its type registry.
    #[must_use]
    pub(crate) fn from_program(program: &'reg Program) -> Self {
        let decls: DeclTypeIds = program
            .relations()
            .iter()
            .map(|r| (r.name().to_string(), r.attribute_type_ids()))
            .collect();
        let udfs: UdfDecls = program.udfs().iter().map(|udf| (udf.name(), udf)).collect();
        Self {
            decls,
            udfs,
            registry: &program.type_registry,
        }
    }
}
