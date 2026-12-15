//! Data types: the registry of each collection's key and value types, and
//! their Rust type tokens.
//!
//! Type checking happens earlier, in flowlog-parser's typecheck pass. This
//! module seeds each relation's types from its `.decl`, carries them through
//! the planner's transformations to every intermediate fingerprint, and
//! lowers them to Rust row types in two shapes: the internal one the
//! dataflow holds and the one users see.

use flowlog_parser::DataType;
use flowlog_planner::planner::ArithmeticArgument;
use flowlog_planner::planner::FactorArgument;
use flowlog_planner::planner::ProgramPlanner;
use flowlog_planner::planner::RelationBinding;
use flowlog_planner::planner::TransformationArgument;
use flowlog_planner::planner::TransformationFlow;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::format_ident;
use quote::quote;

use crate::Codegen;
use crate::CodegenError;
use crate::adt::adt_type_tokens;
use crate::io::relation::loaded_types;

/// `(key_types, value_types)`: a relation's shape in key++value form.
pub(crate) type KvTypes = (Vec<DataType>, Vec<DataType>);

// =============================================================================
// Fingerprint -> KvTypes registry
// =============================================================================

impl Codegen {
    /// Seeds the registry with every declared relation's types.
    pub(crate) fn seed_global_types(&mut self) {
        self.global_fp_to_type = self
            .program
            .relations()
            .iter()
            .map(|rel| (rel.fingerprint(), (Vec::new(), rel.data_type())))
            .collect();
    }

    /// Records every input, under the fingerprint it is loaded as, with
    /// the types of the row `program_planner` loads it as: over the
    /// declared ones [`Self::seed_global_types`] gave it when it is loaded
    /// as all of its relation. Requires the incomplete bindings seeded.
    ///
    /// # Errors
    ///
    /// Returns an internal error for an input layout that is not a
    /// reordering of the declared row (see [`loaded_types`]).
    pub(crate) fn seed_input_types(
        &mut self,
        program_planner: &ProgramPlanner,
    ) -> Result<(), CodegenError> {
        for relation in self.program.edbs() {
            let layout = program_planner.input_layout(relation.fingerprint());
            let types = loaded_types(relation, layout)?;
            let loaded = self.loaded_fingerprint(relation.fingerprint());
            self.global_fp_to_type.insert(loaded, (Vec::new(), types));
        }
        Ok(())
    }

    /// Registers the binding's physical collapse row type in its stored
    /// column order.
    ///
    /// # Errors
    ///
    /// Returns an internal error if the binding has no relation declaration
    /// or its collapse does not hold each declared column once as a row.
    pub(crate) fn record_collapse_type(
        &mut self,
        binding: &RelationBinding,
    ) -> Result<(), CodegenError> {
        let relation = self.bound_relation(binding.output().fingerprint());
        let collapse = binding.collapse();
        let declaration = self
            .program
            .relation_by_fingerprint(relation)
            .ok_or_else(|| {
                CodegenError::internal(format!(
                    "collapse 0x{:016x} has no declaration for relation 0x{relation:016x}",
                    collapse.fingerprint(),
                ))
            })?;
        let layout = collapse
            .relation_layout(declaration.arity())
            .filter(|_| collapse.arity().0 == 0)
            .ok_or_else(|| {
                CodegenError::internal(format!(
                    "collapse 0x{:016x} does not hold each column of relation `{}` exactly \
                     once as a row",
                    collapse.fingerprint(),
                    declaration.raw_name(),
                ))
            })?;
        let types = loaded_types(declaration, Some(&layout))?;
        self.global_fp_to_type
            .insert(collapse.fingerprint(), (Vec::new(), types));
        Ok(())
    }

    /// Returns the key and value types recorded for `fingerprint`, or an
    /// internal error when none are: every collection codegen reads was
    /// recorded when it was built.
    pub(crate) fn find_global_type(&self, fingerprint: u64) -> Result<&KvTypes, CodegenError> {
        self.global_fp_to_type.get(&fingerprint).ok_or_else(|| {
            CodegenError::internal(format!(
                "input type missing for fingerprint 0x{fingerprint:016x}"
            ))
        })
    }

    /// Records the key and value types `flow` produces from its inputs
    /// under `output_fingerprint`, the collection's own identity: any
    /// transformation may read it, a shared one included. An aggregate's
    /// answer has the aggregate's own type; any other column is typed by
    /// its expression. Relations are seeded from their `.decl`; a binding
    /// that maps its collapsed rows into its relation registers the
    /// relation here where it leaves its stratum.
    pub(crate) fn record_output_type(
        &mut self,
        left_fingerprint: u64,
        right_fingerprint: Option<u64>,
        output_fingerprint: u64,
        flow: &TransformationFlow,
    ) -> Result<(), CodegenError> {
        let (left_keys, left_vals) = self.find_global_type(left_fingerprint)?.clone();
        // An aggregate's output reads the answer row: the matches input's
        // key, then the answer in the aggregate's own type.
        if let TransformationFlow::Aggregate { ty, key, value, .. } = flow {
            let answer_row = (left_keys, vec![ty.clone()]);
            let resolve = |expr: &ArithmeticArgument| self.infer_expr_type(expr, &answer_row, None);
            let keys = key.iter().map(&resolve).collect::<Result<_, _>>()?;
            let vals = value.iter().map(&resolve).collect::<Result<_, _>>()?;
            self.global_fp_to_type
                .insert(output_fingerprint, (keys, vals));
            return Ok(());
        }
        let left = (left_keys, left_vals);
        let right = right_fingerprint
            .map(|rf| self.find_global_type(rf))
            .transpose()?
            .cloned();
        let resolve = |expr: &ArithmeticArgument| self.infer_expr_type(expr, &left, right.as_ref());
        let keys = flow.key().iter().map(&resolve).collect::<Result<_, _>>()?;
        let vals = flow
            .value()
            .iter()
            .map(&resolve)
            .collect::<Result<_, _>>()?;
        self.global_fp_to_type
            .insert(output_fingerprint, (keys, vals));
        Ok(())
    }

    /// Returns an expression's type, which is its first factor's: after
    /// typecheck every factor has a concrete type, and an arithmetic
    /// expression's factors all unify to one type.
    pub(crate) fn infer_expr_type(
        &self,
        expr: &ArithmeticArgument,
        left_type: &KvTypes,
        right_type: Option<&KvTypes>,
    ) -> Result<DataType, CodegenError> {
        self.infer_factor_type(expr.init(), left_type, right_type)
    }

    fn infer_factor_type(
        &self,
        factor: &FactorArgument,
        left_type: &KvTypes,
        right_type: Option<&KvTypes>,
    ) -> Result<DataType, CodegenError> {
        match factor {
            FactorArgument::Var(TransformationArgument::KV((is_key, idx))) => {
                slot_type(left_type, *is_key, *idx).cloned()
            }
            FactorArgument::Var(TransformationArgument::Jn((is_left, is_key, idx))) => {
                let base = if *is_left {
                    left_type
                } else {
                    right_type.ok_or_else(|| {
                        CodegenError::internal(
                            "join factor references right input but no right type is bound",
                        )
                    })?
                };
                slot_type(base, *is_key, *idx).cloned()
            }
            FactorArgument::Const(c) => c.data_type().ok_or_else(|| {
                CodegenError::internal(format!(
                    "polymorphic const {c:?} reached codegen; typechecker should have pinned it"
                ))
            }),
            FactorArgument::FnCall { name, .. } => self
                .program
                .udfs()
                .iter()
                .find(|e| e.name() == name)
                .map(|e| e.ret_type())
                .ok_or_else(|| CodegenError::internal(format!("UDF `{name}` not declared"))),
            FactorArgument::Builtin { op, .. } => Ok(op.ret_type()),
            FactorArgument::Group(a) => self.infer_expr_type(a, left_type, right_type),
            FactorArgument::Tuple { fields } => {
                let dts = fields
                    .iter()
                    .map(|f| self.infer_expr_type(f, left_type, right_type))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(DataType::FixedTuple(dts))
            }
            FactorArgument::TupleProj { tuple, index } => {
                match self.infer_expr_type(tuple, left_type, right_type)? {
                    DataType::FixedTuple(fields) => fields.get(*index).cloned().ok_or_else(|| {
                        CodegenError::internal(format!(
                            "tuple projection index {index} out of bounds (arity {})",
                            fields.len()
                        ))
                    }),
                    other => Err(CodegenError::internal(format!(
                        "tuple projection of a non-tuple type {other:?}"
                    ))),
                }
            }
        }
    }

    /// Returns `true` if every projected column has the type of the input
    /// row's column at its position in `input_type`: the output then has
    /// the input's Rust row type, the type precondition for an in-place
    /// rewrite.
    pub(crate) fn row_projection_preserves_type(
        &self,
        args: &[ArithmeticArgument],
        input_type: &KvTypes,
    ) -> Result<bool, CodegenError> {
        let (_, row_types) = input_type;
        if args.len() != row_types.len() {
            return Ok(false);
        }
        for (arg, expected) in args.iter().zip(row_types) {
            if self.infer_expr_type(arg, input_type, None)? != *expected {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Returns the type of slot `idx` of `types`' keys (`is_key`) or values, or
/// an internal error when no such slot exists.
pub(crate) fn slot_type(
    types: &KvTypes,
    is_key: bool,
    idx: usize,
) -> Result<&DataType, CodegenError> {
    let (keys, values) = types;
    let slots = if is_key { keys } else { values };
    slots.get(idx).ok_or_else(|| {
        CodegenError::internal(format!(
            "slot out of bounds: is_key={is_key}, idx={idx}, shape=({}, {})",
            keys.len(),
            values.len()
        ))
    })
}

// =============================================================================
// DataType -> Rust type tokens
// =============================================================================

/// Returns the internal row type the dataflow holds, each column lowered
/// by `internal_column_tokens`.
///
/// # Panics
///
/// Panics on an unpinned literal type; see `user_column_tokens`.
pub(crate) fn internal_tuple_tokens(input_types: &[DataType], strings: Strings) -> TokenStream {
    row_type_tokens(
        input_types
            .iter()
            .map(|dt| internal_column_tokens(dt, strings)),
    )
}

/// Returns the internal type of one row of a collection typed `types`, in
/// the shape the dataflow carries it: the values' tuple when it has no
/// key, the keys' tuple when it has no value, and otherwise
/// `(keys, values)`.
pub(crate) fn internal_kv_tokens(types: &KvTypes, strings: Strings) -> TokenStream {
    let (keys, values) = types;
    match (keys.is_empty(), values.is_empty()) {
        (true, _) => internal_tuple_tokens(values, strings),
        (false, true) => internal_tuple_tokens(keys, strings),
        (false, false) => {
            let keys = internal_tuple_tokens(keys, strings);
            let values = internal_tuple_tokens(values, strings);
            quote! { (#keys, #values) }
        }
    }
}

/// Returns the row type users see, each column lowered by
/// `user_column_tokens`; the engine converts on insert and drain.
///
/// # Panics
///
/// Panics on an unpinned literal type; see `user_column_tokens`.
pub fn user_tuple_tokens(input_types: &[DataType]) -> TokenStream {
    row_type_tokens(input_types.iter().map(user_column_tokens))
}

/// Returns a column's user-facing Rust type: its scalar type as declared,
/// whatever the interning, and a tuple column as a nested row.
///
/// # Panics
///
/// Panics on `IntLit`, `FloatLit`, or `VariantLit`: the typechecker pins
/// every literal before codegen.
pub(crate) fn user_column_tokens(dt: &DataType) -> TokenStream {
    match dt {
        DataType::Int8 => quote! { i8 },
        DataType::Int16 => quote! { i16 },
        DataType::Int32 => quote! { i32 },
        DataType::Int64 => quote! { i64 },
        DataType::UInt8 => quote! { u8 },
        DataType::UInt16 => quote! { u16 },
        DataType::UInt32 => quote! { u32 },
        DataType::UInt64 => quote! { u64 },
        DataType::Float32 => quote! { f32 },
        DataType::Float64 => quote! { f64 },
        DataType::String => quote! { String },
        DataType::Bool => quote! { bool },
        DataType::FixedTuple(fields) => user_tuple_tokens(fields),
        DataType::IntLit | DataType::FloatLit | DataType::VariantLit => {
            unreachable!("unpinned literal type reached codegen; the typechecker pins all literals")
        }
        DataType::Adt(adt) => adt_type_tokens(adt),
    }
}

/// How an engine holds a string column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Strings {
    /// As a `String`, whose every copy copies its text.
    Owned,
    /// As a `Symbol`: the string's key in the runtime's string pool.
    Interned,
    /// As a `lite::Text`, whose copies share its text. Only a lite engine
    /// shares strings: a dataflow moves rows between workers by
    /// serializing them, which a `Text` does not support.
    Shared,
}

impl Strings {
    /// Returns how an engine holds its strings: interned if `intern` is
    /// set, and otherwise shared in a lite engine and owned in a dataflow.
    #[must_use]
    pub(crate) fn new(intern: bool, lite: bool) -> Self {
        match (intern, lite) {
            (true, _) => Self::Interned,
            (false, true) => Self::Shared,
            (false, false) => Self::Owned,
        }
    }

    /// Returns `true` if a string column holds the string's interned key.
    #[must_use]
    pub(crate) fn interned(self) -> bool {
        self == Self::Interned
    }
}

/// Returns `true` if a column of `data_type` lowers to a `Copy` Rust type
/// (see [`internal_column_tokens`]): a string is the only non-`Copy`
/// lowering, unless it is interned into a `Symbol` key.
pub(crate) fn column_is_copy(data_type: &DataType, strings: Strings) -> bool {
    strings.interned() || !data_type.any_scalar(&|l| matches!(l, DataType::String))
}

/// Returns `true` if every column of `types` is `Copy` ([`column_is_copy`]).
pub(crate) fn row_is_copy(types: &[DataType], strings: Strings) -> bool {
    types.iter().all(|dt| column_is_copy(dt, strings))
}

/// Returns a column's internal Rust type: a float wrapped in `OrderedFloat`
/// so it orders totally, a string as `strings` holds it, and every other
/// scalar as its user-facing type.
///
/// # Panics
///
/// Panics on an unpinned literal type; see [`user_column_tokens`].
pub(crate) fn internal_column_tokens(dt: &DataType, strings: Strings) -> TokenStream {
    match dt {
        DataType::Float32 => quote! { ::flowlog_runtime::ordered_float::OrderedFloat<f32> },
        DataType::Float64 => quote! { ::flowlog_runtime::ordered_float::OrderedFloat<f64> },
        DataType::String => match strings {
            Strings::Owned => quote! { String },
            Strings::Interned => quote! { ::flowlog_runtime::intern::Symbol },
            Strings::Shared => quote! { ::flowlog_runtime::lite::Text },
        },
        DataType::FixedTuple(fields) => internal_tuple_tokens(fields, strings),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Bool
        | DataType::IntLit
        | DataType::FloatLit
        | DataType::VariantLit
        | DataType::Adt(_) => user_column_tokens(dt),
    }
}

/// Returns the least value of a column's internal Rust type
/// ([`internal_column_tokens`]) in that type's order: no value of the
/// column is before it, so a row that holds it is no later than any row
/// that agrees with it on the columns ahead. Returns `None` for a type
/// whose least value is not written here: an algebraic data type, or a
/// tuple holding one.
///
/// # Panics
///
/// Panics on an unpinned literal type; see [`user_column_tokens`].
// TODO: write an algebraic data type's least value once its variants
// have fields, which the least must give too: the first variant the type
// declares, each field at its own least. Until then a join on no key
// that bounds a column beside one is not looked up by range.
#[must_use]
pub(crate) fn least_column_tokens(dt: &DataType, strings: Strings) -> Option<TokenStream> {
    let least = match dt {
        // `OrderedFloat` orders every number after negative infinity, and
        // NaN last.
        DataType::Float32 => {
            quote! { ::flowlog_runtime::ordered_float::OrderedFloat(f32::NEG_INFINITY) }
        }
        DataType::Float64 => {
            quote! { ::flowlog_runtime::ordered_float::OrderedFloat(f64::NEG_INFINITY) }
        }
        DataType::String => match strings {
            Strings::Owned => quote! { String::new() },
            Strings::Interned => quote! { ::flowlog_runtime::intern::Symbol::MIN },
            Strings::Shared => quote! { ::flowlog_runtime::lite::Text::default() },
        },
        DataType::Bool => quote! { false },
        DataType::FixedTuple(fields) => {
            let fields: Option<Vec<TokenStream>> = fields
                .iter()
                .map(|field| least_column_tokens(field, strings))
                .collect();
            row_tokens(fields?)
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            let integer = user_column_tokens(dt);
            quote! { #integer::MIN }
        }
        DataType::Adt(_) => return None,
        DataType::IntLit | DataType::FloatLit | DataType::VariantLit => {
            unreachable!("unpinned literal type reached codegen; the typechecker pins all literals")
        }
    };
    Some(least)
}

/// Returns `cols` as a tuple: `()`, `(T,)`, or `(T1, T2, ...)`. A single
/// column keeps its trailing comma, since `(T)` is a parenthesized `T`, not
/// a 1-tuple.
///
/// For a plain Rust binding of any width. A row the dataflow holds goes
/// through [`row_type_tokens`] and [`row_tokens`] instead, since a tuple
/// past [`WIDEST_TUPLE`] fields implements none of the traits a row needs.
#[must_use]
pub(crate) fn tuple_tokens<I: IntoIterator<Item = TokenStream>>(cols: I) -> TokenStream {
    let tys: Vec<TokenStream> = cols.into_iter().collect();
    match tys.as_slice() {
        [] => quote! { () },
        [t0] => quote! { ( #t0, ) },
        _ => quote! { ( #(#tys),* ) },
    }
}

/// The widest tuple the standard library gives `Ord`, `Hash`, and `Debug`,
/// and so the widest row generated code writes as a tuple. A wider row, up
/// to [`MAX_ROW_WIDTH`](flowlog_common::MAX_ROW_WIDTH), is the runtime's
/// `RowN`.
const WIDEST_TUPLE: usize = 12;

/// Returns the type of a row of `cols`: a tuple as [`tuple_tokens`] writes
/// it up to [`WIDEST_TUPLE`] columns, and past that the runtime's
/// `RowN<T1, T2, ...>` for its width `N`.
#[must_use]
pub(crate) fn row_type_tokens<I: IntoIterator<Item = TokenStream>>(cols: I) -> TokenStream {
    let tys: Vec<TokenStream> = cols.into_iter().collect();
    if tys.len() <= WIDEST_TUPLE {
        return tuple_tokens(tys);
    }
    let row = wide_row_ident(tys.len());
    quote! { ::flowlog_runtime::row::#row<#(#tys),*> }
}

/// Returns a row of `fields`, as an expression or a pattern alike: a tuple
/// as [`tuple_tokens`] writes it up to [`WIDEST_TUPLE`] columns, and past
/// that the runtime's `RowN(f1, f2, ...)` for its width `N`, matching
/// [`row_type_tokens`].
#[must_use]
pub(crate) fn row_tokens<I: IntoIterator<Item = TokenStream>>(fields: I) -> TokenStream {
    let fields: Vec<TokenStream> = fields.into_iter().collect();
    if fields.len() <= WIDEST_TUPLE {
        return tuple_tokens(fields);
    }
    let row = wide_row_ident(fields.len());
    quote! { ::flowlog_runtime::row::#row(#(#fields),*) }
}

/// Returns the name of the runtime's row struct `width` columns wide.
fn wide_row_ident(width: usize) -> Ident {
    format_ident!("Row{width}")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flowlog_common::compute_fp;
    use flowlog_parser::ArithmeticOperator;
    use flowlog_parser::Constant;
    use flowlog_planner::planner::Constraints;
    use flowlog_planner::planner::TransformationArgument::Jn;
    use flowlog_planner::planner::TransformationArgument::KV;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::codegen;

    fn arg(init: FactorArgument) -> ArithmeticArgument {
        ArithmeticArgument {
            init,
            rest: Vec::new(),
        }
    }

    #[test]
    fn a_keyed_collapse_reports_its_relation_and_fingerprint() {
        let mut cg = codegen(
            ".decl Source(x: int32, y: int32)\n.input Source\n\
             .decl Filter(x: int32)\n.input Filter\n\
             .decl Out(x: int32, y: int32)\n.printsize Out\n\
             Out(x, y) :- Source(x, y), Filter(x).",
        );
        let plan = ProgramPlanner::from_program(&cg.program, &mut None).unwrap();
        let stratum = &plan.strata()[0];
        let source = compute_fp("source");
        let collapse = stratum
            .non_recursive_static_transformations()
            .iter()
            .find(|step| {
                step.is_unary() && step.need_arrange() && step.unary_input().fingerprint() == source
            })
            .unwrap()
            .output();
        assert_eq!(
            collapse.relation_layout(2),
            Some(vec![KV((true, 0)), KV((false, 0))]),
        );

        let binding = &stratum.relation_bindings()[&compute_fp("out")];
        let binding = RelationBinding::Dedup {
            input_seed: None,
            input_contributors: Vec::new(),
            collapse: Arc::clone(collapse),
            flow: binding.flow().clone(),
            output: Arc::clone(binding.output()),
        };
        let error = cg.record_collapse_type(&binding).unwrap_err();
        assert!(matches!(error, CodegenError::Internal(_)));
        let fingerprint = collapse.fingerprint();
        assert_eq!(
            error.to_string(),
            format!(
                "internal compiler error at stage `codegen`: collapse 0x{fingerprint:016x} does not \
                 hold each column of relation `Out` exactly once as a row"
            ),
        );
    }

    /// `R`'s base rule and its loop are two strata, so the first binds `R`
    /// in part, under a fingerprint that names no declaration.
    const BOUND_IN_PART: &str = ".decl E(x: int32, y: symbol)\n.input E\n\
                                 .decl R(x: int32, y: symbol)\n.output R\n\
                                 R(x, y) :- E(x, y).\n\
                                 R(x, y) :- R(x, y), E(x, y).\n";

    #[test]
    fn the_collapse_of_an_incomplete_binding_takes_its_relations_declared_types() {
        let mut cg = codegen(BOUND_IN_PART);
        let plan = ProgramPlanner::from_program(&cg.program, &mut None).unwrap();
        let binding = &plan.strata()[0].relation_bindings()[&compute_fp("r")];

        cg.record_collapse_type(binding).unwrap();

        assert_eq!(
            cg.find_global_type(binding.collapse().fingerprint())
                .unwrap(),
            &(Vec::new(), vec![DataType::Int32, DataType::String]),
        );
    }

    /// Without the plan's incomplete bindings recorded, nothing leads from
    /// the binding to `R`'s declaration.
    #[test]
    fn a_binding_that_leads_to_no_declaration_is_an_internal_error() {
        let mut cg = codegen(BOUND_IN_PART);
        let plan = ProgramPlanner::from_program(&cg.program, &mut None).unwrap();
        let binding = &plan.strata()[0].relation_bindings()[&compute_fp("r")];
        cg.incomplete_fp_to_relation.clear();

        let error = cg.record_collapse_type(binding).unwrap_err();
        assert!(matches!(error, CodegenError::Internal(_)));

        let fingerprint = binding.output().fingerprint();
        assert_eq!(
            error.to_string(),
            format!(
                "internal compiler error at stage `codegen`: collapse 0x{fingerprint:016x} has no \
                 declaration for relation 0x{fingerprint:016x}"
            ),
        );
    }

    // --- Type inference ---

    /// Inference reads the left input `(Int64 | String)` and the right input
    /// `(| Bool)`.
    // Cases: factor, type.
    #[rstest]
    #[case::literal(
        FactorArgument::Const(Constant::new(DataType::Int32, "42")),
        DataType::Int32
    )]
    #[case::left_key(FactorArgument::Var(KV((true, 0))), DataType::Int64)]
    #[case::left_value(FactorArgument::Var(KV((false, 0))), DataType::String)]
    #[case::right_value(FactorArgument::Var(Jn((false, false, 0))), DataType::Bool)]
    #[case::tuple(
        FactorArgument::Tuple { fields: vec![arg(FactorArgument::Var(KV((true, 0)))), arg(FactorArgument::Var(Jn((false, false, 0))))] },
        DataType::FixedTuple(vec![DataType::Int64, DataType::Bool])
    )]
    #[case::projection(
        FactorArgument::TupleProj {
            tuple: Box::new(arg(FactorArgument::Tuple { fields: vec![arg(FactorArgument::Var(KV((true, 0)))), arg(FactorArgument::Var(KV((false, 0))))] })),
            index: 1,
        },
        DataType::String
    )]
    fn a_factor_infers_its_type(#[case] factor: FactorArgument, #[case] expected: DataType) {
        let left: KvTypes = (vec![DataType::Int64], vec![DataType::String]);
        let right: KvTypes = (Vec::new(), vec![DataType::Bool]);
        let ty = codegen("")
            .infer_factor_type(&factor, &left, Some(&right))
            .expect("typed factor");
        assert_eq!(ty, expected);
    }

    #[test]
    fn an_expression_has_its_first_factors_type() {
        let expr = ArithmeticArgument {
            init: FactorArgument::Const(Constant::new(DataType::Int64, "0")),
            rest: vec![(
                ArithmeticOperator::Plus,
                FactorArgument::Var(KV((false, 0))),
            )],
        };
        let left: KvTypes = (Vec::new(), vec![DataType::Int64]);
        assert_eq!(
            codegen("")
                .infer_expr_type(&expr, &left, None)
                .expect("typed"),
            DataType::Int64
        );
    }

    /// A head's flow carries the pre-reduce column types, `count(n:
    /// String)` flows a `String`, so its shape goes under the head's own
    /// fingerprint and the relation it feeds keeps the shape its `.decl`
    /// seeded (see `agg_count_string` e2e).
    #[test]
    fn record_transformation_output_type_registers_the_head_not_the_relation() {
        let mut cg = codegen("");
        // The relation's declared shape: `DeptHeadcount(d: int32, cnt: int32)`.
        let declared = (vec![DataType::Int32], vec![DataType::Int32]);
        cg.global_fp_to_type.insert(0x1, declared.clone());
        // The head's input: `(d: Int32, n: String)`.
        cg.global_fp_to_type
            .insert(0x2, (vec![], vec![DataType::Int32, DataType::String]));
        let flow = TransformationFlow::KVToKV {
            key: Arc::new(vec![arg(FactorArgument::Var(KV((false, 0))))]),
            value: Arc::new(vec![arg(FactorArgument::Var(KV((false, 1))))]),
            constraints: Constraints::new(vec![], vec![]),
            compares: vec![],
        };

        cg.record_output_type(0x2, None, 0x3, &flow)
            .expect("the head's inputs are registered");

        assert_eq!(
            cg.global_fp_to_type.get(&0x3),
            Some(&(vec![DataType::Int32], vec![DataType::String]))
        );
        assert_eq!(cg.global_fp_to_type.get(&0x1), Some(&declared));
    }

    /// The input row is `(Int32, String)`.
    // Cases: projected columns, preserves type.
    #[rstest]
    #[case::identity(vec![KV((false, 0)), KV((false, 1))], true)]
    #[case::swapped(vec![KV((false, 1)), KV((false, 0))], false)]
    #[case::narrower(vec![KV((false, 0))], false)]
    fn a_row_projection_preserves_type_only_column_for_column(
        #[case] columns: Vec<TransformationArgument>,
        #[case] expected: bool,
    ) {
        let args: Vec<_> = columns
            .into_iter()
            .map(|column| arg(FactorArgument::Var(column)))
            .collect();
        let input: KvTypes = (Vec::new(), vec![DataType::Int32, DataType::String]);
        assert_eq!(
            codegen("")
                .row_projection_preserves_type(&args, &input)
                .expect("typed"),
            expected
        );
    }

    // --- Rust type tokens ---

    // Cases: column, strings, internal type, user type.
    #[rstest]
    #[case::int(DataType::Int32, Strings::Owned, quote! { i32 }, quote! { i32 })]
    #[case::float(DataType::Float64, Strings::Owned, quote! { ::flowlog_runtime::ordered_float::OrderedFloat<f64> }, quote! { f64 })]
    #[case::string(DataType::String, Strings::Owned, quote! { String }, quote! { String })]
    #[case::interned_string(
        DataType::String,
        Strings::Interned,
        quote! { ::flowlog_runtime::intern::Symbol },
        quote! { String }
    )]
    #[case::shared_string(
        DataType::String,
        Strings::Shared,
        quote! { ::flowlog_runtime::lite::Text },
        quote! { String }
    )]
    #[case::tuple(
        DataType::FixedTuple(vec![DataType::Float32, DataType::String]),
        Strings::Interned,
        quote! { (::flowlog_runtime::ordered_float::OrderedFloat<f32>, ::flowlog_runtime::intern::Symbol) },
        quote! { (f32, String) }
    )]
    fn a_column_lowers_to_its_internal_and_user_types(
        #[case] column: DataType,
        #[case] strings: Strings,
        #[case] internal: TokenStream,
        #[case] user: TokenStream,
    ) {
        assert_eq!(
            (
                internal_column_tokens(&column, strings).to_string(),
                user_column_tokens(&column).to_string()
            ),
            (internal.to_string(), user.to_string())
        );
    }

    /// Returns the columns of `R(s: Sign, t: Tagged)`: an algebraic data
    /// type, and a tuple holding one. Only a program's types build one.
    fn adt_columns() -> Vec<DataType> {
        let source = ".type Sign = Neg {} | Pos {}\n.type Tagged = (s: Sign, n: int32)\n\
                      .decl K(x: int32)\nK(1).\n\
                      .decl R(s: Sign, t: Tagged)\nR($Pos(), t) :- K(x), t = ($Neg(), x).\n\
                      .output R\n";
        let program = codegen(source).program;
        let relations = program.relations();
        let r = relations.iter().find(|relation| relation.name() == "r");
        r.expect("`R` is declared").data_type()
    }

    /// The enum is its own internal and user type, alone and in a tuple.
    #[test]
    fn an_adt_column_lowers_to_its_enum_in_the_adt_module() {
        let columns = adt_columns();
        let expected = quote! { (adt::Sign, (adt::Sign, i32)) }.to_string();
        assert_eq!(
            internal_tuple_tokens(&columns, Strings::Interned).to_string(),
            expected
        );
        assert_eq!(user_tuple_tokens(&columns).to_string(), expected);
    }

    // Cases: column, strings, least value.
    #[rstest]
    #[case::signed(DataType::Int8, Strings::Owned, quote! { i8::MIN })]
    #[case::unsigned(DataType::UInt64, Strings::Owned, quote! { u64::MIN })]
    #[case::float(
        DataType::Float32,
        Strings::Owned,
        quote! { ::flowlog_runtime::ordered_float::OrderedFloat(f32::NEG_INFINITY) }
    )]
    #[case::bool(DataType::Bool, Strings::Owned, quote! { false })]
    #[case::string(DataType::String, Strings::Owned, quote! { String::new() })]
    #[case::interned_string(
        DataType::String,
        Strings::Interned,
        quote! { ::flowlog_runtime::intern::Symbol::MIN }
    )]
    #[case::shared_string(
        DataType::String,
        Strings::Shared,
        quote! { ::flowlog_runtime::lite::Text::default() }
    )]
    #[case::tuple(
        DataType::FixedTuple(vec![DataType::Bool, DataType::String]),
        Strings::Interned,
        quote! { (false, ::flowlog_runtime::intern::Symbol::MIN) }
    )]
    #[case::tuple_past_the_widest(
        DataType::FixedTuple(vec![DataType::Bool; 13]),
        Strings::Owned,
        quote! {
            ::flowlog_runtime::row::Row13(
                false, false, false, false, false, false, false, false, false, false, false,
                false, false
            )
        }
    )]
    fn a_column_has_the_least_value_of_its_internal_type(
        #[case] column: DataType,
        #[case] strings: Strings,
        #[case] expected: TokenStream,
    ) {
        let least = least_column_tokens(&column, strings);
        assert_eq!(
            least.map(|least| least.to_string()),
            Some(expected.to_string())
        );
    }

    /// Alone and in a tuple.
    #[test]
    fn an_adt_column_has_no_least_value_written() {
        let columns = adt_columns();
        let written: Vec<bool> = columns
            .iter()
            .map(|column| least_column_tokens(column, Strings::Interned).is_some())
            .collect();
        assert_eq!(written, [false, false]);
    }

    // Cases: columns, strings, copy.
    #[rstest]
    #[case::numbers(vec![DataType::Int32, DataType::Float64], Strings::Owned, true)]
    #[case::raw_string(vec![DataType::Int32, DataType::String], Strings::Owned, false)]
    #[case::nested_raw_string(vec![DataType::FixedTuple(vec![DataType::String])], Strings::Owned, false)]
    #[case::interned_string(vec![DataType::String], Strings::Interned, true)]
    #[case::shared_string(vec![DataType::String], Strings::Shared, false)]
    fn a_string_makes_a_row_not_copy_unless_interned(
        #[case] columns: Vec<DataType>,
        #[case] strings: Strings,
        #[case] expected: bool,
    ) {
        assert_eq!(row_is_copy(&columns, strings), expected);
    }

    // Cases: columns, tuple.
    #[rstest]
    #[case::unit(vec![], quote! { () })]
    #[case::single(vec![quote! { i32 }], quote! { (i32,) })]
    #[case::pair(vec![quote! { i32 }, quote! { String }], quote! { (i32, String) })]
    fn tuple_tokens_keep_the_singleton_comma(
        #[case] columns: Vec<TokenStream>,
        #[case] expected: TokenStream,
    ) {
        assert_eq!(tuple_tokens(columns).to_string(), expected.to_string());
    }

    #[test]
    fn a_row_of_12_columns_stays_a_tuple() {
        let expected = quote! { (i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32) };
        assert_eq!(
            row_type_tokens(vec![quote! { i32 }; 12]).to_string(),
            expected.to_string()
        );
    }

    #[test]
    fn a_row_of_13_columns_is_the_runtime_row_struct() {
        let expected = quote! {
            ::flowlog_runtime::row::Row13<i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32, i32>
        };
        assert_eq!(
            row_type_tokens(vec![quote! { i32 }; 13]).to_string(),
            expected.to_string()
        );
    }

    #[test]
    fn a_row_value_matches_its_type_across_the_tuple_limit() {
        let narrow = quote! { (x, x, x, x, x, x, x, x, x, x, x, x) };
        let wide = quote! { ::flowlog_runtime::row::Row13(x, x, x, x, x, x, x, x, x, x, x, x, x) };
        assert_eq!(
            row_tokens(vec![quote! { x }; 12]).to_string(),
            narrow.to_string()
        );
        assert_eq!(
            row_tokens(vec![quote! { x }; 13]).to_string(),
            wide.to_string()
        );
    }

    // Cases: keys, values, expected type.
    #[rstest]
    #[case::plain(vec![], vec![DataType::Int32, DataType::Int64], quote! { (i32, i64) })]
    #[case::keys_only(vec![DataType::Int32], vec![], quote! { (i32,) })]
    #[case::keyed(
        vec![DataType::Int32],
        vec![DataType::Int64, DataType::Bool],
        quote! { ((i32,), (i64, bool)) }
    )]
    fn a_collection_lowers_to_its_keyed_or_plain_rows(
        #[case] keys: Vec<DataType>,
        #[case] values: Vec<DataType>,
        #[case] expected: TokenStream,
    ) {
        let rows = internal_kv_tokens(&(keys, values), Strings::Owned);
        assert_eq!(rows.to_string(), expected.to_string());
    }
}
