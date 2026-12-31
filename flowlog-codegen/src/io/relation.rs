//! Relation declarations: each relation's runtime `Relation`
//! implementation, the identity its loader and its writer both read.
//! Loading, the input collections, and the output emitters live in the
//! sibling modules.

use std::collections::BTreeMap;
use std::sync::Arc;

use flowlog_parser::AdtType;
use flowlog_parser::Arithmetic;
use flowlog_parser::DataType;
use flowlog_parser::InputSource;
use flowlog_parser::OrderKey;
use flowlog_parser::Program;
use flowlog_parser::Relation;
use flowlog_planner::planner::TransformationArgument;
use proc_macro2::TokenStream;
use quote::quote;
use syn::Index;

use crate::CodegenError;
use crate::adt::adt_value_tokens;
use crate::const_to_token;
use crate::internal_tuple_tokens;
use crate::relation_marker_ident;
use crate::row_tokens;
use crate::ty::data::column_is_copy;
use crate::ty::data::internal_kv_tokens;
use crate::ty::data::row_is_copy;

/// Where the plan holds a relation's declared columns at each end of the
/// dataflow, each column's slot at its declared position.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RelationLayouts<'plan> {
    /// The row an input is loaded as; `None` for a relation that is not
    /// input.
    pub loaded: Option<&'plan [TransformationArgument]>,
    /// The row or pair an output is written from; `None` for a relation
    /// that is not output.
    pub stored: Option<&'plan [TransformationArgument]>,
}

/// Returns a relation's marker type `Rel<name>` and its `Relation`
/// implementation: name, arity, declared, loaded, and stored row types,
/// the text settings its input and output declare, its inline facts, and
/// its output ordering.
///
/// # Errors
///
/// Returns an internal error for an inline fact codegen cannot write, or a
/// layout that does not place each declared column in its own slot.
pub(super) fn gen_relation_declaration(
    program: &Program,
    relation: &Relation,
    layouts: RelationLayouts<'_>,
    string_intern: bool,
) -> Result<TokenStream, CodegenError> {
    let marker = relation_marker_ident(relation.name());
    let name = relation.raw_name();
    let arity = relation.arity();
    let tuple = internal_tuple_tokens(&relation.data_type(), string_intern);
    let loading = gen_loading(relation, layouts.loaded, string_intern)?;
    let storage = gen_storage(program.adts(), relation, layouts.stored, string_intern)?;
    let input_delimiter = relation
        .input()
        .and_then(|source| source.delim())
        .map(|delimiter| {
            quote! { const INPUT_DELIMITER: u8 = #delimiter; }
        });
    let input_has_header = relation
        .input()
        .is_some_and(InputSource::has_header)
        .then(|| quote! { const INPUT_HAS_HEADER: bool = true; });
    let output_delimiter = relation
        .output_sink()
        .and_then(|sink| sink.delim())
        .map(|delimiter| {
            quote! { const OUTPUT_DELIMITER: u8 = #delimiter; }
        });
    let facts = match program.facts().get(relation.name()) {
        Some(rows) if !rows.is_empty() => {
            let tuples = rows
                .iter()
                .map(|row| {
                    Ok(row_tokens(
                        row.columns
                            .iter()
                            .map(|value| fact_value_tokens(value, string_intern))
                            .collect::<Result<Vec<_>, _>>()?,
                    ))
                })
                .collect::<Result<Vec<_>, CodegenError>>()?;
            quote! {
                fn facts() -> impl IntoIterator<Item = Self::Tuple> {
                    [#(#tuples),*]
                }
            }
        }
        Some(_) | None => quote! {},
    };
    let ordering = relation.output_sink().and_then(|sink| {
        sink.order_by().map(|keys| {
            let compare = gen_compare(keys, string_intern);
            let limit = match sink.limit() {
                Some(limit) => quote! { Some(#limit) },
                None => quote! { None },
            };
            quote! {
                const ORDERED: bool = true;
                const LIMIT: Option<usize> = #limit;
                #compare
            }
        })
    });
    Ok(quote! {
        #[allow(non_camel_case_types)]
        pub(crate) struct #marker;

        impl ::flowlog_runtime::io::Relation for #marker {
            const NAME: &'static str = #name;
            const ARITY: usize = #arity;
            type Tuple = #tuple;
            #loading
            #storage
            #input_delimiter
            #input_has_header
            #output_delimiter
            #facts
            #ordering
        }
    })
}

/// Returns the value of one column of a fact: a constant, or a variant
/// built from the values of its arguments.
///
/// # Errors
///
/// Returns an internal error if `value` is any other expression: the
/// parser lets none into a fact.
fn fact_value_tokens(value: &Arithmetic, string_intern: bool) -> Result<TokenStream, CodegenError> {
    if let Some(constant) = value.as_const() {
        return const_to_token(constant, string_intern);
    }
    let Some(variant) = value.as_variant() else {
        let detail = format!("a fact holds `{value}`, neither a constant nor a variant");
        return Err(CodegenError::internal(detail));
    };
    let adt = variant.adt().map_err(|unresolved| {
        let detail = format!("variant `{variant}` reached codegen without its type: {unresolved}");
        CodegenError::internal(detail)
    })?;
    let args = variant
        .args()
        .iter()
        .map(|arg| fact_value_tokens(arg, string_intern));
    let args: Vec<TokenStream> = args.collect::<Result<_, _>>()?;
    adt_value_tokens(adt, variant.name(), &args, string_intern)
}

/// Returns the column types of the row `relation` is loaded as: its
/// declared types, each in the slot `layout` gives its column. With no
/// layout the relation is loaded as declared.
///
/// # Errors
///
/// Returns an internal error if `layout` has the wrong length, names a
/// slot that is not a value slot of the row, or does not give each
/// declared column its own slot. An input is loaded as a row, so a key
/// slot is refused too.
pub(crate) fn loaded_types(
    relation: &Relation,
    layout: Option<&[TransformationArgument]>,
) -> Result<Vec<DataType>, CodegenError> {
    let types = relation.data_type();
    let Some(layout) = layout else {
        return Ok(types);
    };
    let invalid = || {
        CodegenError::internal(format!(
            "input layout {layout:?} of `{}` does not place each of its {} columns in its \
             own value slot",
            relation.raw_name(),
            relation.arity(),
        ))
    };
    if layout.len() != types.len() {
        return Err(invalid());
    }
    let mut loaded: Vec<Option<DataType>> = vec![None; types.len()];
    for (data_type, slot) in types.into_iter().zip(layout) {
        let TransformationArgument::KV((false, index)) = *slot else {
            return Err(invalid());
        };
        let Some(cell) = loaded.get_mut(index).filter(|cell| cell.is_none()) else {
            return Err(invalid());
        };
        *cell = Some(data_type);
    }
    Ok(loaded
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .expect("each column took a slot of its own, and the slots number the columns"))
}

/// Returns the relation's `Loaded` row type and the `load` that turns a
/// declared row into the row an input holds. `layout` places each
/// declared column in a slot of that row; with no layout, or one that
/// keeps the declared row, the relation loads its `Tuple` itself.
///
/// # Errors
///
/// Returns the internal error of [`loaded_types`].
fn gen_loading(
    relation: &Relation,
    layout: Option<&[TransformationArgument]>,
    string_intern: bool,
) -> Result<TokenStream, CodegenError> {
    let types = loaded_types(relation, layout)?;
    let Some(layout) = layout.filter(|layout| !keeps_declared_row(layout)) else {
        return Ok(quote! {
            type Loaded = Self::Tuple;
            fn load(row: Self::Tuple) -> Self::Loaded {
                row
            }
        });
    };
    // `loaded_types` checked that the slots are the row's, each taken
    // once, so every slot of the loaded row finds its declared column.
    let mut columns: Vec<usize> = vec![0; layout.len()];
    for (column, slot) in layout.iter().enumerate() {
        if let TransformationArgument::KV((false, index)) = *slot {
            columns[index] = column;
        }
    }
    // A bare `usize` would print with its suffix, as `row.0usize`.
    let fields = columns.into_iter().map(|column| {
        let position = Index::from(column);
        quote! { row.#position }
    });
    let loaded = internal_tuple_tokens(&types, string_intern);
    let held = row_tokens(fields);
    Ok(quote! {
        type Loaded = #loaded;
        fn load(row: Self::Tuple) -> Self::Loaded {
            #held
        }
    })
}

/// Returns `true` if `layout` holds every declared column in its declared
/// position of a row. A layout of another length than the relation's
/// arity is told apart by the caller.
fn keeps_declared_row(layout: &[TransformationArgument]) -> bool {
    layout
        .iter()
        .enumerate()
        .all(|(column, slot)| *slot == TransformationArgument::KV((false, column)))
}

/// Returns the relation's `Stored` row type and the `restore` that turns a
/// stored row back into its declared row. `layout` places each declared
/// column in a key or value slot; with no layout, or one that keeps the
/// declared row, the relation stores its `Tuple` itself. `adt_decls` holds
/// the declarations of the algebraic data types among its columns.
///
/// # Errors
///
/// Returns an internal error if `layout` names a join slot, has the wrong
/// length, or does not give each declared column its own slot.
fn gen_storage(
    adt_decls: &BTreeMap<Arc<str>, Arc<AdtType>>,
    relation: &Relation,
    layout: Option<&[TransformationArgument]>,
    string_intern: bool,
) -> Result<TokenStream, CodegenError> {
    let types = relation.data_type();
    // A short layout is not the declared row: it falls through to the
    // length check below.
    let Some(layout) =
        layout.filter(|layout| layout.len() != types.len() || !keeps_declared_row(layout))
    else {
        let copy = if row_is_copy(adt_decls, &types, string_intern) {
            quote! { *row }
        } else {
            quote! { row.clone() }
        };
        return Ok(quote! {
            type Stored = Self::Tuple;
            fn restore(row: &Self::Stored) -> Self::Tuple {
                #copy
            }
        });
    };
    let invalid = || {
        CodegenError::internal(format!(
            "output layout {layout:?} of `{}` does not place each of its {} columns \
             in its own key or value slot",
            relation.raw_name(),
            relation.arity(),
        ))
    };
    if layout.len() != types.len() {
        return Err(invalid());
    }
    let key_len = layout
        .iter()
        .filter(|slot| matches!(slot, TransformationArgument::KV((true, _))))
        .count();
    let mut key: Vec<Option<DataType>> = vec![None; key_len];
    let mut value: Vec<Option<DataType>> = vec![None; layout.len() - key_len];
    let mut fields = Vec::with_capacity(layout.len());
    for (data_type, slot) in types.iter().zip(layout) {
        let TransformationArgument::KV((is_key, index)) = *slot else {
            return Err(invalid());
        };
        let side = if is_key { &mut key } else { &mut value };
        let Some(cell) = side.get_mut(index).filter(|cell| cell.is_none()) else {
            return Err(invalid());
        };
        *cell = Some(data_type.clone());
        // A literal `row.0.` would lex its `0.` as a float.
        let position = Index::from(index);
        // A collection keyed on every column holds its key alone, as
        // `keyed_output` writes it, so like an unkeyed one its row is flat.
        let access = match (key_len, is_key) {
            (0, _) => quote! { row.#position },
            (_, true) if key_len == layout.len() => quote! { row.#position },
            (_, true) => {
                let key_side = Index::from(0);
                quote! { row.#key_side.#position }
            }
            (_, false) => {
                let value_side = Index::from(1);
                quote! { row.#value_side.#position }
            }
        };
        fields.push(if column_is_copy(adt_decls, data_type, string_intern) {
            access
        } else {
            quote! { #access.clone() }
        });
    }
    let filled = |side: Vec<Option<DataType>>| {
        side.into_iter()
            .collect::<Option<Vec<_>>>()
            .expect("each column took a slot of its own, and the slots number the columns")
    };
    let stored = internal_kv_tokens(&(filled(key), filled(value)), string_intern);
    let declared = row_tokens(fields);
    Ok(quote! {
        type Stored = #stored;
        fn restore(row: &Self::Stored) -> Self::Tuple {
            #declared
        }
    })
}

/// Returns the `compare` function that orders tuples by each key of `spec`
/// in turn, ascending or descending; an interned string compares by its
/// text.
fn gen_compare(spec: &[OrderKey], string_intern: bool) -> TokenStream {
    let comparisons = spec.iter().map(|(col_idx, data_type, ascending)| {
        let index = Index::from(*col_idx);
        let a = quote! { a.#index };
        let b = quote! { b.#index };
        let (a_expr, b_expr) = if string_intern {
            (value_ordered(&a, data_type), value_ordered(&b, data_type))
        } else {
            (a, b)
        };
        let cmp_expr = if *ascending {
            quote! { #a_expr.cmp(&#b_expr) }
        } else {
            quote! { #b_expr.cmp(&#a_expr) }
        };
        quote! {
            let cmp = #cmp_expr;
            if cmp != std::cmp::Ordering::Equal { return cmp; }
        }
    });
    quote! {
        fn compare(a: &Self::Tuple, b: &Self::Tuple) -> std::cmp::Ordering {
            #(#comparisons)*
            std::cmp::Ordering::Equal
        }
    }
}

/// Returns `access`, a value of `data_type`, as an expression whose own
/// order is the one a program gives the value when strings are interned.
/// Every interned string leaf is resolved to text through the runtime's
/// output snapshot, keeping any tuple nesting, and every value of an
/// algebraic data type is wrapped to compare by `Adt::value_cmp`; other
/// leaves pass through unchanged.
fn value_ordered(access: &TokenStream, data_type: &DataType) -> TokenStream {
    match data_type {
        DataType::String => quote! { ::flowlog_runtime::intern::resolve(#access) },
        // The type may hold a string, which its own order compares by
        // key.
        DataType::Adt(_) => quote! { ::flowlog_runtime::adt::ByValue(&#access) },
        DataType::FixedTuple(fields) => {
            let elems = fields.iter().enumerate().map(|(j, fdt)| {
                let jdx = Index::from(j);
                value_ordered(&quote! { (#access).#jdx }, fdt)
            });
            row_tokens(elems)
        }
        DataType::IntLit
        | DataType::FloatLit
        | DataType::VariantLit
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::Bool => access.clone(),
    }
}

// =============================================================================
// Tests
// =============================================================================

#[cfg(test)]
mod tests {
    use flowlog_parser::HeadArg;
    use flowlog_parser::test_harness::program;
    use flowlog_parser::test_harness::rule;
    use rstest::rstest;

    use super::*;
    use crate::test_harness::rendered;

    /// Renders every relation's declaration in `source`'s program.
    fn generate(source: &str, string_intern: bool) -> String {
        let program = program(source);
        let declarations = program
            .relations()
            .iter()
            .map(|relation| {
                gen_relation_declaration(
                    &program,
                    relation,
                    RelationLayouts::default(),
                    string_intern,
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .expect("generate declarations");
        rendered(quote! { #(#declarations)* })
    }

    /// `string` lowers to the interner's key when interning is on, and a
    /// file input carries the parser's default delimiter, a tab.
    #[test]
    fn a_declaration_names_the_relation_and_its_tuple() {
        let generated = generate(
            ".decl R(id: int32, name: string)\n.input R\n.printsize R\n",
            true,
        );
        let expected = quote! {
            #[allow(non_camel_case_types)]
            pub(crate) struct Relr;

            impl ::flowlog_runtime::io::Relation for Relr {
                const NAME: &'static str = "R";
                const ARITY: usize = 2usize;
                type Tuple = (i32, ::flowlog_runtime::intern::Symbol);
                type Loaded = Self::Tuple;
                fn load(row: Self::Tuple) -> Self::Loaded {
                    row
                }
                type Stored = Self::Tuple;
                fn restore(row: &Self::Stored) -> Self::Tuple {
                    *row
                }
                const INPUT_DELIMITER: u8 = 9u8;
            }
        };
        assert_eq!(generated, expected.to_string());
    }

    #[test]
    fn relation_text_settings_are_declared_independently() {
        let generated = generate(
            ".decl Edge(id: int32)\n\
             .input Edge(delimiter=\",\", header=\"true\")\n\
             .output Edge(delimiter=\"|\")\n",
            false,
        );
        for expected in [
            quote! { const INPUT_DELIMITER: u8 = 44u8; },
            quote! { const INPUT_HAS_HEADER: bool = true; },
            quote! { const OUTPUT_DELIMITER: u8 = 124u8; },
        ] {
            assert!(generated.contains(&expected.to_string()), "{generated}");
        }
    }

    #[test]
    fn inline_counted_relations_keep_default_text_settings() {
        let generated = generate(
            ".decl Counted(id: int32)\nCounted(1).\n.printsize Counted\n",
            false,
        );
        assert!(!generated.contains("INPUT_DELIMITER"), "{generated}");
        assert!(!generated.contains("INPUT_HAS_HEADER"), "{generated}");
        assert!(!generated.contains("OUTPUT_DELIMITER"), "{generated}");
    }

    #[test]
    fn a_plain_relation_declares_no_facts_and_no_ordering() {
        let generated = generate(".decl Edge(id: int32)\n.input Edge\n.output Edge\n", false);
        assert!(!generated.contains("fn facts"), "{generated}");
        assert!(!generated.contains("ORDERED"), "{generated}");
        assert!(!generated.contains("fn compare"), "{generated}");
    }

    #[test]
    fn inline_facts_are_declared_in_source_order() {
        let generated = generate(".decl R(x: int32)\nR(2).\nR(1).\n.output R\n", false);
        let expected = quote! {
            fn facts() -> impl IntoIterator<Item = Self::Tuple> {
                [(2i32,), (1i32,)]
            }
        };
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    #[test]
    fn a_nullary_fact_declares_a_presence() {
        let generated = generate(".decl Flag()\nFlag().\n.output Flag\n", false);
        let expected = quote! {
            fn facts() -> impl IntoIterator<Item = Self::Tuple> {
                [()]
            }
        };
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    /// A field that holds the type itself takes its value in an `Arc`, or
    /// interned when strings are, as in a value a rule builds.
    // Cases: whether strings are interned, what holds each tail.
    #[rstest]
    #[case::in_an_arc(false, quote! { ::std::sync::Arc::new })]
    #[case::interned(true, quote! { ::flowlog_runtime::intern::intern_adt })]
    fn a_fact_of_a_variant_builds_its_value(
        #[case] string_intern: bool,
        #[case] held: TokenStream,
    ) {
        let generated = generate(
            ".type List = Nil {} | Cons { head: int32, tail: List }\n\
             .decl R(l: List)\nR($Cons(1, $Cons(2, $Nil()))).\n.output R\n",
            string_intern,
        );
        let expected = quote! {
            fn facts() -> impl IntoIterator<Item = Self::Tuple> {
                [(adt::List::Cons(1i32, #held(adt::List::Cons(2i32, #held(adt::List::Nil)))),)]
            }
        };
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    /// A string in a variant is held as a string column holds one, at
    /// whatever depth the variant stands.
    // Cases: whether strings are interned, the string as it is held.
    #[rstest]
    #[case::owned(false, quote! { "x".to_string() })]
    #[case::interned(true, quote! { ::flowlog_runtime::intern::intern("x") })]
    fn a_fact_of_a_variant_holds_a_string_as_a_column_does(
        #[case] string_intern: bool,
        #[case] held: TokenStream,
    ) {
        let generated = generate(
            ".type Name = Named { s: string }\n\
             .type Boxed = Wrap { name: Name } | Empty {}\n\
             .decl R(b: Boxed)\nR($Wrap($Named(\"x\"))).\n.output R\n",
            string_intern,
        );
        let expected = quote! {
            fn facts() -> impl IntoIterator<Item = Self::Tuple> {
                [(adt::Boxed::Wrap(adt::Name::Named(#held)),)]
            }
        };
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    /// The parser lets nothing but a value into a fact, so the expression
    /// is the head argument of a rule.
    #[test]
    fn a_fact_value_that_is_an_expression_is_an_internal_error() {
        let with_sum =
            rule(".decl Q(x: int32)\n.input Q\n.decl R(x: int32)\nR(x + 1) :- Q(x).\n.output R\n");
        let HeadArg::Arith(sum) = &with_sum.head().head_arguments()[0] else {
            panic!("`x + 1` is an expression");
        };
        let error = fact_value_tokens(sum, false).expect_err("no value");
        assert!(matches!(&error, CodegenError::Internal(_)), "{error}");
        assert!(
            error.to_string().contains("a fact holds `x + 1`"),
            "{error}"
        );
    }

    /// Keys compare in order, a `DESC` key with its sides swapped, and an
    /// interned string by its text; the limit is `None` unless declared.
    // Cases: limit clause, LIMIT.
    #[rstest]
    #[case::limited(", limit=\"3\"", quote! { Some(3usize) })]
    #[case::unlimited("", quote! { None })]
    fn an_ordered_output_compares_its_keys_in_turn(
        #[case] limit: &str,
        #[case] expected_limit: TokenStream,
    ) {
        let generated = generate(
            &format!(
                ".decl R(id: int32, name: string)\n\
                 R(1, \"a\").\n\
                 .output R(order_by=\"name DESC, id\"{limit})\n"
            ),
            true,
        );
        let expected = quote! {
            const ORDERED: bool = true;
            const LIMIT: Option<usize> = #expected_limit;
            fn compare(a: &Self::Tuple, b: &Self::Tuple) -> std::cmp::Ordering {
                let cmp = ::flowlog_runtime::intern::resolve(b.1)
                    .cmp(&::flowlog_runtime::intern::resolve(a.1));
                if cmp != std::cmp::Ordering::Equal { return cmp; }
                let cmp = a.0.cmp(&b.0);
                if cmp != std::cmp::Ordering::Equal { return cmp; }
                std::cmp::Ordering::Equal
            }
        };
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    /// A type's derived order compares an interned string by its key,
    /// so a key of an algebraic data type compares through `ByValue`.
    #[test]
    fn an_ordered_output_compares_an_adt_key_by_its_value() {
        let generated = generate(
            ".type Tag = Named { s: string }\n\
             .decl In(s: string)\n.input In\n\
             .decl R(tag: Tag)\n\
             R($Named(s)) :- In(s).\n\
             .output R(order_by=\"tag\")\n",
            true,
        );
        let expected = quote! {
            fn compare(a: &Self::Tuple, b: &Self::Tuple) -> std::cmp::Ordering {
                let cmp = ::flowlog_runtime::adt::ByValue(&a.0)
                    .cmp(&::flowlog_runtime::adt::ByValue(&b.0));
                if cmp != std::cmp::Ordering::Equal { return cmp; }
                std::cmp::Ordering::Equal
            }
        };
        assert!(generated.contains(&expected.to_string()), "{generated}");
    }

    // --- Storage ---

    fn kv(is_key: bool, index: usize) -> TransformationArgument {
        TransformationArgument::KV((is_key, index))
    }

    /// Renders the loading `layout` gives `R(a: int32, b: string, c: int64)`
    /// with strings held by value.
    fn loading(layout: Option<&[TransformationArgument]>) -> Result<String, CodegenError> {
        let program = program(".decl R(a: int32, b: string, c: int64)\n.input R\n.output R\n");
        gen_loading(&program.relations()[0], layout, false).map(|tokens| tokens.to_string())
    }

    /// A relation that is not input, or is loaded as its declared row,
    /// loads its declared row.
    // Cases: layout.
    #[rstest]
    #[case::not_input(None)]
    #[case::declared_row(Some(vec![kv(false, 0), kv(false, 1), kv(false, 2)]))]
    fn a_declared_row_is_loaded_as_is(#[case] layout: Option<Vec<TransformationArgument>>) {
        let expected = quote! {
            type Loaded = Self::Tuple;
            fn load(row: Self::Tuple) -> Self::Loaded {
                row
            }
        };
        assert_eq!(loading(layout.as_deref()).unwrap(), expected.to_string());
    }

    /// The loaded row follows the layout, and `load` moves each declared
    /// column into its slot: `a` to slot 1, `b` to slot 2, `c` to slot 0.
    #[test]
    fn a_reordered_row_is_loaded_as_laid_out() {
        let layout = [kv(false, 1), kv(false, 2), kv(false, 0)];
        let expected = quote! {
            type Loaded = (i64, i32, String);
            fn load(row: Self::Tuple) -> Self::Loaded {
                (row.2, row.0, row.1)
            }
        };
        assert_eq!(loading(Some(&layout)).unwrap(), expected.to_string());
    }

    /// An input is loaded as a row, so a key slot is refused where an
    /// output layout takes one.
    // Cases: layout that does not give each column its own value slot.
    #[rstest]
    #[case::empty(Vec::new())]
    #[case::short(vec![kv(false, 1), kv(false, 0)])]
    #[case::short_declared_prefix(vec![kv(false, 0)])]
    #[case::shared_slot(vec![kv(false, 0), kv(false, 0), kv(false, 1)])]
    #[case::gap(vec![kv(false, 0), kv(false, 3), kv(false, 1)])]
    #[case::key_slot(vec![kv(false, 1), kv(true, 0), kv(false, 0)])]
    #[case::join_slot(vec![
        kv(false, 0),
        kv(false, 1),
        TransformationArgument::Jn((false, false, 2)),
    ])]
    fn an_invalid_input_layout_is_an_internal_error(#[case] layout: Vec<TransformationArgument>) {
        let error = loading(Some(&layout)).expect_err("not a value slot per column");
        assert!(matches!(&error, CodegenError::Internal(_)), "{error}");
        assert!(
            error
                .to_string()
                .contains("does not place each of its 3 columns in its own value slot"),
            "{error}"
        );
    }

    /// Renders the storage `layout` gives `R(a: int32, b: string, c: int64)`
    /// with strings held by value.
    fn storage(layout: Option<&[TransformationArgument]>) -> Result<String, CodegenError> {
        let program = program(".decl R(a: int32, b: string, c: int64)\n.input R\n.output R\n");
        gen_storage(program.adts(), &program.relations()[0], layout, false)
            .map(|tokens| tokens.to_string())
    }

    /// A relation that is not output, or is output as its declared row,
    /// stores its declared row.
    // Cases: layout.
    #[rstest]
    #[case::not_output(None)]
    #[case::declared_row(Some(vec![kv(false, 0), kv(false, 1), kv(false, 2)]))]
    fn a_declared_row_is_stored_as_is(#[case] layout: Option<Vec<TransformationArgument>>) {
        let expected = quote! {
            type Stored = Self::Tuple;
            fn restore(row: &Self::Stored) -> Self::Tuple {
                row.clone()
            }
        };
        assert_eq!(storage(layout.as_deref()).unwrap(), expected.to_string());
    }

    /// A declared row of `Copy` columns is copied out rather than cloned.
    #[test]
    fn a_copy_declared_row_is_copied_out() {
        let program = program(".decl R(a: int32, b: string)\n.input R\n.output R\n");
        let interned = gen_storage(program.adts(), &program.relations()[0], None, true).unwrap();
        let expected = quote! {
            type Stored = Self::Tuple;
            fn restore(row: &Self::Stored) -> Self::Tuple {
                *row
            }
        };
        assert_eq!(interned.to_string(), expected.to_string());
    }

    /// The stored row follows the layout, and `restore` reads each
    /// declared column back from its slot, cloning only what is not `Copy`.
    // Cases: layout, stored type, declared row read back.
    #[rstest]
    #[case::permuted_row(
        vec![kv(false, 1), kv(false, 2), kv(false, 0)],
        quote! { (i64, i32, String) },
        quote! { (row.1, row.2.clone(), row.0) }
    )]
    #[case::keyed(
        vec![kv(false, 1), kv(true, 0), kv(false, 0)],
        quote! { ((String,), (i64, i32)) },
        {
            // `quote!` would read `row.1.1` as the float `1.1`.
            let (zero, one) = (Index::from(0), Index::from(1));
            quote! { (row.#one.#one, row.#zero.#zero.clone(), row.#one.#zero) }
        }
    )]
    #[case::all_key(
        vec![kv(true, 1), kv(true, 2), kv(true, 0)],
        quote! { (i64, i32, String) },
        quote! { (row.1, row.2.clone(), row.0) }
    )]
    fn a_reordered_row_is_stored_as_laid_out(
        #[case] layout: Vec<TransformationArgument>,
        #[case] stored: TokenStream,
        #[case] declared: TokenStream,
    ) {
        let expected = quote! {
            type Stored = #stored;
            fn restore(row: &Self::Stored) -> Self::Tuple {
                #declared
            }
        };
        assert_eq!(storage(Some(&layout)).unwrap(), expected.to_string());
    }

    /// A column of an algebraic data type that holds a string is cloned
    /// out of its slot, as a string is.
    #[test]
    fn a_reordered_adt_that_holds_a_string_is_cloned_out() {
        let program = program(
            ".type Tag = Named { name: string } | Anon {}\n\
             .decl R(a: int32, tag: Tag)\nR(1, $Anon()).\n.output R\n",
        );
        let layout = [kv(false, 1), kv(false, 0)];
        let stored = gen_storage(
            program.adts(),
            &program.relations()[0],
            Some(&layout),
            false,
        );
        let expected = quote! {
            type Stored = (adt::Tag, i32);
            fn restore(row: &Self::Stored) -> Self::Tuple {
                (row.1, row.0.clone())
            }
        };
        assert_eq!(stored.unwrap().to_string(), expected.to_string());
    }

    // Cases: layout that does not give each column its own slot.
    #[rstest]
    #[case::empty(Vec::new())]
    #[case::short(vec![kv(false, 1), kv(false, 0)])]
    #[case::short_declared_prefix(vec![kv(false, 0)])]
    #[case::shared_slot(vec![kv(false, 0), kv(false, 0), kv(false, 1)])]
    #[case::gap(vec![kv(false, 0), kv(false, 3), kv(false, 1)])]
    #[case::join_slot(vec![
        kv(false, 0),
        kv(false, 1),
        TransformationArgument::Jn((false, false, 2)),
    ])]
    fn an_invalid_output_layout_is_an_internal_error(#[case] layout: Vec<TransformationArgument>) {
        let error = storage(Some(&layout)).expect_err("not a slot per column");
        assert!(matches!(&error, CodegenError::Internal(_)), "{error}");
        assert!(
            error
                .to_string()
                .contains("does not place each of its 3 columns in its own key or value slot"),
            "{error}"
        );
    }
}
