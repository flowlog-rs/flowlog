//! Reader-local slot mappings after a producer changes its physical layout.

use std::collections::HashMap;
use std::sync::Arc;

use flowlog_parser::Atom;

use super::InputRewrite;
use super::LayoutPermutation;
use crate::planner::ArithmeticArgument;
use crate::planner::Collection;
use crate::planner::Constraints;
use crate::planner::FactorArgument;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;

/// A producer's replacement and its original slots in their new order.
#[derive(Debug)]
pub(super) struct RewrittenOutput {
    pub(super) collection: Arc<Collection>,
    pub(super) permutation: LayoutPermutation,
}

/// Applies the chosen producer's layout while preserving the reader's local
/// column names. The unit input uses its own layout.
///
/// # Errors
///
/// Returns an internal error if a non-unit input has no producer, or its
/// producer changes arity or computes another query.
pub(super) fn resolve_upstream_output(
    reader: &Collection,
    source: Option<&RewrittenOutput>,
) -> Result<InputRewrite, PlanError> {
    if reader.fingerprint() == Atom::unit_fingerprint() {
        return InputRewrite::try_new(
            Arc::new(reader.clone()),
            LayoutPermutation::identity(reader.arity()),
        );
    }
    let source = source.ok_or_else(|| {
        PlanError::internal(format!(
            "layout rewrite cannot resolve upstream collection {reader}"
        ))
    })?;
    if reader.arity() != source.permutation.arity() {
        return Err(PlanError::internal(format!(
            "reader {reader} has shape {:?}, but its producer's permutation has shape {:?}",
            reader.arity(),
            source.permutation.arity(),
        )));
    }
    let local = source
        .permutation
        .apply(reader)?
        .renamed(source.collection.fingerprint());
    // `local` is derived from the reader's own copy, so the checks of a
    // transformation rewrite cannot see a producer that emits something
    // else. A canonical form does not carry the reader's column names.
    if local.canonical() != source.collection.canonical() {
        return Err(PlanError::internal(format!(
            "reader {reader} expects {} from its producer {}, which computes {}",
            local.canonical(),
            source.collection,
            source.collection.canonical(),
        )));
    }
    InputRewrite::try_new(Arc::new(local), source.permutation.clone())
}

/// Resolves a reader's selected layout, materializing a map only when its
/// physical columns differ from the producer. Keys stay keys and values stay
/// values; the returned correspondence refers to the original reader slots.
/// A keyed input remains keyed even when its key block is empty.
pub(super) fn adapt_input(
    reader: &Collection,
    upstream: InputRewrite,
    desired: &LayoutPermutation,
    keyed: bool,
) -> Result<(InputRewrite, Option<Transformation>), PlanError> {
    let target = desired.apply(reader)?;
    if upstream.collection().kv_layout() == target.kv_layout()
        && upstream.collection().canonical() == target.canonical()
    {
        return Ok((
            InputRewrite::try_new(Arc::clone(upstream.collection()), desired.clone())?,
            None,
        ));
    }
    let expressions = |is_key, order: &[usize]| {
        order
            .iter()
            .map(|&index| {
                Ok(ArithmeticArgument {
                    init: FactorArgument::Var(TransformationArgument::KV((
                        is_key,
                        upstream.permutation().remap_slot(is_key, index)?,
                    ))),
                    rest: Vec::new(),
                })
            })
            .collect::<Result<Vec<_>, PlanError>>()
    };
    let operation = if keyed {
        Operation::KvToKv
    } else {
        Operation::RowToRow
    };
    let adapter = Transformation::map(
        operation,
        Arc::clone(upstream.collection()),
        Arc::new(target),
        TransformationFlow::KVToKV {
            key: Arc::new(expressions(/* is_key */ true, desired.key())?),
            value: Arc::new(expressions(/* is_key */ false, desired.value())?),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        },
    )?
    .fingerprinted(&HashMap::new());
    let input = InputRewrite::try_new(Arc::clone(adapter.output()), desired.clone())?;
    Ok((input, Some(adapter)))
}

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;

    use super::*;

    /// The rows of relation `name`, declared `(a, b, c)`.
    fn rows(name: &str) -> Collection {
        let program = program(&format!(
            ".decl {name}(a:int32,b:int32,c:int32)\n.input {name}\n.output {name}\n"
        ));
        Collection::from_relation(
            &program.relations()[0],
            program.relations()[0].input_mutability(),
        )
    }

    #[test]
    fn a_reader_takes_its_producers_order_and_fingerprint() {
        let reader = rows("R");
        let permutation = LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap();
        let produced = permutation.apply(&reader).unwrap().renamed(7);
        let source = RewrittenOutput {
            collection: Arc::new(produced.clone()),
            permutation: permutation.clone(),
        };

        let input = resolve_upstream_output(&reader, Some(&source)).unwrap();

        assert_eq!(input.collection().as_ref(), &produced);
        assert_eq!(input.permutation(), &permutation);
    }

    #[test]
    fn a_reader_rejects_a_producer_computing_another_query() {
        let reader = rows("R");
        let permutation = LayoutPermutation::identity((0, 3));
        let source = RewrittenOutput {
            collection: Arc::new(rows("S")),
            permutation,
        };

        let error = resolve_upstream_output(&reader, Some(&source)).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("from its producer"));
    }

    #[test]
    fn a_reader_without_a_producer_is_rejected() {
        let error = resolve_upstream_output(&rows("R"), None).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("cannot resolve upstream"));
    }

    #[test]
    fn matching_nondefault_input_layouts_reuse_the_producer() {
        let program = program(".decl R(a:int32,b:int32,c:int32)\n.input R\n.output R\n");
        let reader = Collection::from_relation(
            &program.relations()[0],
            program.relations()[0].input_mutability(),
        );
        let desired = LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap();
        let source = Arc::new(desired.apply(&reader).unwrap());
        let upstream = InputRewrite::try_new(Arc::clone(&source), desired.clone()).unwrap();
        let (input, adapter) = adapt_input(&reader, upstream, &desired, /* keyed */ false).unwrap();
        assert!(adapter.is_none());
        assert!(Arc::ptr_eq(input.collection(), &source));
    }

    #[test]
    fn input_adapters_compose_requested_and_producer_slot_orders() {
        let program = program(".decl R(a:int32,b:int32,c:int32)\n.input R\n.output R\n");
        let reader = Collection::from_relation(
            &program.relations()[0],
            program.relations()[0].input_mutability(),
        );
        let producer = LayoutPermutation::try_new(vec![], vec![1, 2, 0]).unwrap();
        let source = Arc::new(producer.apply(&reader).unwrap());
        let upstream = InputRewrite::try_new(source, producer).unwrap();
        let desired = LayoutPermutation::try_new(vec![], vec![2, 0, 1]).unwrap();
        let (input, adapter) = adapt_input(&reader, upstream, &desired, /* keyed */ false).unwrap();
        let adapter = adapter.unwrap();
        assert_eq!(
            adapter
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["V1", "V2", "V0"]
        );
        assert_eq!(input.permutation(), &desired);
        assert_eq!(
            input.collection().fingerprint(),
            adapter.output().fingerprint()
        );
        assert_eq!(
            adapter.output().fingerprint(),
            adapter.content_fingerprint()
        );
    }

    #[test]
    fn empty_key_arrangement_adapters_keep_the_keyed_representation() {
        let program = program(".decl R(a:int32,b:int32)\n.input R\n.output R\n");
        let reader = Collection::from_relation(
            &program.relations()[0],
            program.relations()[0].input_mutability(),
        );
        let upstream = InputRewrite::try_new(
            Arc::new(reader.clone()),
            LayoutPermutation::identity((0, 2)),
        )
        .unwrap();
        let desired = LayoutPermutation::try_new(vec![], vec![1, 0]).unwrap();
        let (_, adapter) = adapt_input(&reader, upstream, &desired, /* keyed */ true).unwrap();
        let adapter = adapter.unwrap();
        assert_eq!(adapter.operation(), Operation::KvToKv);
        assert!(adapter.flow().key().is_empty());
        assert_eq!(
            adapter
                .flow()
                .value()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["V1", "V0"],
        );
    }
}
