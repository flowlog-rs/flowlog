//! Reader-local slot mappings after a producer changes its physical layout.

use std::collections::HashMap;
use std::sync::Arc;

use flowlog_parser::Atom;

use super::Reordered;
use crate::planner::ArithmeticArgument;
use crate::planner::Collection;
use crate::planner::Constraints;
use crate::planner::FactorArgument;
use crate::planner::Operation;
use crate::planner::PlanError;
use crate::planner::Transformation;
use crate::planner::TransformationArgument;
use crate::planner::TransformationFlow;
use crate::planner::program_planner::physical_layout::column_order::ColumnOrder;
use crate::planner::program_planner::physical_layout::column_order::shown_arity;

/// Returns what `reader` reads once its producer `source` is rewritten:
/// `reader` in the producer's column order and under the producer's
/// fingerprint, with the reader's own column names. The unit input has no
/// producer and is returned as it is.
///
/// # Errors
///
/// Returns an internal error if a non-unit input has no producer, or its
/// producer changes arity or computes another query.
pub(super) fn resolve_upstream_output(
    reader: &Collection,
    source: Option<&Reordered>,
) -> Result<Reordered, PlanError> {
    if reader.fingerprint() == Atom::unit_fingerprint() {
        return Reordered::try_new(
            Arc::new(reader.clone()),
            ColumnOrder::identity(reader.arity()),
        );
    }
    let source = source.ok_or_else(|| {
        PlanError::internal(format!(
            "layout rewrite cannot resolve upstream collection {reader}"
        ))
    })?;
    if reader.arity() != source.order.arity() {
        return Err(PlanError::internal(format!(
            "reader {reader} has arity {}, but its producer's column order has arity {}",
            shown_arity(reader.arity()),
            shown_arity(source.order.arity()),
        )));
    }
    let local = source
        .order
        .apply(reader)?
        .renamed(source.collection.fingerprint());
    // `local` is derived from the reader's own copy, so the checks of
    // `transformation::rewrite` cannot see a producer that emits something
    // else. A canonical form does not carry the reader's column names.
    if local.canonical() != source.collection.canonical() {
        return Err(PlanError::internal(format!(
            "reader {reader} expects {} from its producer {}, which computes {}",
            local.canonical(),
            source.collection,
            source.collection.canonical(),
        )));
    }
    Reordered::try_new(Arc::new(local), source.order.clone())
}

/// Returns the input `reader` reads in the layout `desired`, and the
/// adapter that produces it: `None` when `upstream` already holds its
/// columns that way, otherwise a map for the caller to add to the plan.
/// `owned` is the producer's own copy of what `upstream` holds. The adapter
/// reads and emits it under the producer's column names, so every reader
/// of one producer in one layout gets the same adapter, whatever the reader
/// calls the columns; the input returned carries the reader's names. Keys
/// stay keys and values stay values. `keyed` says the reader takes an
/// arrangement; its adapter stays keyed even with no key columns.
///
/// # Errors
///
/// Returns an internal error if `desired` does not fit the reader's shape
/// or names a slot the producer's column order does not hold.
pub(super) fn adapt_input(
    reader: &Collection,
    upstream: Reordered,
    owned: &Arc<Collection>,
    desired: &ColumnOrder,
    keyed: bool,
) -> Result<(Reordered, Option<Transformation>), PlanError> {
    let target = desired.apply(reader)?;
    if upstream.collection().kv_layout() == target.kv_layout()
        && upstream.collection().canonical() == target.canonical()
    {
        return Ok((
            Reordered::try_new(Arc::clone(upstream.collection()), desired.clone())?,
            None,
        ));
    }
    // Where the producer holds each column `desired` asks for.
    let slots = |is_key, order: &[usize]| {
        order
            .iter()
            .map(|&index| upstream.order().remap_slot(is_key, index))
            .collect::<Result<Vec<usize>, PlanError>>()
    };
    let from_producer = ColumnOrder::try_new(
        slots(/* is_key */ true, desired.key())?,
        slots(/* is_key */ false, desired.value())?,
    )?;
    let expressions = |is_key, slots: &[usize]| {
        slots
            .iter()
            .map(|&slot| ArithmeticArgument {
                init: FactorArgument::Var(TransformationArgument::KV((is_key, slot))),
                rest: Vec::new(),
            })
            .collect::<Vec<_>>()
    };
    let operation = if keyed {
        Operation::KvToKv
    } else {
        Operation::RowToRow
    };
    let adapter = Transformation::map(
        operation,
        Arc::clone(owned),
        Arc::new(from_producer.apply(owned)?),
        TransformationFlow::KVToKV {
            key: Arc::new(expressions(/* is_key */ true, from_producer.key())),
            value: Arc::new(expressions(/* is_key */ false, from_producer.value())),
            constraints: Constraints::new(Vec::new(), Vec::new()),
            compares: Vec::new(),
        },
    )?
    .fingerprinted(&HashMap::new());
    let local = target.renamed(adapter.output().fingerprint());
    let input = Reordered::try_new(Arc::new(local), desired.clone())?;
    Ok((input, Some(adapter)))
}

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::program;

    use super::*;
    use crate::catalog::ArithmeticPos;
    use crate::catalog::AtomArgumentSignature;
    use crate::catalog::AtomSignature;
    use crate::planner::transformation::KeyValueLayout;
    use crate::test_harness::shown;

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
        let order = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();
        let produced = order.apply(&reader).unwrap().renamed(7);
        let source = Reordered::try_new(Arc::new(produced.clone()), order.clone()).unwrap();

        let input = resolve_upstream_output(&reader, Some(&source)).unwrap();

        assert_eq!(input.collection().as_ref(), &produced);
        assert_eq!(input.order(), &order);
    }

    #[test]
    fn a_reader_rejects_a_producer_computing_another_query() {
        let reader = rows("R");
        let order = ColumnOrder::identity((0, 3));
        let source = Reordered::try_new(Arc::new(rows("S")), order).unwrap();

        let error = resolve_upstream_output(&reader, Some(&source)).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("from its producer"));
    }

    #[test]
    fn the_unit_input_resolves_without_a_producer() {
        let unit = rows("R").renamed(Atom::unit_fingerprint());

        let input = resolve_upstream_output(&unit, None).unwrap();

        assert_eq!(input.collection().as_ref(), &unit);
        assert_eq!(input.order(), &ColumnOrder::identity((0, 3)));
    }

    #[test]
    fn a_reader_rejects_a_producer_of_another_arity() {
        let narrower = program(".decl S(a:int32,b:int32)\n.input S\n.output S\n");
        let produced = Collection::from_relation(
            &narrower.relations()[0],
            narrower.relations()[0].input_mutability(),
        );
        let source = Reordered::try_new(Arc::new(produced), ColumnOrder::identity((0, 2))).unwrap();

        let error = resolve_upstream_output(&rows("R"), Some(&source)).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(
            error
                .to_string()
                .contains("has arity (0, 3), but its producer's column order has arity (0, 2)")
        );
    }

    #[test]
    fn a_reader_without_a_producer_is_rejected() {
        let error = resolve_upstream_output(&rows("R"), None).unwrap_err();

        assert!(matches!(error, PlanError::Internal(_)));
        assert!(error.to_string().contains("cannot resolve upstream"));
    }

    #[test]
    fn matching_nondefault_input_layouts_reuse_the_producer() {
        let reader = rows("R");
        let desired = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();
        let source = Arc::new(desired.apply(&reader).unwrap());
        let upstream = Reordered::try_new(Arc::clone(&source), desired.clone()).unwrap();
        let owned = Arc::clone(upstream.collection());
        let (input, adapter) =
            adapt_input(&reader, upstream, &owned, &desired, /* keyed */ false).unwrap();
        assert!(adapter.is_none());
        assert!(Arc::ptr_eq(input.collection(), &source));
    }

    #[test]
    fn input_adapters_compose_requested_and_producer_slot_orders() {
        let reader = rows("R");
        let producer = ColumnOrder::try_new(vec![], vec![1, 2, 0]).unwrap();
        let source = Arc::new(producer.apply(&reader).unwrap());
        let upstream = Reordered::try_new(source, producer).unwrap();
        let desired = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();
        let owned = Arc::clone(upstream.collection());
        let (input, adapter) =
            adapt_input(&reader, upstream, &owned, &desired, /* keyed */ false).unwrap();
        let adapter = adapter.unwrap();
        assert_eq!(shown(adapter.flow().value()), ["V1", "V2", "V0"]);
        assert_eq!(input.order(), &desired);
        assert_eq!(
            input.collection().fingerprint(),
            adapter.output().fingerprint()
        );
        assert_eq!(
            adapter.output().fingerprint(),
            adapter.content_fingerprint()
        );
    }

    /// A rule names the columns it reads by the atom that reads them, so
    /// two readers of one producer can differ in every name.
    #[test]
    fn readers_that_name_the_columns_differently_get_the_same_adapter() {
        let produced = Arc::new(rows("R"));
        let named_by_atom = |atom| {
            let columns = (0..3).map(|column| {
                ArithmeticPos::from_var_signature(AtomArgumentSignature::new(
                    AtomSignature::new(/* is_positive */ true, atom),
                    column,
                ))
            });
            Collection::new(
                produced.fingerprint(),
                "R".to_string(),
                KeyValueLayout::new(Vec::new(), columns.collect()),
                produced.canonical().clone(),
                produced.mutability(),
            )
        };
        let source =
            Reordered::try_new(Arc::clone(&produced), ColumnOrder::identity((0, 3))).unwrap();
        let desired = ColumnOrder::try_new(vec![], vec![2, 0, 1]).unwrap();

        let adapted = [1, 2].map(|atom| {
            let reader = named_by_atom(atom);
            let upstream = resolve_upstream_output(&reader, Some(&source)).unwrap();
            let (input, adapter) = adapt_input(
                &reader, upstream, &produced, &desired, /* keyed */ false,
            )
            .unwrap();
            (reader, input, adapter.unwrap())
        });

        let [
            (first_reader, first_input, first),
            (second_reader, second_input, second),
        ] = adapted;
        assert_ne!(first_reader.kv_layout(), second_reader.kv_layout());
        assert_eq!(first, second);
        assert_eq!(shown(first.flow().value()), ["V2", "V0", "V1"]);
        // Each reader still reads the adapter under its own names.
        let inputs = [(first_reader, first_input), (second_reader, second_input)];
        for (reader, input) in inputs {
            assert_eq!(
                input.collection().fingerprint(),
                first.output().fingerprint()
            );
            assert_eq!(
                input.collection().kv_layout(),
                desired.apply(&reader).unwrap().kv_layout(),
            );
        }
    }

    #[test]
    fn empty_key_arrangement_adapters_keep_the_keyed_representation() {
        let program = program(".decl R(a:int32,b:int32)\n.input R\n.output R\n");
        let reader = Collection::from_relation(
            &program.relations()[0],
            program.relations()[0].input_mutability(),
        );
        let upstream =
            Reordered::try_new(Arc::new(reader.clone()), ColumnOrder::identity((0, 2))).unwrap();
        let desired = ColumnOrder::try_new(vec![], vec![1, 0]).unwrap();
        let owned = Arc::clone(upstream.collection());
        let (_, adapter) =
            adapt_input(&reader, upstream, &owned, &desired, /* keyed */ true).unwrap();
        let adapter = adapter.unwrap();
        assert_eq!(adapter.operation(), Operation::KvToKv);
        assert!(adapter.flow().key().is_empty());
        assert_eq!(shown(adapter.flow().value()), ["V1", "V0"],);
    }
}
