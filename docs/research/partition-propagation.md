# Partition propagation after arity ordering

This experimental pass reuses an upstream worker partition when the next
arrangement can prove that it receives all equal keys on the correct worker.
It runs after arity-order rewriting and does not change physical layouts,
join order, complete join keys, or deduplication equality.

Enable it on the generated executable:

```bash
FLOWLOG_SUBSET_PARTITION=1 ./program -w 32
```

With the variable unset or set to `0`, partitioned operators exchange by the
complete key. Hashing uses Differential Dataflow's existing `Hashable`
implementation (foldhash in the locked dependency version). No FNV dependency
or unconditional first-field hashing is introduced.

## Planning

Each arrangement starts with its complete physical key as an ordered hash
projection. Both input arrangements of a join or antijoin belong to the same
partition domain: matching keys must use the same physical positions in the
same order, with the same hash function.

The pass propagates downstream requirements backward through direct field
projections and the common keys of joins. It replaces a domain's projection
only when all its collected demands agree exactly and the replacement is a
strict subset of the current projection. Conflicting consumers retain the
current projection; the pass does not intersect conflicting demands. Each
accepted change removes positions, so feedback cannot cause oscillation.

A forward proof then maps the chosen partition through each transformation.
An arrangement uses a local channel only if every incoming collection has
exactly the required ordered projection. This includes every union branch,
recursive seed, and feedback path. Computed fields and dropped partition
fields prevent a proof. Aggregation domains retain full-key exchanges;
non-static antijoins do not propagate an output partition proof because their
internal signed dedup redistributes rows.

A transformation's raw collection and its arranged trace are separate
sources. Creating `arrange(raw)` redistributes the trace, not `raw` itself.
Maps and bindings that still read `raw` must use its original partition.
`partition_raw_collection` is a four-worker regression for this distinction.

The analysis proves colocation, not balanced load. Hashing a subset can
increase skew; this prototype has no statistics-based skew guard or adaptive
fallback.

## Runtime and diagnostics

`Partition<K>` carries a hash projection and a local-routing proof. Runtime
arrange, dedup, and lookup entry points keep complete keys for comparison and
choose either an exchange or a local channel before execution. A lookup's
query routing must match its trace. Existing callers without a partition
policy retain full-key exchange.

Optional diagnostics:

- `FLOWLOG_SUBSET_VALIDATE=1`: check local input placement and print
  `FLOWLOG_SUBSET_INVALID` on the first mismatch at each boundary. This is a
  diagnostic, not a correction or a fail-fast assertion.
- `FLOWLOG_SUBSET_FORCE_EXCHANGE=1`: retain planned hash projections but force
  an exchange at every partitioned boundary.
- `FLOWLOG_PARTITION_STATS=1`: report received messages and rows per worker and
  channel, including rows sent by the same worker.

For example, run the regression through both lowering paths with propagation
and placement validation enabled:

```bash
FLOWLOG_SUBSET_PARTITION=1 FLOWLOG_SUBSET_VALIDATE=1 \
  bash tests/fixtures/run.sh partition_raw_collection
```

The runtime partition unit tests must also be run with propagation enabled;
without the variable they exercise the full-key fallback:

```bash
FLOWLOG_SUBSET_PARTITION=1 FLOWLOG_SUBSET_VALIDATE=1 \
  cargo test -p flowlog-runtime operators::partition_hash::tests
```

## Historical experiment

The implementation was extracted from the 2026-11-20 four-way hash/propagation
experiment. These are historical dataflow-time medians in seconds, using 32
workers and three measured runs per group after one warmup:

| Workload | foldhash, full key | foldhash, propagation |
| --- | ---: | ---: |
| TC / G10K-0.001 | 6.484 | 5.719 |
| SG / G10K-0.001 | 20.823 | 18.280 |
| CRDT | 2.722 | 2.588 |
| CVC5 | 6.209 | 6.006 |
| Z3 | 8.860 | 8.131 |
| DOOP Batik | 8.381 | 8.147 |
| DOOP Avrora | 1.577 | 1.540 |

The equal-weight geometric mean of elapsed-time ratios decreased by 6.58%.
The experiment held generated source, layout, and join plan fixed between
these two groups and switched propagation at runtime. Runs used CPU 0-31 and
NUMA memory node 0, with interleaved configurations. This is a seven-case
quick test, not the complete benchmark suite; small differences need more
samples.

Provenance on the experiment host:

- Frozen propagation source: `/data/flowlog-subset-partition-20261120/source`.
- Report: `/data/flowlog-fnv-partition-20261120/REPORT.md`.
- Raw records: `/data/flowlog-fnv-partition-20261120/results/factorial/runs.json`.

This stacked branch keeps the layout optimizer from its
`arity-order/greedy-optm` parent (`cc4a69bf`). That parent differs from the
frozen benchmark's layout optimizer. The table is evidence motivating the
prototype, not a new performance measurement of this PR's exact checkout.
