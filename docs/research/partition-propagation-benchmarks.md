# Partition propagation: historical benchmark report

These experiments measured the frozen 2026-11-20 implementation after arity
ordering, with fixed layouts and join plans. Each experiment below has its
own samples; repeat runs do not replace the original measurements. This
stacked PR retains its `arity-order/greedy-optm` parent layout optimizer,
which differs from the frozen benchmark optimizer. These results describe
the earlier experiments, not a performance rerun of this PR checkout.

## Four-way comparison used to select foldhash + propagation

All four groups used 32 workers, CPU 0-31 and NUMA memory node 0. Each group
had one warmup and three measured runs per workload. Configurations were
interleaved, with their order rotated by workload and round. The generated
Rust, physical layout, join order and partition projection were held fixed.
For each hasher, propagation was toggled on the same executable with
`FLOWLOG_SUBSET_PARTITION=0/1`.

Time is the median `Dataflow executed` duration in seconds; it excludes
compilation. RSS is the median of whole-process maximum RSS from GNU time,
in MiB. Timing runs disabled profiling, placement validation and counters.
Both binaries used opt-level 2 and panic abort. The FNV variant changed
Differential Dataflow 0.26.0's default hash from foldhash quality FixedState
(seed 0) to 64-bit FNV-1a; ordinary HashMaps and interners were unchanged.
This PR retains foldhash.

### Dataflow time (seconds)

| Workload | foldhash | FNV | foldhash + propagation | FNV + propagation |
| --- | ---: | ---: | ---: | ---: |
|TC / G10K-0.001|6.484|6.537|5.719|5.566|
|SG / G10K-0.001|20.823|18.528|18.280|17.534|
|CRDT|2.722|2.986|2.588|2.721|
|CVC5|6.209|6.579|6.006|6.595|
|Z3|8.860|9.077|8.131|8.399|
|DOOP / batik|8.381|7.924|8.147|7.913|
|DOOP / avrora|1.577|1.559|1.540|1.692|
|Sum of medians|55.055|53.190|50.412|50.421|

The geometric mean of per-workload median time ratios improved by **6.58%**
for foldhash + propagation against foldhash with full-key exchange. FNV
alone changed it by -0.01%; FNV + propagation improved it by 4.25% against
the foldhash baseline. Within propagation-enabled runs, switching to FNV
was 2.49% slower by this geometric mean: 3 cases improved and 4 regressed.
The sum of medians for the two propagation groups was 50.412s and 50.421s.
A sum of medians is not a measured end-to-end batch duration.

### Peak RSS (MiB)

| Workload | foldhash | FNV | foldhash + propagation | FNV + propagation |
| --- | ---: | ---: | ---: | ---: |
|TC / G10K-0.001|4929.7|4722.5|4806.5|5189.5|
|SG / G10K-0.001|7246.1|8191.4|7500.4|8129.6|
|CRDT|343.4|313.4|339.4|327.3|
|CVC5|2717.4|2786.5|2773.8|2729.0|
|Z3|6612.1|6542.2|6622.0|6594.1|
|DOOP / batik|4211.5|4232.0|4253.0|4249.4|
|DOOP / avrora|1686.4|1690.1|1634.4|1625.2|

With propagation enabled, changing foldhash to FNV increased TC and SG peak
RSS by 7.97% and 8.39%. The hash also changes worker placement, batching and
scheduling; the timing difference cannot be attributed solely to hash
computation overhead.

### Validation and scope

- All 112 executions succeeded: 28 warmups and 84 measured runs, with 1,344
  output-count checks. Full-size runs checked counts, not materialized sets.
- Small-data correctness: 24 executions and 144 complete-relation comparisons
  across the four groups and 1, 4, 32 workers, including duplicate counts.
- Seven full-data preflight cases passed with propagation enabled. Input
  contents, frozen generated source and executable hashes were unchanged.
- The FNV experiment recorded 637 passing runtime tests and 3 known FNV
  distribution-test failures; those failures were not hidden or removed.
- Independent audit: 4,702 checks, zero audit errors.
- This comparison covers seven cases, including DOOP Batik and Avrora. It
  does not include the other DOOP datasets or Jython. Those were tested in
  separate foldhash-only experiments below.

## Earlier foldhash propagation experiment

Same fixed-plan methodology, 32 workers, one warmup and three measured runs
per mode. TC and SG used G10K-0.001 and each produced 100,000,000 output rows.

| Workload | Full key (s) | Propagated (s) | Time change | Full RSS (MiB) | Propagated RSS (MiB) | RSS change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| tc.dl=G10K-0.001 | 6.326 | 5.703 | -9.85% | 4873.1 | 4683.2 | -3.90% |
| sg.dl=G10K-0.001 | 20.954 | 18.318 | -12.58% | 7329.5 | 7564.8 | +3.21% |
| crdt.dl=crdt | 2.630 | 2.868 | +9.06% | 335.3 | 339.4 | +1.20% |
| cvc5.dl=cvc5 | 5.919 | 6.105 | +3.15% | 2761.7 | 2748.2 | -0.49% |
| z3.dl=z3 | 8.805 | 8.227 | -6.57% | 6678.1 | 6664.0 | -0.21% |
| doop.dl=batik | 8.235 | 8.251 | +0.19% | 4213.2 | 4233.6 | +0.48% |
| doop.dl=avrora | 1.569 | 1.501 | -4.35% | 1651.6 | 1631.4 | -1.22% |

The original CRDT median regression of 9.06% did not persist in a separate
repeat with one warmup and five measured runs per mode: 2.819s -> 2.771s
(-1.70%), ranges [2.613, 3.098] and [2.539, 2.892] seconds. The original CVC5
and Batik sample ranges also overlap. The repeat was kept separate rather
than replacing the original results.

### Proven local boundaries in the frozen generated plans

| Query | Planned partition boundaries | Proven local boundaries |
| --- | ---: | ---: |
| tc | 5 | 1 |
| sg | 6 | 2 |
| crdt | 49 | 33 |
| cvc5 | 121 | 34 |
| z3 | 121 | 34 |
| doop | 276 | 110 |

These are logical API boundaries. Arrangements and deduplication still run;
the optimization changes their input channel. For TC, routing Tc(x,y) by y
lets the next iteration's Tc(x,z) arrangement use a local channel. The join
output is still routed by z and needs an exchange when written back by y.

Fourteen separate diagnostic runs checked 54,656 worker records, 1,708
channel groups and 168 output counts. Remote update counts decreased by
9.03% (TC), 3.18% (SG), 40.16% (CRDT), 4.35% (CVC5), 30.74% (Z3), 7.01%
(Batik) and 16.59% (Avrora). These are received updates accumulated across
channels, not unique tuples, bytes or CPU work. Batik's existing channel
hotspot (about 90.9% on one worker) remained in both modes.

Correctness included 60 complete-output comparisons for ten relations at
1/4/32 workers in both modes, all full-data preflight counts and placement
checks, and 672 output-count checks over 56 benchmark executions. An audit
also checked the ordered hash projections on 223 generated join/antijoin
pairs. All 640 runtime tests passed in each of three routing configurations.

The first prototype's raw-collection/trace confusion was found and fixed
before the final measurements. In its minimal regression, Wide had 16 rows
and Narrow should have had 16; the old version returned 3 Narrow rows at 4
workers and 1 at 32 workers. The corrected implementation returned both
complete 16-row relations. That regression is included in this PR.

## DOOP: 19 datasets, excluding Jython

The same frozen executable was used in both modes. Each dataset/mode had
one warmup and three measured runs, 32 workers on CPU 0-31 and NUMA node 0.
Paired run order alternated; queries ran sequentially without concurrent
compilation. Times and RSS are medians with the definitions above.

| Dataset | Full key (s) | Propagated (s) | Time change | Full RSS (MiB) | Propagated RSS (MiB) | RSS change | Faster pairs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
|avrora|1.568|1.503|-4.13%|1683.2|1645.4|-2.25%|3/3|
|batik|8.335|8.223|-1.35%|4234.1|4243.8|+0.23%|2/3|
|biojava|2.925|2.808|-4.02%|2679.5|2716.1|+1.37%|3/3|
|cassandra|1.208|1.300|+7.62%|1465.8|1346.9|-8.11%|2/3|
|eclipse|8.300|8.283|-0.20%|3763.2|3705.4|-1.54%|2/3|
|fop|7.728|7.631|-1.26%|4355.6|4466.6|+2.55%|3/3|
|graphchi|2.693|2.565|-4.78%|2695.3|2659.6|-1.32%|3/3|
|h2|7.081|6.969|-1.59%|4425.9|4376.5|-1.12%|3/3|
|h2o|10.547|10.417|-1.23%|7338.3|7322.0|-0.22%|2/3|
|jme|2.282|2.155|-5.55%|2155.6|2169.9|+0.66%|2/3|
|kafka|2.493|2.413|-3.21%|2707.7|2635.5|-2.66%|3/3|
|luindex|2.297|2.308|+0.48%|1753.7|1781.1|+1.56%|1/3|
|lusearch|1.937|1.882|-2.82%|1555.7|1457.4|-6.32%|2/3|
|pmd|2.791|2.750|-1.46%|2355.7|2343.2|-0.53%|3/3|
|spring|5.950|5.954|+0.08%|3713.8|3660.5|-1.43%|1/3|
|sunflow|3.553|3.440|-3.18%|2504.9|2513.1|+0.33%|3/3|
|tomcat|1.782|1.754|-1.58%|1554.9|1546.3|-0.55%|2/3|
|xalan|1.956|1.836|-6.12%|1924.8|1901.2|-1.23%|2/3|
|zxing|2.038|1.957|-4.01%|1862.8|1882.4|+1.05%|3/3|

Propagation had lower median time on 16 datasets and higher median time on
3. The geometric mean of median time ratios changed by -2.06%; the sum of
medians changed from 77.464s to 76.148s (-1.70%). Nine datasets improved in
all three paired rounds; none regressed in all three.

Cassandra was repeated independently because the original median regression
exceeded 5%. With one warmup and six measured runs per mode, its medians were
1.168s -> 1.198s (+2.55%), RSS 1419.6 -> 1335.4 MiB, while propagation was
faster in 5/6 pairs. The paired time-ratio geometric mean was -3.36%, with
individual pairs from -13.71% to +19.85%. A ratio of independent medians and
a statistic of paired ratios can differ; these noisy samples do not establish
a stable slowdown.

All 152 main executions passed all 26 output-count checks (3,952 checks).
All 14 Cassandra repeat executions also passed (364 checks). Full output
sets were not materialized. The 608 actual input files across 19 datasets,
the executable and generated plan were unchanged by content hash.

## DOOP/Jython: two executions per mode

32 workers, the same frozen executable, CPU 0-31 and NUMA node 0. Execution
order was full, propagation, propagation, full, with no extra warmup.

| Round | Mode | Dataflow time (s) | Peak RSS (MiB) |
| --- | --- | ---: | ---: |
| 1 | Full key | 256.308 | 33823.9 |
| 1 | Propagation | 257.653 | 35624.4 |
| 2 | Propagation | 257.654 | 34680.1 |
| 2 | Full key | 258.059 | 34140.3 |

Mean time: 257.183s -> 257.653s (+0.18%). Mean peak RSS: 33982.1 -> 35152.2
MiB (+3.44%). Two samples per mode are insufficient to establish a stable
performance change. All four executions passed 26 output-count checks each
(104 checks), including VarPointsTo = 438,304,400. Inputs and artifacts were
unchanged by hash; an independent audit passed 309 checks. Complete output
sets were not materialized.

## Original records on the experiment host

- Four-way report and raw runs: `/data/flowlog-fnv-partition-20261120/REPORT.md`
  and `results/factorial/runs.json` in that directory.
- Initial propagation report: `/data/flowlog-subset-partition-20261120/REPORT.md`;
  raw summaries, CRDT repeats and channel diagnostics are under `results/`.
- DOOP report: `/data/flowlog-doop-subset-20261120/REPORT.md`; raw samples,
  per-case ranges and the Cassandra repeat are under `results/`.
- Jython report: `/data/flowlog-jython-subset-20261120/REPORT.md`; per-execution
  records are under `results/`.

These paths identify preserved local evidence, not public download URLs.
Timing samples from these separate experiments have not been pooled.
