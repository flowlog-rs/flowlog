<p align="center">
  <img src="https://raw.githubusercontent.com/flowlog-rs/flowlog/main/FlowLog.png" alt="FlowLog Logo" width="320"/>
</p>


<p align="center">
  <a href="https://crates.io/crates/flowlog-build"><img alt="flowlog-build on crates.io" src="https://img.shields.io/crates/v/flowlog-build?style=flat-square&logo=rust&label=flowlog-build&color=76B900"/></a>
  <a href="https://docs.rs/flowlog-build"><img alt="flowlog-build docs" src="https://img.shields.io/docsrs/flowlog-build?style=flat-square&logo=docsdotrs&label=docs&color=76B900"/></a>
  &nbsp;
  <a href="https://crates.io/crates/flowlog-runtime"><img alt="flowlog-runtime on crates.io" src="https://img.shields.io/crates/v/flowlog-runtime?style=flat-square&logo=rust&label=flowlog-runtime&color=76B900"/></a>
  <a href="https://docs.rs/flowlog-runtime"><img alt="flowlog-runtime docs" src="https://img.shields.io/docsrs/flowlog-runtime?style=flat-square&logo=docsdotrs&label=docs&color=76B900"/></a>
  &nbsp;
  <a href="#license"><img alt="License: MIT OR Apache-2.0" src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-76B900?style=flat-square"/></a>
</p>

> **status** · under active development; interfaces may change.

FlowLog compiles Datalog into efficient and scalable [Differential Dataflow](https://github.com/TimelyDataflow/differential-dataflow) rust executables.</h3> As such, FlowLog has first-class **incremental maintenance** — outputs update without recomputation as facts change. On DOOP points-to it runs **~3.9× faster than Soufflé** across 20 DaCapo programs (geomean, 16 threads).

## Quick Start

**1 — Install the toolchain.** One-time setup — Rust (stable) and required OS packages, then a `cargo check` smoke test.

```bash
$ bash env/env.sh     # Linux / macOS
PS> .\env\env.ps1     # Windows (elevated PowerShell)
```

**2 — Build.** The compiler lands at `target/release/flowlog-compiler`.

```bash
$ cargo build --release
```

**3 — Run an example.** `example/graph_analysis/reach.dl` — nodes reachable from a seed set:

```datalog
.decl Source(id: int32)
.input Source(IO="file", filename="Source.csv", delimiter=",")
.decl Arc(x: int32, y: int32)
.input Arc(IO="file", filename="Arc.csv", delimiter=",")

.decl Reach(id: int32)
Reach(y) :- Source(y).
Reach(y) :- Reach(x), Arc(x,y).
.printsize Reach
```

Make a tiny dataset, then compile and run:

```bash
$ mkdir -p reach
$ printf '1\n'        > reach/Source.csv
$ printf '1,2\n2,3\n' > reach/Arc.csv

# Compile to a binary, then run it on 4 worker threads
$ target/release/flowlog-compiler example/graph_analysis/reach.dl -F reach -o reach_bin -D -
$ ./reach_bin -w 4
```

Flag reference: [Compiler CLI](#compiler-cli). For incremental mode and the profiler, see <https://www.flowlog-rs.com/>.

**Static, append and mutable inputs.** An input relation is `static` unless its `.decl` says otherwise: it is loaded once and never changes. Declaring an input `append` or `mutable` compiles an incremental program, which accepts updates after the first load: insertions only for an `append` relation, insertions and deletions for a `mutable` one. An append relation keeps the cheaper presence weights of batch evaluation, so a program that only ever grows should prefer it. The three can mix in one program; the work that reads only static inputs runs once:

```datalog
.decl Visited(x: int32) append
.decl Arc(x: int32, y: int32) mutable
```

**Recursion limit.** A recursive rule runs until its rows stop changing. An executable fails a loop that still changes after 65,535 iterations, or after `N` with `--error-at-recursion-limit N`. With `--return-at-recursion-limit N` it returns what `N` iterations derive instead, and prints a `warning:` line on stderr for each relation still changing when it stopped; any row derived from that loop may be missing too, and a lattice value or a negation that reads it may be wrong. Library engines take the same limit through `with_recursion_limit`, and return the warnings beside the results.

## System requirements

FlowLog's performance and stability depend on a number of host and OS-level
settings. For example, on Linux a large analysis can abort with `memory
allocation of <N> bytes failed` even when memory is plentiful, because the
allocator maps many memory regions and exhausts a low
`vm.max_map_count`. Raising it resolves this:

```console
$ sudo sysctl -w vm.max_map_count=1048576
```

Before running, review the recommended host configuration in the setup guide:
<https://www.flowlog-rs.com/tutorial/getting-started/system-config>.

## Architecture

A `.dl` program compiles through five stages; three side modules assist the planner and codegen:

```text
                                                   profiler
                                                       ┊
                                                       ↓
.dl → parser → typechecker → stratifier → planner → codegen → executable
                                             ↑
                                             ┊
                                    catalog · optimizer
```

**Pipeline**

- **parser** — `.dl` → typed AST, each node source-located.
- **typechecker** — resolves literal types (`1` → `int32`).
- **stratifier** — groups rules into dependency-ordered strata; a stratum with a cycle recurses to fixpoint.
- **planner** — lowers rules to a Differential Dataflow plan, sharing sub-plans to reuse arrangements.
- **codegen** — emits the plan as Timely + Differential Dataflow Rust.

**Side modules**

- **catalog** — per-rule metadata for the planner (signatures, pushdown filters, range checks).
- **optimizer** — join ordering that avoids cross products, along a join tree where one exists; worst-case optimal joins (WIP).
- **profiler** — runtime metrics from Timely / Differential Dataflow operators.

**Crates**

- **`flowlog-build`** — library; compile `.dl` to Rust from `build.rs`.
- **`flowlog-compiler`** — CLI; compile `.dl` to a standalone executable.
- **`flowlog-parser`** — library; the parser and typechecker, from `.dl` to a typed `Program`.
- **`flowlog-planner`** — library; the stratifier and planner, plus the catalog and optimizer.
- **`flowlog-codegen`** — library; the code generator both frontends share.
- **`flowlog-common`** — library; shared primitives for the pipeline crates (source map, diagnostics, config).
- **`flowlog-runtime`** — library; what generated code runs on (IO, interning, operators, transactions). Add it to `[dependencies]` in library mode; `flowlog-compiler` adds it to the executables it builds.
- **`flowlog-profiler`** — library; the profiling model: the plan graph, and the reader that joins a profiled run's metrics onto it.
- **`flowlog-visualizer`** — CLI; render a profiled run as a self-contained HTML report.

## Compiler CLI

```bash
$ flowlog-compiler <PROGRAM> [OPTIONS]
```

`<PROGRAM>` is a path to a `.dl` file, or `all` / `--all` to compile every program in `example/`. Common options:

- `-F, --fact-dir <DIR>` — default directory for relative `.input` filenames; the executable can override it at runtime.
- `-o <PATH>` — output executable path; defaults to the program stem (`reach.dl` → `./reach`).
- `-D, --output-dir <DIR>` — default directory for `.output` files; `-` prints tuples to stdout. The executable can override it at runtime.
- `-B, --build-dir <DIR>` — keep the generated Rust project in this directory for subsequent builds.
- `-T, --target-dir <DIR>` — share Cargo artifacts across build directories; overrides `CARGO_TARGET_DIR`. Relative paths start at the compiler's working directory.
- `--str-intern` — intern string columns at load for faster joins and lower memory (off by default).
- `--join-references` defers expansion of static branches in recursive rules. It is off by default. For example, in `T(x,b) :- T(a,b), S(a,c), S(c,x).`, the planner can attach a reference to each matching group of `x` values before entering the loop. The head can merge groups that share an output prefix. Rules with only one join keep their ordinary plan. Set `FLOWLOG_RUNTIME_PATH="$PWD/flowlog-runtime"` to use the local runtime. Library builds can use `Builder::join_references(true)`.
- `-P, --profile` — collect execution statistics.
- `-h, --help` — full help text.

## Testing

A green oracle run is the definition of correct — see [`tests/README.md`](tests/README.md) for per-suite contracts and recipes.

### vs Soufflé — DOOP

On DOOP **default** points-to analysis (`doop/default.dl`) across all 20 [DaCapo](https://www.dacapobench.org/) programs at **16 threads** (FlowLog `-w 16`, Soufflé compiled and run with `-j 16`). All 20 match on **26 shared relation row counts**, including `VarPointsTo`.

<p align="center">
  <img src="docs/doop-time.png" alt="DOOP run time — FlowLog vs Soufflé" width="820"/>
</p>

**Run time** (run only; one-off compile excluded) — FlowLog is faster on **19/20** (all but jython), geomean **3.87×** (range 0.95–7.36×).

<p align="center">
  <img src="docs/doop-memory.png" alt="DOOP peak memory — FlowLog vs Soufflé" width="820"/>
</p>

**Peak memory** — Soufflé is leaner: Soufflé/FlowLog geomean **0.61×** (FlowLog trades memory for speed).

Benchmark suite: [`flowlog-bench`](https://github.com/flowlog-rs/flowlog-bench).

## Publication

> **FlowLog: Efficient and Extensible Datalog via Incrementality**  
> Hangdong Zhao, Zhenghong Yu, Srinag Rao, Simon Frisk, Zhiwei Fan, Paraschos Koutris  
> VLDB 2026, Boston

- **Paper** — [PVLDB Vol. 19](https://www.vldb.org/pvldb/vol19/p361-zhao.pdf)
- **Artifacts** — [flowlog-rs/vldb26-artifact](https://github.com/flowlog-rs/vldb26-artifact)

## Contributing

Issues and pull requests are welcome. Target `main` and sign off your commits with `git commit -s`. PRs must pass CI before merge. See the [contributor guide](AGENTS.md) and [release process](docs/dev/releases.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in FlowLog by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

**Let's make Datalog fast — and incremental.**
