<p align="center">
  <img src="https://raw.githubusercontent.com/flowlog-rs/flowlog/main/FlowLog.png" alt="FlowLog Logo" width="320"/>
</p>

<p align="center">
  <h3 align="center">Build-script integration for FlowLog — compile Datalog (<code>.dl</code>) programs into Rust at <code>cargo build</code> time.</h3>
</p>

<p align="center">
  <a href="#setup">Setup</a> •
  <a href="#advanced-options">Advanced Options</a> •
  <a href="https://docs.rs/flowlog-build">API Docs</a> •
  <a href="https://github.com/flowlog-rs/flowlog">FlowLog Repo</a>
</p>

<p align="center">
  <a href="https://crates.io/crates/flowlog-build"><img src="https://img.shields.io/crates/v/flowlog-build.svg" alt="flowlog-build on crates.io"/></a>
  <a href="https://docs.rs/flowlog-build"><img src="https://docs.rs/flowlog-build/badge.svg" alt="flowlog-build docs"/></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg" alt="License"/></a>
</p>

**Status:** FlowLog is under active development; interfaces may change without notice.

---

`flowlog-build` compiles a Datalog (`.dl`) program into a Rust module your
crate `include!`s from `build.rs`. It pairs with
[`flowlog-runtime`](https://crates.io/crates/flowlog-runtime), which supplies
the dataflow primitives the generated code depends on.

If you want a standalone Datalog-to-Rust CLI instead of a build-script
integration, see the `flowlog-compiler` binary in the
[FlowLog repo](https://github.com/flowlog-rs/flowlog).

## Setup

```toml
# Cargo.toml
[dependencies]
flowlog-runtime = "0.7"

[build-dependencies]
flowlog-build = "0.8"
```

```rust,no_run
// build.rs
fn main() -> std::io::Result<()> {
    flowlog_build::compile("policy.dl")
}
```

```rust,ignore
// src/lib.rs
pub mod policy {
    include!(concat!(env!("OUT_DIR"), "/policy.rs"));
}

use policy::BatchEngine;

let mut engine = BatchEngine::new(4); // 4 timely workers
engine.insert_edge(vec![(1, 2), (2, 3)]);
let results = engine.run();
```

The generated module exposes one `insert_<relation>` method per input
relation declared in the `.dl` program, plus a `run()` that returns all
output relations.

## Advanced Options

Use `Builder` when you need multiple programs, include directories, UDFs,
or non-default codegen flags:

```rust,no_run
use flowlog_build::Builder;

// build.rs
fn main() {
    if let Err(err) = Builder::default()
        .string_intern(true)    // intern string-typed columns at ingest
        .udf_file("src/udf.rs") // included as `mod udf` in generated code
        .compile(
            &["policy.dl", "auth.dl"],
            &["shared/includes"],
        )
    {
        eprintln!("{err}");
        std::process::exit(1);
    }
}
```

See the [API docs](https://docs.rs/flowlog-build) for the full `Builder` surface.

## Recursion Limit

A recursive rule runs until its rows stop changing. An engine fails a loop
that still changes after `RecursionLimit::MAX` (65,535) iterations; pass a
lower limit to fail sooner, or to return what its iterations derive:

```rust,ignore
use std::num::NonZero;
use flowlog_runtime::RecursionLimit;

// `run()` panics, naming the relation, once a loop needs more iterations.
let limit = RecursionLimit::error_at(NonZero::new(100).unwrap());

// `run()` returns, and `results.warnings` names each relation still changing.
let limit = RecursionLimit::return_at(NonZero::new(100).unwrap());
let mut engine = BatchEngine::with_recursion_limit(4, limit);
let results = engine.run();
for warning in &results.warnings {
    eprintln!("warning: {warning}");
}
```

- **Conservative.** A loop warns, or fails, when it still changes in its
  last iteration, even if the next one would have changed nothing.
- **Downstream.** A warning names each relation still changing when its
  loop stopped. The loop's other relations, and every rule that reads
  them, may miss rows too, or be wrong: a lattice value short of its
  bound, a negation over a missing row.
- **Sticky.** An `IncrementalEngine` keeps a loop's warning in every later
  commit's results: a static or append loop never derives the rows it
  missed. A mutable loop recomputes each epoch, and stays listed too.
- **Reserved.** The results name their warnings `warnings`, so no output
  relation can.

## Lite Engines

A batch program that is not profiled and uses no aggregate, choice, or
lattice can build a lite engine: `run()` computes each rule on the calling
thread, with no timely workers to start. It takes the same inputs and
returns the same results, and it needs neither timely nor differential
dataflow, so a host whose engines are all lite can turn off the runtime's
default `dataflow` feature:

```toml
# Cargo.toml
[dependencies]
flowlog-runtime = { version = "0.7", default-features = false }
```

```rust,no_run
// build.rs
use flowlog_build::Builder;
use flowlog_build::Lite;

fn main() {
    Builder::default()
        .lite(Lite::Required)
        .compile(&["policy.dl"], &[] as &[&std::path::Path])
        .expect("policy.dl builds a lite engine");
}
```

| `Lite` | Builds |
| --- | --- |
| `Off` (default) | a timely dataflow |
| `Preferred` | a lite engine if one can run the program, a dataflow otherwise |
| `Required` | a lite engine, or a compile error naming why one cannot |

## Profiling limitations

Enable profiling with `Builder::profile(true)`. Heap measurements require
the host to install `flowlog_runtime::profile::ProfilingAlloc` as its global
allocator; otherwise heap columns show `n/a`.

Only sequential profiled executions are supported within one process:

- Finish the previous batch run, or drop the incremental engine so its
  workers are joined, before starting another profiled execution.
- Drop the previous results and any other allocations retained from its
  workers, including application caches. When a worker index is reused,
  its counters are cleared only if all of its tracked allocations have
  been freed. Otherwise registration is rejected, a diagnostic is printed,
  and that worker's new heap measurements show `n/a`; execution and timing
  profiling continue.
- Concurrent profiled executions share process-global worker counters and
  are unsupported, even when they run different programs.
- Each execution replaces the program's previous profiling logs. Copy
  `<stem>_log/` before the next run if you need to keep them.
- Saved profiling logs must match the current format. Older log formats
  are not supported.

## Error Rendering

The free `compile()` function renders any pipeline diagnostic against the
source map and surfaces it through `io::Error`, so `cargo build` shows a
source-annotated error. `Builder::compile` returns the structured
`BoxError` instead if you want to format it yourself.

## License

MIT OR Apache-2.0, at your option — see [LICENSE-MIT](./LICENSE-MIT) and [LICENSE-APACHE](./LICENSE-APACHE).
