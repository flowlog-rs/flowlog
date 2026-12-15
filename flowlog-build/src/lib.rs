//! Build-script integration for FlowLog library mode.
//!
//! Compiles a `.dl` program into a Rust module your crate `include!`s
//! from `build.rs`.
//!
//! # Minimal
//!
//! ```no_run
//! // build.rs
//! fn main() -> std::io::Result<()> {
//!     flowlog_build::compile("policy.dl")
//! }
//! ```
//!
//! ```ignore
//! // src/lib.rs
//! pub mod policy { include!(concat!(env!("OUT_DIR"), "/policy.rs")); }
//!
//! use policy::BatchEngine;
//! let mut engine = BatchEngine::new(4);
//! engine.insert_edge(vec![(1, 2), (2, 3)]);
//! let results = engine.run();
//! ```
//!
//! # Recursion limit
//!
//! A loop runs until its rows stop changing, and fails the run if it still
//! changes after `RecursionLimit::MAX` iterations. Pass a lower limit to
//! fail sooner, or to return what its iterations derive, with a warning for
//! each relation still changing when its loop stopped:
//!
//! ```ignore
//! use std::num::NonZero;
//! use flowlog_runtime::RecursionLimit;
//!
//! let limit = RecursionLimit::return_at(NonZero::new(100).unwrap());
//! let mut engine = BatchEngine::with_recursion_limit(4, limit);
//! engine.insert_edge(vec![(1, 2), (2, 3)]);
//! let results = engine.run();
//! for warning in &results.warnings {
//!     eprintln!("warning: {warning}");
//! }
//! ```
//!
//! Every row derived from a stopped loop, in its other relations or in later
//! rules, may be missing too, and a lattice value or a negation that reads
//! it may be wrong. The results name their warnings `warnings`,
//! so no output relation can.
//!
//! # Lite engines
//!
//! A batch program that is not profiled and uses no aggregate, choice, or
//! lattice can build a lite engine ([`Builder::lite`]): `run()` computes
//! each rule on the calling thread, with no timely workers to start. A lite
//! engine needs neither timely nor differential dataflow, which the host
//! leaves out by turning off the runtime's default `dataflow` feature:
//!
//! ```toml
//! [dependencies]
//! flowlog-runtime = { version = "0.7", default-features = false }
//! ```
//!
//! ```no_run
//! // build.rs
//! use flowlog_build::Builder;
//! use flowlog_build::Lite;
//!
//! Builder::default()
//!     .lite(Lite::Required)
//!     .compile(&["policy.dl"], &[] as &[&std::path::Path])
//!     .expect("policy.dl builds a lite engine");
//! ```
//!
//! # Structured errors
//!
//! [`Builder::compile`] returns a [`BoxError`] for callers that want to
//! render the diagnostic themselves rather than surface it through
//! [`io::Error`]:
//!
//! ```no_run
//! use flowlog_build::Builder;
//!
//! // build.rs
//! if let Err(err) = Builder::default()
//!     .string_intern(true)
//!     .compile(&["policy.dl", "auth.dl"], &[] as &[&std::path::Path])
//! {
//!     eprintln!("{err}");
//!     std::process::exit(1);
//! }
//! ```

// The library-mode build flow: parse -> stratify -> plan -> codegen ->
// assemble -> emit `$OUT_DIR/<stem>.rs`. Binary mode (`flowlog-compiler`)
// drives `flowlog_codegen` itself.
mod assembly;
mod bindings;
mod engine;
mod error;
mod imports;
mod pipeline;
mod results;

use std::env;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;

pub use error::BuildError;
use flowlog_common::BoxError;
pub use flowlog_common::Lite;
use flowlog_common::SourceMap;
use flowlog_common::emit;

/// Compile a single `.dl` program with default options.
///
/// Any pipeline diagnostic is rendered against its source map into the
/// returned [`io::Error`]'s body, so `cargo build` shows a
/// source-annotated message. For structured error access, use
/// [`Builder::compile`].
pub fn compile<P: AsRef<Path>>(program_path: P) -> io::Result<()> {
    let out_dir = cargo_out_dir()?;
    let mut sm = SourceMap::new();
    Builder::default()
        .compile_one(program_path.as_ref(), &out_dir, &mut sm)
        .map_err(|err| {
            let mut buf = Vec::new();
            let _ = emit(&err, &sm, &mut buf);
            io::Error::other(String::from_utf8_lossy(&buf).into_owned())
        })
}

/// Chained configuration for advanced compilation options. For default
/// settings prefer the free [`compile`] function.
#[derive(Default)]
pub struct Builder {
    pub(crate) string_intern: bool,
    pub(crate) optimize_layouts: bool,
    pub(crate) profile: bool,
    pub(crate) include_dirs: Vec<PathBuf>,
    pub(crate) udf_file: Option<PathBuf>,
    pub(crate) metrics_flush_interval_ms: u64,
    pub(crate) lite: Lite,
}

impl Builder {
    /// Enable string interning. User-facing tuple slots stay `String`;
    /// interning is applied at `insert_<rel>` / drain.
    pub fn string_intern(mut self, enabled: bool) -> Self {
        self.string_intern = enabled;
        self
    }

    /// Search for column orders and join directions that sort less, and
    /// plan the program with them. Experimental: the search knows no row
    /// counts and does not promise a faster program.
    pub fn optimize_layouts(mut self, enabled: bool) -> Self {
        self.optimize_layouts = enabled;
        self
    }

    /// Path to the UDF source file, included as `mod udf` inside the
    /// generated module. Generated code calls UDFs as `udf::<fn_name>(...)`.
    pub fn udf_file(mut self, path: impl AsRef<Path>) -> Self {
        self.udf_file = Some(path.as_ref().to_path_buf());
        self
    }

    /// Enables operator-level profiling: the engine records each timely
    /// operator's time, heap, and channel traffic and writes them, with the
    /// plan graph, under `<stem>_log/` in the working directory (batch: once
    /// at the end; incremental: per commit). Heap columns read `n/a` unless
    /// the host installs `flowlog_runtime::profile::ProfilingAlloc` as its
    /// global allocator, which generated code cannot do for it.
    ///
    /// See the [profiling limitations][limits] for sequential execution and
    /// allocation lifetime requirements.
    ///
    /// [limits]: https://github.com/flowlog-rs/flowlog/tree/main/flowlog-build
    pub fn profile(mut self, enabled: bool) -> Self {
        self.profile = enabled;
        self
    }

    /// Whether to build a lite engine; see [`Lite`]. Off by default.
    ///
    /// A lite engine's `run()` computes each operator where it is called,
    /// over rows in memory, on the calling thread, with no timely workers,
    /// so it skips the dataflow's construction, scheduling, and progress
    /// tracking. It needs neither timely nor differential dataflow, so a
    /// host whose engines are all lite can depend on `flowlog-runtime` with
    /// `default-features = false`. A lite engine runs a batch program that
    /// is not profiled and uses no aggregate, choice, or lattice:
    /// [`Lite::Required`] fails to compile any other, naming why, and
    /// [`Lite::Preferred`] builds a dataflow for it.
    pub fn lite(mut self, lite: Lite) -> Self {
        self.lite = lite;
        self
    }

    /// Milliseconds between periodic metric flushes during a profiled run, so
    /// a long or interrupted run still leaves the latest snapshot on disk.
    /// Defaults to `0` (flush only at each natural write point: after a batch
    /// run drains, or after each incremental commit); a non-zero value also
    /// snapshots mid-run. Ignored unless [`Self::profile`] is set.
    pub fn metrics_flush_interval_ms(mut self, ms: u64) -> Self {
        self.metrics_flush_interval_ms = ms;
        self
    }

    /// Compile one or more `.dl` programs. Each input produces a
    /// `<stem>.rs` file under `$OUT_DIR`.
    ///
    /// `include_dirs` is searched for `.include` directives after each
    /// file's own directory. Builder settings apply to every input.
    pub fn compile<P, I>(mut self, program_paths: &[P], include_dirs: &[I]) -> Result<(), BoxError>
    where
        P: AsRef<Path>,
        I: AsRef<Path>,
    {
        self.include_dirs = include_dirs
            .iter()
            .map(|p| p.as_ref().to_path_buf())
            .collect();

        let out_dir = cargo_out_dir().map_err(BuildError::from)?;
        for program_path in program_paths {
            let mut sm = SourceMap::new();
            self.compile_one(program_path.as_ref(), &out_dir, &mut sm)?;
        }
        Ok(())
    }

    /// Compile one `.dl` program, populating the caller's [`SourceMap`]
    /// so any returned [`BoxError`] can be rendered against the source.
    fn compile_one(
        &self,
        program_path: &Path,
        out_dir: &Path,
        sm: &mut SourceMap,
    ) -> Result<(), BoxError> {
        let stem = program_path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| {
                BuildError::from(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "program path has no usable file stem: {}",
                        program_path.display()
                    ),
                ))
            })?;

        let output = pipeline::Pipeline::build(self, program_path, sm)?;
        let source = assembly::assemble(&output).map_err(BuildError::from)?;
        fs::write(out_dir.join(format!("{stem}.rs")), source).map_err(BuildError::from)?;
        self.emit_rerun_if_changed(program_path);
        Ok(())
    }

    /// Emit `cargo:rerun-if-changed` for the program, the UDF file, and
    /// every include directory.
    fn emit_rerun_if_changed(&self, program_path: &Path) {
        println!("cargo:rerun-if-changed={}", program_path.display());
        if let Some(udf) = &self.udf_file {
            println!("cargo:rerun-if-changed={}", udf.display());
        }
        for inc in &self.include_dirs {
            println!("cargo:rerun-if-changed={}", inc.display());
        }
    }
}

fn cargo_out_dir() -> io::Result<PathBuf> {
    env::var_os("OUT_DIR").map(PathBuf::from).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "OUT_DIR not set; run from a build.rs",
        )
    })
}
