//! Shared pipeline configuration.

use std::path::Path;

/// Shared pipeline configuration consumed by parse, plan, and codegen.
#[derive(Debug, Clone, Default)]
pub struct Config {
    /// Path to the Datalog (.dl) program file.
    pub program: String,
    /// Collect per-rule execution statistics (timing, tuple counts).
    pub profile: bool,
    /// Intern string columns as compact integer keys at load time.
    pub str_intern: bool,
    /// Search for column orders and join directions that cost less sorting
    /// than the planned ones, and rewrite the plan to them.
    pub optimize_layouts: bool,
    /// Path to a Rust source file containing UDF implementations.
    pub udf_file: Option<String>,
    /// Extra search directories for `.include` directives.
    pub include_dirs: Vec<String>,
    /// Whether `.output` relations drain to stdout (`-D -`) rather than files.
    /// Derived by the CLI from `--output-dir`; always `false` in library mode.
    pub output_to_stdout: bool,
    /// When set, fact strings are interned serially rather than in parallel.
    /// Interning order, and therefore `ord(_)` values, is then deterministic
    /// across worker counts (`-w N` matches `-w 1`).
    pub serialize_load: bool,
    /// Milliseconds between periodic metric flushes while a profiled run is
    /// executing, so a long or interrupted run still leaves the latest
    /// snapshot on disk. `0` flushes only at each natural write point (batch:
    /// after the run drains; incremental: after each transaction commits). A
    /// non-zero interval additionally re-dumps the in-flight tables mid-run.
    pub metrics_flush_interval_ms: u64,
    /// Whether a batch engine is to be lite; see [`Lite`].
    pub lite: Lite,
}

impl Config {
    /// Path to the Datalog (.dl) program file.
    pub fn program(&self) -> &str {
        &self.program
    }

    /// The program's file stem (e.g. `galen` for `galen.dl`), or
    /// `unknown_program` if the path has no usable stem.
    pub fn program_name(&self) -> String {
        program_stem(&self.program).to_string()
    }

    /// Returns `true` when operator-level profiling is on.
    pub fn profiling_enabled(&self) -> bool {
        self.profile
    }

    /// Returns `true` when string columns are interned as compact integer
    /// keys at load time.
    pub fn str_intern_enabled(&self) -> bool {
        self.str_intern
    }

    /// Returns `true` when the planner searches for column orders and join
    /// directions that cost less sorting than the planned ones.
    pub fn layout_optimization_enabled(&self) -> bool {
        self.optimize_layouts
    }

    /// Path to the user-supplied UDF implementation file, if any.
    pub fn udf_file(&self) -> Option<&str> {
        self.udf_file.as_deref()
    }

    /// Extra `.include` search directories.
    pub fn include_dirs(&self) -> Vec<&Path> {
        self.include_dirs.iter().map(Path::new).collect()
    }

    /// Returns `true` when `.output` relations drain to stdout rather than
    /// files.
    pub fn output_to_stdout(&self) -> bool {
        self.output_to_stdout
    }

    /// Returns `true` when fact-string interning must run serially to keep
    /// `ord(_)` deterministic.
    pub fn serialize_load(&self) -> bool {
        self.serialize_load
    }

    /// Whether a batch engine is to be lite; see [`Lite`].
    pub fn lite(&self) -> Lite {
        self.lite
    }

    /// Milliseconds between periodic metric flushes; `0` disables them.
    pub fn metrics_flush_interval_ms(&self) -> u64 {
        self.metrics_flush_interval_ms
    }
}

/// Whether a batch engine is to be lite: each operator computed where it
/// is called, over rows in memory, on the calling thread, rather than
/// built into a timely dataflow. A lite engine runs a batch program that
/// is not profiled and uses no aggregate, choice, or lattice.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Lite {
    /// Build a timely dataflow.
    #[default]
    Off,
    /// Build a lite engine when one can run the program, and a timely
    /// dataflow otherwise.
    Preferred,
    /// Build a lite engine, which needs neither timely nor differential
    /// dataflow; codegen rejects a program a lite engine cannot run.
    Required,
}

/// File stem of a program path (e.g. `galen` for `path/to/galen.dl`), or
/// `unknown_program` if the path has no usable stem.
pub fn program_stem(program: &str) -> &str {
    Path::new(program)
        .file_stem()
        .and_then(|stem| stem.to_str())
        .unwrap_or("unknown_program")
}
