//! Library-mode compilation pipeline.
//!
//! ```text
//! parse -> stratify -> plan -> codegen -> library-mode relation module
//! ```
//!
//! The caller owns the [`SourceMap`] so any [`BoxError`] can be rendered
//! against the parsed source on both success and failure.

use std::io;
use std::path::Path;
use std::path::PathBuf;

use flowlog_codegen::Codegen;
use flowlog_codegen::Skeleton;
use flowlog_codegen::gen_relations;
use flowlog_common::BoxError;
use flowlog_common::Config;
use flowlog_common::Diagnostic;
use flowlog_common::SourceMap;
use flowlog_common::emit;
use flowlog_parser::Program;
use flowlog_planner::planner::ProgramPlanner;
use flowlog_profiler::PlanGraph;
use proc_macro2::TokenStream;

use crate::BuildError;
use crate::Builder;
use crate::bindings::validate_api_surface;

/// Artifacts produced by one compilation, consumed by library-mode assembly.
pub(crate) struct Pipeline {
    pub(crate) config: Config,
    pub(crate) skeleton: Skeleton,
    pub(crate) program: Program,
    /// Relation declarations and worker-local input ownership.
    pub(crate) relations: TokenStream,
}

impl Pipeline {
    /// Runs the pipeline over the program at `program_path` with `builder`'s
    /// options, recording its sources in `sm`.
    pub(crate) fn build(
        builder: &Builder,
        program_path: &Path,
        sm: &mut SourceMap,
    ) -> Result<Self, BoxError> {
        let program_str = program_path.to_str().ok_or_else(|| {
            BuildError::from(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("non-UTF-8 program path: {}", program_path.display()),
            ))
        })?;

        let mut config = build_config(builder, program_str);
        // `parse` runs type-check + constant-fold (literals pinned, casts
        // stripped), so the catalog and dataflow never see polymorphic literals
        // or constant sub-expressions.
        let program = parse(&mut config, &builder.include_dirs, sm)?;
        for warning in program.warnings() {
            print_cargo_warning(warning, sm);
        }
        // The generated library API mirrors relation names verbatim; reject
        // the rare names it cannot represent before codegen runs.
        validate_api_surface(&program)?;
        let mut plan_graph = config
            .profiling_enabled()
            .then(|| PlanGraph::new(program.is_incremental()));
        let program_planner =
            ProgramPlanner::plan(&program, &mut plan_graph, config.join_references)?;
        for warning in program_planner.warnings() {
            print_cargo_warning(warning, sm);
        }

        let mut cg = Codegen::new(config.clone(), program.clone());
        let skeleton = cg.generate(&program_planner, &mut plan_graph)?;
        let relations = gen_relations(&program, &program_planner, config.str_intern_enabled())?;

        Ok(Self {
            config,
            skeleton,
            program,
            relations,
        })
    }
}

/// Prints `warning` for cargo to show under the crate being built. Cargo
/// hides what a build script prints, except the lines that start with
/// `cargo:warning=`.
fn print_cargo_warning(warning: &dyn Diagnostic, sm: &SourceMap) {
    for line in cargo_warning_lines(warning, sm) {
        println!("cargo:warning={line}");
    }
}

/// Returns `warning` rendered against its source, a line per element.
/// Cargo starts each line it shows with `warning:`, so the rendering's own
/// is cut, and so are its blank lines.
#[must_use]
fn cargo_warning_lines(warning: &dyn Diagnostic, sm: &SourceMap) -> Vec<String> {
    let mut rendered = Vec::new();
    // Writing to a `Vec` cannot fail.
    let _ = emit(warning, sm, &mut rendered);
    String::from_utf8_lossy(&rendered)
        .lines()
        .map(|line| line.strip_prefix("warning: ").unwrap_or(line))
        .filter(|line| !line.trim().is_empty())
        .map(str::to_string)
        .collect()
}

/// Returns the program `config` names, parsed and typechecked.
fn parse(
    config: &mut Config,
    include_dirs: &[PathBuf],
    sm: &mut SourceMap,
) -> Result<Program, BoxError> {
    let include_refs: Vec<&Path> = include_dirs.iter().map(PathBuf::as_path).collect();
    let program_path = config.program().to_owned();
    flowlog_parser::parse_file(&program_path, &include_refs, sm, config).map_err(Into::into)
}

/// Returns the shared pipeline [`Config`] a [`Builder`] projects to.
///
/// Library mode never drains to stdout (`output_to_stdout = false`): outputs
/// reach the caller through the engine's results rather than stdout or a
/// file.
fn build_config(builder: &Builder, program: &str) -> Config {
    Config {
        program: program.to_string(),
        profile: builder.profile,
        str_intern: builder.string_intern,
        join_references: builder.join_references,
        udf_file: builder
            .udf_file
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned()),
        include_dirs: builder
            .include_dirs
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect(),
        output_to_stdout: false,
        serialize_load: false,
        metrics_flush_interval_ms: builder.metrics_flush_interval_ms,
    }
}

#[cfg(test)]
mod tests {
    use flowlog_parser::test_harness::parse;

    use super::*;

    /// The lines cargo is handed for a pruned relation: the message without
    /// codespan's own `warning:`, then the source it points at, with no
    /// blank line between.
    #[test]
    fn a_warning_is_rendered_a_line_per_cargo_warning() {
        let mut sm = SourceMap::new();
        let program = parse(
            ".decl Edge(x: int32)\n.input Edge\n.output Edge\n\
             .decl Unused(x: int32)\n.input Unused\n",
            &mut sm,
            &mut Config::default(),
        )
        .expect("parses");
        let [warning] = program.warnings() else {
            panic!("expected one warning, got {:?}", program.warnings());
        };
        let lines = cargo_warning_lines(warning, &sm);
        assert_eq!(lines[0], "pruned dead components");
        assert!(lines[1].ends_with("<test>:4:1"), "{lines:?}");
        assert!(
            lines.last().unwrap().ends_with("no output needs `Unused`"),
            "{lines:?}"
        );
        assert!(
            lines.iter().all(|line| !line.trim().is_empty()),
            "{lines:?}"
        );
    }
}
