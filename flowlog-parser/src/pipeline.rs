//! Compilation pipeline: every stage from source text to a checked,
//! optimized [`Program`], driven by [`parse_file`] in execution order:
//!
//! 1. `include`: splice `.include` files into one source string.
//! 2. `assemble`: pest-parse, build the [`Program`] (inlining,
//!    directives, validation, assignment substitution); a program with no
//!    `.output` or `.printsize` is rejected here.
//! 3. `typecheck`: check types and subtypes; pin literals, lower casts.
//! 4. `fold`: constant folding and dead-rule elimination.
//! 5. `prune`: dead-component pruning, orphan materialization, and
//!    inline-fact dedup.
//! 6. `validate`: reject semantically broken rules.
//!
//! [`parse_str`] runs the same stages over text held in memory. The
//! individual stages ([`check_program`](crate::check_program),
//! [`fold_constants`](crate::fold_constants), [`prune`](crate::prune)) are
//! also exported at the crate root.

use std::path::Path;
use std::path::PathBuf;

use flowlog_common::Config;
use flowlog_common::SourceMap;
use include::Included;
use include::resolve_includes;
use tracing::debug;
use tracing::info;

use crate::error::ParseError;
use crate::program::Program;

mod assemble;
pub(crate) mod fold;
mod include;
pub(crate) mod prune;
pub(crate) mod typecheck;
mod validate;

/// Parses a program from a file, resolving `.include` directives
/// recursively, then runs the semantic stages in the order the module
/// docs list. On `Ok` the returned [`Program`] is a fully-typed,
/// immutable AST.
///
/// `.include "name.dl"` is resolved by trying, in order:
/// 1. The including file's own directory (always tried first).
/// 2. Each entry in `include_dirs`. Pass `&[]` for none.
///
/// Source text is loaded into `sm` so later diagnostics can cite it.
/// `config` supplies config-gated builtins (e.g. `--str-intern`).
///
/// Errors from any stage surface as a single [`ParseError`]; a type
/// error is just another variant. What the stages warned about without
/// stopping is on the program: [`Program::warnings`].
pub fn parse_file(
    path: &str,
    include_dirs: &[&Path],
    sm: &mut SourceMap,
    config: &mut Config,
) -> Result<Program, ParseError> {
    // Stages 1-2: resolve `.include`s and assemble the program.
    let mut program = parse_syntactic_file(path, include_dirs, sm)?;
    check(&mut program, config)?;
    info!("Successfully parsed program from '{}'.", path);
    Ok(program)
}

/// [`parse_file`] for a program held in memory: `source` is registered
/// in `sm` under `name`, which diagnostics cite as the file. `.include`
/// resolves as for [`parse_file`], with `name`'s directory (the working
/// directory for a bare name) in place of the file's own.
pub fn parse_str(
    name: &str,
    source: &str,
    include_dirs: &[&Path],
    sm: &mut SourceMap,
    config: &mut Config,
) -> Result<Program, ParseError> {
    let mut program = parse_syntactic_str(name, source, include_dirs, sm)?;
    check(&mut program, config)?;
    info!("Successfully parsed program '{}' from memory.", name);
    Ok(program)
}

/// Stages 3-6 over an assembled program.
fn check(program: &mut Program, config: &mut Config) -> Result<(), ParseError> {
    // Stage 3: type-check (pin literals, lower casts).
    typecheck::check_program(program, config)?;
    // Stage 4: constant-fold. Before prune, because folding strands dead
    // relations that prune then removes.
    fold::fold_constants(program)?;
    // Stage 5: prune dead components and materialize orphan relations.
    prune::prune(program);
    // Stage 6: reject semantically broken rules, after prune so dead rules
    // are not reported.
    validate::validate(program)?;

    debug!("\n{}", program);
    Ok(())
}

/// Stages 1-2 only: resolve `.include`s and assemble the `Program`,
/// stopping before type-check.
pub(crate) fn parse_syntactic_file(
    path: &str,
    include_dirs: &[&Path],
    sm: &mut SourceMap,
) -> Result<Program, ParseError> {
    let file_path = PathBuf::from(path);

    // Stage 1: resolve `.include`s into one combined source.
    let included = resolve_includes(&file_path, include_dirs, sm)?;
    collect(file_path, included, sm)
}

/// [`parse_syntactic_file`] for a program held in memory; see [`parse_str`].
pub(crate) fn parse_syntactic_str(
    name: &str,
    source: &str,
    include_dirs: &[&Path],
    sm: &mut SourceMap,
) -> Result<Program, ParseError> {
    let path = PathBuf::from(name);
    let root_file = sm.add(path.clone(), source.to_string());
    let included = include::resolve_includes_of(root_file, &path, include_dirs, sm)?;
    collect(path, included, sm)
}

/// Stage 2: parses and assembles the combined source into a `Program`,
/// which starts with the warnings of stage 1.
fn collect(path: PathBuf, included: Included, sm: &mut SourceMap) -> Result<Program, ParseError> {
    // Register the combined text as the authoritative "file": Pest spans point
    // into it, and `SourceMap::original_span` maps each back to the file its
    // text was written in.
    let combined_file = sm.add_combined(path, included.source);
    let mut program = assemble::assemble(sm.text(combined_file), combined_file)?;
    program.warnings = included.warnings;
    Ok(program)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use flowlog_common::FileId;
    use flowlog_common::Span;
    use tempfile::tempdir;

    use super::*;

    /// A program's spans point into the combined source, which is
    /// registered so that each maps back to the file it was written in:
    /// the root loads as file 0 and `lib.dl` as file 1. Each `.decl` ends
    /// its file, so its span ends at its last token whatever follows it in
    /// the combined source.
    #[test]
    fn a_span_of_the_program_maps_back_to_the_file_it_was_written_in() {
        let dir = tempdir().unwrap();
        let root = dir.path().join("root.dl");
        fs::write(
            &root,
            ".include \"lib.dl\"\n.output Out\n.decl Out(x: int32)",
        )
        .unwrap();
        fs::write(dir.path().join("lib.dl"), "# lib\n.decl Lib(x: int32)").unwrap();
        let mut sm = SourceMap::new();
        let program =
            parse_syntactic_file(root.to_str().unwrap(), &[], &mut sm).expect("a valid program");
        let written_at: Vec<Span> = program
            .relations()
            .iter()
            .map(|relation| sm.original_span(relation.span()))
            .collect();
        assert_eq!(
            written_at,
            [
                Span::new(FileId::new(1), 6, 25),
                Span::new(FileId::new(0), 30, 49),
            ]
        );
    }
}
