//! `.include "path"` resolution.
//!
//! [`resolve_includes`] inlines every `.include` in a file (and its includes,
//! transitively) and returns the combined source with what it warned about.

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::path::PathBuf;

use flowlog_common::CombinedSource;
use flowlog_common::FileId;
use flowlog_common::SourceMap;
use flowlog_common::Span;
use pest::Parser;
use tracing::debug;

use crate::FlowLogParser;
use crate::Rule;
use crate::decode_string;
use crate::error::ParseError;
use crate::error::grammar_bug;
use crate::span_of;
use crate::warning::ParseWarning;

/// The combined source of a file and its includes, and what resolving
/// them warned about.
#[derive(Debug)]
pub(super) struct Included {
    pub(super) source: CombinedSource,
    pub(super) warnings: Vec<ParseWarning>,
}

/// Resolve every `.include "path"` in the file at `root_path` (and its
/// includes, transitively), returning the combined source. A cyclic include is
/// a [`ParseError::CircularInclude`]; a file reached twice (a diamond include)
/// is inlined only once, and each later `.include` of it is a
/// [`ParseWarning::DuplicateInclude`].
pub(super) fn resolve_includes(
    root_path: &Path,
    include_dirs: &[&Path],
    sm: &mut SourceMap,
) -> Result<Included, ParseError> {
    let root_file = sm.load(root_path).map_err(|source| ParseError::IncludeIo {
        span: Span::DUMMY,
        path: root_path.to_path_buf(),
        source,
    })?;
    resolve_includes_of(root_file, root_path, include_dirs, sm)
}

/// [`resolve_includes`] for a root already in `sm` as `root_file`; its
/// relative includes resolve against `root_path`'s directory.
pub(super) fn resolve_includes_of(
    root_file: FileId,
    root_path: &Path,
    include_dirs: &[&Path],
    sm: &mut SourceMap,
) -> Result<Included, ParseError> {
    // Relative includes resolve against the root file's own directory.
    let base_dir = root_path
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    // Seed the DFS stack with the root so an include pointing back at it is
    // caught as a cycle; `completed` then dedups diamond includes.
    let mut walk = Walk::default();
    walk.in_progress
        .insert(fs::canonicalize(root_path).unwrap_or_else(|_| root_path.to_path_buf()));
    let source = inline_includes(
        sm.text(root_file).to_string(),
        root_file,
        &base_dir,
        include_dirs,
        &mut walk,
        sm,
    )?;
    Ok(Included {
        source,
        warnings: walk.warnings,
    })
}

/// What one [`resolve_includes`] call has seen so far, by canonical path.
#[derive(Default)]
struct Walk {
    /// The current DFS stack: a file reached again while on it is a cycle.
    in_progress: HashSet<PathBuf>,
    /// The files already inlined: a file reached again is skipped.
    completed: HashSet<PathBuf>,
    /// One warning for each `.include` skipped.
    warnings: Vec<ParseWarning>,
}

/// Recursive worker for [`resolve_includes`]: inline the `.include`s in
/// `source` (parsed as file `source_file`) into the returned combined source.
fn inline_includes(
    source: String,
    source_file: FileId,
    base_dir: &Path,
    include_dirs: &[&Path],
    walk: &mut Walk,
    sm: &mut SourceMap,
) -> Result<CombinedSource, ParseError> {
    // Find `.include` directives via pest (not a raw text scan) so occurrences
    // inside comments or strings are ignored. The verbatim text between them is
    // copied through; each directive is replaced by its resolved content.
    let mut pairs = FlowLogParser::parse(Rule::main_grammar, &source)
        .map_err(|e| ParseError::syntax_from_pest(&e, source_file))?;
    let root = pairs
        .next()
        .ok_or_else(|| grammar_bug("no parsed rule found"))?;

    let mut out = CombinedSource::default();
    let mut cursor = 0usize; // byte offset of the last consumed position

    for node in root.into_inner() {
        if node.as_rule() != Rule::include_directive {
            continue;
        }

        let span = node.as_span();
        let directive_span = span_of(&node, source_file);

        // Copy the verbatim text between the previous directive and this one.
        out.push(source_file, cursor, &source[cursor..span.start()]);
        cursor = span.end();

        // The grammar child is the `string` token; its text includes the quotes.
        let path_node = node
            .into_inner()
            .next()
            .ok_or_else(|| grammar_bug("include directive missing path"))?;
        let raw = decode_string(path_node.as_str(), span_of(&path_node, source_file))?;

        let full_path = resolve_one_include(&raw, base_dir, include_dirs);
        let canonical = fs::canonicalize(&full_path).unwrap_or_else(|_| full_path.clone());

        if walk.in_progress.contains(&canonical) {
            return Err(ParseError::CircularInclude {
                span: directive_span,
                path: full_path.clone(),
                chain: walk.in_progress.iter().cloned().collect(),
            });
        }
        if walk.completed.contains(&canonical) {
            walk.warnings.push(ParseWarning::DuplicateInclude {
                span: directive_span,
                path: full_path,
            });
            continue;
        }

        debug!("Including '{}'.", full_path.display());
        let included_file = sm
            .load(&full_path)
            .map_err(|source| ParseError::IncludeIo {
                span: directive_span,
                path: full_path.clone(),
                source,
            })?;
        let included_source = sm.text(included_file).to_string();
        let included_base = full_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();

        walk.in_progress.insert(canonical.clone());
        let inlined = inline_includes(
            included_source,
            included_file,
            &included_base,
            include_dirs,
            walk,
            sm,
        )?;
        walk.in_progress.remove(&canonical);
        walk.completed.insert(canonical);

        // Keep the inlined block newline-separated from its surroundings so a
        // directive flush mid-line can't glue two statements together.
        ensure_trailing_newline(&mut out);
        out.append(inlined);
        ensure_trailing_newline(&mut out);
    }

    // Append any remaining source after the last include directive.
    out.push(source_file, cursor, &source[cursor..]);
    Ok(out)
}

/// Appends a `\n` if `combined` is non-empty and doesn't already end in
/// whitespace.
fn ensure_trailing_newline(combined: &mut CombinedSource) {
    let ends_mid_line = |c: char| !c.is_whitespace();
    if combined.text().chars().last().is_some_and(ends_mid_line) {
        combined.push_newline();
    }
}

/// Resolve the include path: try `base_dir` first, then each `include_dirs`
/// entry in order, returning the first that exists. Falls back to
/// `base_dir.join(raw)` so the caller surfaces a precise I/O error path.
fn resolve_one_include(raw: &str, base_dir: &Path, include_dirs: &[&Path]) -> PathBuf {
    let parent_relative = base_dir.join(raw);
    if parent_relative.exists() {
        return parent_relative;
    }
    for dir in include_dirs {
        let candidate = dir.join(raw);
        if candidate.exists() {
            return candidate;
        }
    }
    parent_relative
}

#[cfg(test)]
mod tests {
    use std::ops::Range;

    use rstest::rstest;
    use tempfile::tempdir;

    use super::*;
    use crate::assert_err;

    /// A `.include` of a file that doesn't exist surfaces as `IncludeIo`.
    #[test]
    fn resolve_includes_rejects_a_missing_file() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("root.dl"), ".include \"nonexistent.dl\"\n").unwrap();
        assert_err!(
            resolve_includes(&dir.path().join("root.dl"), &[], &mut SourceMap::new()),
            ParseError::IncludeIo { .. }
        );
    }

    /// A `.include` not found next to the including file resolves against an
    /// `-I` include directory (searched after the base directory).
    #[test]
    fn resolve_includes_searches_include_dirs() {
        let base = tempdir().unwrap();
        let inc = tempdir().unwrap();
        fs::write(base.path().join("root.dl"), ".include \"lib.dl\"\n").unwrap();
        fs::write(inc.path().join("lib.dl"), ".decl lib_rel(x: number)\n").unwrap();
        let included = resolve_includes(
            &base.path().join("root.dl"),
            &[inc.path()],
            &mut SourceMap::new(),
        )
        .expect("include should resolve via the include dir");
        assert!(
            included.source.text().contains(".decl lib_rel"),
            "lib.dl (only in the include dir) must be inlined"
        );
    }

    /// `a.dl` includes `b.dl`, which includes `a.dl` back: `CircularInclude`.
    /// The entry seeds cycle detection with the root (`a.dl`), so the cycle is
    /// caught on the way back to `a`.
    #[test]
    fn resolve_includes_rejects_a_cycle() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("a.dl"), ".include \"b.dl\"\n").unwrap();
        fs::write(dir.path().join("b.dl"), ".include \"a.dl\"\n").unwrap();
        assert_err!(
            resolve_includes(&dir.path().join("a.dl"), &[], &mut SourceMap::new()),
            ParseError::CircularInclude { .. }
        );
    }

    /// Each piece of the combined source remembers the file and offset it
    /// was copied from. `SourceMap` numbers files as they load, so the
    /// root is file 0 and `lib.dl` file 1.
    // Cases: a declaration, the file it was written in, its span there.
    #[rstest]
    #[case::before_the_include(".decl A(x: int32)", 0, 0..17)]
    #[case::in_the_included_file(".decl B(x: int32)", 1, 0..17)]
    #[case::after_the_include(".decl C(x: int32)", 0, 36..53)]
    fn combined_text_maps_back_to_the_file_it_was_written_in(
        #[case] declaration: &str,
        #[case] file: u32,
        #[case] written_at: Range<u32>,
    ) {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("root.dl"),
            ".decl A(x: int32)\n.include \"lib.dl\"\n.decl C(x: int32)\n",
        )
        .unwrap();
        fs::write(dir.path().join("lib.dl"), ".decl B(x: int32)\n").unwrap();
        let mut sm = SourceMap::new();
        let combined = resolve_includes(&dir.path().join("root.dl"), &[], &mut sm)
            .expect("`lib.dl` exists")
            .source;
        let start = combined.text().find(declaration).expect("copied through") as u32;
        let combined_file = sm.add_combined(dir.path().join("root.dl"), combined);
        assert_eq!(
            sm.original_span(Span::new(
                combined_file,
                start,
                start + declaration.len() as u32
            )),
            Span::new(FileId::new(file), written_at.start, written_at.end)
        );
    }

    /// An include inside an include keeps its own file: `root.dl`
    /// includes `b.dl`, which includes `c.dl`, and they load as files 0,
    /// 1, and 2.
    // Cases: a declaration, the file it was written in, its span there.
    #[rstest]
    #[case::in_the_root(".decl A(x: int32)", 0, 16..33)]
    #[case::in_the_middle_file(".decl B(x: int32)", 1, 0..17)]
    #[case::in_the_innermost_file(".decl C(x: int32)", 2, 4..21)]
    #[case::in_the_middle_file_after_its_include(".decl B2(x: int32)", 1, 34..52)]
    fn nested_includes_map_back_to_the_file_each_was_written_in(
        #[case] declaration: &str,
        #[case] file: u32,
        #[case] written_at: Range<u32>,
    ) {
        let dir = tempdir().unwrap();
        let root = dir.path().join("root.dl");
        fs::write(&root, ".include \"b.dl\"\n.decl A(x: int32)\n").unwrap();
        fs::write(
            dir.path().join("b.dl"),
            ".decl B(x: int32)\n.include \"c.dl\"\n.decl B2(x: int32)\n",
        )
        .unwrap();
        fs::write(dir.path().join("c.dl"), "# c\n.decl C(x: int32)\n").unwrap();
        let mut sm = SourceMap::new();
        let combined = resolve_includes(&root, &[], &mut sm)
            .expect("both files exist")
            .source;
        let start = combined.text().find(declaration).expect("copied through") as u32;
        let combined_file = sm.add_combined(root, combined);
        assert_eq!(
            sm.original_span(Span::new(
                combined_file,
                start,
                start + declaration.len() as u32
            )),
            Span::new(FileId::new(file), written_at.start, written_at.end)
        );
    }

    /// Diamond include: `root` includes `left` and `right`, both include
    /// `leaf`. The `completed` set must inline `leaf.dl` exactly once;
    /// otherwise `.decl leaf_rel` would appear twice in the combined source
    /// and later fail with `DuplicateDecl`.
    #[test]
    fn diamond_include_dedups_leaf() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("root.dl"),
            ".include \"left.dl\"\n.include \"right.dl\"\n",
        )
        .unwrap();
        fs::write(dir.path().join("leaf.dl"), ".decl leaf_rel(x: number)\n").unwrap();
        fs::write(dir.path().join("left.dl"), ".include \"leaf.dl\"\n").unwrap();
        fs::write(dir.path().join("right.dl"), ".include \"leaf.dl\"\n").unwrap();
        let included = resolve_includes(&dir.path().join("root.dl"), &[], &mut SourceMap::new())
            .expect("diamond include should dedup");
        assert_eq!(
            included.source.text().matches(".decl leaf_rel").count(),
            1,
            "leaf.dl must be inlined exactly once"
        );
    }

    /// The second `.include` of a file is skipped with a warning that names
    /// the file; the first is not warned about.
    #[test]
    fn a_file_included_again_is_warned_about_once() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("root.dl"),
            ".include \"leaf.dl\"\n.include \"leaf.dl\"\n",
        )
        .unwrap();
        fs::write(dir.path().join("leaf.dl"), ".decl leaf_rel(x: number)\n").unwrap();
        let included = resolve_includes(&dir.path().join("root.dl"), &[], &mut SourceMap::new())
            .expect("resolves");
        let [ParseWarning::DuplicateInclude { path, .. }] = included.warnings.as_slice() else {
            panic!(
                "expected one duplicate include, got {:?}",
                included.warnings
            );
        };
        assert_eq!(path, &dir.path().join("leaf.dl"));
    }

    #[test]
    fn a_file_included_once_is_not_warned_about() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("root.dl"), ".include \"leaf.dl\"\n").unwrap();
        fs::write(dir.path().join("leaf.dl"), ".decl leaf_rel(x: number)\n").unwrap();
        let included = resolve_includes(&dir.path().join("root.dl"), &[], &mut SourceMap::new())
            .expect("resolves");
        assert_eq!(included.warnings, []);
    }
}
