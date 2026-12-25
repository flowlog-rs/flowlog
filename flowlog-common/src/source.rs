//! Source location primitives: spans, file identifiers, the source map,
//! and the combined source that `.include` resolution registers in it.

use std::fs;
use std::io;
use std::ops::Range;
use std::path::Path;
use std::path::PathBuf;

use codespan_reporting::files;

/// Identifier for a source file registered with a [`SourceMap`].
///
/// `FileId::DUMMY` marks synthesized nodes that have no real source location.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileId(pub(crate) u32);

impl FileId {
    pub const DUMMY: FileId = FileId(u32::MAX);

    /// Construct a `FileId` from a raw index. Ids normally come from a
    /// [`SourceMap`]; exposed only so other crates' tests can mint placeholders.
    #[doc(hidden)]
    pub const fn new(raw: u32) -> Self {
        FileId(raw)
    }
}

/// A byte range within one file. Resolve to `(line, column)` via
/// [`SourceMap::line_col`] and to a source slice via [`SourceMap::snippet`].
///
/// `Span::DUMMY` is the placeholder for synthesized AST nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Span {
    pub(crate) file: FileId,
    pub(crate) start: u32,
    pub(crate) end: u32,
}

impl Span {
    pub const DUMMY: Span = Span {
        file: FileId::DUMMY,
        start: 0,
        end: 0,
    };

    pub fn new(file: FileId, start: u32, end: u32) -> Self {
        debug_assert!(start <= end, "span start must be <= end");
        Self { file, start, end }
    }

    pub fn is_dummy(&self) -> bool {
        self.file == FileId::DUMMY
    }

    /// Byte offset where this span begins.
    pub fn start(&self) -> u32 {
        self.start
    }

    /// Byte offset one past where this span ends.
    pub fn end(&self) -> u32 {
        self.end
    }

    /// Smallest span that covers both. Both must come from the same file.
    pub fn merge(self, other: Span) -> Span {
        assert_eq!(
            self.file, other.file,
            "cannot merge spans from different files"
        );
        Span {
            file: self.file,
            start: self.start.min(other.start),
            end: self.end.max(other.end),
        }
    }

    pub fn range(&self) -> Range<usize> {
        self.start as usize..self.end as usize
    }
}

/// One source text built from pieces of registered files, which remembers
/// where each piece was copied from. Register it with
/// [`SourceMap::add_combined`]; [`SourceMap::original_span`] then maps a
/// span of it back to the file its text was written in.
#[derive(Debug, Default)]
pub struct CombinedSource {
    text: String,
    /// In the order pushed, so ascending by `combined_start` and never
    /// overlapping.
    pieces: Vec<Piece>,
}

/// A run of a [`CombinedSource`]'s text copied from a registered file.
#[derive(Debug, Clone, Copy)]
struct Piece {
    /// Where the piece starts in the combined text.
    combined_start: u32,
    len: u32,
    file: FileId,
    /// Where the piece starts in `file`.
    file_start: u32,
}

impl CombinedSource {
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Appends `text`, which starts at byte `file_start` of `file`. `file`
    /// holds text as it was written: to add text that is itself combined,
    /// [`Self::append`] its `CombinedSource`, which keeps each piece's own
    /// file.
    pub fn push(&mut self, file: FileId, file_start: usize, text: &str) {
        if !text.is_empty() {
            self.pieces.push(Piece {
                combined_start: self.text.len() as u32,
                len: text.len() as u32,
                file,
                file_start: file_start as u32,
            });
        }
        self.text.push_str(text);
    }

    /// Appends a line break that no file holds, to keep two pieces on
    /// separate lines.
    pub fn push_newline(&mut self) {
        self.text.push('\n');
    }

    /// Appends all of `other`, keeping where its pieces came from.
    pub fn append(&mut self, other: CombinedSource) {
        let shift = self.text.len() as u32;
        self.pieces
            .extend(other.pieces.into_iter().map(|piece| Piece {
                combined_start: piece.combined_start + shift,
                ..piece
            }));
        self.text.push_str(&other.text);
    }
}

pub(crate) struct SourceFile {
    path: PathBuf,
    text: String,
    line_starts: Vec<u32>,
    /// Where the text was copied from, for a combined source; else empty.
    pieces: Vec<Piece>,
}

impl SourceFile {
    fn new(path: PathBuf, text: String, pieces: Vec<Piece>) -> Self {
        let line_starts = files::line_starts(&text).map(|n| n as u32).collect();
        Self {
            path,
            text,
            line_starts,
            pieces,
        }
    }
}

/// Registry of source files loaded during one compilation.
///
/// Populated via [`load`](SourceMap::load) or [`add`](SourceMap::add);
/// each call returns a new [`FileId`]. Resolves byte offsets to
/// `(line, column)` and exposes source text through
/// [`files::Files`].
#[derive(Default)]
pub struct SourceMap {
    files: Vec<SourceFile>,
}

impl SourceMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Read `path` from disk and register it. Returns its [`FileId`].
    pub fn load(&mut self, path: impl Into<PathBuf>) -> io::Result<FileId> {
        let path = path.into();
        let text = fs::read_to_string(&path)?;
        Ok(self.add(path, text))
    }

    /// Registers a file whose text is already in memory.
    pub fn add(&mut self, path: PathBuf, text: String) -> FileId {
        self.push(SourceFile::new(path, text, Vec::new()))
    }

    /// Registers `combined` under `path`. [`Self::original_span`] maps a
    /// span of it back to the file that span's text was copied from.
    pub fn add_combined(&mut self, path: PathBuf, combined: CombinedSource) -> FileId {
        let CombinedSource { text, pieces } = combined;
        self.push(SourceFile::new(path, text, pieces))
    }

    fn push(&mut self, file: SourceFile) -> FileId {
        let id = FileId(self.files.len() as u32);
        self.files.push(file);
        id
    }

    /// Returns `span` as a span of the file its text was written in: the
    /// span itself, unless its file is a combined source. A span that
    /// runs past the piece it starts in is cut at that piece's end.
    #[must_use]
    pub fn original_span(&self, span: Span) -> Span {
        if span.is_dummy() {
            return span;
        }
        let pieces = &self.file(span.file).pieces;
        let pieces_before = pieces.partition_point(|piece| piece.combined_start <= span.start);
        let Some(piece) = pieces[..pieces_before].last() else {
            return span;
        };
        // A line break added after a piece maps to the piece's end.
        let in_file = |byte: u32| piece.file_start + (byte - piece.combined_start).min(piece.len);
        Span::new(piece.file, in_file(span.start), in_file(span.end))
    }

    pub(crate) fn file(&self, id: FileId) -> &SourceFile {
        &self.files[id.0 as usize]
    }

    pub fn path(&self, id: FileId) -> &Path {
        &self.file(id).path
    }

    pub fn text(&self, id: FileId) -> &str {
        &self.file(id).text
    }

    /// Slice the source text covered by `span`. Dummy spans render as `""`.
    pub fn snippet(&self, span: Span) -> &str {
        if span.is_dummy() {
            return "";
        }
        &self.file(span.file).text[span.range()]
    }

    /// Resolve a byte offset within `file` to a 1-indexed `(line, col)` pair.
    ///
    /// Columns are byte-based. Offsets past end-of-file clamp to the last
    /// position in the file.
    pub fn line_col(&self, file: FileId, byte: u32) -> (u32, u32) {
        let sf = self.file(file);
        let line_idx = line_index_0(&sf.line_starts, byte);
        let col = byte.saturating_sub(sf.line_starts[line_idx]);
        (line_idx as u32 + 1, col + 1)
    }
}

/// 0-indexed line containing `byte`. `line_starts` must start with `0` and be
/// strictly ascending.
fn line_index_0(line_starts: &[u32], byte: u32) -> usize {
    match line_starts.binary_search(&byte) {
        Ok(i) => i,
        Err(i) => i.saturating_sub(1),
    }
}

impl<'a> files::Files<'a> for SourceMap {
    type FileId = FileId;
    type Name = String;
    type Source = &'a str;

    fn name(&'a self, id: FileId) -> Result<Self::Name, files::Error> {
        Ok(self.path(id).display().to_string())
    }

    fn source(&'a self, id: FileId) -> Result<Self::Source, files::Error> {
        Ok(self.text(id))
    }

    fn line_index(&'a self, id: FileId, byte_index: usize) -> Result<usize, files::Error> {
        Ok(line_index_0(&self.file(id).line_starts, byte_index as u32))
    }

    fn line_range(&'a self, id: FileId, line_index: usize) -> Result<Range<usize>, files::Error> {
        let sf = self.file(id);
        let n = sf.line_starts.len();
        if line_index >= n {
            return Err(files::Error::LineTooLarge {
                given: line_index,
                max: n - 1,
            });
        }
        let start = sf.line_starts[line_index] as usize;
        let end = if line_index + 1 < n {
            sf.line_starts[line_index + 1] as usize
        } else {
            sf.text.len()
        };
        Ok(start..end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `root.dl` with `lib.dl` in place of its `.include` line, as
    /// `.include` resolution builds it: `"a\nlib\n\nbb\n"`.
    struct Included {
        sm: SourceMap,
        combined: FileId,
        root: FileId,
        lib: FileId,
    }

    fn included() -> Included {
        let mut sm = SourceMap::new();
        let root = sm.add(PathBuf::from("root.dl"), "a\n.include\nbb\n".to_string());
        let lib = sm.add(PathBuf::from("lib.dl"), "lib".to_string());
        let mut source = CombinedSource::default();
        source.push(root, 0, "a\n");
        source.push(lib, 0, "lib");
        source.push_newline();
        source.push(root, 10, "\nbb\n");
        let combined = sm.add_combined(PathBuf::from("root.dl"), source);
        Included {
            sm,
            combined,
            root,
            lib,
        }
    }

    #[test]
    fn included_text_maps_to_the_included_file() {
        let Included {
            sm, combined, lib, ..
        } = included();
        assert_eq!(
            sm.original_span(Span::new(combined, 2, 5)),
            Span::new(lib, 0, 3)
        );
    }

    /// Text after an include sits later in the combined source than in
    /// its own file.
    #[test]
    fn text_after_an_include_maps_to_its_place_in_the_root() {
        let Included {
            sm, combined, root, ..
        } = included();
        let original = sm.original_span(Span::new(combined, 7, 9));
        assert_eq!(original, Span::new(root, 11, 13));
        assert_eq!(sm.snippet(original), "bb");
    }

    #[test]
    fn a_span_past_its_piece_is_cut_at_the_piece() {
        let Included {
            sm, combined, lib, ..
        } = included();
        assert_eq!(
            sm.original_span(Span::new(combined, 3, 9)),
            Span::new(lib, 1, 3)
        );
    }

    #[test]
    fn an_added_line_break_maps_to_the_end_of_the_piece_before() {
        let Included {
            sm, combined, lib, ..
        } = included();
        assert_eq!(
            sm.original_span(Span::new(combined, 5, 6)),
            Span::new(lib, 3, 3)
        );
    }

    #[test]
    fn a_span_of_a_plain_file_maps_to_itself() {
        let Included { sm, root, .. } = included();
        let span = Span::new(root, 2, 10);
        assert_eq!(sm.original_span(span), span);
    }

    #[test]
    fn a_dummy_span_maps_to_itself() {
        assert_eq!(SourceMap::new().original_span(Span::DUMMY), Span::DUMMY);
    }

    #[test]
    fn append_keeps_where_each_piece_came_from() {
        let mut sm = SourceMap::new();
        let root = sm.add(PathBuf::from("root.dl"), "ab".to_string());
        let lib = sm.add(PathBuf::from("lib.dl"), "cd".to_string());
        let mut inner = CombinedSource::default();
        inner.push(lib, 0, "cd");
        let mut outer = CombinedSource::default();
        outer.push(root, 0, "ab");
        outer.append(inner);
        let combined = sm.add_combined(PathBuf::from("root.dl"), outer);
        assert_eq!(
            sm.original_span(Span::new(combined, 3, 4)),
            Span::new(lib, 1, 2)
        );
    }

    #[test]
    fn merge_same_file() {
        let f = FileId(0);
        let a = Span::new(f, 3, 7);
        let b = Span::new(f, 5, 12);
        assert_eq!(a.merge(b), Span::new(f, 3, 12));
        assert_eq!(b.merge(a), Span::new(f, 3, 12));
    }

    #[test]
    #[should_panic(expected = "different files")]
    fn merge_different_files_panics() {
        Span::new(FileId(0), 0, 1).merge(Span::new(FileId(1), 0, 1));
    }

    #[test]
    fn line_col_multi_line() {
        let mut sm = SourceMap::new();
        let f = sm.add("x.dl".into(), "abc\ndefg\nhij".into());
        assert_eq!(sm.line_col(f, 0), (1, 1));
        assert_eq!(sm.line_col(f, 2), (1, 3));
        assert_eq!(sm.line_col(f, 3), (1, 4));
        assert_eq!(sm.line_col(f, 4), (2, 1));
        assert_eq!(sm.line_col(f, 7), (2, 4));
        assert_eq!(sm.line_col(f, 9), (3, 1));
        assert_eq!(sm.line_col(f, 11), (3, 3));
    }

    #[test]
    fn line_col_past_eof_clamps() {
        let mut sm = SourceMap::new();
        let f = sm.add("x.dl".into(), "abc".into());
        let (line, col) = sm.line_col(f, 100);
        assert_eq!(line, 1);
        assert!(col >= 4);
    }

    #[test]
    fn snippet_dummy_is_empty() {
        let sm = SourceMap::new();
        assert_eq!(sm.snippet(Span::DUMMY), "");
    }

    #[test]
    fn load_reads_file_and_indexes_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.dl");
        fs::write(&path, "line one\nline two\n").unwrap();

        let mut sm = SourceMap::new();
        let f = sm.load(&path).unwrap();
        assert_eq!(sm.text(f), "line one\nline two\n");
        assert_eq!(sm.line_col(f, 9), (2, 1));
    }
}
