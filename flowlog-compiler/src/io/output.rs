//! Output sink selection and execution order.
//!
//! Generated code selects paths or stdout and delegates collection and writing
//! to runtime emitters. SQLite destinations share database transactions.

use std::path::Path;

use flowlog_codegen::output_emitter_ident;
use flowlog_parser::OutputSink;
use proc_macro2::Ident;
use proc_macro2::TokenStream;
use quote::quote;

use crate::Compiler;

/// The output side of the generated `main`.
#[derive(Debug)]
pub(crate) struct Output {
    /// Before the workers start: creates the output directory and the
    /// state the writers keep across epochs.
    pub initialize: TokenStream,
    /// After the workers publish: writes every relation's rows and counts.
    pub emit: TokenStream,
    /// Whether `emit` reads `time_stamp`, the epoch an incremental program
    /// has just committed. Only file names and counts carry the epoch.
    pub emit_reads_epoch: bool,
}

impl Compiler {
    /// Returns the output fragments. Stdout places each relation's rows
    /// before its count, in declaration order. SQLite tables commit by
    /// database, text files emit concurrently, then counts print in
    /// declaration order. Workers must publish their results before the
    /// emit fragment runs.
    pub(crate) fn gen_output(&self) -> Output {
        let mut file_emits = Vec::new();
        let mut stdout_emits = Vec::new();
        let mut size_emits = Vec::new();
        let mut sqlite_path_exprs = Vec::new();
        let mut sqlite_emit_arms = Vec::new();
        let is_incremental = self.program.is_incremental();
        let layout = if self.config.str_intern_enabled() {
            quote! { ::flowlog_runtime::io::SqliteLayout::Dictionary }
        } else {
            quote! { ::flowlog_runtime::io::SqliteLayout::Plain }
        };
        // A count reports the epoch whose updates it summed. The session has
        // advanced `time_stamp` past that epoch by the time it emits.
        let size_epoch = if is_incremental {
            quote! { &(time_stamp - 1) }
        } else {
            quote! { &() }
        };
        for relation in self.program.idbs() {
            let emitter = output_emitter_ident(relation.name());
            match relation.output_sink() {
                Some(OutputSink::File { filename, .. }) => {
                    file_emits.push(self.gen_emit_file(&emitter, filename));
                }
                Some(OutputSink::Sqlite { filename, .. }) => {
                    let columns = relation
                        .attributes()
                        .iter()
                        .map(|attribute| attribute.name());
                    let index = sqlite_path_exprs.len();
                    sqlite_path_exprs.push(quote! { output_dir.join(#filename) });
                    sqlite_emit_arms.push(quote! {
                        #index => #emitter.emit_sqlite::<#is_incremental>(transaction, &[#(#columns),*], reset, #layout),
                    });
                }
                None => {}
            }
            if relation.has_output() {
                stdout_emits.push(quote! {{
                    #emitter.emit_stdout().expect("write failed");
                }});
            }
            if relation.printsize() {
                let report = quote! {{ #emitter.emit_size(#size_epoch).expect("write failed"); }};
                stdout_emits.push(report.clone());
                size_emits.push(report);
            }
        }
        let emit_reads_epoch = is_incremental && (!file_emits.is_empty() || !size_emits.is_empty());
        if file_emits.is_empty() && sqlite_path_exprs.is_empty() {
            return Output {
                initialize: quote! {},
                emit: quote! { #(#size_emits)* },
                emit_reads_epoch,
            };
        }
        // The SQLite writer keeps per-database state across epochs, so it
        // is set up once; the paths are a few joins and resolve where they
        // are used, like the file paths.
        let sqlite_writer = (!sqlite_path_exprs.is_empty()).then(|| {
            quote! {
                let sqlite_writer = std::sync::Mutex::new(
                    ::flowlog_runtime::io::output::SqliteWriter::default(),
                );
            }
        });
        let initialize = quote! {
            if let Some(dir) = &output_dir {
                if let Err(error) = std::fs::create_dir_all(dir) {
                    eprintln!(
                        "failed to create output directory '{}': {}",
                        dir.display(), error,
                    );
                    std::process::exit(1);
                }
            }
            #sqlite_writer
        };
        let emit_sqlite = (!sqlite_path_exprs.is_empty()).then(|| {
            quote! {
                let sqlite_paths = vec![#(#sqlite_path_exprs),*];
                let result = sqlite_writer.lock().expect("SQLite output state poisoned").write(
                    &sqlite_paths,
                    #layout,
                    |index, transaction, reset| match index {
                        #(#sqlite_emit_arms)*
                        _ => unreachable!("SQLite destination index comes from paths"),
                    },
                );
                if let Err(error) = result {
                    eprintln!("failed to write SQLite output: {error}");
                    std::process::exit(1);
                }
            }
        });
        let emit_files = (!file_emits.is_empty()).then(|| {
            quote! {
                std::thread::scope(|output_scope| {
                    #( output_scope.spawn(|| #file_emits); )*
                });
            }
        });
        let emit = quote! {
            if let Some(output_dir) = &output_dir {
                #emit_sqlite
                #emit_files
                #(#size_emits)*
            } else {
                #(#stdout_emits)*
            }
        };
        Output {
            initialize,
            emit,
            emit_reads_epoch,
        }
    }

    /// Resolves a filename against the runtime output directory, adding the
    /// epoch suffix in an incremental engine, and maps write errors to CLI
    /// failures.
    fn gen_emit_file(&self, emitter: &Ident, filename: &str) -> TokenStream {
        let is_incremental = self.program.is_incremental();
        let path = if is_incremental {
            let (stem, ext) = split_extension(filename);
            quote! { output_dir.join(format!("{}_t{}{}", #stem, time_stamp, #ext)) }
        } else {
            quote! { output_dir.join(#filename) }
        };
        quote! {{
            let output_path = #path;
            if let Err(error) = #emitter.emit_file::<#is_incremental>(&output_path) {
                eprintln!("failed to write output '{}': {}", output_path.display(), error);
                std::process::exit(1);
            }
        }}
    }
}

/// Splits `path` before its file name's extension, as
/// [`Path::extension`] finds it, where an incremental engine adds `_t` and
/// the epoch: `v1.2/R.csv` gives `v1.2/R` and `.csv`. Separators that end
/// `path` stay after the epoch, so a path naming a directory fails to
/// open, as it does in a batch engine, rather than gaining a file inside.
fn split_extension(path: &str) -> (&str, &str) {
    let trimmed = path.trim_end_matches(std::path::is_separator);
    let stem = Path::new(trimmed)
        .extension()
        .and_then(|ext| trimmed.strip_suffix(ext.to_str()?)?.strip_suffix('.'))
        .unwrap_or(trimmed);
    path.split_at(stem.len())
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::split_extension;

    /// The epoch goes before the file name's extension, never into a
    /// directory, and after a file name with none. Separators that end the
    /// path stay after it.
    #[rstest]
    #[case::extension("R.csv", ("R", ".csv"))]
    #[case::no_extension("R", ("R", ""))]
    #[case::hidden(".R", (".R", ""))]
    #[case::dotted_directory("v1.2/R", ("v1.2/R", ""))]
    #[case::dotted_directory_and_extension("v1.2/R.csv", ("v1.2/R", ".csv"))]
    #[case::hidden_in_a_directory("out/.R", ("out/.R", ""))]
    #[case::directory("R.csv/", ("R", ".csv/"))]
    #[case::directory_without_extension("out/R//", ("out/R", "//"))]
    fn an_epoch_goes_before_the_file_names_extension(
        #[case] path: &str,
        #[case] split: (&str, &str),
    ) {
        assert_eq!(split_extension(path), split);
    }
}
