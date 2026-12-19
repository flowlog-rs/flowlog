//! Shows the warnings a compile logs in `cargo build`'s output.
//!
//! The parser and planner log a warning through `tracing`: a negation
//! inside a recursion, say, or a relation no output reads. The compiler
//! binary installs a subscriber that prints it. A build script has none,
//! and cargo hides what a build script prints anyway, except the lines
//! that start with `cargo:warning=`.

use std::fmt;
use std::fmt::Write as _;

use tracing::Event;
use tracing::Level;
use tracing::Metadata;
use tracing::Subscriber;
use tracing::field::Field;
use tracing::field::Visit;
use tracing::level_filters::LevelFilter;
use tracing::span;
use tracing::subscriber::with_default;

/// Runs `compile`, printing each line of each warning or error it logs as
/// a `cargo:warning`, which cargo shows under the crate being built.
pub(crate) fn as_cargo_warnings<T>(compile: impl FnOnce() -> T) -> T {
    forward(|line: &str| println!("cargo:warning={line}"), compile)
}

/// Runs `compile`, passing each line of each warning or error it logs to
/// `print`. Only the events of this thread reach `print`, and the pipeline
/// runs on one thread.
fn forward<T>(print: impl Fn(&str) + Send + Sync + 'static, compile: impl FnOnce() -> T) -> T {
    with_default(Forward(print), compile)
}

/// A subscriber that passes each warning or error event on, line by line,
/// and turns every other event and every span away.
///
/// `tracing-subscriber`'s `fmt` layer could print these too, but this
/// crate does not depend on it, while it does on `tracing`, through the
/// parser and planner.
struct Forward<F>(F);

impl<F: Fn(&str) + Send + Sync + 'static> Subscriber for Forward<F> {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && *metadata.level() <= Level::WARN
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        Some(LevelFilter::WARN)
    }

    fn event(&self, event: &Event<'_>) {
        let mut text = Text::default();
        event.record(&mut text);
        for line in text.0.lines() {
            (self.0)(line);
        }
    }

    // `enabled` turns every span away, so tracing calls none of these.
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

/// The text of an event: its message, then each other field as
/// ` name=value`.
#[derive(Default)]
struct Text(String);

impl Visit for Text {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        // The `warn!` family records the message before the other fields.
        let _ = if field.name() == "message" {
            write!(self.0, "{value:?}")
        } else {
            write!(self.0, " {}={value:?}", field.name())
        };
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use flowlog_parser::test_harness::program;
    use rstest::rstest;
    use tracing::error;
    use tracing::info;
    use tracing::warn;

    use super::*;

    /// Returns the lines `forward` passes on while `compile` runs.
    fn forwarded(compile: impl FnOnce()) -> Vec<String> {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&lines);
        forward(
            move |line: &str| sink.lock().expect("sink").push(line.to_owned()),
            compile,
        );
        lines.lock().expect("sink").clone()
    }

    #[rstest]
    #[case::a_line_per_line(|| warn!("first\n  second"), &["first", "  second"])]
    #[case::fields_after_the_message(|| warn!(rule = 3, "negation"), &["negation rule=3"])]
    #[case::an_error(|| error!("broken"), &["broken"])]
    #[case::not_info(|| info!("parsed"), &[])]
    fn forwards_each_warning_and_error(#[case] log: fn(), #[case] expected: &[&str]) {
        assert_eq!(forwarded(log), expected);
    }

    /// The parser logs from its own crate; its warning still reaches cargo.
    #[test]
    fn forwards_the_parsers_dead_relation_warning() {
        let lines = forwarded(|| {
            program(
                ".decl Edge(x: int32)\n.input Edge\n.output Edge\n\
                 .decl Unused(x: int32)\n.input Unused\n",
            );
        });
        assert_eq!(
            lines,
            ["Pruned dead components:", "  unreachable relations: Unused"]
        );
    }
}
