//! Clap handles executable options and help. Worker and networking values
//! pass through to Timely for configuration and validation.

use std::num::NonZero;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use clap::Arg;
use clap::ArgAction;
use clap::Args;
use clap::CommandFactory;
use clap::FromArgMatches;
use clap::Parser;
use clap::error::ErrorKind;
use timely::CommunicationConfig;

use crate::RecursionLimit;
use crate::idle_park;
use crate::time::Iteration;

/// Resolved startup settings with runtime directory overrides applied.
#[derive(Debug)]
pub struct RuntimeArgs {
    pub config: timely::Config,
    /// How long an idle worker may park in one step: until work arrives
    /// when `--idle-spin` is given, and [`idle_park`]'s answer otherwise.
    pub idle_park: Option<Duration>,
    pub fact_dir: PathBuf,
    /// `None` selects stdout.
    pub output_dir: Option<PathBuf>,
    pub recursion_limit: RecursionLimit,
}

impl RuntimeArgs {
    /// Parses process arguments, using the supplied directories as defaults.
    /// Relative paths resolve from the working directory.
    pub fn from_env(default_fact_dir: &str, default_output_dir: &str) -> Self {
        let mut command = Cli::command()
            .mut_arg("fact_dir", |arg| {
                arg.default_value(default_fact_dir.to_owned())
                    .required(false)
            })
            .mut_arg("output_dir", |arg| {
                arg.default_value(default_output_dir.to_owned())
                    .required(false)
            })
            // Timely reserves -h for its host file.
            .arg(
                Arg::new("help")
                    .long("help")
                    .help("Print help")
                    .help_heading("Options")
                    .action(ArgAction::Help),
            );
        let cli =
            Cli::from_arg_matches(&command.get_matches_mut()).unwrap_or_else(|error| error.exit());
        let recursion_limit = cli.recursion_limit();
        let config = timely::Config::from_args(cli.timely.to_args().into_iter())
            .unwrap_or_else(|error| command.error(ErrorKind::ValueValidation, error).exit());
        let idle_park = cli.idle_park(threads(&config.communication));

        Self {
            config,
            idle_park,
            fact_dir: cli.fact_dir,
            output_dir: if cli.output_dir == Path::new("-") {
                None
            } else {
                Some(cli.output_dir)
            },
            recursion_limit,
        }
    }
}

/// Returns the number of workers this process runs.
fn threads(communication: &CommunicationConfig) -> usize {
    match communication {
        CommunicationConfig::Thread => 1,
        CommunicationConfig::Process(threads) | CommunicationConfig::ProcessBinary(threads) => {
            *threads
        }
        CommunicationConfig::Cluster { threads, .. } => *threads,
    }
}

#[derive(Debug, Parser)]
#[command(disable_help_flag = true, next_help_heading = "FlowLog options")]
struct Cli {
    /// Input fact directory.
    #[arg(short = 'F', long, value_name = "DIR")]
    fact_dir: PathBuf,

    /// Output directory; '-' selects stdout.
    #[arg(short = 'D', long, value_name = "DIR")]
    output_dir: PathBuf,

    /// Fail a recursion that has not reached its fixpoint within N iterations.
    #[arg(
        long,
        value_name = "N",
        value_parser = iterations,
        default_value_t = NonZero::<Iteration>::MAX,
        conflicts_with = "return_at_recursion_limit"
    )]
    error_at_recursion_limit: NonZero<Iteration>,

    /// Stop a recursion after N iterations, and warn if it had not reached
    /// its fixpoint by then.
    #[arg(long, value_name = "N", value_parser = iterations)]
    return_at_recursion_limit: Option<NonZero<Iteration>>,

    #[command(flatten, next_help_heading = "Timely options (passed through)")]
    timely: TimelyArgs,
}

impl Cli {
    /// Returns the limit the flags set: an error past every iteration a
    /// loop can count, when neither is given.
    #[must_use]
    fn recursion_limit(&self) -> RecursionLimit {
        match self.return_at_recursion_limit {
            Some(iterations) => RecursionLimit::return_at(iterations),
            None => RecursionLimit::error_at(self.error_at_recursion_limit),
        }
    }

    /// Returns [`RuntimeArgs::idle_park`] for a process of `threads`
    /// workers.
    #[must_use]
    fn idle_park(&self, threads: usize) -> Option<Duration> {
        match self.timely.idle_spin {
            // A time to poll before parking means nothing to a worker that
            // never parks, so giving one asks for parking.
            Some(_) => None,
            None => idle_park(threads),
        }
    }
}

/// Parses a recursion limit, a number of iterations.
fn iterations(value: &str) -> Result<NonZero<Iteration>, String> {
    value.parse().map_err(|_| {
        format!(
            "expected a number of iterations from 1 to {}",
            Iteration::MAX
        )
    })
}

#[derive(Debug, Args)]
struct TimelyArgs {
    /// Number of worker threads per process.
    #[arg(short = 'w', long, value_name = "NUM")]
    threads: Option<String>,

    /// Identity of this process.
    #[arg(short = 'p', long, value_name = "IDX")]
    process: Option<String>,

    /// Number of processes.
    #[arg(short = 'n', long, value_name = "NUM")]
    processes: Option<String>,

    /// File containing one process address per line.
    #[arg(short = 'h', long, value_name = "FILE")]
    hostfile: Option<String>,

    /// Report connection progress.
    #[arg(short = 'r', long)]
    report: bool,

    /// Enable zero-copy communication within a process.
    #[arg(short = 'z', long)]
    zerocopy: bool,

    /// Progress tracking mode: eager or demand.
    #[arg(long, value_name = "MODE")]
    progress_mode: Option<String>,

    /// Microseconds an idle worker polls before parking. Without it, a
    /// worker parks only when the process has more workers than cores.
    #[arg(long, value_name = "MICROS")]
    idle_spin: Option<String>,
}

impl TimelyArgs {
    /// Returns the supplied Timely options without adding defaults or
    /// interpreting their values.
    fn to_args(&self) -> Vec<String> {
        let mut args = Vec::new();
        for (flag, value) in [
            ("--threads", &self.threads),
            ("--process", &self.process),
            ("--processes", &self.processes),
            ("--hostfile", &self.hostfile),
            ("--progress-mode", &self.progress_mode),
            ("--idle-spin", &self.idle_spin),
        ] {
            if let Some(value) = value {
                args.extend([flag.to_owned(), value.clone()]);
            }
        }
        if self.report {
            args.push("--report".to_owned());
        }
        if self.zerocopy {
            args.push("--zerocopy".to_owned());
        }
        args
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use rstest::rstest;

    use super::*;

    /// Parses `args` after the required directories.
    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(["flowlog", "-F", "facts", "-D", "-"].iter().chain(args))
    }

    fn iterations(n: Iteration) -> NonZero<Iteration> {
        NonZero::new(n).expect("a positive limit")
    }

    /// Either flag sets the recursion limit, and neither leaves every
    /// iteration a loop can count, with an error past them.
    // Cases: arguments, recursion limit.
    #[rstest]
    #[case::by_default(&[], RecursionLimit::MAX)]
    #[case::error_at(
        &["--error-at-recursion-limit", "3"],
        RecursionLimit::error_at(iterations(3)),
    )]
    #[case::return_at(
        &["--return-at-recursion-limit", "1"],
        RecursionLimit::return_at(iterations(1)),
    )]
    #[case::return_at_the_most(
        &["--return-at-recursion-limit", "65535"],
        RecursionLimit::return_at(NonZero::<Iteration>::MAX),
    )]
    fn a_flag_sets_the_recursion_limit(#[case] args: &[&str], #[case] limit: RecursionLimit) {
        assert_eq!(parse(args).unwrap().recursion_limit(), limit);
    }

    /// A limit is a number of iterations a loop can count.
    #[rstest]
    #[case::zero("0")]
    #[case::too_many("65536")]
    #[case::not_a_number("ten")]
    fn a_limit_that_is_not_a_count_of_iterations_is_refused(#[case] limit: &str) {
        let error = parse(&["--return-at-recursion-limit", limit]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ValueValidation, "{error}");
        assert!(
            error
                .to_string()
                .contains("expected a number of iterations from 1 to 65535"),
            "{error}"
        );
    }

    /// A lone worker has a core, so it polls. `--idle-spin` says how long it
    /// polls before it parks, so with the flag it parks.
    // Cases: arguments, the longest park.
    #[rstest]
    #[case::by_default(&[], Some(Duration::ZERO))]
    #[case::idle_spin(&["--idle-spin", "10"], None)]
    fn idle_spin_lets_a_worker_with_a_core_park(
        #[case] args: &[&str],
        #[case] park: Option<Duration>,
    ) {
        assert_eq!(parse(args).unwrap().idle_park(1), park);
    }

    /// One flag sets the limit, so a run takes at most one.
    #[test]
    fn both_recursion_limit_flags_are_refused() {
        let error = parse(&[
            "--error-at-recursion-limit",
            "3",
            "--return-at-recursion-limit",
            "3",
        ])
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ArgumentConflict, "{error}");
    }

    /// Every option the executable passes through reaches Timely's parser
    /// under a name Timely knows, with its value. The literal names every
    /// field, so an option added later stops this test from compiling until
    /// it gets a value here.
    #[test]
    fn every_passthrough_option_reaches_timely() {
        let mut hostfile = tempfile::NamedTempFile::new().unwrap();
        writeln!(hostfile, "host-a:2101\nhost-b:2101").unwrap();
        let args = TimelyArgs {
            threads: Some("3".to_owned()),
            process: Some("1".to_owned()),
            processes: Some("2".to_owned()),
            hostfile: Some(hostfile.path().to_str().unwrap().to_owned()),
            report: true,
            zerocopy: true,
            progress_mode: Some("eager".to_owned()),
            idle_spin: Some("50".to_owned()),
        };
        let config = timely::Config::from_args(args.to_args().into_iter()).unwrap();
        let CommunicationConfig::Cluster {
            threads,
            process,
            addresses,
            report,
            zerocopy,
        } = config.communication
        else {
            panic!("two processes make a cluster: {:?}", config.communication);
        };
        assert_eq!((threads, process, report, zerocopy), (3, 1, true, true));
        assert_eq!(addresses, ["host-a:2101", "host-b:2101"]);
    }
}
