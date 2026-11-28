//! How an idle batch worker waits for work.

use std::num::NonZeroUsize;
use std::time::Duration;

use timely::CommunicationConfig;

/// How long an idle batch worker under `config` waits for work, as
/// `Worker::step_or_park` takes it: zero keeps it spinning, and `None`
/// parks it, after Timely's idle spin, until work arrives.
///
/// A worker that spins keeps its CPU and reacts first, which pays while
/// CPUs are spare. Once this process's workers fill every logical CPU, a
/// spinning worker can only take cycles from a busy one, such as its
/// hyperthread sibling, so idle workers park.
pub fn idle_wait(config: &timely::Config) -> Option<Duration> {
    let cpus = std::thread::available_parallelism().map_or(usize::MAX, NonZeroUsize::get);
    wait_on(&config.communication, cpus)
}

/// [`idle_wait`] on a machine with `cpus` logical CPUs.
fn wait_on(communication: &CommunicationConfig, cpus: usize) -> Option<Duration> {
    let workers = match communication {
        CommunicationConfig::Thread => 1,
        CommunicationConfig::Process(workers) | CommunicationConfig::ProcessBinary(workers) => {
            *workers
        }
        CommunicationConfig::Cluster { threads, .. } => *threads,
    };
    (workers < cpus).then_some(Duration::ZERO)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Idle workers spin while CPUs are spare, counting only this process's
    /// workers, and park once they fill every CPU.
    #[test]
    fn idle_workers_park_once_they_fill_the_cpus() {
        let spin = Some(Duration::ZERO);
        let cluster = CommunicationConfig::Cluster {
            threads: 3,
            process: 0,
            addresses: vec!["host".to_owned(); 8],
            report: false,
            zerocopy: false,
        };
        assert_eq!(wait_on(&CommunicationConfig::Thread, 4), spin);
        assert_eq!(wait_on(&CommunicationConfig::Process(3), 4), spin);
        assert_eq!(wait_on(&cluster, 4), spin);
        assert_eq!(wait_on(&CommunicationConfig::Process(4), 4), None);
    }
}
