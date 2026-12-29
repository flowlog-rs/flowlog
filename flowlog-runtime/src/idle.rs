//! Whether an idle worker polls or parks.
//!
//! Between rounds of the work it waits for, a worker has nothing to do. It
//! can keep polling its channels, which answers its peers soonest, or park
//! until a message wakes it, which frees its core. [`idle_park`] chooses for
//! a process; its answer is the bound Timely's `Worker::step_or_park` takes.

use std::num::NonZero;
use std::time::Duration;

/// Returns how long a worker with no work may park in one step, in a
/// process of `threads` workers: `Some(Duration::ZERO)`, not at all, while
/// every worker has a core, and `None`, until work arrives, once the
/// workers outnumber the cores.
///
/// The count is of this process's workers against the cores the platform
/// reports. It sees neither the load of other processes nor a platform that
/// withholds cores it reports.
#[must_use]
pub fn idle_park(threads: usize) -> Option<Duration> {
    // Each choice wins one case. A worker with a core to itself loses
    // nothing by polling, and parking costs it a wake-up in every round:
    // batch runs with a core per worker measured up to 46% slower parked.
    // Once the workers outnumber the cores, a polling worker holds the core
    // a busy one waits for, and a round takes a scheduler time slice where
    // it took microseconds: runs measured up to tens of times slower. A
    // time to poll before parking serves each case halfway, and no one
    // value suited every machine measured, so the count decides, at the
    // price of the two blind spots above. Measurements:
    // https://github.com/flowlog-rs/flowlog/pull/760
    //
    // A count the platform cannot give is taken as one core, which parks
    // any second worker: the mistake that costs less.
    let cores = std::thread::available_parallelism().map_or(1, NonZero::get);
    if threads > cores {
        None
    } else {
        Some(Duration::ZERO)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    /// One worker has a core on every machine, and no machine has a core
    /// for each of `usize::MAX` workers.
    // Cases: workers, the longest park.
    #[rstest]
    #[case::a_core_for_the_worker(1, Some(Duration::ZERO))]
    #[case::more_workers_than_cores(usize::MAX, None)]
    fn a_worker_parks_only_when_workers_outnumber_cores(
        #[case] threads: usize,
        #[case] park: Option<Duration>,
    ) {
        assert_eq!(idle_park(threads), park);
    }
}
