//! Shared by the runtime test targets: the watchdog every scenario runs under, and the runtime the
//! async lock forms are driven with.

use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::Duration;

/// The longest a scenario may take. Scenarios finish in milliseconds; this is only how long a
/// regression that hangs is allowed to hold up its own test.
pub const LIMIT: Duration = Duration::from_secs(30);

/// Runs `scenario` on a thread of its own and fails the calling test if it has not finished
/// within [`LIMIT`]. A panic inside the scenario is re-raised here with its own message.
///
/// Inside a scenario every wait is a channel receive, barrier or join, and no test sleeps. This
/// is the only clock in the runtime tests, apart from the bound that the watchdog's own test puts
/// on the wait of its scenario.
pub fn within_limit(scenario: impl FnOnce() + Send + 'static) {
    within(LIMIT, scenario)
}

/// [`within_limit`] with the limit as a parameter, so that the watchdog itself can be tested
/// without waiting for [`LIMIT`].
pub fn within(limit: Duration, scenario: impl FnOnce() + Send + 'static) {
    let (finished_tx, finished_rx) = mpsc::channel();
    let name = thread::current().name().unwrap_or("scenario").to_owned();
    let runner = thread::Builder::new()
        .name(name)
        .spawn(move || {
            scenario();
            let _ = finished_tx.send(());
        })
        .expect("the scenario thread can be started");
    match finished_rx.recv_timeout(limit) {
        Ok(()) => {}
        Err(RecvTimeoutError::Timeout) => {
            panic!(
                "the scenario was still running after {limit:?}; in a lock test, a lock call did \
                 not return or a callback was neither run nor dropped"
            )
        }
        Err(RecvTimeoutError::Disconnected) => match runner.join() {
            Err(panic) => std::panic::resume_unwind(panic),
            Ok(()) => unreachable!("the scenario ended without reporting that it finished"),
        },
    }
}

pub fn current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a current-thread runtime can be built")
}
