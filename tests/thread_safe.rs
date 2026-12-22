//! Runtime characterisation of `RangeLock` with thread-safe keys.
//!
//! The first two tests check the watchdog that every runtime test runs under. Each lock test after
//! them observes, through the public API only, that the callbacks really ran and that keys are
//! reported free once the lock form has returned. All but three of the lock tests move or share
//! a lock between threads and ask about the keys of the lock form. Where the lock is shared, the
//! test also observes those keys reported held while the callback is running.
//!
//! The other three keep their lock on one thread. They use every lock form on a lock whose tree
//! already holds keys: the form's own keys, keys above and below them, or one of the two keys of
//! each two-key form.
//!
//! No test sleeps. Ordering comes from channels and thread joins. The only clock of the lock tests
//! is the watchdog in `common::within_limit`, which turns a lock that is never released into one
//! failed test instead of a hung suite. The second watchdog test also bounds the wait of its own
//! scenario.
//!
//! The last test runs nothing. It checks at compile time that the background helper is offered to
//! every key type that is `Send + Sync + 'static`.

mod common;

use std::cell::Cell;
use std::fmt::Debug;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread::{self, ThreadId};
use std::time::Duration;

use tokio::sync::oneshot;
use treelock::key::{HasMax, SearchKey};
use treelock::RangeLock;

use common::{current_thread_runtime, within, within_limit, LIMIT};

/// The parts of the two keys that the tests of a shared lock hold. The keys themselves are built
/// inside each scenario, like everything else that calls into the crate.
const AB: &[&str] = &["a", "b"];
const CD: &[&str] = &["c", "d"];

fn path(parts: &[&str]) -> SearchKey<String> {
    SearchKey::from_vec(parts.iter().map(|part| part.to_string()).collect())
}

fn chars(text: &str) -> SearchKey<char> {
    SearchKey::from_vec(text.chars().collect())
}

/// The watchdog has to pass on a failure of its scenario: every assertion of the tests below is
/// made inside one.
#[test]
#[should_panic(expected = "the scenario failed on purpose")]
fn watchdog_re_raises_the_panic_of_its_scenario() {
    within_limit(|| panic!("the scenario failed on purpose"));
}

/// The watchdog has to fail a scenario that does not finish. This one waits on a channel that
/// nothing is sent to. The test keeps the sender, so the scenario ends as soon as the test has
/// failed. Its wait has a bound of its own, far beyond the limit given to the watchdog, so that a
/// watchdog that enforces no limit fails this test instead of hanging it.
#[test]
#[should_panic(expected = "the scenario was still running after")]
fn watchdog_fails_a_scenario_that_does_not_finish() {
    let (_kept_until_the_test_ends, never_sent) = mpsc::channel::<()>();
    within(Duration::from_millis(50), move || {
        let _ = never_sent.recv_timeout(LIMIT);
    });
}

/// What a callback under test reports about itself.
#[derive(Debug, PartialEq)]
enum Report {
    Running,
    Finished,
}

/// Handed to the callback under test: reports that the callback is running, keeps it running until
/// the test has looked at the lock, then reports that the callback reached its end.
struct Pause {
    reports: mpsc::Sender<Report>,
    resume: oneshot::Receiver<()>,
}

impl Pause {
    fn wait(self) {
        let _ = self.reports.send(Report::Running);
        let _ = self.resume.blocking_recv();
        let _ = self.reports.send(Report::Finished);
    }

    async fn wait_async(self) {
        // Suspend once before the first report, so that it comes from a callback that has already
        // been suspended and resumed.
        tokio::task::yield_now().await;
        let _ = self.reports.send(Report::Running);
        let _ = self.resume.await;
        let _ = self.reports.send(Report::Finished);
    }
}

/// Shares a new lock with a worker thread. The worker runs `lock_form`, which must hold the keys
/// with the parts `keys` with one lock form and use the [`Pause`] as that form's callback. The
/// calling side checks that
///
/// 1. the callback really runs;
/// 2. every key is reported held while the callback is running, and a key that nobody holds is
///    reported free;
/// 3. the callback, once resumed, runs to its end;
/// 4. every key is reported free once the worker has returned from the lock form.
///
/// The third check can fail only for an asynchronous form, which could drop a suspended callback.
/// A synchronous callback that reported running and whose thread was joined has reached its end.
///
/// `locked` is asked only while the worker is parked in its callback or has finished, never while
/// it is acquiring or releasing.
fn check_holder_on_another_thread(
    form: &'static str,
    keys: &'static [&'static [&'static str]],
    lock_form: impl FnOnce(&RangeLock<String>, Pause) + Send + 'static,
) {
    within_limit(move || {
        let keys: Vec<SearchKey<String>> = keys.iter().map(|parts| path(parts)).collect();
        let lock = Arc::new(RangeLock::new());
        let (reports_tx, reports_rx) = mpsc::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let pause = Pause {
            reports: reports_tx,
            resume: resume_rx,
        };
        let worker = {
            let lock = Arc::clone(&lock);
            thread::spawn(move || lock_form(&lock, pause))
        };

        // The callback owns the only sender, so this wait ends with the callback's first report
        // or, if the callback is dropped before it gets that far, with a disconnect. A lock form
        // that neither runs nor drops its callback is left to the watchdog.
        reports_rx.recv().unwrap_or_else(|_| {
            panic!("the callback of {form} was dropped before it reported that it was running")
        });
        for key in &keys {
            assert!(
                lock.locked(key.clone()),
                "{key:?} is not reported held while the callback of {form} is running"
            );
        }
        assert!(
            !lock.locked(path(&["x", "y"])),
            "a key that nobody holds is reported held while the callback of {form} is running"
        );

        resume_tx
            .send(())
            .unwrap_or_else(|_| panic!("the callback of {form} left before it was resumed"));
        worker
            .join()
            .unwrap_or_else(|_| panic!("the thread that called {form} panicked"));
        assert_eq!(
            reports_rx.try_recv(),
            Ok(Report::Finished),
            "the callback of {form} was resumed but did not run to its end"
        );
        for key in &keys {
            assert!(
                !lock.locked(key.clone()),
                "{key:?} is still reported held after {form} returned"
            );
        }
    });
}

/// AT-007, exact form.
#[test]
fn with_locked_holds_its_key_on_another_thread() {
    check_holder_on_another_thread("with_locked", &[AB], |lock, pause| {
        lock.with_locked(path(AB), |_guards| pause.wait())
    });
}

/// AT-007, recursive form.
#[test]
fn with_locked_recursive_holds_its_key_on_another_thread() {
    check_holder_on_another_thread("with_locked_recursive", &[AB], |lock, pause| {
        lock.with_locked_recursive(path(AB), |_guards| pause.wait())
    });
}

/// AT-007, two-key form.
#[test]
fn with_locked_recursive_and_nonrecursive_holds_both_keys_on_another_thread() {
    check_holder_on_another_thread(
        "with_locked_recursive_and_nonrecursive",
        &[AB, CD],
        |lock, pause| {
            lock.with_locked_recursive_and_nonrecursive(path(AB), path(CD), || pause.wait())
        },
    );
}

/// AT-008, recursive async form.
#[test]
fn with_locked_recursive_async_holds_its_key_on_another_thread() {
    check_holder_on_another_thread("with_locked_recursive_async", &[AB], |lock, pause| {
        current_thread_runtime().block_on(
            lock.with_locked_recursive_async(path(AB), async move || pause.wait_async().await),
        )
    });
}

/// AT-008, two-key async form.
#[test]
fn with_locked_recursive_and_nonrecursive_async_holds_both_keys_on_another_thread() {
    check_holder_on_another_thread(
        "with_locked_recursive_and_nonrecursive_async",
        &[AB, CD],
        |lock, pause| {
            current_thread_runtime().block_on(lock.with_locked_recursive_and_nonrecursive_async(
                path(AB),
                path(CD),
                async move || pause.wait_async().await,
            ))
        },
    );
}

/// What a callback of [`hold_with_both_async_forms`] saw from the inside: the form it belongs to,
/// the thread it ran on, and whether the keys of its form were reported held. A callback runs on
/// the thread that polls its future, so the thread says how the test is built, not what the lock
/// does.
type Sighting = (&'static str, ThreadId, bool);

/// Holds one key with the one-key async form, then two more with the two-key async form.
///
/// Each callback takes a `Cell` of its own and keeps it across a suspension. That makes the
/// callback `Send` but not `Sync`, and its future too. The lock forms may not ask more of a
/// callback: the future of this function must still be `Send`.
///
/// After its suspension each callback inserts a key that no lock form holds, and one more key is
/// inserted when both forms have completed. `insert_lock` needs the lock's key tree for writing,
/// so it returns only if no lock form keeps the tree locked while its callback runs or after it
/// has completed.
async fn hold_with_both_async_forms(lock: Arc<RangeLock<String>>) -> Vec<Sighting> {
    let mut seen = Vec::new();

    let single = path(&["a", "b"]);
    let cell = Cell::new(false);
    lock.with_locked_recursive_async(single.clone(), async || {
        let held = cell;
        tokio::task::yield_now().await;
        lock.insert_lock(path(&["x", "one key"]));
        held.set(lock.locked(single.clone()));
        seen.push(("one key", thread::current().id(), held.get()));
    })
    .await;

    let (key, recursive_key) = (path(&["c", "d"]), path(&["e", "f"]));
    let cell = Cell::new(false);
    lock.with_locked_recursive_and_nonrecursive_async(
        key.clone(),
        recursive_key.clone(),
        async || {
            let held = cell;
            tokio::task::yield_now().await;
            lock.insert_lock(path(&["x", "two keys"]));
            held.set(lock.locked(key.clone()) && lock.locked(recursive_key.clone()));
            seen.push(("two keys", thread::current().id(), held.get()));
        },
    )
    .await;

    lock.insert_lock(path(&["x", "afterwards"]));
    seen
}

/// AT-015.
#[test]
fn future_using_both_async_forms_is_created_on_one_thread_and_driven_on_another() {
    within_limit(|| {
        let lock = Arc::new(RangeLock::new());
        let created_on = thread::current().id();
        let future = hold_with_both_async_forms(Arc::clone(&lock));

        // `thread::spawn` takes the future only if it is `Send + 'static`. That it compiles is the
        // check that the future can change threads.
        let driver = thread::spawn(move || {
            let seen = current_thread_runtime().block_on(future);
            (thread::current().id(), seen)
        });
        let (driven_on, seen) = driver
            .join()
            .expect("the thread that drove the future panicked");

        // This holds by the way the test is built, whatever the lock does.
        assert_ne!(driven_on, created_on);
        assert_eq!(
            seen,
            [("one key", driven_on, true), ("two keys", driven_on, true)],
            "each callback must run once, on the driving thread, with its keys reported held"
        );
        for parts in [["a", "b"], ["c", "d"], ["e", "f"]] {
            assert!(
                !lock.locked(path(&parts)),
                "{parts:?} is still reported held after the future completed"
            );
        }
    });
}

/// AT-014. The lock itself changes threads twice. What is asserted is seen after it came back:
/// every callback ran, a key that was inserted before the move and that no lock form touches is
/// still there, and no key is held. No key is asked about while a callback runs.
#[test]
fn char_keyed_lock_is_moved_to_another_thread_and_back() {
    within_limit(|| {
        let lock = RangeLock::<char>::new();
        lock.insert_lock(chars("zz"));

        // Moving the lock itself, not a handle to it, needs `RangeLock<char>: Send` and nothing
        // else. The other thread uses every lock form once and hands the lock back.
        let user = thread::spawn(move || {
            let mut ran = Vec::new();
            lock.with_locked(chars("ab"), |_guards| ran.push("with_locked"));
            lock.with_locked_recursive(chars("a"), |_guards| ran.push("with_locked_recursive"));
            lock.with_locked_recursive_and_nonrecursive(chars("cd"), chars("ef"), || {
                ran.push("with_locked_recursive_and_nonrecursive")
            });
            let runtime = current_thread_runtime();
            runtime.block_on(lock.with_locked_recursive_async(chars("gh"), async || {
                ran.push("with_locked_recursive_async")
            }));
            runtime.block_on(lock.with_locked_recursive_and_nonrecursive_async(
                chars("ij"),
                chars("kl"),
                async || ran.push("with_locked_recursive_and_nonrecursive_async"),
            ));
            (lock, ran)
        });
        let (lock, ran) = user.join().expect("the thread that used the lock panicked");

        assert_eq!(
            ran,
            [
                "with_locked",
                "with_locked_recursive",
                "with_locked_recursive_and_nonrecursive",
                "with_locked_recursive_async",
                "with_locked_recursive_and_nonrecursive_async",
            ],
            "every lock form must run its callback"
        );
        assert!(
            lock.key_exists(&chars("zz")),
            "the key inserted before the move is gone after the lock came back"
        );
        for text in ["ab", "a", "cd", "ef", "gh", "ij", "kl"] {
            assert!(
                !lock.locked(chars(text)),
                "{text:?} is still reported held after every lock form returned"
            );
        }
    });
}

/// The parts of the keys that the tests of keys already in the tree hold: one key for each of the
/// three one-key forms and two for each of the two-key forms, in the order in which
/// [`use_every_lock_form`] hands them out.
const HELD: [[&str; 2]; 7] = [
    ["a", "b"],
    ["c", "d"],
    ["e", "f"],
    ["g", "h"],
    ["i", "j"],
    ["k", "l"],
    ["m", "n"],
];

/// Uses each of the five lock forms once on `lock`, with the keys of [`HELD`], and returns how
/// many of the five callbacks ran.
fn use_every_lock_form(lock: &RangeLock<String>) -> u32 {
    let runtime = current_thread_runtime();
    let ran = Cell::new(0);
    let count = || ran.set(ran.get() + 1);

    lock.with_locked(path(&HELD[0]), |_guards| count());
    lock.with_locked_recursive(path(&HELD[1]), |_guards| count());
    lock.with_locked_recursive_and_nonrecursive(path(&HELD[2]), path(&HELD[3]), count);
    runtime.block_on(lock.with_locked_recursive_async(path(&HELD[4]), async || count()));
    runtime.block_on(lock.with_locked_recursive_and_nonrecursive_async(
        path(&HELD[5]),
        path(&HELD[6]),
        async || count(),
    ));
    ran.get()
}

/// AT-020, the form's own keys. Every lock form is used twice on one lock, with the same keys.
/// Before each round the test puts those keys into the tree itself, so that no use is the one that
/// creates its keys. Each use runs its callback, every key is reported free afterwards, and the
/// tree can still be written to.
#[test]
fn every_lock_form_works_twice_on_keys_that_already_exist() {
    within_limit(|| {
        let lock = RangeLock::new();
        for round in 1..=2 {
            for parts in HELD {
                lock.insert_lock(path(&parts));
            }
            assert_eq!(
                use_every_lock_form(&lock),
                5,
                "every lock form must run its callback in round {round}"
            );
            for parts in HELD {
                assert!(
                    !lock.locked(path(&parts)),
                    "{parts:?} is still reported held after round {round}"
                );
            }
            // `insert_lock` needs the key tree for writing, so it returns only if no lock form
            // left the tree locked.
            lock.insert_lock(path(&["x"]));
        }
    });
}

/// AT-020, the keys around them. Every lock form is used twice on a lock that already has a key
/// above and a key below each key the form holds. In the first round the form's own keys are not
/// in the tree. Before the second the test puts them there. In each round every callback runs,
/// and the keys above and below are reported free afterwards and are still in the tree.
#[test]
fn every_lock_form_leaves_the_keys_above_and_below_its_own_free() {
    within_limit(|| {
        let lock = RangeLock::new();
        for [first, second] in HELD {
            lock.insert_lock(path(&[first]));
            lock.insert_lock(path(&[first, second, "z"]));
        }

        for round in 1..=2 {
            if round == 2 {
                for parts in HELD {
                    lock.insert_lock(path(&parts));
                }
            }
            assert_eq!(
                use_every_lock_form(&lock),
                5,
                "every lock form must run its callback in round {round}"
            );
            for [first, second] in HELD {
                let (above, below) = (path(&[first]), path(&[first, second, "z"]));
                assert!(
                    lock.key_exists(&above) && !lock.locked(above),
                    "the key above {:?} is gone or still reported held after round {round}",
                    [first, second]
                );
                assert!(
                    lock.key_exists(&below) && !lock.locked(below),
                    "the key below {:?} is gone or still reported held after round {round}",
                    [first, second]
                );
            }
        }
    });
}

/// AT-020, one key of two. Every lock form is used on a lock that already has exactly one of the
/// two keys of each two-key form, as a move from a known key to a new one finds it: on one lock
/// the first key of each, on another the second. Every callback runs, and every key is reported
/// free afterwards.
#[test]
fn every_lock_form_works_when_one_key_of_each_two_key_form_already_exists() {
    within_limit(|| {
        for already_there in [[2, 5], [3, 6]] {
            let lock = RangeLock::new();
            for index in already_there {
                lock.insert_lock(path(&HELD[index]));
            }
            assert_eq!(
                use_every_lock_form(&lock),
                5,
                "a callback did not run with only entries {already_there:?} of HELD in the tree"
            );
            for parts in HELD {
                assert!(
                    !lock.locked(path(&parts)),
                    "{parts:?} is still reported held; entries {already_there:?} of HELD were there"
                );
            }
        }
    });
}

/// Starts the background helper for a lock over any key type that is `Send + Sync + 'static`. It
/// is generic on purpose: that this function compiles shows that the helper is offered to every
/// such key type, not only to the ones a test happens to use.
fn start_background_helper<K>(lock: Arc<RangeLock<K>>)
where
    K: Ord + Clone + HasMax<K> + Debug + Send + Sync + 'static,
{
    RangeLock::start_delete_expired_keys_async(lock, Duration::MAX, Duration::MAX);
}

/// AT-018. A compile-time check. The helper is not started here: its thread never ends, and the
/// crate's unit test `tests::test_delete` runs it. Naming the generic function for one key type is
/// all this test does.
#[test]
fn background_helper_is_offered_to_every_static_thread_safe_key_type() {
    let _for_owned_keys: fn(Arc<RangeLock<String>>) = start_background_helper::<String>;
}
