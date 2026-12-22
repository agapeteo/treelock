//! Keys that carry a lifetime. Whether a lock can cross threads depends on whether its keys are
//! `Send` and `Sync`, not on how long the data they borrow lives. So a lock keyed by parts of a
//! local `String` can be shared with scoped threads and moved into one, and a future that holds
//! `&str` keys with the async lock forms can be handed to another thread.
//!
//! These are ordinary programs: each has to be accepted by the compiler and then run. No test
//! sleeps. Ordering comes from a barrier and from thread joins, and the only clock is the watchdog
//! in `common::within_limit`.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;

use treelock::key::SearchKey;
use treelock::RangeLock;

use common::{current_thread_runtime, within_limit};

/// AT-016: shared.
#[test]
fn lock_keyed_by_parts_of_a_local_string_is_shared_by_scoped_threads() {
    within_limit(|| {
        let text = String::from("ab cd ef gh");
        let words: Vec<&str> = text.split(' ').collect();
        let lock = RangeLock::<&str>::new();
        let ran = AtomicUsize::new(0);
        let start = Barrier::new(3);

        // The keys are unrelated and no callback waits for another thread, so the three threads
        // may interleave in any order.
        thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                lock.with_locked(SearchKey::from_val(words[0]), |_guards| {
                    ran.fetch_add(1, Ordering::SeqCst);
                });
            });
            scope.spawn(|| {
                start.wait();
                lock.with_locked_recursive(SearchKey::from_val(words[1]), |_guards| {
                    ran.fetch_add(1, Ordering::SeqCst);
                });
            });
            scope.spawn(|| {
                start.wait();
                lock.with_locked_recursive_and_nonrecursive(
                    SearchKey::from_val(words[2]),
                    SearchKey::from_val(words[3]),
                    || {
                        ran.fetch_add(1, Ordering::SeqCst);
                    },
                );
            });
        });

        assert_eq!(
            ran.load(Ordering::SeqCst),
            3,
            "every thread's lock form must run its callback"
        );
        for word in words {
            assert!(
                !lock.locked(SearchKey::from_val(word)),
                "{word:?} is still reported held after every thread has finished"
            );
        }
    });
}

/// AT-016: moved. The lock is built through `Default`, and the thread that takes it also asks
/// whether a key exists and lists and deletes keys, so each of these operations has to accept keys
/// that borrow local data.
#[test]
fn lock_keyed_by_parts_of_a_local_string_is_moved_into_a_scoped_thread() {
    within_limit(|| {
        let text = String::from("ab cd");
        let words: Vec<&str> = text.split(' ').collect();
        let parent = SearchKey::from_val(words[0]);
        let child = SearchKey::from_vec(words);
        let lock = RangeLock::<&str>::default();
        lock.insert_lock(parent.clone());
        lock.insert_lock(child.clone());

        let both = [parent.clone(), child.clone()];
        let (ran, existed, listed, deleted, left) = thread::scope(|scope| {
            let user = scope.spawn(move || {
                let mut ran = false;
                lock.with_locked(parent.clone(), |_guards| ran = true);
                let existed = lock.key_exists(&child);
                let listed = lock.keys_recursive(parent.clone());
                let deleted = lock.delete_lock(&child).is_some();
                lock.delete_lock_recursive(&parent);
                (ran, existed, listed, deleted, lock.keys_recursive(parent))
            });
            user.join().expect("the thread that took the lock panicked")
        });

        assert!(ran, "with_locked returned without running its callback");
        assert!(existed, "key_exists did not find a key that was inserted");
        assert_eq!(
            listed, both,
            "keys_recursive must list the key and the key below it"
        );
        assert!(deleted, "delete_lock did not find the key it was given");
        assert!(
            left.is_empty(),
            "delete_lock_recursive left a key in its range"
        );
    });
}

/// Holds one key with the one-key async form, then two more with the two-key async form. Each
/// callback suspends once and then records whether the keys of its form are reported held.
/// Neither async form keeps a `std` guard across its callback, so asking the lock from inside one
/// is safe.
async fn hold_with_both_async_forms<'k>(
    lock: &RangeLock<&'k str>,
    words: [&'k str; 3],
) -> Vec<(&'static str, bool)> {
    let mut seen = Vec::new();

    let single = SearchKey::from_val(words[0]);
    lock.with_locked_recursive_async(single.clone(), async || {
        tokio::task::yield_now().await;
        seen.push(("one key", lock.locked(single.clone())));
    })
    .await;

    let (key, recursive_key) = (SearchKey::from_val(words[1]), SearchKey::from_val(words[2]));
    lock.with_locked_recursive_and_nonrecursive_async(
        key.clone(),
        recursive_key.clone(),
        async || {
            tokio::task::yield_now().await;
            let held = lock.locked(key.clone()) && lock.locked(recursive_key.clone());
            seen.push(("two keys", held));
        },
    )
    .await;

    seen
}

/// AT-017: keys that borrow local data.
#[test]
fn future_over_a_lock_keyed_by_parts_of_a_local_string_is_driven_on_a_scoped_thread() {
    within_limit(|| {
        let text = String::from("ab cd ef");
        let words: Vec<&str> = text.split(' ').collect();
        let lock = RangeLock::<&str>::new();
        let future = hold_with_both_async_forms(&lock, [words[0], words[1], words[2]]);

        // The scope takes the future only if it is `Send`. It is not `'static`: it borrows the
        // lock, and its keys borrow `text`.
        let seen = thread::scope(|scope| {
            let driver = scope.spawn(move || current_thread_runtime().block_on(future));
            driver
                .join()
                .expect("the thread that drove the future panicked")
        });

        assert_eq!(
            seen,
            [("one key", true), ("two keys", true)],
            "each callback must run once with its keys reported held"
        );
        for word in words {
            assert!(
                !lock.locked(SearchKey::from_val(word)),
                "{word:?} is still reported held after the future completed"
            );
        }
    });
}

/// AT-017: `&'static str` keys, in a task as an executor would take it.
#[test]
fn task_holding_static_str_keys_with_both_async_forms_is_driven_on_another_thread() {
    within_limit(|| {
        let words = ["ab", "cd", "ef"];
        let lock = Arc::new(RangeLock::<&'static str>::new());
        let task = {
            let lock = Arc::clone(&lock);
            async move { hold_with_both_async_forms(&lock, words).await }
        };

        // `thread::spawn` takes the task only if it is `Send + 'static`, which is also what the
        // `spawn` of a multi-thread executor asks for.
        let driver = thread::spawn(move || current_thread_runtime().block_on(task));
        let seen = driver
            .join()
            .expect("the thread that drove the task panicked");

        assert_eq!(
            seen,
            [("one key", true), ("two keys", true)],
            "each callback must run once with its keys reported held"
        );
        for word in words {
            assert!(
                !lock.locked(SearchKey::from_val(word)),
                "{word:?} is still reported held after the task completed"
            );
        }
    });
}
