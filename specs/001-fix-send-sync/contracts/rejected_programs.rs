//! Five uses of `RangeLock` that the compiler must reject.
//!
//! This file is not part of the test suite and is never run. It is compiled as a test target in a
//! scratch copy of the crate; quickstart.md, "Rejected Consumer Programs", says how and what to
//! expect. Before the correction all five were accepted.

use std::cell::Cell;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::{Arc, RwLockReadGuard};
use std::time::Duration;

use treelock::key::{HasMax, SearchKey};
use treelock::RangeLock;

/// Neither `Send` nor `Sync`.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct LocalOnlyKey(Rc<u8>);

impl HasMax<LocalOnlyKey> for LocalOnlyKey {
    fn max_value() -> LocalOnlyKey {
        LocalOnlyKey(Rc::new(u8::MAX))
    }
}

/// `Send`, not `Sync`.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SendOnlyKey(Cell<u8>);

impl HasMax<SendOnlyKey> for SendOnlyKey {
    fn max_value() -> SendOnlyKey {
        SendOnlyKey(Cell::new(u8::MAX))
    }
}

/// `Sync`, not `Send`.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SyncOnlyKey(PhantomData<RwLockReadGuard<'static, ()>>);

impl HasMax<SyncOnlyKey> for SyncOnlyKey {
    fn max_value() -> SyncOnlyKey {
        SyncOnlyKey(PhantomData)
    }
}

/// Program 1: a lock whose key is not `Send` is moved to another thread.
#[test]
fn lock_with_local_only_key_is_moved_into_a_spawned_thread() {
    let lock = RangeLock::<LocalOnlyKey>::new();
    std::thread::spawn(move || drop(lock));
}

/// Program 2: a lock whose key is not `Sync` is shared with another thread.
#[test]
fn lock_with_send_only_key_is_shared_with_a_scoped_thread() {
    let lock = RangeLock::<SendOnlyKey>::new();
    std::thread::scope(|scope| {
        scope.spawn(|| lock.key_exists(&SearchKey::from_val(SendOnlyKey(Cell::new(1)))));
    });
}

/// Program 3: a lock whose key is `Sync` but not `Send` is shared with another thread.
#[test]
fn lock_with_sync_only_key_is_shared_with_a_scoped_thread() {
    let lock = RangeLock::<SyncOnlyKey>::new();
    std::thread::scope(|scope| {
        scope.spawn(|| lock.key_exists(&SearchKey::from_val(SyncOnlyKey(PhantomData))));
    });
}

/// Program 4: code generic over the key asks only for `K: 'static` and hands its lock to a thread.
fn use_on_another_thread<K: Ord + Clone + HasMax<K> + 'static>(lock: Arc<RangeLock<K>>) {
    std::thread::spawn(move || drop(lock));
}

#[test]
fn generic_caller_with_only_a_static_bound_hands_its_lock_to_a_thread() {
    use_on_another_thread(Arc::new(RangeLock::<String>::new()));
}

/// Program 5: the background helper is asked to run a lock whose key is not `Sync`.
#[test]
fn background_helper_is_started_with_a_send_only_key() {
    let lock = Arc::new(RangeLock::<SendOnlyKey>::new());
    let second = Duration::from_secs(1);
    RangeLock::start_delete_expired_keys_async(lock, second, second);
}
