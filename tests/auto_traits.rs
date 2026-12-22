//! Compile-time contract of `RangeLock<K>`: for which key types `K` the lock, and the key wrapper
//! `SearchKey<K>`, are `Send` and `Sync`, and when the futures of the async lock forms are `Send`.
//!
//! A broken contract must show up here as a failing assertion, not as a file that stops compiling,
//! so the tests need "does `X` implement `Send`?" as a `bool`. Rust has no operator for that.
//! `Probe<X>` gets the answer from one language rule: an inherent method is preferred over a trait
//! method of the same name, but it only exists where the bounds of its `impl` hold. So
//! `probe::<X>().is_send()` runs the inherent method (`true`) if `X: Send`, and falls back to the
//! trait method (`false`) if not.
//!
//! The sharp edge: the compiler picks the method where the call is *written*, from what it knows
//! about `X` there. Inside a generic function it knows only the function's bounds, so the answer is
//! the one that holds for every type those bounds admit, whatever type the function is later called
//! with (`probe_in_a_generic_function_answers_for_its_bounds`). So every probe of a concrete type
//! is written directly in a test, next to a hard-coded answer. Two tests ask the generic question
//! on purpose: `generic_caller_must_state_send_and_sync_bounds` and
//! `async_future_is_send_for_every_thread_safe_key`.

use std::cell::Cell;
use std::cmp::Ordering;
use std::fmt::Debug;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::{Mutex, MutexGuard, RwLockReadGuard};

use treelock::key::{HasMax, SearchKey};
use treelock::RangeLock;

// ------------------------------------------------------------------------------------------------
// The probe
// ------------------------------------------------------------------------------------------------

struct Probe<T>(PhantomData<T>);

// A compile error "required by a bound in `Probe::<T>::is_send`" (or `is_sync`) means that the
// probed type was not fully inferred where the probe is written. The usual cause is a closure or
// `async` block from the same function inside the probed type. See the note above `send_callback`
// further down.
impl<T: Send> Probe<T> {
    fn is_send(&self) -> bool {
        true
    }
}

impl<T: Sync> Probe<T> {
    fn is_sync(&self) -> bool {
        true
    }
}

/// Reached only where the inherent method of the same name does not exist.
trait ProbeFallback {
    fn is_send(&self) -> bool {
        false
    }
    fn is_sync(&self) -> bool {
        false
    }
}

impl<T> ProbeFallback for Probe<T> {}

/// Probe of a type that can be written out: `probe::<RangeLock<String>>().is_send()`.
fn probe<T>() -> Probe<T> {
    Probe(PhantomData)
}

/// Probe of the type of `value`, for types that cannot be written out (futures). Hand it exactly
/// one `&`: `probe_of(&&value)` would answer for `&T`, and `&T` is `Send` when `T` is `Sync`.
fn probe_of<T>(_value: &T) -> Probe<T> {
    Probe(PhantomData)
}

/// Probe of the type that `make` would return for an argument of type `A`. `make` is never called,
/// so nothing in it runs and no `A` has to exist.
fn probe_of_result<A, T>(_make: impl FnOnce(A) -> T) -> Probe<T> {
    Probe(PhantomData)
}

/// `assert_send_sync!(X, (true, false))` asserts that `X` is `Send` and is not `Sync`.
/// A macro, because a generic function would hit the sharp edge. It takes the expected answers
/// only as literals, so that they cannot be computed from another probe.
macro_rules! assert_send_sync {
    ($type:ty, ($send:literal, $sync:literal)) => {
        assert_eq!(
            (probe::<$type>().is_send(), probe::<$type>().is_sync()),
            ($send, $sync),
            "(Send, Sync) of {}",
            stringify!($type)
        )
    };
}

// ------------------------------------------------------------------------------------------------
// Fixture keys, one for each combination of `Send` and `Sync`. `String` is the fourth.
// ------------------------------------------------------------------------------------------------

/// `Send` but not `Sync`.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SendOnlyKey(Cell<u8>);

/// `Sync` but not `Send`, like the lock guard it is marked with.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct SyncOnlyKey(PhantomData<RwLockReadGuard<'static, ()>>);

/// Neither `Send` nor `Sync`.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct LocalOnlyKey(Rc<u8>);

/// Neither `Send` nor `Sync`, and only through a part its ordering never reads: two keys with the
/// same `name` are equal whatever their `note` is.
#[derive(Clone, Debug)]
struct AnnotatedKey {
    name: String,
    note: Annotation,
}

#[derive(Clone, Debug)]
struct Annotation(Rc<str>);

impl AnnotatedKey {
    fn new(name: &str, note: &str) -> AnnotatedKey {
        AnnotatedKey {
            name: name.to_owned(),
            note: Annotation(Rc::from(note)),
        }
    }
}

impl PartialEq for AnnotatedKey {
    fn eq(&self, other: &AnnotatedKey) -> bool {
        self.name == other.name
    }
}

impl Eq for AnnotatedKey {}

impl PartialOrd for AnnotatedKey {
    fn partial_cmp(&self, other: &AnnotatedKey) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for AnnotatedKey {
    fn cmp(&self, other: &AnnotatedKey) -> Ordering {
        self.name.cmp(&other.name)
    }
}

impl HasMax<SendOnlyKey> for SendOnlyKey {
    fn max_value() -> SendOnlyKey {
        SendOnlyKey(Cell::new(u8::MAX))
    }
}

impl HasMax<SyncOnlyKey> for SyncOnlyKey {
    fn max_value() -> SyncOnlyKey {
        SyncOnlyKey(PhantomData)
    }
}

impl HasMax<LocalOnlyKey> for LocalOnlyKey {
    fn max_value() -> LocalOnlyKey {
        LocalOnlyKey(Rc::new(u8::MAX))
    }
}

impl HasMax<AnnotatedKey> for AnnotatedKey {
    fn max_value() -> AnnotatedKey {
        AnnotatedKey::new(&String::max_value(), "")
    }
}

// ------------------------------------------------------------------------------------------------
// Checks of the probe and of the fixture keys. They do not involve `RangeLock`.
// ------------------------------------------------------------------------------------------------

/// One standard-library type for each combination, with the answers its documentation gives. A
/// probe that always says `true`, or always says `false`, fails here.
#[test]
fn probe_gives_the_documented_answers_for_standard_library_types() {
    assert_send_sync!(String, (true, true));
    assert_send_sync!(Cell<u8>, (true, false));
    assert_send_sync!(MutexGuard<'static, u8>, (false, true));
    assert_send_sync!(Rc<u8>, (false, false));

    // The answer follows the type argument of a generic type, as it must for `RangeLock<K>`:
    // a `Mutex` is `Send` and `Sync` exactly when its content is `Send`.
    assert_send_sync!(Mutex<Cell<u8>>, (true, true));
    assert_send_sync!(Mutex<Rc<u8>>, (false, false));

    // `probe_of` looks at the type of the value itself, not at the reference it is handed.
    let cell = Cell::new(0u8);
    assert!(probe_of(&cell).is_send());
    assert!(!probe_of(&cell).is_sync());

    // `probe_of_result` looks at what a closure would return, and does not call it.
    let never_called = |_: ()| -> Cell<u8> { unreachable!("a probe runs nothing") };
    assert!(probe_of_result(never_called).is_send());
    assert!(!probe_of_result(never_called).is_sync());
}

/// The macro has to be able to fail on either half of an expectation: with a wrong one it panics
/// and names the type.
#[test]
fn assert_send_sync_fails_on_a_wrong_expectation() {
    let wrong_send = std::panic::catch_unwind(|| assert_send_sync!(String, (false, true)));
    let wrong_sync = std::panic::catch_unwind(|| assert_send_sync!(String, (true, false)));

    for (half, outcome) in [("Send", wrong_send), ("Sync", wrong_sync)] {
        let Err(payload) = outcome else {
            panic!("a wrong `{half}` expectation was accepted");
        };
        let message = payload
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert!(
            message.contains("(Send, Sync) of String"),
            "the panic for a wrong `{half}` expectation does not name the type: {message:?}"
        );
    }
}

/// The sharp edge from the top of this file, kept as a running example so that nobody tidies the
/// probes of concrete types into a generic helper: there the probe reports what the helper's bounds
/// prove, and says `false` for `String` when they prove nothing.
#[test]
fn probe_in_a_generic_function_answers_for_its_bounds() {
    fn unbounded<T>() -> bool {
        probe::<T>().is_send()
    }
    fn bounded<T: Send>() -> bool {
        probe::<T>().is_send()
    }

    assert!(probe::<String>().is_send());
    assert!(!unbounded::<String>());
    assert!(bounded::<String>());
}

#[test]
fn fixture_keys_are_send_and_sync_as_their_names_say() {
    assert_send_sync!(SendOnlyKey, (true, false));
    assert_send_sync!(SyncOnlyKey, (false, true));
    assert_send_sync!(LocalOnlyKey, (false, false));
    assert_send_sync!(AnnotatedKey, (false, false));

    // Two annotated keys that differ only in the part that is not thread-safe are the same key.
    let plain = AnnotatedKey::new("a", "");
    let annotated = AnnotatedKey::new("a", "kept on one thread");
    assert_ne!(plain.note.0, annotated.note.0);
    assert_eq!(plain.cmp(&annotated), Ordering::Equal);
    assert!(plain == annotated);
}

// ------------------------------------------------------------------------------------------------
// The lock:   RangeLock<K>: Send   exactly when   K: Send
//             RangeLock<K>: Sync   exactly when   K: Send + Sync
//
//   row   key K            K is             RangeLock<K> must be
//   1     String           Send + Sync      Send + Sync
//   2     SendOnlyKey      Send only        Send only
//   3     SyncOnlyKey      Sync only        neither
//   4     LocalOnlyKey     neither          neither
//
// The first two tests are the two soundness requirements on their own, one cell each. The four
// tests after them are the rows of the table, including the cells that have to stay `true`.
// ------------------------------------------------------------------------------------------------

/// AT-001. The lock owns its keys, so moving it to another thread
/// (`std::thread::spawn(move || ..)`) moves the keys there. With a key that is not `Send` the lock
/// must not be `Send`.
#[test]
fn range_lock_rejects_non_send_key_transfer() {
    assert!(
        !probe::<RangeLock<LocalOnlyKey>>().is_send(),
        "RangeLock<LocalOnlyKey> is Send although LocalOnlyKey is not"
    );
}

/// AT-002. Threads that share a lock (`&RangeLock` in a scoped thread, `Arc<RangeLock>`) read the
/// same keys. With a key that is `Send` but not `Sync` the lock must not be `Sync`.
#[test]
fn range_lock_rejects_non_sync_key_sharing() {
    assert!(
        !probe::<RangeLock<SendOnlyKey>>().is_sync(),
        "RangeLock<SendOnlyKey> is Sync although SendOnlyKey is not"
    );
}

/// AT-003, row 1. `String`, `&str` and `char` are the key types the crate itself provides.
#[test]
fn thread_safe_key_retains_send_and_sync() {
    assert_send_sync!(RangeLock<String>, (true, true));
    assert_send_sync!(RangeLock<&'static str>, (true, true));
    assert_send_sync!(RangeLock<char>, (true, true));
}

/// AT-004, row 2. A lock that is not shared can still move to another thread with its keys.
#[test]
fn send_only_key_retains_send() {
    assert_send_sync!(RangeLock<SendOnlyKey>, (true, false));
}

/// AT-005, row 3. `K: Sync` alone is not enough for a `Sync` lock: threads that share a lock pass
/// keys to each other through it (`insert_lock` in one, `delete_lock` in another), and that needs
/// `K: Send`.
#[test]
fn sync_only_key_does_not_make_lock_sync() {
    assert_send_sync!(RangeLock<SyncOnlyKey>, (false, false));
}

/// AT-010, row 4.
#[test]
fn local_only_key_makes_lock_neither_send_nor_sync() {
    assert_send_sync!(RangeLock<LocalOnlyKey>, (false, false));
}

/// AT-011. What the key's ordering looks at does not matter, only what the key contains.
#[test]
fn state_ignored_by_key_ordering_still_limits_the_lock() {
    assert_send_sync!(RangeLock<AnnotatedKey>, (false, false));
}

/// What code that is generic over the key can rely on, given what it asks of the key.
fn lock_seen_with_static_keys<K: Ord + Clone + HasMax<K> + 'static>() -> (bool, bool) {
    let lock = probe::<RangeLock<K>>();
    (lock.is_send(), lock.is_sync())
}

fn lock_seen_with_send_keys<K: Ord + Clone + HasMax<K> + Send + 'static>() -> (bool, bool) {
    let lock = probe::<RangeLock<K>>();
    (lock.is_send(), lock.is_sync())
}

fn lock_seen_with_sync_keys<K: Ord + Clone + HasMax<K> + Sync + 'static>() -> (bool, bool) {
    let lock = probe::<RangeLock<K>>();
    (lock.is_send(), lock.is_sync())
}

fn lock_seen_with_send_and_sync_keys<K>() -> (bool, bool)
where
    K: Ord + Clone + HasMax<K> + Send + Sync + 'static,
{
    let lock = probe::<RangeLock<K>>();
    (lock.is_send(), lock.is_sync())
}

/// AT-012. Holding no borrow that can end (`K: 'static`) says nothing about a key's thread
/// safety. Generic code gets a `Send` lock only by asking for `K: Send`, and a `Sync` lock only by
/// asking for `K: Send + Sync`, even if it is only ever used with `String`.
#[test]
fn generic_caller_must_state_send_and_sync_bounds() {
    assert_eq!(
        lock_seen_with_static_keys::<String>(),
        (false, false),
        "(Send, Sync) of RangeLock<K> for code that asks only for K: 'static"
    );
    assert_eq!(
        lock_seen_with_send_keys::<String>(),
        (true, false),
        "(Send, Sync) of RangeLock<K> for code that asks for K: Send"
    );
    assert_eq!(
        lock_seen_with_sync_keys::<String>(),
        (false, false),
        "(Send, Sync) of RangeLock<K> for code that asks for K: Sync"
    );
    assert_eq!(
        lock_seen_with_send_and_sync_keys::<String>(),
        (true, true),
        "(Send, Sync) of RangeLock<K> for code that asks for K: Send + Sync"
    );
}

// ------------------------------------------------------------------------------------------------
// The key wrapper
// ------------------------------------------------------------------------------------------------

/// AT-019. `SearchKey<K>`, the wrapper the crate puts around the parts of a key, is `Send` exactly
/// when `K` is, and `Sync` exactly when `K` is. Where the key lacks a capability, the wrapper must
/// not add it.
#[test]
fn search_key_has_the_capabilities_of_its_key() {
    assert_send_sync!(SearchKey<String>, (true, true));
    assert_send_sync!(SearchKey<SendOnlyKey>, (true, false));
    assert_send_sync!(SearchKey<SyncOnlyKey>, (false, true));
    assert_send_sync!(SearchKey<LocalOnlyKey>, (false, false));
}

// ------------------------------------------------------------------------------------------------
// The futures of the async lock forms
// ------------------------------------------------------------------------------------------------
//
// The callbacks are `async fn` items on purpose. A closure or `async` block written in the same
// function as a probe is not fully inferred yet when the compiler picks the probe's method, and a
// "no" that depends on it becomes a compile error at the probe instead of `false`.

async fn send_callback() {}

/// `Send` but not `Sync`: its `Cell` is alive across the `await`.
async fn send_only_callback() {
    let cell = Cell::new(0u8);
    std::future::ready(()).await;
    cell.set(1);
}

/// Not `Send`: its `Rc` is alive across the `await`.
async fn non_send_callback() {
    let _rc = Rc::new(0u8);
    std::future::ready(()).await;
}

#[test]
fn fixture_callbacks_are_send_as_their_names_say() {
    assert!(probe_of(&send_callback()).is_send());
    assert!(probe_of(&send_callback()).is_sync());
    assert!(probe_of(&send_only_callback()).is_send());
    assert!(!probe_of(&send_only_callback()).is_sync());
    assert!(!probe_of(&non_send_callback()).is_send());
}

// The lock forms are named inside closures that `probe_of_result` never calls. The probe needs the
// type of each future, and for that no lock has to exist and no lock form has to run.
//
// A function is `Send` and `Sync`, so these tests say nothing about a callback that is `Send` but
// not `Sync`. That case is in `tests/thread_safe.rs`, which builds only if both async lock forms
// accept such a callback in a future that is sent to another thread.

/// What a closure under `probe_of_result` takes: a lock that is never built. The lifetime is
/// `'static` only so that the type of the closure's argument can be written out.
type LockRef<K> = &'static RangeLock<K>;

fn key(name: &str) -> SearchKey<String> {
    SearchKey::from_val(name.to_owned())
}

/// AT-013. With a `Send + Sync` key and a `Send` callback, the future of the lock form is `Send`
/// exactly when the callback's own future is. A `Send` future is what a multi-thread executor
/// requires of a task, and it is what a lock guard kept across the callback's `await` would take
/// away. The callback's future does not have to be `Sync` as well. The last assertion shows that
/// the first two do not pass by default.
#[test]
fn recursive_async_future_is_send_exactly_when_its_callback_is() {
    let with_send_callback = probe_of_result(|lock: LockRef<String>| {
        lock.with_locked_recursive_async(key("a"), send_callback)
    });
    let with_send_only_callback = probe_of_result(|lock: LockRef<String>| {
        lock.with_locked_recursive_async(key("a"), send_only_callback)
    });
    let with_non_send_callback = probe_of_result(|lock: LockRef<String>| {
        lock.with_locked_recursive_async(key("a"), non_send_callback)
    });

    assert!(with_send_callback.is_send());
    assert!(with_send_only_callback.is_send());
    assert!(!with_non_send_callback.is_send());
}

/// AT-013, for the form that takes two keys.
#[test]
fn two_key_async_future_is_send_exactly_when_its_callback_is() {
    let with_send_callback = probe_of_result(|lock: LockRef<String>| {
        lock.with_locked_recursive_and_nonrecursive_async(key("a"), key("b"), send_callback)
    });
    let with_send_only_callback = probe_of_result(|lock: LockRef<String>| {
        lock.with_locked_recursive_and_nonrecursive_async(key("a"), key("b"), send_only_callback)
    });
    let with_non_send_callback = probe_of_result(|lock: LockRef<String>| {
        lock.with_locked_recursive_and_nonrecursive_async(key("a"), key("b"), non_send_callback)
    });

    assert!(with_send_callback.is_send());
    assert!(with_send_only_callback.is_send());
    assert!(!with_non_send_callback.is_send());
}

/// Whether the futures of both async lock forms are `Send`, given a `Send` callback whose future
/// is `Send`, for code that knows only that `K` is a `Send + Sync + 'static` key type. The
/// compiler then answers for every such key type at once (the sharp edge from the top of this
/// file, used on purpose). Keys that borrow are the subject of `tests/borrowed_keys.rs`.
fn futures_seen_with_send_and_sync_keys<K>() -> (bool, bool)
where
    K: Ord + Clone + HasMax<K> + Debug + Send + Sync + 'static,
{
    let recursive = probe_of_result(|(lock, key): (LockRef<K>, SearchKey<K>)| {
        lock.with_locked_recursive_async(key, send_callback)
    });
    let two_key = probe_of_result(
        |(lock, key, recursive_key): (LockRef<K>, SearchKey<K>, SearchKey<K>)| {
            lock.with_locked_recursive_and_nonrecursive_async(key, recursive_key, send_callback)
        },
    );
    (recursive.is_send(), two_key.is_send())
}

/// AT-013, for every thread-safe `'static` key type and not only for `String`.
#[test]
fn async_future_is_send_for_every_thread_safe_key() {
    assert_eq!(
        futures_seen_with_send_and_sync_keys::<String>(),
        (true, true),
        "(one-key future, two-key future) is Send for code that asks for K: Send + Sync"
    );
}

/// `(is the one-key future Send, is the two-key future Send)` over `RangeLock<$key>`, with keys
/// made by `$make_key` and with `send_callback`. A macro, because a generic function would hit the
/// sharp edge.
macro_rules! futures_are_send_over {
    ($key:ty, $make_key:expr) => {
        (
            probe_of_result(|lock: LockRef<$key>| {
                lock.with_locked_recursive_async($make_key, send_callback)
            })
            .is_send(),
            probe_of_result(|lock: LockRef<$key>| {
                lock.with_locked_recursive_and_nonrecursive_async(
                    $make_key,
                    $make_key,
                    send_callback,
                )
            })
            .is_send(),
        )
    };
}

fn send_only_key() -> SearchKey<SendOnlyKey> {
    SearchKey::from_val(SendOnlyKey(Cell::new(0)))
}

fn sync_only_key() -> SearchKey<SyncOnlyKey> {
    SearchKey::from_val(SyncOnlyKey(PhantomData))
}

fn local_only_key() -> SearchKey<LocalOnlyKey> {
    SearchKey::from_val(LocalOnlyKey(Rc::new(0)))
}

/// AT-013, the other direction. Over a key that is not both `Send` and `Sync` neither future may
/// be `Send`, whatever the callback is. The lock of such a key is not `Sync`, and both futures keep
/// a reference to their lock: sending one to another thread would share the lock with that thread.
/// A lock form that made its future `Send` for every `Send` callback fails here, and so does one
/// that looked at only one of the two capabilities of the key. The first assertion asks the same
/// question for `String` keys and shows that the three after it do not pass by default.
#[test]
fn async_future_is_send_only_over_a_thread_safe_key() {
    assert_eq!(
        futures_are_send_over!(String, key("a")),
        (true, true),
        "(one-key future, two-key future) is Send over RangeLock<String>"
    );
    assert_eq!(
        futures_are_send_over!(SendOnlyKey, send_only_key()),
        (false, false),
        "(one-key future, two-key future) is Send over RangeLock<SendOnlyKey>"
    );
    assert_eq!(
        futures_are_send_over!(SyncOnlyKey, sync_only_key()),
        (false, false),
        "(one-key future, two-key future) is Send over RangeLock<SyncOnlyKey>"
    );
    assert_eq!(
        futures_are_send_over!(LocalOnlyKey, local_only_key()),
        (false, false),
        "(one-key future, two-key future) is Send over RangeLock<LocalOnlyKey>"
    );
}
