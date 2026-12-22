//! A key that is neither `Send` nor `Sync` stays fully usable as long as its lock stays on the
//! thread that created it.
//!
//! Every scenario builds its lock, uses it and drops it on one thread. That thread is not the
//! test's own: `common::within_limit` starts it, so that a lock form which never returns fails its
//! test instead of hanging the suite. No test sleeps.
//!
//! Two scenarios build their lock with `new` and two through `Default`.
//!
//! The last test runs nothing. It checks at compile time that neither a key method nor any lock
//! operation except the background helper asks more of a key type than the ordinary key bounds,
//! and that no lock form asks its callback to be `Send`, `Sync`, `Unpin`, `UnwindSafe` or
//! `RefUnwindSafe`.

mod common;

use std::cell::Cell;
use std::fmt::Debug;
use std::marker::{PhantomData, PhantomPinned};
use std::rc::Rc;

use treelock::key::{HasMax, SearchKey};
use treelock::RangeLock;

use common::{current_thread_runtime, within_limit};

/// Neither `Send` nor `Sync`: its component lives behind an `Rc`.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct LocalOnlyKey(Rc<u8>);

impl HasMax<LocalOnlyKey> for LocalOnlyKey {
    fn max_value() -> LocalOnlyKey {
        LocalOnlyKey(Rc::new(u8::MAX))
    }
}

/// Has none of the capabilities that a type can have without implementing them. It is not `Send`,
/// `Sync`, `UnwindSafe` or `RefUnwindSafe`, because of the `Rc<Cell<u8>>`, and not `Unpin`,
/// because of the `PhantomPinned`. It holds no value.
type NoAutoTrait = PhantomData<(Rc<Cell<u8>>, PhantomPinned)>;

/// A key type with the ordinary key bounds and none of the capabilities listed at
/// [`NoAutoTrait`].
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct BareKey(u8, NoAutoTrait);

impl HasMax<BareKey> for BareKey {
    fn max_value() -> BareKey {
        BareKey(u8::MAX, PhantomData)
    }
}

/// A key type that cannot be printed. It has what `SearchKey` itself asks of a key type, which is
/// the ordinary key bounds without `Debug`.
#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct SilentKey(u8);

impl HasMax<SilentKey> for SilentKey {
    fn max_value() -> SilentKey {
        SilentKey(u8::MAX)
    }
}

fn path(parts: &[u8]) -> SearchKey<LocalOnlyKey> {
    SearchKey::from_vec(
        parts
            .iter()
            .map(|part| LocalOnlyKey(Rc::new(*part)))
            .collect(),
    )
}

/// AT-006: insert, query, delete.
#[test]
fn local_only_key_remains_usable_on_one_thread() {
    within_limit(|| {
        let lock = RangeLock::<LocalOnlyKey>::new();
        let key = SearchKey::from_val(LocalOnlyKey(Rc::new(1)));
        let below = path(&[1, 9]);
        let other = SearchKey::from_val(LocalOnlyKey(Rc::new(2)));
        lock.insert_lock(below.clone());
        lock.insert_lock(other.clone());

        assert!(!lock.key_exists(&key));
        lock.insert_lock(key.clone());
        assert!(lock.key_exists(&key));

        // `delete_lock` removes the key it is given and no other: not the key below it, not the
        // key above it, and not an unrelated one.
        assert!(lock.delete_lock(&key).is_some());
        assert!(!lock.key_exists(&key));
        assert!(
            lock.key_exists(&below),
            "delete_lock removed a key below the key it was given"
        );
        assert!(
            lock.key_exists(&other),
            "delete_lock removed a key it was not asked to remove"
        );

        lock.insert_lock(key.clone());
        assert!(lock.delete_lock(&below).is_some());
        assert!(
            lock.key_exists(&key),
            "delete_lock removed a key above the key it was given"
        );
    });
}

/// AT-006: the operations that work on a range of keys, on a lock built through `Default`.
#[test]
fn local_only_keys_are_listed_and_deleted_by_range() {
    within_limit(|| {
        // Keys 0 and 4 lie outside the range of key 1, one before it and one after it.
        let lock = RangeLock::<LocalOnlyKey>::default();
        lock.insert_lock(path(&[0]));
        lock.insert_lock(path(&[1, 2]));
        lock.insert_lock(path(&[1, 3]));
        lock.insert_lock(path(&[4]));

        assert_eq!(
            lock.keys_recursive(path(&[1])),
            [path(&[1, 2]), path(&[1, 3])]
        );
        lock.delete_lock_recursive(&path(&[1]));
        assert!(lock.keys_recursive(path(&[1])).is_empty());
        assert!(
            lock.key_exists(&path(&[0])) && lock.key_exists(&path(&[4])),
            "delete_lock_recursive removed a key outside its range"
        );
    });
}

/// AT-006: the three synchronous lock forms, on a lock built through `Default`.
#[test]
fn local_only_key_works_with_every_sync_lock_form() {
    within_limit(|| {
        let lock = RangeLock::default();

        // `locked` is not asked from inside these two callbacks: both forms keep `std` guards
        // while their callback runs.
        let ran = Cell::new(false);
        lock.with_locked(path(&[1, 2]), |_guards| ran.set(true));
        assert!(
            ran.take(),
            "with_locked returned without running its callback"
        );
        assert!(
            !lock.locked(path(&[1, 2])),
            "the key is still reported held after with_locked returned"
        );

        lock.with_locked_recursive(path(&[1]), |_guards| ran.set(true));
        assert!(
            ran.take(),
            "with_locked_recursive returned without running its callback"
        );
        assert!(
            !lock.locked(path(&[1])),
            "the key is still reported held after with_locked_recursive returned"
        );

        // The two-key form keeps no `std` guard while its callback runs, so the callback can ask
        // the lock about its own keys. Here its first key sorts after its second; the other
        // test targets pass the two keys in ascending order.
        let held_inside = Cell::new(None);
        lock.with_locked_recursive_and_nonrecursive(path(&[4]), path(&[3]), || {
            held_inside.set(Some(lock.locked(path(&[3])) && lock.locked(path(&[4]))));
        });
        assert_eq!(
            held_inside.take(),
            Some(true),
            "with_locked_recursive_and_nonrecursive must run its callback with both keys held"
        );
        assert!(
            !lock.locked(path(&[3])) && !lock.locked(path(&[4])),
            "a key is still reported held after the two-key form returned"
        );
    });
}

/// AT-006: the two asynchronous lock forms.
#[test]
fn local_only_key_works_with_both_async_lock_forms() {
    within_limit(|| {
        let lock = RangeLock::new();
        let runtime = current_thread_runtime();

        // Neither async form keeps a `std` guard across its callback, so the callback can suspend
        // and ask the lock about its own keys.
        let held_inside = Cell::new(None);
        runtime.block_on(lock.with_locked_recursive_async(path(&[1]), async || {
            tokio::task::yield_now().await;
            held_inside.set(Some(lock.locked(path(&[1]))));
        }));
        assert_eq!(
            held_inside.take(),
            Some(true),
            "with_locked_recursive_async must run its callback with its key held"
        );
        assert!(
            !lock.locked(path(&[1])),
            "the key is still reported held after the one-key async form completed"
        );

        // As in the synchronous test, the first key of the two-key form sorts after its second.
        runtime.block_on(lock.with_locked_recursive_and_nonrecursive_async(
            path(&[4]),
            path(&[3]),
            async || {
                tokio::task::yield_now().await;
                held_inside.set(Some(lock.locked(path(&[3])) && lock.locked(path(&[4]))));
            },
        ));
        assert_eq!(
            held_inside.take(),
            Some(true),
            "with_locked_recursive_and_nonrecursive_async must run its callback with both keys held"
        );
        assert!(
            !lock.locked(path(&[3])) && !lock.locked(path(&[4])),
            "a key is still reported held after the two-key async form completed"
        );
    });
}

/// Uses every constructor and method that a key has for every key type, and clones, compares and
/// orders keys, for a key type of which it knows only what `SearchKey` itself asks for. That is the
/// ordinary key bounds without `Debug`, which a key type needs only for a key to be printed and
/// for a lock to be built or used. Returns a key and a key below it.
fn use_every_key_method<K>(part: K) -> (SearchKey<K>, SearchKey<K>)
where
    K: Ord + Clone + HasMax<K>,
{
    let key = SearchKey::from_val(part.clone());
    let mut below = SearchKey::from_vec(vec![part.clone()]);
    below.append_key(part);
    let mut end_of_range = key.clone();
    end_of_range.append_max();
    let _parts = (key.as_slice(), key.first(), key.get(0));
    let _prefixes = (below.prefix_keys_inclusive(), below.prefix_keys_exclusive());
    let _shared = key.common_prefix_with(&below);
    let _compared = (key == below, key < below);
    let _ordered = key.cmp(&below);
    (key, below)
}

/// Prints a key and uses both constructors of the lock, every lock operation and all five lock
/// forms, for a key type of which it knows only the ordinary key bounds. Like
/// [`use_every_key_method`], which it calls, it is generic on purpose: that the two functions
/// compile shows that nothing they use asks a key type for more than their bounds, whether that is
/// `'static` or one of the capabilities listed at [`NoAutoTrait`]. The background helper is not
/// here. It starts a thread, and `tests/thread_safe.rs` has its bounds.
async fn use_everything_but_the_background_helper<K>(part: K)
where
    K: Ord + Clone + HasMax<K> + Debug,
{
    let (key, below) = use_every_key_method(part);
    let _printed = format!("{key:?}");

    let lock = RangeLock::new();
    let _built_through_default = RangeLock::<K>::default();
    lock.insert_lock(below.clone());
    let _exists = lock.key_exists(&below);
    let _held = lock.locked(key.clone());
    let _listed = lock.keys_recursive(key.clone());

    // Every callback owns a value that has none of those capabilities, so that a lock form which
    // asked its callback for one of them would not build either.
    let bare: NoAutoTrait = PhantomData;
    lock.with_locked(below.clone(), move |_guards| {
        let _owned = bare;
    });
    lock.with_locked_recursive(key.clone(), move |_guards| {
        let _owned = bare;
    });
    lock.with_locked_recursive_and_nonrecursive(below.clone(), key.clone(), move || {
        let _owned = bare;
    });
    lock.with_locked_recursive_async(key.clone(), async move || {
        let _owned = bare;
    })
    .await;
    lock.with_locked_recursive_and_nonrecursive_async(
        below.clone(),
        key.clone(),
        async move || {
            let _owned = bare;
        },
    )
    .await;

    let _deleted = lock.delete_lock(&below);
    lock.delete_lock_recursive(&key);
}

/// AT-006, for every key type. A compile-time check: naming the two generic functions, each for
/// one key type, is all this test does. The scenarios above run the lock operations. That
/// `use_everything_but_the_background_helper` can be named for `BareKey` shows that a key type
/// with none of the capabilities listed at [`NoAutoTrait`] meets its bounds, and that
/// `use_every_key_method` can be named for `SilentKey` shows the same of a key type without
/// `Debug`. If `HasMax` brought one of these along as a supertrait, the `impl HasMax` above for
/// that key type would not build.
#[test]
fn every_operation_but_the_background_helper_asks_only_for_the_ordinary_key_bounds() {
    let _for_bare_keys = use_everything_but_the_background_helper::<BareKey>;
    let _for_keys_that_cannot_be_printed = use_every_key_method::<SilentKey>;
}
