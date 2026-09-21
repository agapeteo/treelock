use crate::key::{HasMax, SearchKey};
use std::borrow::BorrowMut;
use std::cell::Cell;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::collections::Bound::{Excluded, Included};
use std::fmt::Debug;
use std::ops::DerefMut;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

mod id_thread_locals;
pub mod key;
mod named_thread_locals;
pub mod thread_events;

pub struct RangeLock<T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T>> {
    rw_lock: RwLock<BTreeMap<SearchKey<T>, Mutex<Cell<Instant>>>>,

    /// Ranges currently held by a **recursive** holder, sync or async.
    ///
    /// The per-key mutexes cannot serve an async holder: holding a `std` guard across an `await`
    /// blocks the waiter's *thread* rather than its task, and the whole-tree read guard taken to
    /// reach them blocks `insert_lock` for every unrelated path in the tree (penpack V029). But an
    /// async holder still has to exclude a *sync* one, and they share these trees, so the two paths
    /// need one mechanism rather than a separate registry each.
    ///
    /// This is that mechanism. Both paths claim their range here; the mutex is held only for the
    /// check-and-insert, never across a callback.
    claims: Mutex<Vec<SearchKey<T>>>,

    /// Signalled on release. Two, because the waiters differ: a sync caller blocks its thread on
    /// the condvar, an async one yields on the notify.
    claim_released: Condvar,
    claim_released_async: tokio::sync::Notify,
}

/// Releases a claim when it goes out of scope, including on unwind.
///
/// A claim leaked by a panicking callback would wedge that range for the life of the process, which
/// is a worse failure than the one this design removes.
struct ClaimGuard<'a, T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T> + Debug> {
    lock: &'a RangeLock<T>,
    key: SearchKey<T>,
}

impl<T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T> + Debug> Drop for ClaimGuard<'_, T> {
    fn drop(&mut self) {
        self.lock.release_claim(&self.key);
    }
}

/**
* SAFETY:
* safe to share across thread as btree map changes are protected by RwLock.
* Cell<Instant> is protected by Mutex
*/
unsafe impl<T> Send for RangeLock<T> where
    T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T> + 'static
{
}

unsafe impl<T> Sync for RangeLock<T> where
    T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T> + 'static
{
}

#[allow(unused)]
impl<T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T> + Debug> RangeLock<T> {
    pub fn new() -> Self {
        Self {
            claims: Mutex::new(Vec::new()),
            claim_released: Condvar::new(),
            claim_released_async: tokio::sync::Notify::new(),
            rw_lock: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn keys_recursive(&self, start_key: SearchKey<T>) -> Vec<SearchKey<T>> {
        let mut key_end = start_key.clone();
        key_end.append_max();

        let mut keys = vec![];

        for (key, _) in self
            .rw_lock
            .read()
            .unwrap()
            .range((Included(start_key), Excluded(key_end)))
        {
            keys.push(key.clone());
        }
        keys
    }

    /// Is any part of `key`'s path currently held?
    ///
    /// Two mechanisms answer this now and both must be consulted. The sync single-key forms still
    /// take the per-node mutexes, so a held node shows up in `try_lock`. The two-key form and the
    /// async forms hold a **claim** instead — they cannot keep a `std` guard across their callback —
    /// and a claim is just as much "someone is in here". Checking only the mutexes reported a range
    /// as free while a move was running through it.
    pub fn locked(&self, key: SearchKey<T>) -> bool {
        {
            let claims = self.claims.lock().unwrap_or_else(|e| e.into_inner());
            if claims.iter().any(|held| Self::ranges_overlap(held, &key)) {
                return true;
            }
        }
        let read_guard = self.rw_lock.read().unwrap_or_else(|e| e.into_inner());
        for k in key.prefix_keys_inclusive() {
            if let Some(m) = read_guard.get(&k) {
                if m.try_lock().is_err() {
                    return true;
                }
            }
        }
        false
    }

    pub fn key_exists(&self, key: &SearchKey<T>) -> bool {
        self.rw_lock.read().unwrap_or_else(|e| e.into_inner()).get(key).is_some()
    }

    pub fn insert_lock(&self, key: SearchKey<T>) {
        let key = key.clone(); // todo: refactor
        let mut write_guard = self.rw_lock.write().unwrap_or_else(|e| e.into_inner());
        if let Entry::Vacant(vacant) = write_guard.entry(key) {
            vacant.insert(Mutex::new(Cell::new(Instant::now())));
        }
    }

    pub fn delete_lock(&self, key: &SearchKey<T>) -> Option<(SearchKey<T>, Mutex<Cell<Instant>>)> {
        let mut range_lock = self.rw_lock.write().unwrap_or_else(|e| e.into_inner());
        range_lock.remove_entry(key)
    }

    pub fn delete_lock_recursive(&self, key: &SearchKey<T>) {
        let mut range_lock = self.rw_lock.write().unwrap_or_else(|e| e.into_inner());

        let mut key_end = key.clone();
        key_end.append_max();

        let mut keys = vec![];
        for (key, _) in range_lock.range((Included(key.clone()), Included(key_end))) {
            keys.push(key.clone());
        }

        for each_key in keys {
            range_lock.borrow_mut().remove_entry(&each_key);
        }
    }

    pub fn with_locked(
        &self,
        key: SearchKey<T>,
        callback: impl FnOnce(Vec<MutexGuard<Cell<Instant>>>),
    ) {
        loop {
            let global_read = self.rw_lock.read().unwrap_or_else(|e| e.into_inner());
            if global_read.get(&key).is_none() {
                drop(global_read);
                self.insert_lock(key.clone());
                continue;
            }
            let mut locked = Vec::new();
            let cur_thread = std::thread::current();
            let cur_thread_name = cur_thread.name().unwrap_or("<no_name>");
            for k in key.prefix_keys_inclusive() {
                if let Some(m) = global_read.get(&k) {
                    if m.try_lock().is_err() || k == key {
                        let mut m_guard = m.lock().unwrap_or_else(|e| e.into_inner());
                        m_guard.deref_mut().replace(Instant::now());
                        locked.push(m_guard); // keep locked
                    }
                }
            }
            callback(locked);
            return;
        }
    }

    /// Do these two recursive ranges overlap?
    ///
    /// A recursive hold covers the key and everything beneath it, so two claims conflict when
    /// either is a prefix of the other — `/a` conflicts with `/a/b`, and `/a` with itself, but not
    /// with `/b`. Expressed through `prefix_keys_inclusive` so it uses only `SearchKey`'s own
    /// notion of descent rather than re-deriving one here.
    fn ranges_overlap(a: &SearchKey<T>, b: &SearchKey<T>) -> bool {
        a.prefix_keys_inclusive().contains(b) || b.prefix_keys_inclusive().contains(a)
    }

    /// Claim `key`'s range, blocking this thread until no held claim overlaps it.
    fn claim_blocking(&self, key: &SearchKey<T>) -> ClaimGuard<'_, T> {
        let mut claims = self.claims.lock().unwrap_or_else(|e| e.into_inner());
        while claims.iter().any(|held| Self::ranges_overlap(held, key)) {
            claims = self.claim_released.wait(claims).unwrap_or_else(|e| e.into_inner());
        }
        claims.push(key.clone());
        ClaimGuard { lock: self, key: key.clone() }
    }

    /// Claim `key`'s range, yielding until no held claim overlaps it.
    ///
    /// The notify is armed *before* the claims are inspected. Arming afterwards loses a release
    /// that lands in between, and the waiter then sleeps until some unrelated release happens to
    /// wake it — a stall that only appears under contention and is close to untestable.
    async fn claim_async(&self, key: &SearchKey<T>) -> ClaimGuard<'_, T> {
        loop {
            let notified = self.claim_released_async.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            {
                let mut claims = self.claims.lock().unwrap_or_else(|e| e.into_inner());
                if !claims.iter().any(|held| Self::ranges_overlap(held, key)) {
                    claims.push(key.clone());
                    return ClaimGuard { lock: self, key: key.clone() };
                }
            }
            notified.await;
        }
    }

    /// Insert a lock node only when it is missing.
    ///
    /// `insert_lock` takes the tree's **write** lock, so calling it unconditionally blocks behind
    /// every concurrent reader — including any holder sitting in its callback. The original code
    /// checked first and only inserted on a miss; rewriting these functions without that check made
    /// an uncontended acquisition wait for unrelated work, which `tests::with_locked_recursive_and_nonrecursive`
    /// caught.
    fn ensure_lock(&self, key: &SearchKey<T>) {
        if !self.key_exists(key) {
            self.insert_lock(key.clone());
        }
    }

    fn release_claim(&self, key: &SearchKey<T>) {
        {
            let mut claims = self.claims.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(at) = claims.iter().position(|held| held == key) {
                claims.remove(at);
            }
        }
        self.claim_released.notify_all();
        self.claim_released_async.notify_waiters();
    }

    /// Refresh the staleness timestamps for a range, holding each guard only momentarily.
    ///
    /// The expiry sweeper uses these to decide what is abandoned; an async holder that touched
    /// nothing would look idle and have its locks collected underneath it.
    fn touch_recursive(&self, key: &SearchKey<T>) {
        // `try_lock`, never `lock`. This only refreshes a staleness timestamp, and the sync
        // single-key forms hold a node's guard for the whole of their callback -- including `/`,
        // which is on every path. Blocking here made a claim-based holder wait for unrelated work
        // that merely shared an ancestor, which is the serialisation this design exists to avoid.
        //
        // Skipping a contended node loses nothing: whoever holds it is active by definition, so the
        // timestamp it would have been given is already being maintained by them.
        let global_read = self.rw_lock.read().unwrap_or_else(|e| e.into_inner());
        for k in key.prefix_keys_inclusive() {
            if let Some(m) = global_read.get(&k) {
                if let Ok(mut guard) = m.try_lock() {
                    guard.deref_mut().replace(Instant::now());
                }
            }
        }
        let mut key_end = key.clone();
        key_end.append_max();
        for (_, lock) in global_read.range((Excluded(key.clone()), Excluded(key_end))) {
            if let Ok(mut guard) = lock.try_lock() {
                guard.deref_mut().replace(Instant::now());
            }
        }
    }

    pub fn with_locked_recursive(
        &self,
        key: SearchKey<T>,
        callback: impl FnOnce(Vec<MutexGuard<Cell<Instant>>>),
    ) {
        // Claimed as well as guarded. The guards alone excluded other *sync* holders; an async
        // holder no longer takes them, so without this the two paths would run the same range
        // concurrently.
        let _claim = self.claim_blocking(&key);
        loop {
            let global_read = self.rw_lock.read().unwrap_or_else(|e| e.into_inner());
            if global_read.get(&key).is_none() {
                drop(global_read);
                self.insert_lock(key.clone());
                continue;
            }
            let mut locked = Vec::new();
            for k in key.prefix_keys_inclusive() {
                if let Some(m) = global_read.get(&k) {
                    let mut m_guard = m.lock().unwrap_or_else(|e| e.into_inner());
                    m_guard.deref_mut().replace(Instant::now());
                    locked.push(m_guard); // keep locked
                }
            }

            let mut key_end = key.clone();
            key_end.append_max();

            let range_locks = global_read.range((Excluded(key), Excluded(key_end)));
            for (key, lock) in range_locks {
                let mut m_guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                m_guard.deref_mut().replace(Instant::now());
                locked.push(m_guard);
            }
            callback(locked);
            return;
        }
    }

    /// Hold `key`'s range for the duration of an async callback.
    ///
    /// **No `std` guard is alive across the `await`** — that was penpack's V029. The old body held
    /// three: the per-key `MutexGuard`s it handed to the callback, the whole-tree `RwLockReadGuard`
    /// taken to reach them, and (in penpack) a DashMap shard guard above it. The read guard was the
    /// costly one: `insert_lock` needs the write side, so one in-flight operation blocked the first
    /// lock of *every unrelated path* in the tree, on a `std` lock that parks the thread.
    ///
    /// The callback now takes nothing. It previously received the guards and every caller ignored
    /// them — they were an exclusion token, and the claim is that token now.
    pub async fn with_locked_recursive_async(&self, key: SearchKey<T>, callback: impl AsyncFnOnce()) {
        self.ensure_lock(&key);
        let _claim = self.claim_async(&key).await;
        self.touch_recursive(&key);
        callback().await;
    }

    /// Hold two ranges — one recursive, one not — for the duration of a callback.
    ///
    /// This is what a *move* needs: a source range and a destination range held together.
    ///
    /// **It excluded nothing.** Nodes were acquired as
    /// `if m_lock.try_lock().is_err() { .. keep the guard .. }` — and `try_lock()` returns `Ok`
    /// when the node is *free*, into a temporary that drops at the end of the condition. So a free
    /// node was never locked and only an already-contended one was waited for: two callers who each
    /// found the range free both proceeded, which is the ordinary case rather than a race (V028).
    ///
    /// **And it held the whole-tree read guard across the callback**, so `insert_lock` — which needs
    /// the write side — blocked for every unrelated path while a move was in flight. Same shape as
    /// the recursive form's V029, in the one function that had not been converted.
    ///
    /// Both are answered the same way as the async twin: claim the two ranges, in key order so two
    /// callers asking for the same pair in opposite orders cannot deadlock, and hold no `std` guard
    /// into the callback.
    pub fn with_locked_recursive_and_nonrecursive(
        &self,
        key: SearchKey<T>,
        recursive_key: SearchKey<T>,
        callback: impl FnOnce(),
    ) {
        self.ensure_lock(&key);
        self.ensure_lock(&recursive_key);

        let (first, second) = if key <= recursive_key {
            (key.clone(), recursive_key.clone())
        } else {
            (recursive_key.clone(), key.clone())
        };
        let _first = self.claim_blocking(&first);
        let _second = if Self::ranges_overlap(&first, &second) {
            // Already covered by the first claim; taking it again would wait on ourselves forever.
            None
        } else {
            Some(self.claim_blocking(&second))
        };

        self.touch_recursive(&recursive_key);
        self.touch_recursive(&key);
        callback();
    }

    /// Hold two ranges — one recursive, one not — for the duration of an async callback.
    ///
    /// Same treatment as [`Self::with_locked_recursive_async`] and for the same reason: no `std`
    /// guard survives into the callback. Two claims are taken, in a fixed order, so two callers
    /// asking for the same pair in opposite orders cannot deadlock against each other.
    ///
    /// Fixed together with its twin rather than when a caller first needs it: it is the same defect
    /// in the same file, and a defective twin left beside a fixed one is how the fix gets quietly
    /// undone later.
    pub async fn with_locked_recursive_and_nonrecursive_async(
        &self,
        key: SearchKey<T>,
        recursive_key: SearchKey<T>,
        callback: impl AsyncFnOnce(),
    ) {
        self.ensure_lock(&key);
        self.ensure_lock(&recursive_key);

        // Ordered, not as given: claiming `a` then `b` in one caller and `b` then `a` in another is
        // the textbook two-lock deadlock, and nothing above enforces an order.
        let (first, second) = if key <= recursive_key {
            (key.clone(), recursive_key.clone())
        } else {
            (recursive_key.clone(), key.clone())
        };
        let _first = self.claim_async(&first).await;
        let _second = if Self::ranges_overlap(&first, &second) {
            // Already covered by the first claim; taking it again would wait on ourselves forever.
            None
        } else {
            Some(self.claim_async(&second).await)
        };

        self.touch_recursive(&recursive_key);
        callback().await;
    }

    fn start_delete_expired_keys(&self, expire_duration: Duration, check_frequency: Duration) {
        loop {
            std::thread::sleep(check_frequency);
            let mut write_lock = self.rw_lock.write().unwrap_or_else(|e| e.into_inner());

            let mut keys = vec![];

            for (key, lock) in write_lock.iter() {
                if let Ok(inst) = lock.try_lock() {
                    if inst.get().elapsed() > expire_duration {
                        keys.push(key.clone());
                    }
                }
            }

            for key in keys {
                write_lock.borrow_mut().remove_entry(&key);
            }
        }
    }
}

impl<T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T> + Debug> Default for RangeLock<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[allow(unused)]
impl<T: Ord + PartialOrd + Eq + PartialEq + Clone + HasMax<T> + Debug + 'static> RangeLock<T> {
    pub fn start_delete_expired_keys_async(
        this: Arc<RangeLock<T>>,
        expire_duration: Duration,
        check_frequency: Duration,
    ) {
        let arc_2 = this.clone();
        std::thread::spawn(move || {
            arc_2.start_delete_expired_keys(expire_duration, check_frequency);
        });
    }
}

#[cfg(test)]
mod tests {
    use crate::id_thread_locals::IdThreadLocals;
    use crate::named_thread_locals::FixedNamedThreadLocals;
    use crate::thread_events::CurThreadEvent;

    use super::*;
    use std::path::Path;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;
    use thread_events::ThreadLocals;

    #[test]
    fn test_recursive_range() {
        let tree: RangeLock<&str> = RangeLock::new();

        let path = Path::new("/home/user1/music");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let path = Path::new("/home/user1/photo");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let path = Path::new("/home/user2/photo");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let path = Path::new("/home/user3/");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let path = Path::new("/etc");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let path = Path::new("/home/user1/photo/2002");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let path = Path::new("/home/user1/zzzzz");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let path = Path::new("/");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        tree.insert_lock(sk);

        let start_key: SearchKey<_> = Path::new("/home/user1").try_into().unwrap();
        let inner = tree.keys_recursive(start_key);
        let mut actual = Vec::new();
        for each in inner {
            actual.push(each);
        }
        let expected: Vec<SearchKey<&str>> = vec![
            Path::new("/home/user1/music").try_into().unwrap(),
            Path::new("/home/user1/photo/").try_into().unwrap(),
            Path::new("/home/user1/photo/2002").try_into().unwrap(),
            Path::new("/home/user1/zzzzz").try_into().unwrap(),
        ];

        assert_eq!(actual, expected);
    }

    #[test]
    fn test_prefix_keys() {
        let path = Path::new("/");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        let expected_inclusive = vec![SearchKey::from_val("/")];
        assert_eq!(sk.prefix_keys_inclusive(), expected_inclusive);
        assert_eq!(sk.prefix_keys_exclusive(), vec![]);

        let path = Path::new("/home/users/emix");
        let sk: SearchKey<&str> = path.try_into().unwrap();
        let mut expected = vec![
            SearchKey::from_val("/"),
            SearchKey::from_vec(vec!["/", "home"]),
            SearchKey::from_vec(vec!["/", "home", "users"]),
            SearchKey::from_vec(vec!["/", "home", "users", "emix"]),
        ];
        assert_eq!(sk.prefix_keys_inclusive(), expected);
        expected.pop();
        assert_eq!(sk.prefix_keys_exclusive(), expected);
    }

    #[test]
    fn test_locking_root_simultaneously() {
        let range = Arc::new(RangeLock::new());
        let range_t1 = range.clone();
        let root_key: SearchKey<&str> = Path::new("/").try_into().unwrap();
        let root_key_clone = root_key.clone();
        let barrier = Arc::new(Barrier::new(2));
        let barrier_t1 = barrier.clone();
        let thread_locals = Arc::new(IdThreadLocals::new());
        let thread_locals_t1 = Arc::clone(&thread_locals);

        let sleep_millis: u64 = 20;
        thread::spawn(move || {
            barrier_t1.wait();
            range_t1.with_locked(root_key_clone, |_locks| {
                thread_locals_t1.start();
                thread::sleep(Duration::from_millis(sleep_millis));
                thread_locals_t1.finish();
            });
        });

        barrier.wait();
        thread::sleep(Duration::from_millis(sleep_millis / 2));
        let is_locked = range.locked(root_key.clone());
        assert!(is_locked);

        range.with_locked(root_key, move |_locks| {
            thread_locals.start();
            thread::sleep(Duration::from_millis(sleep_millis));
            thread_locals.finish();
            let mut events = thread_locals.events();
            assert!(!CurThreadEvent::contains_any_overlap(events.as_mut()));
        });
    }

    #[test]
    fn test_locking_independent_keys_simultaneously() {
        let range = Arc::new(RangeLock::new());
        let range_t1 = range.clone();
        let barrier = Arc::new(Barrier::new(2));
        let barrier_t1 = barrier.clone();
        let thread_locals = std::sync::Arc::new(IdThreadLocals::new());
        let thread_locals_t1 = Arc::clone(&thread_locals);
        let user_1: SearchKey<&str> = Path::new("/home/user_1").try_into().unwrap();
        let user_1_t1 = user_1.clone();
        let user_2: SearchKey<&str> = Path::new("/home/user_2").try_into().unwrap();
        range.insert_lock(user_1.clone());
        range.insert_lock(user_2.clone());

        let sleep_millis: u64 = 20;
        thread::spawn(move || {
            barrier_t1.wait();
            range_t1.with_locked(user_1_t1, |_locks| {
                thread_locals_t1.start();
                thread::sleep(Duration::from_millis(sleep_millis));
                thread_locals_t1.finish();
            })
        });
        barrier.wait();
        thread::sleep(Duration::from_millis(sleep_millis / 2));
        let is_locked = range.locked(user_1);
        assert!(is_locked);

        range.with_locked(user_2, move |_locks| {
            thread_locals.start();
            thread::sleep(Duration::from_millis(sleep_millis));
            thread_locals.finish();
            let mut events = thread_locals.events();
            assert!(CurThreadEvent::contains_any_overlap(events.as_mut()));
        });
    }

    #[test]
    fn test_locking_multilevel() {
        let range = Arc::new(RangeLock::new());
        let range_t1 = range.clone();
        let range_t2 = range.clone();

        let etc_sk: SearchKey<&str> = Path::new("/etc").try_into().unwrap();
        range.insert_lock(etc_sk.clone());
        let home_sk: SearchKey<&str> = Path::new("/home/").try_into().unwrap();
        range.insert_lock(home_sk.clone());
        let user_1_sk: SearchKey<&str> = Path::new("/home/user1").try_into().unwrap();
        range.insert_lock(user_1_sk.clone());
        let user2_sk: SearchKey<&str> = Path::new("/home/user2").try_into().unwrap();
        range.insert_lock(user2_sk.clone());

        let thread_name_home = "thread_home";
        let thread_name_user1 = "thread_name_user1";
        let thread_name_etc = "thread_name_etc";

        let named_thead_locals = FixedNamedThreadLocals::new_arced(vec![
            thread_name_home.into(),
            thread_name_user1.into(),
            thread_name_etc.into(),
        ]);

        let named_thread_locals_clone_1 = Arc::clone(&named_thead_locals);
        let named_thread_locals_clone_2 = Arc::clone(&named_thead_locals);
        let named_thread_locals_clone_3 = Arc::clone(&named_thead_locals);

        let barrier = Arc::new(Barrier::new(3));
        let barrier_t1 = barrier.clone();
        let barrier_t2 = barrier.clone();

        let sleep_millis: u64 = 40;
        let t_home_handler = thread::Builder::new()
            .name(thread_name_home.into())
            .spawn(move || {
                barrier_t1.wait();
                range_t1.with_locked(home_sk.clone(), |_locks| {
                    named_thread_locals_clone_1.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_1.finish();
                })
            })
            .unwrap();

        let t_user1_handler = thread::Builder::new()
            .name(thread_name_user1.into())
            .spawn(move || {
                barrier_t2.wait();
                thread::sleep(Duration::from_millis(sleep_millis / 2));
                assert!(range_t2.locked(user_1_sk.clone()));
                range_t2.with_locked(user_1_sk.clone(), |_locks| {
                    named_thread_locals_clone_2.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_2.finish();
                })
            })
            .unwrap();

        let t_etc_handler = thread::Builder::new()
            .name(thread_name_etc.into())
            .spawn(move || {
                barrier.wait();

                thread::sleep(Duration::from_millis(sleep_millis / 2));
                assert!(!range.locked(etc_sk.clone()));

                range.with_locked(etc_sk.clone(), |_locks| {
                    named_thread_locals_clone_3.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_3.finish();
                })
            })
            .unwrap();

        t_home_handler.join().unwrap();
        t_user1_handler.join().unwrap();
        t_etc_handler.join().unwrap();

        let events = FixedNamedThreadLocals::arc_events(named_thead_locals);
        let home_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_home)
            .expect("thread with this name should exist");
        let user1_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_user1)
            .expect("thread with this name should exist");
        let etc_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_etc)
            .expect("thread with this name should exist");

        assert_eq!(home_event.overlaps_with(user1_event), Some(false));
        assert_eq!(home_event.overlaps_with(etc_event), Some(true));
    }

    #[test]
    fn test_locking_lock_in_range_not_recursive() {
        let range = Arc::new(RangeLock::new());
        let range_t1 = range.clone();
        let range_t2 = range.clone();

        let etc_sk: SearchKey<&str> = Path::new("/etc").try_into().unwrap();
        range.insert_lock(etc_sk.clone());
        let home_sk: SearchKey<&str> = Path::new("/home/").try_into().unwrap();
        range.insert_lock(home_sk.clone());
        let user_1_sk: SearchKey<&str> = Path::new("/home/user1").try_into().unwrap();
        range.insert_lock(user_1_sk.clone());
        let user2_sk: SearchKey<&str> = Path::new("/home/user2").try_into().unwrap();
        range.insert_lock(user2_sk.clone());

        let thread_name_home = "thread_home";
        let thread_name_user1 = "thread_name_user1";
        let thread_name_etc = "thread_name_etc";

        let named_thread_locals = FixedNamedThreadLocals::new_arced(vec![
            thread_name_home.into(),
            thread_name_user1.into(),
            thread_name_etc.into(),
        ]);

        let named_thread_locals_clone_1 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_2 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_3 = Arc::clone(&named_thread_locals);

        let barrier = Arc::new(Barrier::new(3));
        let barrier_t1 = barrier.clone();
        let barrier_t2 = barrier.clone();

        let sleep_millis: u64 = 40;
        let t_home_handler = thread::Builder::new()
            .name(thread_name_home.into())
            .spawn(move || {
                barrier_t1.wait();
                thread::sleep(Duration::from_millis(sleep_millis / 2));
                range_t1.with_locked(home_sk.clone(), |_locks| {
                    named_thread_locals_clone_1.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_1.finish();
                })
            })
            .unwrap();

        let t_user1_handler = thread::Builder::new()
            .name(thread_name_user1.into())
            .spawn(move || {
                barrier_t2.wait();
                range_t2.with_locked(user_1_sk.clone(), |_locks| {
                    named_thread_locals_clone_2.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_2.finish();
                })
            })
            .unwrap();

        let t_etc_handler = thread::Builder::new()
            .name(thread_name_etc.into())
            .spawn(move || {
                barrier.wait();

                thread::sleep(Duration::from_millis(5));
                assert!(!range.locked(etc_sk.clone()));

                range.with_locked(etc_sk.clone(), |_locks| {
                    named_thread_locals_clone_3.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_3.finish();
                })
            })
            .unwrap();

        t_home_handler.join().unwrap();
        t_user1_handler.join().unwrap();
        t_etc_handler.join().unwrap();

        let events = FixedNamedThreadLocals::arc_events(named_thread_locals);
        let home_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_home)
            .expect("thread with this name should exist");
        let user1_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_user1)
            .expect("thread with this name should exist");
        let etc_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_etc)
            .expect("thread with this name should exist");

        assert_eq!(home_event.overlaps_with(user1_event), Some(true));
        assert_eq!(home_event.overlaps_with(etc_event), Some(true));
    }

    #[test]
    fn test_locking_lock_in_range_recursive() {
        let range = Arc::new(RangeLock::new());
        let range_t1 = range.clone();
        let range_t2 = range.clone();

        let etc_sk: SearchKey<&str> = Path::new("/etc").try_into().unwrap();
        range.insert_lock(etc_sk.clone());
        let home_sk: SearchKey<&str> = Path::new("/home/").try_into().unwrap();
        range.insert_lock(home_sk.clone());
        let user_1_sk: SearchKey<&str> = Path::new("/home/user1").try_into().unwrap();
        range.insert_lock(user_1_sk.clone());
        let user2_sk: SearchKey<&str> = Path::new("/home/user2").try_into().unwrap();
        range.insert_lock(user2_sk.clone());

        let thread_name_home = "thread_home";
        let thread_name_user1 = "thread_name_user1";
        let thread_name_etc = "thread_name_etc";

        let named_thread_locals = FixedNamedThreadLocals::new_arced(vec![
            thread_name_home.into(),
            thread_name_user1.into(),
            thread_name_etc.into(),
        ]);

        let named_thread_locals_clone_1 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_2 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_3 = Arc::clone(&named_thread_locals);

        let barrier = Arc::new(Barrier::new(3));
        let barrier_t1 = barrier.clone();
        let barrier_t2 = barrier.clone();

        let sleep_millis: u64 = 40;
        let t_home_handler = thread::Builder::new()
            .name(thread_name_home.into())
            .spawn(move || {
                barrier_t1.wait();
                thread::sleep(Duration::from_millis(sleep_millis / 2));
                range_t1.with_locked_recursive(home_sk.clone(), |_locks| {
                    named_thread_locals_clone_1.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_1.finish();
                })
            })
            .unwrap();

        let t_user1_handler = thread::Builder::new()
            .name(thread_name_user1.into())
            .spawn(move || {
                barrier_t2.wait();
                range_t2.with_locked(user_1_sk.clone(), |_locks| {
                    named_thread_locals_clone_2.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_2.finish();
                })
            })
            .unwrap();

        let t_etc_handler = thread::Builder::new()
            .name(thread_name_etc.into())
            .spawn(move || {
                barrier.wait();

                thread::sleep(Duration::from_millis(5));
                assert!(!range.locked(etc_sk.clone()));

                range.with_locked(etc_sk.clone(), |_locks| {
                    named_thread_locals_clone_3.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_3.finish();
                })
            })
            .unwrap();

        t_home_handler.join().unwrap();
        t_user1_handler.join().unwrap();
        t_etc_handler.join().unwrap();

        let events = FixedNamedThreadLocals::arc_events(named_thread_locals);
        let home_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_home)
            .expect("thread with this name should exist");
        let user1_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_user1)
            .expect("thread with this name should exist");
        let etc_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_etc)
            .expect("thread with this name should exist");

        assert_eq!(home_event.overlaps_with(user1_event), Some(false));
        assert_eq!(home_event.overlaps_with(etc_event), Some(true));
    }

    #[test]
    fn with_locked_recursive_and_nonrecursive() {
        let range = Arc::new(RangeLock::new());
        let range_t1 = range.clone();
        let range_t2 = range.clone();
        let range_t3 = range.clone();
        let range_t4 = range.clone();

        let etc_sk: SearchKey<&str> = Path::new("/etc").try_into().unwrap();
        range.insert_lock(etc_sk.clone());

        let user_1_photos_2021_sk: SearchKey<&str> =
            Path::new("/home/user1/photos/2021/").try_into().unwrap();
        range.insert_lock(user_1_photos_2021_sk.clone());

        let user_1_photos_2021_ny_sk: SearchKey<&str> =
            Path::new("/home/user1/photos/2021/NY/").try_into().unwrap();
        range.insert_lock(user_1_photos_2021_ny_sk.clone());

        let user_1_photos_2021_tx_sk: SearchKey<&str> =
            Path::new("/home/user1/photos/2021/TX/").try_into().unwrap();
        range.insert_lock(user_1_photos_2021_tx_sk.clone());

        let user2_sk: SearchKey<&str> = Path::new("/home/user2").try_into().unwrap();
        range.insert_lock(user2_sk.clone());

        let user2_videos_2022_sk: SearchKey<&str> =
            Path::new("/home/user2/videos/2022").try_into().unwrap();
        range.insert_lock(user2_videos_2022_sk.clone());

        let thread_name_user1_ny = "thread_user1_ny";
        let thread_name_user2_2022 = "thread_name_user2_2022";
        let thread_name_etc = "thread_name_etc";
        let thread_name_final = "thread_name_final";
        let thread_name_pair_recursive = "thread_name_pair_recursive";

        let named_thread_locals = FixedNamedThreadLocals::new_arced(vec![
            thread_name_user1_ny.to_owned(),
            thread_name_user2_2022.to_owned(),
            thread_name_etc.to_owned(),
            thread_name_final.to_owned(),
            thread_name_pair_recursive.to_owned(),
        ]);

        let named_thread_locals_clone_1 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_2 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_3 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_4 = Arc::clone(&named_thread_locals);
        let named_thread_locals_clone_5 = Arc::clone(&named_thread_locals);

        let barrier = Arc::new(Barrier::new(5));
        let barrier_t1 = barrier.clone();
        let barrier_t2 = barrier.clone();
        let barrier_t3 = barrier.clone();
        let barrier_t4 = barrier.clone();

        let sleep_millis: u64 = 40;
        let t_user1_ny_handler = thread::Builder::new()
            .name(thread_name_user1_ny.into())
            .spawn(move || {
                barrier_t1.wait();
                range_t1.with_locked_recursive(user_1_photos_2021_ny_sk.clone(), |_locks| {
                    named_thread_locals_clone_1.start();
                    thread::sleep(Duration::from_millis(sleep_millis / 2));
                    named_thread_locals_clone_1.finish();
                })
            })
            .unwrap();

        let t_user2_videos_2022_handler = thread::Builder::new()
            .name(thread_name_user2_2022.into())
            .spawn(move || {
                barrier_t2.wait();
                range_t2.with_locked(user2_videos_2022_sk.clone(), |_locks| {
                    named_thread_locals_clone_2.start();
                    thread::sleep(Duration::from_millis(sleep_millis + 10));
                    named_thread_locals_clone_2.finish();
                })
            })
            .unwrap();

        let t_etc_handler = thread::Builder::new()
            .name(thread_name_etc.into())
            .spawn(move || {
                barrier_t3.wait();

                thread::sleep(Duration::from_millis(5));
                assert!(!range_t3.locked(etc_sk.clone()));

                range_t3.with_locked(etc_sk.clone(), |_locks| {
                    named_thread_locals_clone_3.start();
                    thread::sleep(Duration::from_millis(sleep_millis));
                    named_thread_locals_clone_3.finish();
                })
            })
            .unwrap();

        let t_pair_handler = thread::Builder::new()
            .name(thread_name_pair_recursive.into())
            .spawn(move || {
                barrier_t4.wait();

                thread::sleep(Duration::from_millis(5));

                range_t4.with_locked_recursive_and_nonrecursive(
                    user2_sk.clone(),
                    user_1_photos_2021_sk,
                    || {
                        named_thread_locals_clone_4.start();
                        thread::sleep(Duration::from_millis(sleep_millis));
                        named_thread_locals_clone_4.finish();
                    },
                )
            })
            .unwrap();

        let t_final_handler = thread::Builder::new()
            .name(thread_name_final.into())
            .spawn(move || {
                barrier.wait();
                // Wait for the pair holder to actually be inside, rather than assuming it is after
                // a fixed 10ms.
                //
                // It used to enter immediately, because the two-key form excluded nothing: it kept
                // a node's guard only when `try_lock` *failed*, so a free range was never locked
                // (V028). With real exclusion it waits for the overlapping recursive holder on
                // `/home/user1/photos/2021/NY` to finish first -- which is the point of the fix, and
                // means the old fixed sleep was timing the defect.
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while !range.locked(user_1_photos_2021_tx_sk.clone()) {
                    assert!(std::time::Instant::now() < deadline,
                        "the pair holder never took its range");
                    thread::sleep(Duration::from_millis(2));
                }
                assert!(range.locked(user_1_photos_2021_tx_sk.clone()));

                // ...and wait for the release, for the same reason. Serialising overlapping ranges
                // moves *when* the pair holder runs, so any fixed sleep here is measuring the old
                // concurrency rather than the property being asserted.
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                while range.locked(user_1_photos_2021_tx_sk.clone()) {
                    assert!(std::time::Instant::now() < deadline,
                        "the pair holder never released its range");
                    thread::sleep(Duration::from_millis(2));
                }
                named_thread_locals_clone_5.start();
                assert!(!range.locked(user_1_photos_2021_tx_sk.clone()));
                named_thread_locals_clone_5.finish();
            })
            .unwrap();

        t_final_handler.join().unwrap();
        t_pair_handler.join().unwrap();
        t_etc_handler.join().unwrap();
        t_user2_videos_2022_handler.join().unwrap();
        t_user1_ny_handler.join().unwrap();

        let events = FixedNamedThreadLocals::arc_events(named_thread_locals);

        let user1_ny_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_user1_ny)
            .expect("thread with this name should exist");

        let user2_2022_event =
            CurThreadEvent::find_by_name(events.as_slice(), thread_name_user2_2022)
                .expect("thread with this name should exist");

        let etc_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_etc)
            .expect("thread with this name should exist");

        let pair_recursive_event =
            CurThreadEvent::find_by_name(events.as_slice(), thread_name_pair_recursive)
                .expect("thread with this name should exist");

        let final_event = CurThreadEvent::find_by_name(events.as_slice(), thread_name_final)
            .expect("thread with this name should exist");

        assert_eq!(user1_ny_event.overlaps_with(user2_2022_event), Some(true));
        assert_eq!(
            user1_ny_event.overlaps_with(pair_recursive_event),
            Some(false)
        );
        assert_eq!(etc_event.overlaps_with(pair_recursive_event), Some(true));
        assert_eq!(final_event.overlaps_with(pair_recursive_event), Some(false));
    }

    #[test]
    fn test_delete() {
        let tree: Arc<RangeLock<&'static str>> = Arc::new(RangeLock::new());

        let expire_duration_millis = 50;
        let expire_duration = Duration::from_millis(expire_duration_millis);
        let check_frequency = Duration::from_millis(10);

        RangeLock::start_delete_expired_keys_async(tree.clone(), expire_duration, check_frequency);

        let key_first: SearchKey<_> = Path::new("/home/user1").try_into().unwrap();

        tree.insert_lock(key_first.clone());

        assert!(
            tree.key_exists(&key_first),
            "key_first should exist right after createting"
        );

        std::thread::sleep(Duration::from_millis(expire_duration_millis / 2));

        assert!(
            tree.key_exists(&key_first),
            "key_first should still be present after 1 second"
        );

        let key_last: SearchKey<_> = Path::new("/etc").try_into().unwrap();
        tree.insert_lock(key_last.clone());
        assert!(
            tree.key_exists(&key_last),
            "key_last should be present right after creation"
        );

        std::thread::sleep(Duration::from_millis(expire_duration_millis / 2 + 10));

        assert!(
            !tree.key_exists(&key_first),
            "key_first should be removed after max timeout"
        );

        assert!(
            tree.key_exists(&key_last),
            "key_last should should not expire yet"
        );
        std::thread::sleep(Duration::from_millis(expire_duration_millis / 2));
        assert!(
            !tree.key_exists(&key_last),
            "key_last should be removed after max timeout"
        );
    }
}

/// V028 — `with_locked_recursive_and_nonrecursive` admits two callers into overlapping ranges.
///
/// The two-key form is what a *move* needs: a source range and a destination range held together.
/// Its node acquisition is inverted:
///
/// ```ignore
/// if m_lock.try_lock().is_err() {          // Ok(..) means the node was FREE
///     let m_guard = m_lock.lock()...;      // ...so only an already-contended node is kept
///     locks.push(m_guard);
/// }
/// ```
///
/// `try_lock()` returns `Ok` when nothing holds the node, and that guard is a temporary — dropped
/// at the end of the condition. So a **free** node is never locked, and only a node someone else is
/// already holding gets waited for. Two callers who each find the range free therefore both
/// proceed, which is the ordinary case rather than a race: there is no exclusion at all until
/// somebody is already inside.
///
/// Asserted as *"the second caller did not get in while the first held it"*. Every wait is bounded,
/// so a lock that excludes too much fails the test instead of hanging it.
#[cfg(test)]
mod two_key_exclusion_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::sync_channel;
    use std::sync::Arc;
    use std::time::Duration;

    fn key(parts: &[&str]) -> SearchKey<String> {
        SearchKey::from_vec(parts.iter().map(|p| p.to_string()).collect())
    }

    /// Hold `(key, recursive_key)` on another thread until released. Returns once it is inside.
    fn hold(
        lock: Arc<RangeLock<String>>,
        k: SearchKey<String>,
        rk: SearchKey<String>,
    ) -> (std::sync::mpsc::SyncSender<()>, std::thread::JoinHandle<()>) {
        let (entered_tx, entered_rx) = sync_channel::<()>(1);
        let (release_tx, release_rx) = sync_channel::<()>(1);
        let handle = std::thread::spawn(move || {
            lock.with_locked_recursive_and_nonrecursive(k, rk, || {
                let _ = entered_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            });
        });
        assert!(
            entered_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
            "setup: the first caller never entered, so nothing below proves anything"
        );
        (release_tx, handle)
    }

    /// Did a second caller with `(k, rk)` get in while the first was still holding?
    fn second_caller_got_in(
        lock: Arc<RangeLock<String>>,
        k: SearchKey<String>,
        rk: SearchKey<String>,
    ) -> (bool, Arc<AtomicBool>, std::thread::JoinHandle<()>) {
        let got_in = Arc::new(AtomicBool::new(false));
        let handle = {
            let (lock, got_in) = (lock, got_in.clone());
            std::thread::spawn(move || {
                lock.with_locked_recursive_and_nonrecursive(k, rk, || {
                    got_in.store(true, Ordering::SeqCst);
                });
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        (got_in.load(Ordering::SeqCst), got_in, handle)
    }

    /// **The defect.** Two callers over the same pair must not run together.
    #[test]
    fn the_same_pair_is_not_admitted_twice() {
        let lock = Arc::new(RangeLock::new());
        let (k, rk) = (key(&["/", "src"]), key(&["/", "dst"]));

        let (release, first) = hold(lock.clone(), k.clone(), rk.clone());
        let (early, got_in, second) = second_caller_got_in(lock, k, rk);

        let _ = release.send(());
        let _ = first.join();
        let _ = second.join();

        assert!(
            !early,
            "a second caller entered the same (key, recursive_key) pair while the first still held \
             it. Nodes are only locked when `try_lock` *fails*, so a range nobody holds is not \
             locked at all -- there is no exclusion until somebody is already inside (V028)"
        );
        assert!(
            got_in.load(Ordering::SeqCst),
            "the second caller never ran even after the first released -- the lock is stuck"
        );
    }

    /// The task's case: the second caller's recursive key sits **under** the first's.
    ///
    /// A recursive hold covers the key and everything beneath it, so `/dst` and `/dst/inner`
    /// overlap and the two callers must not run together.
    #[test]
    fn a_recursive_key_under_another_is_not_admitted() {
        let lock = Arc::new(RangeLock::new());

        let (release, first) = hold(lock.clone(), key(&["/", "src"]), key(&["/", "dst"]));
        let (early, got_in, second) = second_caller_got_in(
            lock,
            key(&["/", "other"]),
            key(&["/", "dst", "inner"]),
        );

        let _ = release.send(());
        let _ = first.join();
        let _ = second.join();

        assert!(
            !early,
            "a caller holding `/dst/inner` recursively entered while another held `/dst` \
             recursively -- the second range is inside the first"
        );
        assert!(got_in.load(Ordering::SeqCst), "the second caller never ran after the release");
    }

    /// The over-reach control: genuinely disjoint ranges must still run concurrently.
    ///
    /// Excluding everything would satisfy both tests above and turn a lock into a global mutex --
    /// correct, and useless. This is what says the fix bounded the exclusion to the ranges asked
    /// for.
    #[test]
    fn disjoint_ranges_still_run_concurrently() {
        let lock = Arc::new(RangeLock::new());

        let (release, first) = hold(lock.clone(), key(&["/", "src"]), key(&["/", "dst"]));
        let (early, _got_in, second) = second_caller_got_in(
            lock,
            key(&["/", "elsewhere"]),
            key(&["/", "unrelated"]),
        );

        let _ = release.send(());
        let _ = first.join();
        let _ = second.join();

        assert!(
            early,
            "a caller over `/elsewhere` + `/unrelated` was blocked by one holding `/src` + `/dst`. \
             Nothing about those ranges overlaps, and a lock that serialises unrelated work is a \
             different defect from the one being fixed"
        );
    }
}
