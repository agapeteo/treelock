# Changelog

## 0.3.0

**Breaking: soundness correction.** `RangeLock<T>` no longer has manual `Send` and `Sync`
implementations. They applied to every key type that was `'static`, whether or not the key itself
could cross threads. The compiler now derives both from the key type:

- `RangeLock<T>` is `Send` exactly when `T` is `Send`.
- `RangeLock<T>` is `Sync` exactly when `T` is both `Send` and `Sync`.
- Thread-safe keys such as `String` retain their existing cross-thread behavior and public locking
  operation signatures.

What stops compiling:

- Code that needs a `RangeLock<T>` to be `Send` while `T` is not `Send` (it holds an `Rc`, for
  example), or to be `Sync` while `T` is not both `Send` and `Sync` (it holds a `Cell`, for
  example). That is code that moves the lock to another thread or shares it between threads, keeps
  it in a `static`, or passes it where another API asks for `Send` or `Sync`. Keep such a lock on
  one thread, or replace the nested state with an appropriate thread-safe type. A lock whose key is
  `Send` but not `Sync` can still be moved to another thread by value.
- Code that is generic over the key type and moves or shares the lock, even when it is only ever
  used with thread-safe keys. The removed implementations made the lock `Send + Sync` for any
  `T: 'static`; the compiler now rejects such code until it asks for what it relies on, typically
  with `E0277`, or with "future cannot be sent between threads safely" where a future carries the
  lock.
  Migration: add `T: Send` where the lock is moved to another thread by value, and `T: Send + Sync`
  where a `&RangeLock<T>` or an `Arc<RangeLock<T>>` crosses threads.
- Calls to the background cleanup helper `start_delete_expired_keys_async` with a key type that is
  not `Send + Sync`. The helper now states that requirement, matching the thread it already spawns.
  Migration: give the helper a `Send + Sync` key type. For any other key type there is no expiry
  sweep; remove keys with `delete_lock` or `delete_lock_recursive`.

What compiles for the first time. The removed implementations applied only to `'static` key types.
The two conditions above are now the only ones, and a key type that borrows data can meet them:

- A lock whose keys borrow from a local value, such as a `RangeLock<&str>` keyed by parts of a
  local `String`, can under those conditions be moved into scoped threads, shared with them, and
  passed to any other API that asks for `Send` or `Sync` without `'static`. Generic code likewise
  no longer needs `T: 'static` beside `T: Send` or `T: Send + Sync` for these uses.
- A future that uses a lock whose key type carries a lifetime can cross threads under those
  conditions. Over keys that borrow from a local value it can be driven on a scoped thread. An
  `async` block or `async fn` that uses a `RangeLock<&'static str>` can be handed to another thread
  or to a multi-thread executor. Before, the compiler rejected such a block in the common cases,
  where its own code names the key type and it keeps the lock in a local variable or a parameter
  across an `await`, or awaits `with_locked_recursive_async` or
  `with_locked_recursive_and_nonrecursive_async` directly; the error was that an implementation of
  `Send` or `Ord` "is not general enough" (Rust 1.88 and 1.97). Where a future awaits one of these
  two forms, the key type has to be `Send + Sync`, and the callback and the callback's future have
  to be `Send`, as for every key type.

## 0.2.0

**Breaking.** The callbacks of `with_locked_recursive_and_nonrecursive`,
`with_locked_recursive_async` and `with_locked_recursive_and_nonrecursive_async` take **no
argument**. They previously received `Vec<MutexGuard<Cell<Instant>>>`, which existed only as an
exclusion token — no caller read it — and which those functions can no longer hold, because holding
a `std` guard across their callback is what the fixes below remove.

Migration: `|_guards| { .. }` becomes `|| { .. }`.

### Fixed

- **The two-key lock excluded nothing.** `with_locked_recursive_and_nonrecursive` acquired nodes as
  `if m_lock.try_lock().is_err() { keep the guard }`. `try_lock` returns `Ok` when the node is
  *free*, into a temporary that drops at the end of the condition — so a free node was never locked
  and only an already-contended one was waited for. Two callers who each found the range free both
  proceeded, which was the ordinary case rather than a race.

- **`std` guards were held across async callbacks.** The recursive async form kept the per-node
  `MutexGuard`s *and* the whole-tree `RwLockReadGuard` while awaiting. The read guard was the costly
  one: `insert_lock` needs the write side, so one in-flight operation blocked the first lock of every
  unrelated path in the tree — on a `std` lock, which parks the thread rather than yielding the task.
  The same shape was present in the sync two-key form.

  Both now claim their range in a registry whose mutex is held only for a check-and-insert. Sync
  waiters block on a condvar, async waiters yield on a notify, and the two paths share one mechanism
  so they exclude each other. Claims release through a `Drop` guard, so a panicking callback cannot
  wedge a range for the life of the process.

- **A poisoned guard disabled the lock permanently.** Every acquisition used `.unwrap()`, so an
  unwind while a guard was held poisoned that mutex and every later acquisition panicked in turn. All
  acquisitions now recover with `PoisonError::into_inner`. The data behind these guards is a
  timestamp cell and a claim list; neither carries an invariant a partial write could break.

### Changed

- `locked()` consults the claim registry as well as the node mutexes. A range held by a claim — which
  is how the two-key and async forms hold — previously reported as free.
- `touch_recursive` uses `try_lock` and skips contended nodes. It only refreshes a staleness
  timestamp, and `/` is on every path, so blocking there made a holder wait on unrelated work that
  merely shared an ancestor.
- Lock nodes are inserted only when missing. `insert_lock` takes the tree's write lock, so calling it
  unconditionally blocked behind every concurrent reader.
