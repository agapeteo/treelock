# Changelog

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
