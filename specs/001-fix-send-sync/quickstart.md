# Quickstart: Implement and Verify the `Send`/`Sync` Correction

## Prerequisites

- Work from the repository root for the Release Review and the Final Verification. Test Support,
  Cycle 1, and Cycle 2 describe how the correction is built up from a source that does not have it.
  The working tree already has it, so the revision follows those three sections in an export of
  commit `cd14b15` outside the repository, as the conventions for T017–T045 in
  [tasks.md](tasks.md) say.
- Use a current stable Rust toolchain; the repository pins none. The feature was validated with
  Rust/Cargo 1.97.1, and the four integration targets were also run with Rust 1.88.0 and
  `nightly-2026-10-29`.
- Install ripgrep (`rg`); the Release Review and the Final Verification use it. The last step of
  the Final Verification needs the toolchains `1.88.0` and `nightly-2026-10-29`.
- Read [spec.md](spec.md), [plan.md](plan.md), and
  [auto-trait-contract.md](contracts/auto-trait-contract.md).
- Do not remove both unsafe implementations in one edit.

## Known Baseline

| Command | Recorded result |
|---------|-----------------|
| `cargo test --all-targets` | Pass: 23 unit tests and benchmark targets. Under CPU load, twelve unit tests can fail intermittently, eleven of them because they order their steps with sleeps (plan.md, Recorded Baseline, which lists them and gives the repeat rule) |
| `cargo clippy --all-targets --all-features` | Exit 0 with an existing legacy `usize` warning at `src/key/mod.rs:2` |
| `cargo fmt --all -- --check` | Fails on existing differences in `benches/lock_benchmark.rs` and `src/lib.rs` |

The baseline has no explicit async integration test. Do not absorb unrelated formatting or lint
cleanup into this soundness change.

## Test Support

No dependency is needed. `tests/auto_traits.rs` contains a capability probe: a few lines of safe Rust
that turn "is this type `Send`?" and "is this type `Sync`?" into a `bool`. The RED tests below are
normal executing Cargo tests. Each one compiles, runs, and fails by assertion because the lock is
measured to have a capability its key lacks, not because the test target fails to compile.

Before the first RED, create `tests/auto_traits.rs` with test support only:

1. The probe (`Probe`, `ProbeFallback`, `probe`, `probe_of`, `probe_of_result`, and the macro
   `assert_send_sync!`).
2. The fixture keys `SendOnlyKey`, `SyncOnlyKey`, `LocalOnlyKey`, and `AnnotatedKey`, and the three
   fixture callbacks.
3. Five tests that check them: `probe_gives_the_documented_answers_for_standard_library_types`,
   `assert_send_sync_fails_on_a_wrong_expectation`,
   `probe_in_a_generic_function_answers_for_its_bounds`,
   `fixture_keys_are_send_and_sync_as_their_names_say`, and
   `fixture_callbacks_are_send_as_their_names_say`.
4. Run `cargo test --test auto_traits`. All five pass against the unmodified source, because none of
   them uses `RangeLock`.

Four rules keep the probe honest; comments in `tests/auto_traits.rs` explain each:

- Probe a concrete type directly in a test, next to a hard-coded expected answer. Inside a generic
  function the probe answers for the function's bounds, not for the type it is called with.
- Hand `probe_of` exactly one `&`.
- Do not probe a closure or `async` block written in the same function as the probe; use an
  `async fn` item.
- To probe the future of a lock form, name the form inside a closure that takes the lock as its
  argument, and hand the closure to `probe_of_result`. The closure is never called, so no lock is
  built, the probe takes no claim, and it cannot block.

## Cycle 1: Reject Transfer for a Non-`Send` Key

### RED

1. Add one test and nothing else: `range_lock_rejects_non_send_key_transfer`, which asserts that
   `RangeLock<LocalOnlyKey>` is not `Send`.
2. Run:

   ```bash
   cargo test --test auto_traits range_lock_rejects_non_send_key_transfer
   ```

3. Record RED only when the test executable runs and the named test fails with
   "RangeLock<LocalOnlyKey> is Send although LocalOnlyKey is not".

### GREEN

1. Remove only the unconditional `unsafe impl Send for RangeLock<T>` block from `src/lib.rs`. Leave
   the unsafe `Sync` implementation and the safety comment above both in place.
2. Run `cargo check`. It fails with `E0277`: the existing helper `start_delete_expired_keys_async`
   moves an `Arc<RangeLock<T>>` into a thread it starts.
3. Add `Send` to the bounds of that helper's `impl` block, between `Debug` and `'static` and with
   the header left on one line, and nowhere else.
4. Rerun the focused test, then run `cargo test --all-targets`.

## Cycle 2: Reject Sharing for a `Send + !Sync` Key

### RED

1. Add one test and nothing else: `range_lock_rejects_non_sync_key_sharing`, which asserts that
   `RangeLock<SendOnlyKey>` is not `Sync`.
2. Run:

   ```bash
   cargo test --test auto_traits range_lock_rejects_non_sync_key_sharing
   ```

   ```bash
   cargo test --test auto_traits
   ```

3. Record RED only when the first command shows the named test failing with
   "RangeLock<SendOnlyKey> is Sync although SendOnlyKey is not" under the remaining manual `Sync`
   implementation, and the second shows it as the only failure of the target (6 passed, 1 failed), so
   the first contract test passes.

### GREEN

1. Remove only the unconditional `unsafe impl Sync for RangeLock<T>` block and the now-obsolete safety
   comment from `src/lib.rs`.
2. Run `cargo check`. It fails with `E0277` again: `Send` alone no longer lets the helper move its
   `Arc<RangeLock<T>>`.
3. Extend the helper's bound to `Send + Sync`, and write the header on three lines as rustfmt
   formats it and as the working tree has it.
4. Rerun the focused test, then run:

   ```bash
   cargo test --test auto_traits
   ```

   ```bash
   cargo test --all-targets
   ```

## Characterize While Green

Add and execute one case at a time, in the order in which [tasks.md](tasks.md) lists T024 to T039
and T045. Each must pass without a production change:

1. `AT-011`: a key with thread-unsafe state that its ordering ignores still limits its lock.
2. `AT-003`: `RangeLock<String>`, `RangeLock<&'static str>`, and `RangeLock<char>` are `Send + Sync`.
3. `AT-012`: generic code is measured with four sets of bounds. `K: 'static` alone and `K: Sync` give
   neither capability, `K: Send` gives a `Send` lock, and `K: Send + Sync` gives both.
4. `AT-013`: each asynchronous form's future is `Send` when its callback's future is, for every
   thread-safe key type, and not `Send` when it is not or when the key type is not `Send + Sync`.
5. `AT-007`: each synchronous lock form on a worker thread; the callback reports that it is running,
   its keys are reported held, it runs to its end, and the keys are reported free. The same step
   adds the two tests of the watchdog.
6. `AT-008`: the same for both asynchronous lock forms, on a worker-owned current-thread Tokio
   runtime.
7. `AT-015`: a future that uses both asynchronous lock forms is created on one thread and driven on
   another.
8. `AT-014`: an owned `RangeLock<char>` is moved to another thread, used with all five lock forms,
   and moved back.
9. `AT-017`: futures over `&str` keys are driven on another thread.
10. `AT-016`: a lock keyed by parts of a local `String` is shared with scoped threads and moved into
    one.
11. `AT-018`: code that is generic over every `Send + Sync + 'static` key type may start the
    background helper.
12. `AT-020`: all five lock forms are used twice on a lock that already has their keys, twice on
    a lock that already has the keys above and below theirs, and on locks that have one of the
    two keys of each two-key form.
13. `AT-004`: `RangeLock<SendOnlyKey>` is `Send` and not `Sync`.
14. `AT-005`: `RangeLock<SyncOnlyKey>` is neither, although `SyncOnlyKey`, built from
    `PhantomData<RwLockReadGuard<'static, ()>>`, is itself `Sync` (a support test asserts that).
15. `AT-010`: `RangeLock<LocalOnlyKey>` is neither.
16. `AT-019`: `SearchKey<K>` has exactly the capabilities of `K`, for all four key profiles.
17. `AT-006`: an `Rc`-backed key with both constructors, insertion, query, deletion, range
    operations, and all five lock forms, on one thread; and two functions that use all of them,
    and the methods of `SearchKey`, for a key type of which they know no more than the ordinary
    key bounds, with a key type and callbacks that have no auto trait and a key type that has no
    `Debug`.

Every runtime scenario runs under the watchdog in `tests/common/mod.rs`, which fails the test after a
bounded wait if the scenario has not finished. Inside a scenario, order steps with channels, barriers,
and joins. Do not use sleeps for ordering.

If a characterization requires production changes, stop and define a new adjacent RED/GREEN pair.

## Release Review

Review the entire repository, not one exact source spelling. First the unsafe-impl search. It reads
across line breaks, so it finds an `unsafe impl` whatever trait it names, on one line or wrapped
over several:

```bash
rg -n -U --sort path 'unsafe\s+impl' --glob '*.rs' .
```

Expected output: exactly four lines, the `unsafe impl Send` and `unsafe impl Sync` lines for
`IdThreadLocals` in `src/id_thread_locals.rs` and for `FixedNamedThreadLocals` in
`src/named_thread_locals.rs`. They concern other types in private modules, predate this feature, and
are out of scope (plan.md, Recorded Baseline). Any further line is a finding. On 2026-12-22 the
search printed:

```text
./src/id_thread_locals.rs:16:unsafe impl Send for IdThreadLocals {}
./src/id_thread_locals.rs:17:unsafe impl Sync for IdThreadLocals {}
./src/named_thread_locals.rs:14:unsafe impl Send for FixedNamedThreadLocals {}
./src/named_thread_locals.rs:15:unsafe impl Sync for FixedNamedThreadLocals {}
```

Second, the word `unsafe` in the files named `*.rs` of the repository, whether in an `impl`, a
block, a function, a macro, or a comment:

```bash
rg -n --sort path '\bunsafe\b' --glob '*.rs' .
```

Expected output: exactly twelve lines, two in `src/id_thread_locals.rs` and ten in
`src/named_thread_locals.rs`. Four are the lines of the first search. The other eight belong to
`FixedNamedThreadLocals`: six blocks, one `unsafe fn`, and one comment. The search does not tell
code from comments, so it prints the word however it is written in the text that it reads. Which
files, and which text of a file, it does not read is in the contract's Review Contract. The eight
lines predate this feature and are out of scope as well; outside the unit tests, no other source
file uses either of the two modules. No line is in `src/lib.rs` or `src/key/mod.rs`, the two
files that define `RangeLock` and `SearchKey`, and none is under `tests/` or `benches/`.

Any other output is a finding: a further line, a missing line, or one of the twelve with another
line number or text. Read the code it comes from and show that it cannot change what a
`RangeLock`, a `SearchKey`, or the future of a lock form may do across threads. A change that
passes that reading changes the listing below with it. On 2026-12-22 the search printed:

```text
./src/id_thread_locals.rs:16:unsafe impl Send for IdThreadLocals {}
./src/id_thread_locals.rs:17:unsafe impl Sync for IdThreadLocals {}
./src/named_thread_locals.rs:14:unsafe impl Send for FixedNamedThreadLocals {}
./src/named_thread_locals.rs:15:unsafe impl Sync for FixedNamedThreadLocals {}
./src/named_thread_locals.rs:27:        std::mem::drop(unsafe {
./src/named_thread_locals.rs:59:        let map_ref = unsafe { &*self.0 };
./src/named_thread_locals.rs:68:     * unsafe when more than one thread has access to this object
./src/named_thread_locals.rs:71:    pub unsafe fn events(&self) -> Vec<CurThreadEvent> {
./src/named_thread_locals.rs:72:        let map_ref = unsafe { &*self.0 };
./src/named_thread_locals.rs:83:        unsafe {
./src/named_thread_locals.rs:99:        let map_ref = unsafe { &*self.0 };
./src/named_thread_locals.rs:114:        let map_ref = unsafe { &*self.0 };
```

This search reports what the first does not find, where it adds a line that has the word: an
`unsafe impl` that is written through a macro or has a comment between the two words, and a new
`unsafe` block or function. The Review Contract of
[auto-trait-contract.md](contracts/auto-trait-contract.md) says why that matters, what the search
does not read, and what it shows of code that is added inside the `unsafe` code already there.

Third, the search of the public statements about thread safety:

```bash
rg -n 'RangeLock.*(Send|Sync)|(Send|Sync).*RangeLock' CHANGELOG.md src
```

No line it prints may promise more than the contract. On 2026-12-22 it printed lines of the `0.3.0`
changelog entry only; the Execution Record lists them.

Fourth, the comments of the sources, which the third search sees only where a line names
`RangeLock`:

```bash
rg -n -i '(//|/\*|^\s*\*).*(thread.?safe|across thread|between threads|share across|shared between|\bsend\b|\bsync\b)' src
```

Read every line it prints. On 2026-12-22 it printed seven: one in `src/named_thread_locals.rs`,
about a private type that is out of scope, and six in `src/lib.rs` that say "sync" for
"synchronous". None makes a statement about the thread safety of `RangeLock`.

Finally, read the `impl` block of `start_delete_expired_keys_async` in `src/lib.rs` and confirm that
it requires `T: Send + Sync`, and read the contract and the `0.3.0` changelog entry: no public
statement may go beyond the contract table, the invariants, and the Compatibility Contract.

## Rejected Consumer Programs

The test suite compiles no program that must be rejected. The file
[rejected_programs.rs](contracts/rejected_programs.rs) holds five such uses of the public API, one
function each. It is compiled, never run, and never placed in the repository's `tests/` directory:

1. `lock_with_local_only_key_is_moved_into_a_spawned_thread`
2. `lock_with_send_only_key_is_shared_with_a_scoped_thread`
3. `lock_with_sync_only_key_is_shared_with_a_scoped_thread`
4. `generic_caller_with_only_a_static_bound_hands_its_lock_to_a_thread`
5. `background_helper_is_started_with_a_send_only_key`

To observe the compiler's answer, make a scratch copy of the crate outside the repository
(`Cargo.toml`, `Cargo.lock`, `src/`, and `benches/`), copy the file into its `tests/` directory, and
run there:

```bash
cargo test --no-run --test rejected_programs
```

Expected against the corrected source: the target does not build, every error is `E0277`, and each of
the five programs has at least one. With Rust 1.97.1 there are six errors. Program 4 has two, both in
the generic function it calls (`K` cannot be sent; `K` cannot be shared). Expected against an
unmodified export of commit `cd14b15`: the target builds, because all five uses were accepted before
the correction.

The export of `cd14b15` also shows the other direction. Copy `tests/borrowed_keys.rs` and
`tests/common/mod.rs` into it and run `cargo test --no-run --test borrowed_keys` there: the target
does not build (`AT-016`, `AT-017`). With Rust 1.97.1 there are six errors: three `E0597` where a key
borrows from a local `String`, and three reports that an implementation of `Send` or `Ord` "is not
general enough" where a future that awaits the lock forms is handed to another thread.

## Final Verification

```bash
cargo test --test auto_traits
```

```bash
cargo test --test thread_safe
```

```bash
cargo test --test local_keys
```

```bash
cargo test --test borrowed_keys
```

```bash
cargo test --all-targets
```

```bash
cargo fmt --all -- --check
```

```bash
cargo clippy --all-targets --all-features
```

```bash
rg -n -U --sort path 'unsafe\s+impl' --glob '*.rs' .
```

```bash
rg -n --sort path '\bunsafe\b' --glob '*.rs' .
```

Then repeat the four integration targets with the two other toolchains, for example
`cargo +1.88.0 test --test auto_traits` and `cargo +nightly-2026-10-29 test --test auto_traits`.

Expected outcomes:

| Check | Expected outcome |
|-------|------------------|
| Capability-probe target | 18 tests pass: all eight cells of the contract table, `AT-011` to `AT-013`, `AT-019`, and the checks of the probe and of the fixtures |
| Bounded runtime targets | 13 + 5 + 4 tests pass without sleeps or unbounded waits |
| Full target suite | Passes with no regression; a run whose only failures are among the load-sensitive unit tests listed in plan.md is repeated under the repeat rule given there, and every run is recorded |
| Formatting | Adds no difference beyond the recorded baseline; no difference in any file under `tests/` |
| Clippy | Adds no warning beyond the recorded legacy import warning |
| Repository unsafe review | The first search prints exactly four lines, for `IdThreadLocals` and `FixedNamedThreadLocals`; the second prints exactly twelve, those four and eight more in `src/named_thread_locals.rs` |
| Other toolchains | The four integration targets pass with Rust 1.88.0 and `nightly-2026-10-29` |

The changelog entry and the `0.3.0` version are part of the change. Run the final sequence after both
are in place.
