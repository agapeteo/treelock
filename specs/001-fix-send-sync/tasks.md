# Tasks: Restore Sound Thread-Safety Guarantees

**Input**: Design documents from `/specs/001-fix-send-sync/`

**Prerequisites**: [plan.md](plan.md), [spec.md](spec.md), [research.md](research.md),
[data-model.md](data-model.md), [auto-trait contract](contracts/auto-trait-contract.md), and
[quickstart.md](quickstart.md)

**Tests**: Production behavior uses two vertical RED → GREEN tracer bullets, each for exactly one
public capability. In T003–T006 each RED was to be an executing `trybuild` harness failure. In the
revision (T019–T022) each RED is an executing capability-probe test that fails by assertion.
Characterization tests are added one contract case at a time only after both production cycles are
green.

**Organization**: Tasks are grouped by prioritized user story and name exact files, commands, and
expected results.

**Revision 2026-12-22**: T001–T016 are kept as executed on 2026-08-18 and are not renumbered.
Phases 7–11 (T017–T045) replace their test mechanism and replay both tracer bullets; see
[Revision 2026-12-22](#revision-2026-12-22-what-phases-711-supersede). Commands and observed results
of the revision are in the [Execution Record](#execution-record-revision-2026-12-22).

## Phase 1: Setup

**Purpose**: Confirm the starting point before changing manifest or source files.

- [X] T001 Validate the recorded baseline in `specs/001-fix-send-sync/plan.md` against `Cargo.toml` and `src/lib.rs` by running `cargo test --all-targets`, `cargo fmt --all -- --check`, and `cargo clippy --all-targets --all-features`; record the passing suite, existing formatting diff, existing `src/key/mod.rs:2` warning, and absence of explicit async tests in implementation progress

**Checkpoint**: Feature changes are distinguishable from pre-existing quality results.

---

## Phase 2: Foundational Compile-Contract Support

**Purpose**: Add the executing consumer-program test harness required by both tracer bullets.

- [X] T002 Add `trybuild = "1.0"` under `[dev-dependencies]` in `Cargo.toml`, refresh `Cargo.lock` with `cargo check --tests`, and confirm no runtime dependency or public production API is added

**Checkpoint**: Rejected consumer programs can fail an executing test without preventing the Cargo
test target from compiling.

---

## Phase 3: User Story 1 — Reject Unsound Cross-Thread Use (Priority: P1) 🎯 MVP

**Goal**: Reject ownership transfer for a non-`Send` key and, in a separate cycle, reject shared
cross-thread access for a `Send + !Sync` key.

**Independent Test**: Both named tests in `cargo test --test auto_traits` pass with reviewed compiler
diagnostics, and a repository-wide source search finds no manual unsafe auto-trait implementation for
`RangeLock`.

### Tracer Bullet 1: A non-`Send` key prevents ownership transfer

- [X] T003 [US1] RED: Create only `tests/auto_traits.rs` test `range_lock_rejects_non_send_key_transfer` and `tests/ui/range_lock_non_send.rs`, where a valid ordered `Rc<u8>`-backed key's `RangeLock` is moved into `std::thread::spawn`; run `cargo test --test auto_traits range_lock_rejects_non_send_key_transfer` and record the expected executing-harness failure that the `compile_fail` fixture unexpectedly compiled
- [X] T004 [US1] GREEN: Remove only `unsafe impl<T> Send for RangeLock<T>` from `src/lib.rs`, leave manual `Sync` intact, and add the compiler-required method-specific `T: Send` bound to the background-thread cleanup helper; run `TRYBUILD=overwrite cargo test --test auto_traits range_lock_rejects_non_send_key_transfer`, review `tests/ui/range_lock_non_send.stderr` for the missing-`Send` diagnostic, rerun the focused test without overwrite, and run `cargo test --all-targets`

### Tracer Bullet 2: A `Send + !Sync` key prevents shared access

- [X] T005 [US1] RED: Add only `range_lock_rejects_non_sync_key_sharing` to `tests/auto_traits.rs` and `tests/ui/range_lock_non_sync.rs`, where a valid ordered `Cell<u8>`-backed key is `Send` and a scoped thread captures `&RangeLock<SendOnlyKey>`; run `cargo test --test auto_traits range_lock_rejects_non_sync_key_sharing` and record the expected executing-harness failure that the fixture unexpectedly compiled under the remaining manual `Sync`
- [X] T006 [US1] GREEN: Remove only `unsafe impl<T> Sync for RangeLock<T>` and the obsolete safety comment from `src/lib.rs`, and extend the compiler-required background-thread cleanup bound to `T: Send + Sync`; run `TRYBUILD=overwrite cargo test --test auto_traits range_lock_rejects_non_sync_key_sharing`, review `tests/ui/range_lock_non_sync.stderr` for the missing-`Sync` diagnostic, rerun without overwrite, then run `cargo test --test auto_traits` and `cargo test --all-targets`

**Checkpoint**: User Story 1 is complete through two independently observed public contract changes.

---

## Phase 4: User Story 2 — Preserve Thread-Safe Cross-Thread Use (Priority: P2)

**Goal**: Thread-safe keys retain `Send + Sync` and complete bounded synchronous and asynchronous
public locking operations.

**Independent Test**: The `RangeLock<String>` pass fixture succeeds, and
`cargo test --test thread_safe` completes both bounded public-operation tests.

### Green Characterization 1: Thread-safe capability profile

- [X] T007 [US2] CHARACTERIZE WHILE GREEN: Add `tests/ui/range_lock_send_sync.rs` requiring `RangeLock<String>: Send + Sync` and test `thread_safe_key_retains_send_and_sync` in `tests/auto_traits.rs`; run `cargo test --test auto_traits thread_safe_key_retains_send_and_sync` and then `cargo test --test auto_traits`, stopping for a new RED/GREEN pair before any production edit if it fails

### Green Characterization 2: Bounded synchronous operation

- [X] T008 [US2] CHARACTERIZE WHILE GREEN: Create `tests/thread_safe.rs` test `thread_safe_key_completes_sync_cross_thread_operation` using `Arc<RangeLock<String>>`, public `with_locked`, and an `mpsc` completion channel with `recv_timeout(Duration::from_secs(2))`; make the completion send the worker's final action, join only after completion, use no sleeps, and run `cargo test --test thread_safe thread_safe_key_completes_sync_cross_thread_operation` followed by `cargo test --test thread_safe`

### Green Characterization 3: Bounded asynchronous operation

- [X] T009 [US2] CHARACTERIZE WHILE GREEN: Add `thread_safe_key_completes_async_operation` to `tests/thread_safe.rs`, running public `with_locked_recursive_async` on a worker-owned current-thread Tokio runtime and signaling completion through `recv_timeout(Duration::from_secs(2))`; make the completion send the worker's final action, join only after completion, use no sleeps, and run `cargo test --test thread_safe thread_safe_key_completes_async_operation` followed by `cargo test --test thread_safe`

**Checkpoint**: Thread-safe callers retain compile-time capabilities and representative bounded sync
and async behavior.

---

## Phase 5: User Story 3 — Preserve Single-Thread Key Flexibility (Priority: P3)

**Goal**: A send-only lock remains movable, a sync-only key cannot make its lock shareable, and a
local-only lock remains usable through ordinary single-thread public operations.

**Independent Test**: The send-only pass fixture succeeds, the sync-only compile-fail fixture is
rejected for the missing `Send` capability, and `cargo test --test local_keys` passes.

### Green Characterization 1: Send-only ownership transfer remains valid

- [X] T010 [US3] CHARACTERIZE WHILE GREEN: Add `tests/ui/range_lock_send_only.rs` requiring an ordered `Cell<u8>`-backed `RangeLock<SendOnlyKey>: Send` and test `send_only_key_retains_send` in `tests/auto_traits.rs`; run `cargo test --test auto_traits send_only_key_retains_send` and then `cargo test --test auto_traits`, stopping for a new RED/GREEN pair before any production edit if it fails

### Green Characterization 2: Sync-only keys do not make locks shareable

- [X] T011 [US3] CHARACTERIZE WHILE GREEN: Add `tests/ui/range_lock_sync_only.rs` defining an ordered `SyncOnlyKey` with `PhantomData<RwLockReadGuard<'static, ()>>`, positively require `SyncOnlyKey: Sync`, and attempt to capture `&RangeLock<SyncOnlyKey>` in a scoped thread; register test `sync_only_key_does_not_make_lock_sync` in `tests/auto_traits.rs`, run `TRYBUILD=overwrite cargo test --test auto_traits sync_only_key_does_not_make_lock_sync`, review `tests/ui/range_lock_sync_only.stderr` for rejection caused by the key's missing `Send`, rerun without overwrite, then run `cargo test --test auto_traits`; make no production edit and stop for a new RED/GREEN pair if the fixture unexpectedly compiles

### Green Characterization 3: Local-only keys remain usable locally

- [X] T012 [US3] CHARACTERIZE WHILE GREEN: Create `tests/local_keys.rs` test `local_only_key_remains_usable_on_one_thread` using an ordered `Rc<u8>`-backed key with `RangeLock::new`, `SearchKey::from_val`, `insert_lock`, `key_exists`, and `delete_lock` without spawning a thread; run `cargo test --test local_keys local_only_key_remains_usable_on_one_thread` followed by `cargo test --test local_keys`

**Checkpoint**: All capability profiles are covered without imposing global thread-safety bounds.

---

## Phase 6: Release and Cross-Cutting Verification

**Purpose**: Document the compatibility correction, review every public guarantee, and verify the
complete change against the recorded baseline.

- [X] T013 [P] Add a `0.3.0` soundness-fix entry to `CHANGELOG.md` explaining the conditional `Send`/`Sync` contract and migration choices for non-thread-safe nested key state
- [X] T014 [P] Change the crate version from `0.2.0` to `0.3.0` in `Cargo.toml`, refresh the root package entry in `Cargo.lock`, and validate the manifest with `cargo metadata --no-deps`
- [X] T015 Review `src/**/*.rs`, `CHANGELOG.md`, and `specs/001-fix-send-sync/contracts/auto-trait-contract.md` (the repository has no `README.md`) by running `rg -n 'unsafe impl.*(Send|Sync)|unsafe impl.*RangeLock' --glob '*.rs' .` and `rg -n 'RangeLock.*(Send|Sync)|(Send|Sync).*RangeLock' CHANGELOG.md src specs`; record that no unsafe `RangeLock` implementation remains and all public guarantees match the conditional matrix
- [X] T016 Run the full sequence from `specs/001-fix-send-sync/quickstart.md`: `cargo test --test auto_traits`, `cargo test --test thread_safe`, `cargo test --test local_keys`, `cargo test --all-targets`, `cargo fmt --all -- --check`, `cargo clippy --all-targets --all-features`, and the repository-wide unsafe-impl search; confirm all tests pass and quality output adds nothing beyond the baseline in `specs/001-fix-send-sync/plan.md`

**Checkpoint**: The correction is release-ready with two valid TDD cycles, complete capability
coverage, bounded runtime characterizations, migration guidance, and semantic versioning.

---

## Revision 2026-12-22: What Phases 7–11 Supersede

Review of T001–T016 found that the compile-contract tests compared complete compiler diagnostics and
failed after changes that left every rejection intact, that the runtime characterizations passed
with their callbacks dropped unrun, and that no RED result had been recorded
([plan.md](plan.md), Revision History). Phases 7–11 replace the test mechanism, complete the
contract coverage, and replay both tracer bullets with recorded results. The production edits of
T004 and T006 stand unchanged.

Superseded parts of earlier tasks:

- T002: the `trybuild` development dependency is removed by T023.
- T003, T005: ticked on 2026-08-18 without a recorded RED result; replayed by T019 and T021.
- T003–T007, T010, T011: the files under `tests/ui/` and the `trybuild`-based tests are replaced by
  T018–T023, T025, T035, and T036. The five test names in `tests/auto_traits.rs` are kept.
- T008, T009: `thread_safe_key_completes_sync_cross_thread_operation` and
  `thread_safe_key_completes_async_operation` are replaced by T028 and T029.
- T012: `local_only_key_remains_usable_on_one_thread` is kept and extended by T039.
- T013: the `0.3.0` changelog entry is amended by T040.
- T015, T016: repeated by T041 and T042, with an unsafe-impl search that has a stated result, a
  search for the word `unsafe` in the files named `*.rs` that has one as well, two searches of
  the public statements, and the new targets.
- T002, T014: `Cargo.lock` is ignored by `.gitignore` and is not a deliverable.

The purposes, goals, independent tests, and checkpoints of Phases 1–6 are kept as written on
2026-08-18. They describe that execution in its own terms ("compile-contract", "fixture", "reviewed
compiler diagnostics"). Where they differ from Phases 7–11, the later phases hold; in particular the
Phase 6 checkpoint is superseded by the checkpoint of Phase 11.

Conventions for T017–T045:

- **Order.** The tasks run in the order in which they are listed. T045 was added on 2026-12-22,
  after the review of the second execution, and keeps the number it was given then, so that
  T035–T044 keep the numbers under which the other documents cite them: it runs after T034 and
  before T035.
- **Where the tasks run.** T017–T022 run in the *replay export*: commit `cd14b15`, which was `HEAD`
  when these tasks ran and on which the production change then sat uncommitted, exported to an
  empty scratch directory outside the working tree, so that each RED meets the code it guards.
  File paths in those tasks are relative to the export's root, except paths under `specs/`, which
  always refer to the working tree. T023–T042 and T045 run in the working tree. T043 uses two more
  scratch copies, described there.
- **Dependencies.** `Cargo.lock` is not tracked, so an export has none. Each scratch copy receives a
  copy of the working tree's `Cargo.lock`, and every cargo command of the revision is run with
  `--offline`, so that all of them build against the same dependency versions without contacting a
  registry. Cargo rewrites an untracked `Cargo.lock` when the manifest beside it lists fewer
  dependencies. The commands below are written without `--offline`; the Execution Record shows them
  as run.
- **Build directories.** Every crate copy has a build directory of its own outside the repository:
  the export, the working tree, each of the two copies of T043, and the working tree once more for
  each of the two other toolchains of T042. Each is empty when its first command runs. No two
  copies share one, because the export and the copies of T043 hold the same package as the working
  tree.
- **Regression runs.** `cargo test --all-targets` is run with `--no-fail-fast` and under the repeat
  rule of [plan.md](plan.md), Recorded Baseline: a run whose only failures are among the twelve
  load-sensitive unit tests listed there is repeated, at most five times; the first run in which
  every test passes is the result; every run is recorded.

---

## Phase 7: Revision Setup and Probe Support

**Purpose**: Provide the pre-fix source state and the executing probe that both replayed tracer
bullets need. No production behavior is tested in this phase.

- [X] T017 Export commit `cd14b15` with `git archive` into an empty scratch directory outside the working tree (the replay export) and copy the working tree's `Cargo.lock` into it; in the export confirm with `rg -n 'unsafe impl.*RangeLock' src/lib.rs` that both manual implementations are present and that there is no `tests` directory, and run `cargo test --all-targets`, `cargo fmt --all -- --check`, and `cargo clippy --all-targets --all-features` to confirm the baseline recorded in `specs/001-fix-send-sync/plan.md` and to keep the formatting and Clippy output of the unmodified source for the comparison of T042
- [X] T018 In the export, create `tests/auto_traits.rs` with only test support: the capability probe (`Probe`, `ProbeFallback`, `probe`, `probe_of`, `probe_of_result`, `assert_send_sync!`), the fixture keys and callbacks, and the five tests that check them (`probe_gives_the_documented_answers_for_standard_library_types`, `assert_send_sync_fails_on_a_wrong_expectation`, `probe_in_a_generic_function_answers_for_its_bounds`, `fixture_keys_are_send_and_sync_as_their_names_say`, `fixture_callbacks_are_send_as_their_names_say`); run `cargo test --test auto_traits` and confirm all five pass against the unmodified export, since none involves `RangeLock`

**Checkpoint**: A broken auto-trait contract can fail an executing test by assertion, and the probe
is shown not to answer by default.

---

## Phase 8: User Story 1 — Replay of Both Tracer Bullets (Priority: P1)

**Goal**: Observe and record each RED against the pre-fix source, and each GREEN after exactly the
planned edit.

**Independent Test**: `cargo test --test auto_traits` passes in the export after T022, and the
export's `src/lib.rs` is byte-identical to the working tree's.

### Tracer Bullet 1 (replay): A non-`Send` key prevents ownership transfer

- [X] T019 [US1] RED: In the export, add only test `range_lock_rejects_non_send_key_transfer` (`AT-001`) to `tests/auto_traits.rs`; run `cargo test --test auto_traits range_lock_rejects_non_send_key_transfer` and record that the target builds, the test runs, and it fails with the assertion message "RangeLock<LocalOnlyKey> is Send although LocalOnlyKey is not"
- [X] T020 [US1] GREEN: In the export's `src/lib.rs`, remove only the `unsafe impl<T> Send for RangeLock<T>` block, leaving the safety comment above it and the manual `Sync` implementation in place; run `cargo check` and record that it fails with `E0277` in `start_delete_expired_keys_async`; add `Send` to the bounds of that helper's `impl` block, between `Debug` and `'static` and with the header left on one line, and nowhere else; rerun the focused test and record that it passes, then run `cargo test --all-targets`

### Tracer Bullet 2 (replay): A `Send + !Sync` key prevents shared access

- [X] T021 [US1] RED: In the export, add only test `range_lock_rejects_non_sync_key_sharing` (`AT-002`) to `tests/auto_traits.rs`; run `cargo test --test auto_traits range_lock_rejects_non_sync_key_sharing` and record that it fails with the assertion message "RangeLock<SendOnlyKey> is Sync although SendOnlyKey is not" under the remaining manual `Sync`; then run `cargo test --test auto_traits` and record 6 passed and 1 failed, the failure being the new test, so that `range_lock_rejects_non_send_key_transfer` passes
- [X] T022 [US1] GREEN: In the export's `src/lib.rs`, remove only the `unsafe impl<T> Sync for RangeLock<T>` block together with the now-obsolete safety comment above it; run `cargo check` and record that it fails with `E0277` while the helper's bound is `Send` alone; extend the helper's bound to `Send + Sync`, writing the `impl` header on three lines as rustfmt formats it and as the working tree has it; rerun the focused test, run `cargo test --test auto_traits` and `cargo test --all-targets`, and confirm with `cmp` that the export's `src/lib.rs` is byte-identical to the working tree's `src/lib.rs`

### Install the replayed contract test

- [X] T023 [US1] In the working tree, replace `tests/auto_traits.rs` with the export's file, delete the directory `tests/ui/`, and remove `trybuild` from `[dev-dependencies]` in `Cargo.toml`; run `cargo test --test auto_traits` and confirm seven tests pass; run `rg -n 'trybuild|tests/ui' Cargo.toml src tests benches` and confirm it prints nothing

### Green Characterization: State ignored by a key's ordering

- [X] T024 [US1] CHARACTERIZE WHILE GREEN: Add test `state_ignored_by_key_ordering_still_limits_the_lock` (`AT-011`) to `tests/auto_traits.rs`; run `cargo test --test auto_traits state_ignored_by_key_ordering_still_limits_the_lock` and then `cargo test --test auto_traits`, stopping for a new RED/GREEN pair before any production edit if it fails

**Checkpoint**: User Story 1 rests on two replayed and recorded RED/GREEN cycles and a test that no
longer depends on compiler output or private layout.

---

## Phase 9: User Story 2 — Thread-Safe Use, Revised Characterizations (Priority: P2)

**Goal**: Thread-safe keys keep both capabilities, generic callers and asynchronous callers know
what they can rely on, and every lock form is observed working across threads.

**Independent Test**: `cargo test --test auto_traits`, `cargo test --test thread_safe`, and
`cargo test --test borrowed_keys` pass.

- [X] T025 [US2] CHARACTERIZE WHILE GREEN: Add test `thread_safe_key_retains_send_and_sync` (`AT-003`) for `RangeLock<String>`, `RangeLock<&'static str>`, and `RangeLock<char>` to `tests/auto_traits.rs`; run `cargo test --test auto_traits thread_safe_key_retains_send_and_sync` and then `cargo test --test auto_traits`
- [X] T026 [US2] CHARACTERIZE WHILE GREEN: Add test `generic_caller_must_state_send_and_sync_bounds` (`AT-012`) with its four generic functions to `tests/auto_traits.rs`; run `cargo test --test auto_traits generic_caller_must_state_send_and_sync_bounds` and then `cargo test --test auto_traits`
- [X] T027 [US2] CHARACTERIZE WHILE GREEN: Add tests `recursive_async_future_is_send_exactly_when_its_callback_is`, `two_key_async_future_is_send_exactly_when_its_callback_is`, `async_future_is_send_for_every_thread_safe_key`, and `async_future_is_send_only_over_a_thread_safe_key` (`AT-013`) to `tests/auto_traits.rs`, probing the futures without building a lock or calling a lock form; run `cargo test --test auto_traits future_is_send` and then `cargo test --test auto_traits`
- [X] T028 [US2] CHARACTERIZE WHILE GREEN: Create `tests/common/mod.rs` with the watchdog (`within_limit`, and `within`, which takes the limit as a parameter), and replace `tests/thread_safe.rs` with the two tests of the watchdog (`watchdog_re_raises_the_panic_of_its_scenario`, `watchdog_fails_a_scenario_that_does_not_finish`) and the three synchronous tests `with_locked_holds_its_key_on_another_thread`, `with_locked_recursive_holds_its_key_on_another_thread`, and `with_locked_recursive_and_nonrecursive_holds_both_keys_on_another_thread` (`AT-007`), each observing the callback running, its keys held and a key that nobody holds free, the callback finishing, and the keys free; use no sleeps; run `cargo test --test thread_safe`
- [X] T029 [US2] CHARACTERIZE WHILE GREEN: Add `current_thread_runtime` to `tests/common/mod.rs` and tests `with_locked_recursive_async_holds_its_key_on_another_thread` and `with_locked_recursive_and_nonrecursive_async_holds_both_keys_on_another_thread` (`AT-008`) to `tests/thread_safe.rs`; run `cargo test --test thread_safe async_holds` and then `cargo test --test thread_safe`
- [X] T030 [US2] CHARACTERIZE WHILE GREEN: Add test `future_using_both_async_forms_is_created_on_one_thread_and_driven_on_another` (`AT-015`) to `tests/thread_safe.rs`, with callbacks that are `Send` and not `Sync` and that each insert a key while they run; run `cargo test --test thread_safe future_using_both_async_forms` and then `cargo test --test thread_safe`
- [X] T031 [US2] CHARACTERIZE WHILE GREEN: Add test `char_keyed_lock_is_moved_to_another_thread_and_back` (`AT-014`) to `tests/thread_safe.rs`; run `cargo test --test thread_safe char_keyed_lock` and then `cargo test --test thread_safe`
- [X] T032 [US2] CHARACTERIZE WHILE GREEN: Create `tests/borrowed_keys.rs` with tests `future_over_a_lock_keyed_by_parts_of_a_local_string_is_driven_on_a_scoped_thread` and `task_holding_static_str_keys_with_both_async_forms_is_driven_on_another_thread` (`AT-017`); run `cargo test --test borrowed_keys`
- [X] T033 [US2] CHARACTERIZE WHILE GREEN: Add tests `lock_keyed_by_parts_of_a_local_string_is_shared_by_scoped_threads` and `lock_keyed_by_parts_of_a_local_string_is_moved_into_a_scoped_thread` (`AT-016`) to `tests/borrowed_keys.rs`, the second on a lock built through `Default` whose keys the thread that took it also looks up, lists, and deletes; run `cargo test --test borrowed_keys`
- [X] T034 [US2] CHARACTERIZE WHILE GREEN: Add the generic function `start_background_helper` and test `background_helper_is_offered_to_every_static_thread_safe_key_type` (`AT-018`) to `tests/thread_safe.rs`, without starting the helper; run `cargo test --test thread_safe background_helper` and then `cargo test --test thread_safe`
- [X] T045 [US2] CHARACTERIZE WHILE GREEN: Add the constant `HELD`, the function `use_every_lock_form`, and tests `every_lock_form_works_twice_on_keys_that_already_exist`, `every_lock_form_leaves_the_keys_above_and_below_its_own_free`, and `every_lock_form_works_when_one_key_of_each_two_key_form_already_exists` (`AT-020`) to `tests/thread_safe.rs`, each keeping its lock on one thread; run `cargo test --test thread_safe every_lock_form` and then `cargo test --test thread_safe`

**Checkpoint**: Thread-safe callers keep their capabilities, each lock form is observed running its
callback with its keys held on another thread, and each is observed on keys that are already in
the tree.

---

## Phase 10: User Story 3 — Single-Thread Key Flexibility, Revised Characterizations (Priority: P3)

**Goal**: A send-only lock remains movable, a sync-only key cannot make its lock shareable, and a
local-only lock is neither transferable nor shareable yet fully usable on one thread.

**Independent Test**: `cargo test --test auto_traits` passes with all eight cells of the contract
table asserted, and `cargo test --test local_keys` passes.

T035–T037 assert the remaining cells of the contract table and so complete the Independent Test of
User Story 1. They are grouped here, as T010 and T011 were, with the key profiles that are not
thread-safe, which User Story 3 is about. T038 asserts the same four profiles for the key wrapper.

- [X] T035 [US3] CHARACTERIZE WHILE GREEN: Add test `send_only_key_retains_send` (`AT-004`) asserting `(Send, Sync) = (true, false)` for `RangeLock<SendOnlyKey>` to `tests/auto_traits.rs`; run `cargo test --test auto_traits send_only_key_retains_send` and then `cargo test --test auto_traits`
- [X] T036 [US3] CHARACTERIZE WHILE GREEN: Add test `sync_only_key_does_not_make_lock_sync` (`AT-005`) asserting `(false, false)` for `RangeLock<SyncOnlyKey>` to `tests/auto_traits.rs`; run `cargo test --test auto_traits sync_only_key_does_not_make_lock_sync` and then `cargo test --test auto_traits`
- [X] T037 [US3] CHARACTERIZE WHILE GREEN: Add test `local_only_key_makes_lock_neither_send_nor_sync` (`AT-010`) asserting `(false, false)` for `RangeLock<LocalOnlyKey>` to `tests/auto_traits.rs`; run `cargo test --test auto_traits local_only_key_makes_lock_neither_send_nor_sync` and then `cargo test --test auto_traits`
- [X] T038 [US3] CHARACTERIZE WHILE GREEN: Add test `search_key_has_the_capabilities_of_its_key` (`AT-019`) to `tests/auto_traits.rs`, asserting for `SearchKey<String>`, `SearchKey<SendOnlyKey>`, `SearchKey<SyncOnlyKey>`, and `SearchKey<LocalOnlyKey>` the `(Send, Sync)` answers of the key itself; run `cargo test --test auto_traits search_key_has_the_capabilities_of_its_key` and then `cargo test --test auto_traits`
- [X] T039 [US3] CHARACTERIZE WHILE GREEN: Replace `tests/local_keys.rs`, keeping `local_only_key_remains_usable_on_one_thread` and adding `local_only_keys_are_listed_and_deleted_by_range`, `local_only_key_works_with_every_sync_lock_form`, and `local_only_key_works_with_both_async_lock_forms` (`AT-006`), with the lock never leaving the thread that created it, two of the locks built through `Default`, the first two tests also asserting that the keys they place around an operation's key are left alone, both two-key forms called with a first key that sorts after the second, the generic functions `use_every_key_method` and `use_everything_but_the_background_helper`, the second of which gives every lock form a callback that owns a value without any auto trait, the key type `BareKey`, which has the ordinary key bounds and no auto trait either, the key type `SilentKey`, which has no `Debug`, and test `every_operation_but_the_background_helper_asks_only_for_the_ordinary_key_bounds`, which names the second function for `BareKey` and the first for `SilentKey` and runs nothing; run `cargo test --test local_keys`

**Checkpoint**: All capability profiles are covered without imposing global thread-safety bounds.

---

## Phase 11: Revised Release and Cross-Cutting Verification

**Purpose**: Correct the release notes, repeat the release review, verify the complete change against
the recorded baseline, record what the compiler does with programs that are not part of the suite,
and obtain the owner's ruling on the open point of the plan.

- [X] T040 Amend the `0.3.0` entry in `CHANGELOG.md`: state both conditions as "exactly when"; describe what stops compiling by what the code needs of the lock, and give each of the three cases its migration (a lock kept on one thread or thread-safe nested state; `T: Send` or `T: Send + Sync` in generic code; a `Send + Sync` key type for the helper); state that the two conditions are now the only ones, so that a lock keyed by borrowed data can cross scoped threads and be passed to any other API that asks for `Send` or `Sync` without `'static`, that generic code needs no `T: 'static` for that, and that a future or task that uses a lock whose key type carries a lifetime can be handed to another thread, with what the compiler rejected before; remove the sentence "Its cross-thread capabilities are now derived from its stored key graph", which describes private storage
- [X] T041 Review `src/**/*.rs`, `CHANGELOG.md`, and `specs/001-fix-send-sync/contracts/auto-trait-contract.md` with the Release Review of `specs/001-fix-send-sync/quickstart.md`: run the unsafe-impl search `rg -n -U --sort path 'unsafe\s+impl' --glob '*.rs' .`, the search `rg -n --sort path '\bunsafe\b' --glob '*.rs' .` for the word `unsafe` in the files named `*.rs`, the public-statement search `rg -n 'RangeLock.*(Send|Sync)|(Send|Sync).*RangeLock' CHANGELOG.md src`, and the comment search given there; read the `impl` block of `start_delete_expired_keys_async` in `src/lib.rs`, the contract, and the `0.3.0` changelog entry; record that the first search prints exactly four lines, the `Send` and `Sync` implementations for `IdThreadLocals` and for `FixedNamedThreadLocals`, that the second prints exactly the twelve lines that quickstart.md lists, those four and eight more in `src/named_thread_locals.rs`, what the third and the fourth print and that none of those lines promises more than the contract, that the helper's `impl` block requires `T: Send + Sync`, and that no public statement goes beyond the contract table, the invariants, and the Compatibility Contract
- [X] T042 Run the Final Verification sequence of `specs/001-fix-send-sync/quickstart.md`: `cargo test --test auto_traits`, `cargo test --test thread_safe`, `cargo test --test local_keys`, `cargo test --test borrowed_keys`, `cargo test --all-targets`, `cargo fmt --all -- --check`, `cargo clippy --all-targets --all-features`, and the first two searches of T041; repeat the four integration targets with `cargo +1.88.0` and with `cargo +nightly-2026-10-29`; confirm that all tests pass, that the formatting check names no file under `tests/` and reports the same differences as the unmodified source did in T017, and that Clippy reports the same single warning as in T017
- [X] T043 Record what the compiler does with programs that are not part of the suite, in two scratch copies of the crate outside the repository, each holding a copy of the working tree's `Cargo.lock`: the reference export, an unmodified `git archive` export of commit `cd14b15`, and the corrected copy, a copy of the working tree's `Cargo.toml`, `src/`, and `benches/`; copy `specs/001-fix-send-sync/contracts/rejected_programs.rs` into `tests/` of both and run `cargo test --no-run --test rejected_programs` in each; record that the reference export builds the target and that the corrected copy does not, every error being `E0277` and each of the five programs having at least one; then copy `tests/borrowed_keys.rs` and `tests/common/mod.rs` from the working tree into the reference export, run `cargo test --no-run --test borrowed_keys` there, and record that the target does not build
- [X] T044 Put the open point of `specs/001-fix-send-sync/plan.md`, Complexity Tracking, to the owner, with the Execution Record as evidence, and record the ruling and its date there, whichever it is: that the replay of T019–T022 and the observation of T043 are accepted as satisfying Principle II for the change of 2026-08-18, that they are entered as an approved exception, or that the owner declines both

**Checkpoint**: After T043 the correction has two replayed and recorded TDD cycles, the complete
contract table asserted, runtime characterizations that observe behavior, a record of the programs
the compiler rejects and newly accepts, and release notes that state every source-compatibility
effect. It is release-ready only once T044 has recorded the owner's ruling.

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup**: T001 starts immediately.
- **Foundation**: T002 depends on T001.
- **US1**: T003 depends on T002; T004 depends on observed T003 RED; T005 starts only after T004 is
  green; T006 depends on observed T005 RED.
- **US2**: T007–T009 run sequentially after T006, adding and executing one characterization at a time.
- **US3**: T010–T012 run sequentially after T009.
- **Release**: T013 and T014 may run in parallel after T012; T015 follows all source/documentation
  changes; T016 is last.
- **Revision setup**: T017 starts after T016; T018 depends on T017.
- **US1 replay**: T019 depends on T018; T020 depends on observed T019 RED; T021 starts only after
  T020 is green; T022 depends on observed T021 RED; T023 depends on T022; T024 follows T023.
- **US2 revision**: T025–T034 and then T045 run sequentially after T024, one contract case at a
  time.
- **US3 revision**: T035–T039 run sequentially after T045. T039 uses `tests/common/mod.rs`, which
  T028 and T029 create, so Phase 10 depends on Phase 9.
- **Revision release**: T040 follows T039; T041 follows all source and documentation changes; T042
  follows T041; T043 follows T042; T044 is last and is completed by the owner's ruling, not by a
  command.

### Dependency Graph

```text
T001 → T002 → T003 RED → T004 GREEN → T005 RED → T006 GREEN
                                                    ↓
                                              T007 → T008 → T009
                                                    ↓
                                              T010 → T011 → T012
                                                    ↓
                                              T013 ╲
                                                    ├→ T015 → T016
                                              T014 ╱
```

Revision, continuing from T016:

```text
T017 → T018 → T019 RED → T020 GREEN → T021 RED → T022 GREEN → T023 → T024 ─┐
┌──────────────────────────────────────────────────────────────────────────┘
└→ T025 → T026 → T027 → T028 → T029 → T030 → T031 → T032 → T033 → T034 → T045 ─┐
┌──────────────────────────────────────────────────────────────────────────────┘
└→ T035 → T036 → T037 → T038 → T039 → T040 → T041 → T042 → T043 → T044 (owner)
```

### Within Each Tracer Bullet

- The named RED test must execute and fail for the stated reason: in T003 and T005 “fixture
  unexpectedly compiled”, in T019 and T021 the test's own assertion message. A test target that does
  not build is not a RED.
- Never remove `Sync` during the `Send` GREEN.
- Review each generated `.stderr` before accepting it as the compiler contract (T004, T006, and T011
  only; withdrawn by the revision).
- Never use `TRYBUILD=overwrite` during RED (T003 and T005 only; withdrawn by the revision).
- Add one characterization, run it, and remain green before adding the next.
- Record each command and its observed result in the Execution Record as the task is completed.

## Parallel Opportunities

The safety-critical tracer bullets and characterization phases are intentionally sequential. After
all stories are green, release documentation and version metadata can proceed in parallel:

```text
T013 CHANGELOG.md  ╲
                    ├→ T015 contract review → T016 final verification
T014 Cargo.toml/lock╱
```

The revision has no parallel tasks: T017–T043 and T045 edit and build the same few files in
sequence.

## Implementation Strategy

### MVP First: User Story 1

1. Complete T001–T002.
2. Complete T003 RED and T004 GREEN without touching unsafe `Sync`.
3. Complete T005 RED and T006 GREEN.
4. Stop and validate both compile-contract tests and the full suite (the compile-contract tests are
   withdrawn by the revision; its strategy is under Revision below).

This closes the P0 soundness paths. Release readiness additionally requires preservation coverage and
release review.

### Incremental Delivery

1. **P1**: Two independent contract cycles reject false transfer and sharing guarantees.
2. **P2**: Prove thread-safe compile, sync, and async behavior with bounded tests.
3. **P3**: Prove send-only transfer, sync-only rejection, and local-only operation remain valid.
4. **Release**: Document, version, review, and run every required check.

### Revision

1. Complete T017–T018, then replay T019–T022 without touching unsafe `Sync` before T021 is red.
2. Install the replayed test (T023) and stop: the working tree must be green with seven tests and no
   `trybuild`.
3. Add the characterizations of T024–T039 and T045 one contract case at a time, in the order in
   which they are listed, each green on arrival.
4. Finish with T040–T043. T044 then waits for the owner.

## Requirement Traceability

| Requirement | Task coverage |
|-------------|---------------|
| FR-001 | T003–T004 and T010; revision T019–T020, T024, T031, T035–T037 (`AT-001`, `AT-004`, `AT-005`, `AT-010`, `AT-011`, `AT-014`) |
| FR-002 | T005–T006 and T011; revision T021–T022, T024, T027, T035–T037 (`AT-002`, `AT-004`, `AT-005`, `AT-010`, `AT-011`, `AT-013`) |
| FR-003 | T003–T006 and T011; revision T019–T022, T024, T026, T036, T038 (`AT-001`, `AT-002`, `AT-005`, `AT-011`, `AT-012`, `AT-019`) |
| FR-004 | T003–T004; revision T019–T020 (`AT-001`), T043 (program 1 is rejected) |
| FR-005 | T005–T006 and T011; revision T021–T022, T036 (`AT-002`, `AT-005`), T043 (programs 2 and 3 are rejected) |
| FR-006 | T007–T009; revision T025, T026, T028, T029, T031, T033, T038 (`AT-003`, `AT-007`, `AT-008`, `AT-012`, `AT-014`, `AT-016`, `AT-019`) |
| FR-007 | T012; revision T039 (`AT-006`) |
| FR-008 | T007–T012 and T016; revision T039, T042 (`AT-006`, `AT-009`) |
| FR-009 | T008–T009 and T016; revision T028–T030, T045, T042 (`AT-007`–`AT-009`, `AT-015`, `AT-020`) |
| FR-010 | T003–T012 and T016; revision T019–T022, T025, T035–T037, T039, T042 (`AT-001`–`AT-006`, `AT-009`, `AT-010`) |
| FR-011 | T004, T006; revision T020, T022 (the crate does not build without the bound), T034 (`AT-018`), T041 (the bound is read), T042 (`tests::test_delete` starts the helper), T043 (program 5 is rejected) |
| FR-012 | revision T026, T032, T033 (`AT-012`, `AT-016`, `AT-017`), T043 (the state before the fix) |
| FR-013 | revision T027, T030, T032 (`AT-013`, `AT-015`, `AT-017`), T043 (the state before the fix) |
| SC-001 | T003–T006 and T011; revision T019–T022, T024, T035–T037 (`AT-001`, `AT-002`, `AT-004`, `AT-005`, `AT-010`, `AT-011`), T043 |
| SC-002 | T007–T009; revision T025, T035 (`AT-003`, `AT-004`) |
| SC-003 | T012; revision T039 (`AT-006`) |
| SC-004 | T008–T009 and T016; revision T028, T029, T042 (`AT-007`–`AT-009`) |
| SC-005 | T007–T009 and T016; revision T025, T026, T042 (`AT-003`, `AT-009`, `AT-012`), T043 (program 4 is rejected) |
| SC-006 | T015–T016; revision T040–T041 |
| SC-007 | revision T027, T030, T032 (`AT-013`, `AT-015`, `AT-017`) |
| SC-008 | revision T033 (`AT-016`) |
| SC-009 | revision T034 (`AT-018`), T042 (`tests::test_delete` starts the helper), T043 (program 5 is rejected) |

## Notes

- The only production edits are T004 and T006 in `src/lib.rs`: removing the unsafe auto-trait implementations and stating the compiler-required key bounds only on the helper that spawns a background thread.
- The revision makes no production edit. T020 and T022 repeat the edits of T004 and T006 in the export and must end in the same `src/lib.rs`.
- Do not test undefined behavior at runtime.
- Do not add global `T: Send + Sync` bounds or replacement unsafe implementations.
- Mark each task complete only after its command produces the specified result.
- Eleven unit tests order their steps with sleeps and fail intermittently under CPU load; plan.md, Recorded Baseline, lists them, names a twelfth that is load-sensitive for another reason, and gives the repeat rule that `cargo test --all-targets` runs under.
- T044 is completed by the owner's ruling. No other task may tick it.
- The `.gitignore` change (plan.md, Recorded Baseline) belongs to no task of this feature.

## Execution Record (revision, 2026-12-22)

The commands of T017–T043 and T045 were run on 2026-12-22 between 20:30Z and 20:40Z, in the order
in which the tasks are listed, one at a time. Every command wrote its output to a log of its own
that begins with the time the command started. Those times are in task order, and no log was
still being written when the next command started. T044 was open at that time. The owner's
ruling, given later, is in plan.md under Complexity Tracking.

This is the third execution of these tasks on that day, and this record replaces those of the
first two. The first ran from 09:58Z to 10:10Z, when the tasks were numbered T017–T041. A review
of its logs found that its last four tasks had not run in order, one at a time, as its record
said, and that three statements of the record were wrong as worded or wider than what had been
observed: the row of the third release-review search concluded more than that search can show;
the row of the reading named the contract table as the only guarantee, although the contract and
the changelog entry also promise that the futures of the asynchronous lock forms are `Send`; and
the sensitivity checks said that a `Send + Sync` bound added to any one public operation stops
`tests/local_keys.rs` from building, which did not hold for six methods of `SearchKey`. No exit
status, count, or printed line that the record reported was found wrong. The review led to
stronger tests (37 instead of 29), to a corrected changelog entry, and to the tasks T034 and
T038, so all tasks were executed again (plan.md, Revision History, item 8). The second execution
ran from 14:55Z to 14:59Z. A review compared its record with its logs, and the corrections it
led to were to the record's text. The same review made changes to the source that no test and
no search of the release review noticed (item 9). The third round changed the tests and the
second search of the release review because of them, and added T045 (item 10). Test files
changed, so all tasks were executed once more and not only the new one. The section before the
last gives what the tests and the searches report for those changes now.

This record was written after the third execution and corrected later on the same day, after a
review of it, of the documents, and of the tests. The corrections are to its text. The last
section, "The review of the third execution", says what that review found and tried, and what
was run for it is marked as made after the execution. No task was executed again, and no test,
source, or changelog line was changed.

Before the third execution `tests/`, `Cargo.toml`, and `CHANGELOG.md` were put back to their state
before the revision, from a copy taken before the first execution. That state was never committed:
commit `cd14b15` has no `tests/`, no `trybuild`, and no `0.3.0` entry. The edit of T023 and the
first row of T040 start from it, so they cannot be repeated from the repository alone; the table of
files below gives its checksums. The step that put the files back checked the copy against those
five checksums first and compared the tree with the copy afterwards. Both checks print only when
they find a difference, and neither printed anything. The output of that step gives the checksums
of `Cargo.toml` and `CHANGELOG.md` as they then stood in the tree; no log of this execution prints
those of the three test files.

`Cargo.lock`, which git ignores, was not put back. A watcher that the executor started before
the restore and stopped after the last command noted every change in the content of `Cargo.lock`
and of `Cargo.toml` in the working tree, looking about ten times a second. `Cargo.lock` has the
same checksum before and after the third execution, and it lists none of the packages that only
`trybuild` needs, but it did not stay untouched in between. A language server was running in the
working tree, and its checks go to the tree's own `target/`. `Cargo.toml` was put back to its
state before the revision at 20:30:04Z. At 20:30:24Z `Cargo.lock` listed the `trybuild`
packages. No command of this record had written it, and files were written to the tree's own
`target/` at 20:30:25Z. The copy of `Cargo.lock` in the replay export had been made before
that, at the start of T017, and lists none of those packages. At 20:33:16Z, in the second in
which T023 took `trybuild` out of `Cargo.toml` and started its first cargo command, `Cargo.lock`
had its earlier content again. A listing of the files under the tree's own `target/`, made after
the execution, gives the last write of each. It shows three more bursts of writes: from
20:33:20Z to 20:33:21Z, at 20:33:51Z, and from 20:33:58Z to 20:33:59Z. No command of this
record compiled one of the `trybuild` packages, and none used the tree's own `target/`.

**Toolchains.** rustc 1.97.1 (8bab26f4f 2026-07-14) with cargo 1.97.1 (c980f4866 2026-06-30), except
where a command names a toolchain: `+1.88.0` is rustc 1.88.0 (6b00bc388 2025-06-23), and
`+nightly-2026-10-29` is rustc 1.101.0-nightly (92ffebece 2026-10-28).

**How the commands were run.** A script ran them one after the other, with `--offline` wherever
cargo takes it. It was started six times, once for each of six parts: T017–T022; T023–T034, T045,
and T035–T039; T040; T041; T042; and T043. It was written to stop at the first command whose
result was not the expected one, and it did not stop; the file copies it made were not checked in
that way. Every cargo command also had its build directory redirected outside the repository
through `CARGO_TARGET_DIR` and was limited to eight build jobs through `CARGO_BUILD_JOBS`; neither
changes what is compiled or tested. "export" is the replay export of commit `cd14b15`, "tree" is
the working tree, and "reference" and "corrected" are the two scratch copies of T043.

The commands are shown as run, with two kinds of exception. A row whose Exit cell is empty is an
edit, a file operation, or a reading; the script logged each edit and each file operation with its
time and a description, without an exit status. The two `cmp` rows say what was compared and do
not give the command line: T022 ran `cmp` in the export on `src/lib.rs` and the tree's
`src/lib.rs`, and T040 ran it on two files written with `sed -n '/^## 0\.2\.0$/,$p'`, one from the
output of `git show cd14b15:CHANGELOG.md` and one from the tree's `CHANGELOG.md`. Writing those two
files left no log.

The reading of T041 is not a command. It left a note of its own, and what this paragraph says
about it is the executor's account. The fourth part ended at 20:34:11Z with the three commands that
print the helper's `impl` block, the installed changelog entry, and three sections of the
contract: its Public Contract, its Invariants, and its Compatibility Contract. From 20:37:00Z to
20:37:30Z the executor read the output of the eight commands of T041 and compared the entry with
those sections statement by statement. The note names the eight logs by their checksums. The
comparison is given as a table under "The comparison of T041". The fifth part started at
20:37:41Z. The entry was not changed after the reading. The contract was: the review of this
execution led to corrections under "What the Contract Tests Do Not Do" and in its Review
Contract. The three sections that were compared are as they were read. The executor had read
the output of the same three commands once before the execution, in the logs of a rehearsal of
the script on a scratch copy of the tree. Apart from their first line, which gives the time,
those logs and the logs of T041 are the same.

**Where the test code came from.** The test code of T018–T039 and T045 had been written and
reviewed before this execution (plan.md, Revision History, items 7, 8, and 10). Each task added
its own part of those files: its tests, the fixtures and helpers they need, and, where that part
needs them, imports or lines of the header comment above the parts of earlier tasks. The file a
task ran against is the final file without the parts of the later tasks, so its line numbers can
be lower than those of the final file: the assertions that failed at `tests/auto_traits.rs:275:5`
(T019) and `:285:5` (T021) stand at lines 276 and 286 of the final file, because T027 adds the
import `use std::fmt::Debug;` above them. T045 puts its part above the part of T034, which stays
the last of `tests/thread_safe.rs`. The changelog entry of T040 had likewise been written and
reviewed before the second execution and was installed unchanged.

**Files.** SHA-256 of the files the results belong to, and of the state before the revision:

| File | State | SHA-256 |
|------|-------|---------|
| `src/lib.rs` | commit `cd14b15`: export before T020, reference | `1bf27309a08a874a6398c27c2ad2e521adb9baaae1fe9a9520a13e487dd564c6` |
| `src/lib.rs` | export after T020: the manual `Send` implementation removed, `Send` added to the helper's bound | `554296b61e172446919b23033f52edd22e5f1ac3c82773a66e89d464cd431647` |
| `src/lib.rs` | export after T022, tree, corrected | `e8f9c98f44e7d9722cc7d985b8835bbccdac2d98e6c2f7544c88ceaef89b336c` |
| `tests/auto_traits.rs` | tree after T038 | `1e95bc3ea83917cfe45d15f9c0ecd1f4ec9cb336ccd5a9afb494271e08e09355` |
| `tests/thread_safe.rs` | tree after T045 | `968e14010a1d4103166b0056a9376289e840d2355ab80b0b4357e42422c4d722` |
| `tests/common/mod.rs` | tree after T029 | `3569218ee26037016355e10ef375bf340374f2234b817105839975942857c411` |
| `tests/borrowed_keys.rs` | tree after T033 | `1891ca4d6ba2c078034b47e1a6232c7a2df6d4b2e8d7c6d53aed0792acd2a20c` |
| `tests/local_keys.rs` | tree after T039 | `6b688cc97688a84918c7db541627b22042620e2cdd26c626b69a17344e8aa618` |
| `Cargo.toml` | tree after T023 | `dbdb772683a02120db7647655d8ae93ad97feefff6a180235eaa6ff824c41ef9` |
| `CHANGELOG.md` | tree after T040, and after T040 of the second execution | `e73f8d035efcf73607d4b549a21f21eb113541f1fcf24a61fcac4f469a8aab4d` |
| `specs/001-fix-send-sync/contracts/rejected_programs.rs` | as compiled by T043 | `8b4b4cce8adeb7bccf76fb3e0b51b1a9948f07fc1cf31a84ffeaf52446d7c65b` |
| `Cargo.toml` | before the revision, as put back before T017 | `3735462ee3048f0b2e20ac5cd4c81cebe9187e08f4a45e177bd71f857d975426` |
| `CHANGELOG.md` | before the revision, as put back before T017 | `142d7a40e711e08f6a15aabbdf8b0aa63431231ca14b20c4973e76b2b9c0b326` |
| `tests/auto_traits.rs` | before the revision, as put back before T017 | `d375d1b038d1ed987685441a3832d7abcac67941148a6ce655e4428747cb3c44` |
| `tests/thread_safe.rs` | before the revision, as put back before T017 | `cab7872b437e0cafada828ec41af3d0b0f2c0b725b75c7c69b29a715ff6b69ed` |
| `tests/local_keys.rs` | before the revision, as put back before T017 | `496001d377352df52d20da692a28de686fd8f76f36d5a7c16d83748501d5d838` |

Before the revision `tests/` held those three files and the directory `ui/` with 8 files, which T023
deletes.

### Setup and both tracer bullets (export)

| Task | Command or edit | Exit | Observed |
|------|-----------------|------|----------|
| T017 | `git archive --format=tar cd14b15`, unpacked into an empty directory; the tree's `Cargo.lock` copied in |  | The export holds `Cargo.toml`, `CHANGELOG.md`, `.gitignore`, `src/`, `benches/`, and 2 files under `.specify/`. `src/lib.rs` has the first checksum above. |
| T017 | `rg -n 'unsafe impl.*RangeLock' src/lib.rs` | 0 | Two lines: `58:unsafe impl<T> Send for RangeLock<T> where` and `63:unsafe impl<T> Sync for RangeLock<T> where`. |
| T017 | `ls tests` | 2 | No such directory. |
| T017 | `cargo test --offline --all-targets --no-fail-fast` | 0 | Run 1 of 1. Unit tests: 23 passed, 0 failed. The benchmark target ran in test mode and reported success for each of its 14 cases. This is the baseline of plan.md. |
| T017 | `cargo fmt --all -- --check` | 1 | 14 differences: 9 in `src/lib.rs` and 5 in `benches/lock_benchmark.rs`. Kept for the comparison of T042. |
| T017 | `cargo clippy --offline --all-targets --all-features` | 0 | One warning: "importing legacy numeric constants" at `src/key/mod.rs:2:23`. Kept for the comparison of T042. |
| T018 | `cargo test --offline --test auto_traits` | 0 | 5 passed, 0 failed: the five tests of the probe and of the fixtures, against the unmodified source. No warning. |
| T019 RED | `cargo test --offline --test auto_traits range_lock_rejects_non_send_key_transfer` | 101 | The target built and the test ran: `test range_lock_rejects_non_send_key_transfer ... FAILED`, panicked at `tests/auto_traits.rs:275:5` with "RangeLock<LocalOnlyKey> is Send although LocalOnlyKey is not". 0 passed, 1 failed, 5 filtered out. |
| T020 | Edit: removed the `unsafe impl<T> Send for RangeLock<T>` block and nothing else |  | The safety comment and the manual `Sync` implementation remain. |
| T020 | `cargo check --offline` | 101 | One error: ``error[E0277]: `T` cannot be sent between threads safely`` at `src/lib.rs:446:28`, the `std::thread::spawn` call in `start_delete_expired_keys_async`. |
| T020 | Edit: added `Send` to the bounds of the helper's `impl` block |  |  |
| T020 GREEN | `cargo test --offline --test auto_traits range_lock_rejects_non_send_key_transfer` | 0 | 1 passed, 0 failed, 5 filtered out. |
| T020 | `cargo test --offline --all-targets --no-fail-fast` | 0 | Run 1 of 1. Unit tests: 23 passed, 0 failed. `auto_traits` 6 passed. The benchmark target ran in test mode and reported success for each of its 14 cases. |
| T021 RED | `cargo test --offline --test auto_traits range_lock_rejects_non_sync_key_sharing` | 101 | The target built and the test ran: `test range_lock_rejects_non_sync_key_sharing ... FAILED`, panicked at `tests/auto_traits.rs:285:5` with "RangeLock<SendOnlyKey> is Sync although SendOnlyKey is not". 0 passed, 1 failed, 6 filtered out. |
| T021 | `cargo test --offline --test auto_traits` | 101 | 6 passed, 1 failed. The failure is the new test; `range_lock_rejects_non_send_key_transfer ... ok`. |
| T022 | Edit: removed the `unsafe impl<T> Sync for RangeLock<T>` block and the safety comment above it |  |  |
| T022 | `cargo check --offline` | 101 | One error: ``error[E0277]: `T` cannot be shared between threads safely`` at `src/lib.rs:436:28`, the same `std::thread::spawn` call, with the helper's bound still `Send` alone. |
| T022 | Edit: extended the helper's bound to `Send + Sync`, header on three lines |  |  |
| T022 GREEN | `cargo test --offline --test auto_traits range_lock_rejects_non_sync_key_sharing` | 0 | 1 passed, 0 failed, 6 filtered out. |
| T022 | `cargo test --offline --test auto_traits` | 0 | 7 passed, 0 failed. |
| T022 | `cargo test --offline --all-targets --no-fail-fast` | 0 | Run 1 of 1. Unit tests: 23 passed, 0 failed. `auto_traits` 7 passed. The benchmark target ran in test mode and reported success for each of its 14 cases. |
| T022 | `cmp` of the export's `src/lib.rs` with the tree's `src/lib.rs` | 0 | Byte-identical (third checksum above). |
| T022 | `rg -n 'unsafe impl.*RangeLock' src/lib.rs` | 1 | Prints nothing. |

### Installation and characterizations (tree)

Each characterization passed on arrival, and none required a production edit. No command of this
table printed a warning.

| Task | Command or edit | Exit | Observed |
|------|-----------------|------|----------|
| T023 | Edit: `tests/auto_traits.rs` replaced by the export's file; directory `tests/ui/` (8 files) deleted; `trybuild = "1.0"` removed from `Cargo.toml` |  |  |
| T023 | `cargo test --offline --test auto_traits` | 0 | 7 passed, 0 failed. |
| T023 | `rg -n 'trybuild\|tests/ui' Cargo.toml src tests benches` | 1 | Prints nothing. |
| T024 | `cargo test --offline --test auto_traits state_ignored_by_key_ordering_still_limits_the_lock` | 0 | 1 passed, 7 filtered out. |
| T024 | `cargo test --offline --test auto_traits` | 0 | 8 passed. |
| T025 | `cargo test --offline --test auto_traits thread_safe_key_retains_send_and_sync` | 0 | 1 passed, 8 filtered out. |
| T025 | `cargo test --offline --test auto_traits` | 0 | 9 passed. |
| T026 | `cargo test --offline --test auto_traits generic_caller_must_state_send_and_sync_bounds` | 0 | 1 passed, 9 filtered out. |
| T026 | `cargo test --offline --test auto_traits` | 0 | 10 passed. |
| T027 | `cargo test --offline --test auto_traits future_is_send` | 0 | 4 passed, 10 filtered out. |
| T027 | `cargo test --offline --test auto_traits` | 0 | 14 passed. |
| T028 | `cargo test --offline --test thread_safe` | 0 | 5 passed. |
| T029 | `cargo test --offline --test thread_safe async_holds` | 0 | 2 passed, 5 filtered out. |
| T029 | `cargo test --offline --test thread_safe` | 0 | 7 passed. |
| T030 | `cargo test --offline --test thread_safe future_using_both_async_forms` | 0 | 1 passed, 7 filtered out. |
| T030 | `cargo test --offline --test thread_safe` | 0 | 8 passed. |
| T031 | `cargo test --offline --test thread_safe char_keyed_lock` | 0 | 1 passed, 8 filtered out. |
| T031 | `cargo test --offline --test thread_safe` | 0 | 9 passed. |
| T032 | `cargo test --offline --test borrowed_keys` | 0 | 2 passed. |
| T033 | `cargo test --offline --test borrowed_keys` | 0 | 4 passed. |
| T034 | `cargo test --offline --test thread_safe background_helper` | 0 | 1 passed, 9 filtered out. |
| T034 | `cargo test --offline --test thread_safe` | 0 | 10 passed. |
| T045 | `cargo test --offline --test thread_safe every_lock_form` | 0 | 3 passed, 10 filtered out. |
| T045 | `cargo test --offline --test thread_safe` | 0 | 13 passed. |
| T035 | `cargo test --offline --test auto_traits send_only_key_retains_send` | 0 | 1 passed, 14 filtered out. |
| T035 | `cargo test --offline --test auto_traits` | 0 | 15 passed. |
| T036 | `cargo test --offline --test auto_traits sync_only_key_does_not_make_lock_sync` | 0 | 1 passed, 15 filtered out. |
| T036 | `cargo test --offline --test auto_traits` | 0 | 16 passed. |
| T037 | `cargo test --offline --test auto_traits local_only_key_makes_lock_neither_send_nor_sync` | 0 | 1 passed, 16 filtered out. |
| T037 | `cargo test --offline --test auto_traits` | 0 | 17 passed. |
| T038 | `cargo test --offline --test auto_traits search_key_has_the_capabilities_of_its_key` | 0 | 1 passed, 17 filtered out. |
| T038 | `cargo test --offline --test auto_traits` | 0 | 18 passed. |
| T039 | `cargo test --offline --test local_keys` | 0 | 5 passed. |

### Release review and final verification (tree)

| Task | Command or edit | Exit | Observed |
|------|-----------------|------|----------|
| T040 | `rg -n 'stored key' CHANGELOG.md`, before the edit | 0 | Line 6, the sentence to remove. |
| T040 | Edit: the `0.3.0` entry of `CHANGELOG.md` replaced |  |  |
| T040 | `rg -n 'stored key\|key graph' CHANGELOG.md` | 1 | Prints nothing. |
| T040 | `rg -n 'exactly when\|^  Migration: \|scoped threads\|multi-thread executor' CHANGELOG.md` | 0 | Lines 9 and 10 (both conditions as "exactly when"), 27 and 31 (the migrations of the generic case and of the helper), 38 (borrowed keys and scoped threads), and 44 (a task handed to a multi-thread executor). |
| T040 | `cmp` of everything from `## 0.2.0` on with the same part of `CHANGELOG.md` in commit `cd14b15` | 0 | Byte-identical. |
| T041 | `rg -n -U --sort path 'unsafe\s+impl' --glob '*.rs' .` | 0 | Exactly four lines: `src/id_thread_locals.rs:16` and `:17` (`IdThreadLocals`), `src/named_thread_locals.rs:14` and `:15` (`FixedNamedThreadLocals`). |
| T041 | `rg -n --sort path '\bunsafe\b' --glob '*.rs' .` | 0 | Exactly the twelve lines that quickstart.md lists, line numbers included: the four of the first search, and `src/named_thread_locals.rs:27`, `:59`, `:68`, `:71`, `:72`, `:83`, `:99`, and `:114`. None in `src/lib.rs` or `src/key/mod.rs`, and none outside `src/`. |
| T041 | `rg -n 'RangeLock.*(Send\|Sync)\|(Send\|Sync).*RangeLock' CHANGELOG.md src` | 0 | Four lines, all in `CHANGELOG.md`: line 5 (the manual implementations are gone), lines 9 and 10 (the two conditions, each as "exactly when"), and line 16 (code that needs a `Send` lock over a key type that is not `Send` stops compiling). No line of `src/` matches. None of the four goes beyond the contract. |
| T041 | `rg -n -i '(//\|/\*\|^\s*\*).*(thread.?safe\|across thread\|between threads\|share across\|shared between\|\bsend\b\|\bsync\b)' src` | 0 | Seven lines, read one by one. `src/named_thread_locals.rs:10` is the reason given for the two implementations on `FixedNamedThreadLocals` that the first search lists. The six in `src/lib.rs` (lines 20, 25, 32, 83, 239, and 268) use "sync" for the lock forms that are not asynchronous. No comment says that `RangeLock` is `Send`, `Sync`, or safe to use from several threads. |
| T041 | `sed -n '429,432p' src/lib.rs` | 0 | Prints the header of the `impl` block of `start_delete_expired_keys_async`, `src/lib.rs:429`–`431`, and the first line of the function: the block requires `T: … + Send + Sync + 'static`. |
| T041 | `sed -n '429,442p' src/lib.rs` | 0 | Prints that `impl` block, `src/lib.rs:429`–`442`. |
| T041 | `sed -n '/^## 0\.3\.0$/,/^## 0\.2\.0$/p' CHANGELOG.md` | 0 | Prints the `0.3.0` entry, `CHANGELOG.md:3`–`50`, and the heading after it. |
| T041 | `sed -n '/^## Public Contract$/,/^## Contract Tests$/p;/^## Compatibility Contract$/,/^## Review Contract$/p' specs/001-fix-send-sync/contracts/auto-trait-contract.md` | 0 | Prints the contract's Public Contract and Invariants (47 lines) and its Compatibility Contract (27 lines), each with the heading after it. |
| T041 | Read: the output of the eight commands of T041 above |  | The block holds the helper and nothing else. The entry gives the two conditions of the table, what stops compiling with what to do in each case, and what compiles for the first time. Compared with the contract statement by statement, none of its statements goes beyond the contract table, the invariants, and the Compatibility Contract, when the table is read with the paragraph above it and the two points below it, which belong to the Public Contract as the table does. One statement of the entry needs them: that a task can be handed to a multi-thread executor (line 44). The contract speaks of such an executor only in the first of the two points and in the sentence that introduces them. When these were read and compared is said above, under "How the commands were run". |
| T042 | `cargo test --offline --test auto_traits` | 0 | 18 passed, 0 failed. |
| T042 | `cargo test --offline --test thread_safe` | 0 | 13 passed, 0 failed. |
| T042 | `cargo test --offline --test local_keys` | 0 | 5 passed, 0 failed. |
| T042 | `cargo test --offline --test borrowed_keys` | 0 | 4 passed, 0 failed. |
| T042 | `cargo test --offline --all-targets --no-fail-fast` | 0 | Run 1 of 1. Unit tests: 23 passed, 0 failed. `auto_traits` 18, `borrowed_keys` 4, `local_keys` 5, `thread_safe` 13 passed. The benchmark target ran in test mode and reported success for each of its 14 cases. |
| T042 | `cargo fmt --all -- --check` | 1 | 14 differences: 9 in `src/lib.rs` and 5 in `benches/lock_benchmark.rs`, none under `tests/`. Their content is identical to the 14 differences of T017; only the line numbers below the removed implementations differ. |
| T042 | `cargo clippy --offline --all-targets --all-features` | 0 | One warning, the one of T017: "importing legacy numeric constants" at `src/key/mod.rs:2:23`. None in `tests/`. |
| T042 | `rg -n -U --sort path 'unsafe\s+impl' --glob '*.rs' .` | 0 | The same four lines as in T041. |
| T042 | `rg -n --sort path '\bunsafe\b' --glob '*.rs' .` | 0 | The same twelve lines as in T041. |
| T042 | `cargo +1.88.0 test --offline --test auto_traits`, and the same for `thread_safe`, `local_keys`, `borrowed_keys` | 0 | 18, 13, 5, and 4 passed. No warning. |
| T042 | `cargo +nightly-2026-10-29 test --offline --test auto_traits`, and the same for `thread_safe`, `local_keys`, `borrowed_keys` | 0 | 18, 13, 5, and 4 passed. Each of the four runs prints one compiler warning, at `src/key/mod.rs:2:23`: this nightly reports the legacy `usize` import of the baseline as a deprecated module. None in `tests/`. |

### The comparison of T041

The `0.3.0` entry of `CHANGELOG.md` against `contracts/auto-trait-contract.md`, as compared in
the reading of T041. "Compatibility" is the Compatibility Contract, and its points are counted
from the top.

| Entry, lines | What the entry says | Where the contract says it |
|--------------|---------------------|----------------------------|
| 5–7 | The manual `Send` and `Sync` implementations are gone. They applied to every `'static` key type. The compiler derives both from the key type. | Invariant 3; Compatibility, points 2 and 6 |
| 9–10 | `Send` exactly when `T` is `Send`; `Sync` exactly when `T` is both `Send` and `Sync`. | Public Contract, first paragraph and table |
| 11–12 | Thread-safe keys keep their cross-thread behavior and the signatures of the locking operations. | Invariants 4 and 6; Compatibility, point 1 |
| 16–21 | Code that needs the lock to be `Send` or `Sync` over a key type that does not allow it stops compiling: a move, a share, a `static`, another API that asks for the capability. The lock stays usable on one thread, and a key that is `Send` only still lets it move by value. | The table; Public Contract, the two points on a missing capability; Compatibility, points 3, 4, and 7 |
| 22–28 | Generic code that moves or shares the lock has to ask for `T: Send` or `T: Send + Sync`, even when it is used only with thread-safe keys. | Compatibility, points 2 and 7 |
| 29–32 | The helper requires a `Send + Sync` key type. Other key types have no expiry sweep and remove keys with the two delete operations. | Invariant 7; Compatibility, point 5 |
| 34–35 | The two conditions are the only ones left, and a key type that borrows data can meet them. | Public Contract, first paragraph; Invariant 8; Compatibility, point 6 |
| 37–40 | A lock keyed by borrowed data can be moved into scoped threads, shared with them, and passed to any API that asks for `Send` or `Sync` without `'static`. Generic code needs no `T: 'static` for that. | Compatibility, points 6 and 2 |
| 41–48 | A future that uses a lock whose key type carries a lifetime can cross threads under the two conditions: on a scoped thread over borrowed keys, and as a task handed to another thread or to a multi-thread executor over `&'static str` keys. It also says which such tasks the compiler rejected before. | Compatibility, point 6; Public Contract, first point on a missing capability |
| 48–50 | A future that awaits one of the two asynchronous forms needs a `Send + Sync` key type and a callback and callback's future that are `Send`. | Invariant 9 |

Two kinds of words in the entry state no guarantee and have no row of their own: the compiler
messages it names (lines 24–26 and 47–48), and the `static` of line 19, which is one more place
where the language asks for `Sync`. The advice on what to do (lines 19–20, 27–28, and 31–32)
states no guarantee either. Compatibility, points 5 and 7, cover it, and the row for lines 29–32
gives what lines 31–32 advise.

### Programs outside the suite (scratch copies)

| Task | Command or edit | Exit | Observed |
|------|-----------------|------|----------|
| T043 | Reference: `git archive --format=tar cd14b15`, unpacked into an empty directory. Corrected: the tree's `Cargo.toml`, `src/`, and `benches/`. The tree's `Cargo.lock` and `contracts/rejected_programs.rs` (as `tests/rejected_programs.rs`) copied into both |  | `src/lib.rs` has the first checksum above in the reference and the third in the corrected copy. |
| T043 | Reference: `cargo test --offline --no-run --test rejected_programs` | 0 | The target builds without a warning: before the correction all five programs were accepted. |
| T043 | Corrected: `cargo test --offline --no-run --test rejected_programs` | 101 | The target does not build. Six errors, all `E0277`: line 50 (program 1: `Rc<u8>` cannot be sent between threads), line 58 (program 2: `Cell<u8>` cannot be shared), line 67 (program 3: the guard that marks the key cannot be sent), line 73 twice (the generic function of program 4: `K` cannot be sent, `K` cannot be shared), and line 86 (program 5: `Cell<u8>` cannot be shared). Each of the five programs has at least one. |
| T043 | Reference, after copying in the tree's `tests/borrowed_keys.rs` and `tests/common/mod.rs`: `cargo test --offline --no-run --test borrowed_keys` | 101 | The target does not build. Six errors: `E0597` at lines 26, 79, and 151 (``` `text` does not live long enough ```), "implementation of `Ord` is not general enough" at lines 158 and 191, and "implementation of `Send` is not general enough" at line 191. Each of the four tests has at least one. |

### Regression runs

`cargo test --offline --all-targets --no-fail-fast` ran 4 times in the four tasks that call for it.
Every run passed at its first attempt, so the repeat rule of plan.md was not used.
The machine has 22 CPUs and was shared with other work during the execution; the table gives the
one-minute load average at the start of each run.

| Task | Run | Exit | Load average at start | Failed tests |
|------|-----|------|-----------------------|--------------|
| T017 | 1 of 1 | 0 | 26.31 | none |
| T020 | 1 of 1 | 0 | 30.80 | none |
| T022 | 1 of 1 | 0 | 33.86 | none |
| T042 | 1 of 1 | 0 | 10.14 | none |

### Sensitivity checks outside the tasks

The test files with the checksums above were also run against changed sources, in scratch copies of
the crate. These runs belong to no task. They were made on 2026-12-22 between 20:20Z and
20:53Z, on the test files of the third round. The runs of the 250 single changes began at
20:20Z, and many of them started before the third execution had installed those files in the
tree; the copies held files with the same checksums. Two compilations that were made earlier
are marked as such. The copies and the changed sources are not in the repository; each group is
described so that a reader can make such a change again.

**The three source states.** The results are the same with rustc 1.97.1, 1.88.0, and
`nightly-2026-10-29`:

| Source | `auto_traits` | `thread_safe` | `local_keys` | `borrowed_keys` |
|--------|---------------|---------------|--------------|-----------------|
| commit `cd14b15` | 11 passed, 7 failed | 13 passed | 5 passed | does not build |
| after T020: the manual `Send` implementation removed, `Send` added to the helper's bound | 12 passed, 6 failed | 13 passed | 5 passed | does not build |
| corrected | 18 passed | 13 passed | 5 passed | 4 passed |

Every failure in `auto_traits` is an assertion. That target, `thread_safe`, and `local_keys` build
in all three states; `borrowed_keys` builds only against the corrected source. The seven tests
that fail against `cd14b15` are those of `AT-001`, `AT-002`, `AT-004`, `AT-005`, `AT-010`,
`AT-011`, and `AT-012`. After T020 the test of `AT-001` passes and the other six still fail. The
four tests of `AT-013` pass in all three states.

The five programs of `contracts/rejected_programs.rs`, which T043 compiles against the first and
the last of these states, were compiled against the middle one after the second execution, with the
command of T043 and rustc 1.97.1; the file has not changed since. The target does not build. There
are two errors, both `E0277`: at line 50 (program 1: `Rc<u8>` cannot be sent between threads) and
at line 73 (the generic function of program 4: `K` cannot be sent). Programs 2, 3, and 5 are
accepted in that state.

**Single changes to the corrected source.** 250 changes to `src/lib.rs` or `src/key/mod.rs`, each
applied alone, with rustc 1.97.1. A change is caught when a test of the four targets fails or one
of the targets no longer builds.

| What the change touches | Changes | Crate no longer builds | Caught | All 40 tests pass |
|-------------------------|---------|------------------------|--------|-------------------|
| The capabilities of the lock and of the key wrapper: manual implementations with other bounds, marker fields, wrappers around a field | 32 | 8 | 17 | 7 |
| What the futures of the asynchronous lock forms keep across an `await` | 35 | 0 | 34 | 1 |
| A bound added to the lock type, to the `HasMax` trait, to a constructor, an operation, a lock form, a key method or trait implementation, or a callback | 68 | 5 | 63 | 0 |
| The background helper and its bound | 7 | 0 | 4 | 3 |
| What a lock form or an operation does when it runs: a callback not run or run twice, a key not kept or not released, other keys listed or deleted | 76 | 0 | 71 | 5 |
| A call that never returns or that blocks its thread | 19 | 0 | 17 | 2 |
| Rewrites meant to change no behaviour | 13 | 0 | 1 | 12 |
| Total | 250 | 13 | 207 | 30 |

The one rewrite that is caught drops a guard by hand before an `await` instead of at the end of a
block. That takes `Send` from both futures, and all four tests of `AT-013` fail.

The 30 changes that all 40 tests accept:

- *13 change nothing that the contract states.* 9 are rewrites of the last row: the claims kept in
  another container or behind an `Arc`, the tree boxed, the callback's future boxed before it is
  awaited, private functions split off or merged, and the like. Three are marker fields that leave
  the contract table as it is, and one writes the helper's bound as `Arc<RangeLock<T>>: Send`.
- *6 need `unsafe`*, and each makes the second `unsafe` search of T041 and T042 print more than
  its twelve lines; five of them also make the first print more than its four: manual
  implementations with exactly the bounds of the contract
  table (in three layouts of their headers), a private wrapper of the claims declared `Send` and
  `Sync` for every key type, a wrapper declared `Send` that carries the callback of the one-key
  asynchronous form, so that its future is `Send` although the callback is not, and a helper
  without its bound that hands the lock to its thread as a raw pointer cast to an integer.
- *4 fail a unit test of the crate* in each of three runs, where the unchanged source passed three
  of three: a helper that does nothing (`tests::test_delete`); `with_locked_recursive` without its
  claim (`tests::with_locked_recursive_and_nonrecursive`); claims that overlap only when equal (the
  same test and `two_key_exclusion_tests::a_recursive_key_under_another_is_not_admitted`); and the
  two-key synchronous form keeping the tree's read guard while its callback runs
  (`two_key_exclusion_tests::disjoint_ranges_still_run_concurrently`).
- *7 are noticed by no test and by neither search.* Each asynchronous lock form taking its claim
  when it is called instead of when it is first polled, and blocking the caller meanwhile (two
  changes); the two-key synchronous form claiming its second key although the first covers it,
  after which a call with such keys never returns; the one-key asynchronous form deleting the node
  of its own key when it is done; and three changes that had been written as rewrites of the last
  row. The first makes the one-key asynchronous form call its callback before it has taken its
  claim, so that what a callback does when it is called, as opposed to when its future is polled,
  runs without the key held. Every callback that the tests give an asynchronous form is an `async`
  closure or an `async fn`, which does nothing when it is called, so the keys that the tests see
  held from inside a callback are seen from inside such a future. The second declares that form as
  a function that returns an `async` block and requires the callback to live as long as the borrow
  of the lock. The third names the type parameter of the callback in both asynchronous forms. Calls
  as the tests write them compile unchanged; a call can then also give that parameter explicitly,
  which the unchanged source rejects with `E0107` (compiled after the second execution). None of
  the seven concerns `Send` or `Sync`. Four of them change a signature, which Invariant 4 of the
  contract excludes: the last two, and the two that claim when called, which declare their forms as
  the second does. Of the behaviour at run time, which five of the seven alter, the contract says
  that it stays as it was (Invariants 5 and 6). No test of this feature and no unit test pins what
  any of the seven changes. No test, here or among the unit tests, runs a two-key form with one key
  inside the range of the other; the compile-time check of `AT-006` writes such a call for each
  two-key form and runs none.

The two searches and the unit tests, three runs each, were run for all 30, at a one-minute load
average of 23 to 37. For every change outside the second and third points, both searches printed
what they print for the unchanged source. Besides the four changes of the third point, 8 unit runs
of seven changes failed, each only in tests of plan.md's load-sensitive list and no change in all
three runs: the claims kept in another container (1 of 3), the claims behind an `Arc` (1 of 3), the
callback's future boxed before it is awaited (1 of 3), `locked` asking the nodes before the claims
(1 of 3), the callback called before the claim is taken (1 of 3), the one-key asynchronous form
written as a function that returns an `async` block (2 of 3), the one-key asynchronous form that
deletes the node of its key (1 of 3). The three runs were repeated twice for these seven and for
the unchanged source. At a load of 38 to 42, six of the 24 runs failed, one of them a run of the
unchanged source. At a load of 13, one run failed, of the one-key asynchronous form that deletes
the node of its key. Every one of these failures was again in a test of that list, and no unit test
calls an asynchronous lock form. The seven are not counted as noticed.

**Stability.** Each of the four test executables was run 480 times, eight runs at a time and all
four executables together, while the one-minute load average of the 22-CPU machine was between
18 and 21. No run failed. The slowest run of a whole executable took 0.24 s.

### The review of the second execution, and the tests and searches now

The second execution was reviewed after its record had been written (plan.md, Revision History,
item 9). The reviewer made 32 single changes of its own to copies of the corrected source, each
applied alone, with rustc 1.97.1. Unlike the 250 changes above, some of them are in the two
private modules. With the tests and the searches as they were then, the four targets caught
five of the 32, the crate's unit tests alone noticed five more, and 22 passed all 37 tests and,
in three runs of three, the unit tests, while no search of T041 printed a line more. Those are
the reviewer's results, and no second reviewer checked all of them. The third round changed the
tests and the second search because of the 22 (plan.md, Revision History, item 10).

**The 32 changes again.** Between 20:42Z and 20:46Z the executor applied each of the 32
changes alone to a copy of the corrected source with the test files of the table above, with
rustc 1.97.1, ran the four targets, and made both `unsafe` searches of T041 in the copy. These
runs belong to no task.

| Kind of change | Changes | With the tests and searches of the second execution | Now |
|----------------|---------|------------------------------------------------------|-----|
| `unsafe` code added to a private module: manual `Send` and `Sync` implementations for `RangeLock` with exactly the bounds of the contract table, written through a macro in one change and with a comment between `unsafe` and `impl` in another; and three changes that keep the callback of the one-key asynchronous form behind an address in a private holder, two of which make the future of that form `Send` although its callback is not | 5 | Not noticed | All 40 tests pass. The second search prints one or two lines more than its twelve. |
| An asynchronous form used on keys that are already in the tree, or a second time on one lock: its callback not run, its claim not released, or a second call that never returns; and a private function that both two-key forms and the one-key asynchronous form call leaving a key above locked | 7 | Not noticed | A test of `AT-020` fails. |
| The same for the synchronous forms: a callback not run when its keys exist, a key that existed kept locked, or keys above left locked; and that private function leaving the keys below locked | 5 | Noticed by the unit tests only | A test of `AT-020` fails. |
| `Unpin` asked of the callback of one lock form | 5 | Not noticed | `tests/local_keys.rs` does not build. |
| More asked of a key type: `Unpin` as a supertrait of `HasMax`, `Debug` for the constructors and methods of `SearchKey`, `Unpin` for the `Debug` implementation of `SearchKey` | 3 | Not noticed | `tests/local_keys.rs` does not build. |
| Claims not released in a case that no test produces: the two-key synchronous form when its callback panics, and the one-key asynchronous form when its future is dropped before it has completed | 2 | Not noticed | Not noticed: all 40 tests pass, and both searches print what they print for the corrected source. |
| Other changes | 5 | Caught by the four targets | Caught by the four targets. |

For the twelve changes of the second and third rows, `tests/thread_safe.rs` is the only target
that fails, and it fails only in tests of `AT-020`. For the eight of the fourth and fifth rows,
`tests/local_keys.rs` is the only target that does not build. The two changes of the sixth row
are what the contract leaves out: it places changes to what a lock form does on a panic or on
cancellation outside this feature, and "What the Contract Tests Do Not Do" says that no test
examines it.

**35 further changes.** Between 20:43Z and 20:46Z the executor made 35 more changes, each
applied alone to a copy of the corrected source with the same test files and rustc 1.97.1, and
ran `cargo check` and the four targets for each. The two searches were not made for them. The
changes: `HasMax` given `Send`, `Sync`, `Unpin`, `UnwindSafe`, or `RefUnwindSafe` as a supertrait
(5 changes), and the callback of each of the five lock forms asked for one of those five or for
`'static` (30 changes). The crate builds with each of them, and with each `tests/local_keys.rs`
does not build.

**The review before the third execution.** The test files of the third round were reviewed
before they were installed (plan.md, Revision History, item 10). One reviewer made 111 single
changes of its own to a copy of the corrected source, each applied alone, with rustc 1.97.1, and
ran the four targets as they were then. By its results, three of the changes do not let the
crate build, 80 were caught, and 28 passed every test. The tests of `AT-020` and the
compile-time check of `AT-006` were strengthened because of the 28, and one test of `AT-020` was
added.

Between 20:26Z and 20:33Z the executor applied each of the 111 changes alone to a copy of the
corrected source with the test files of the table above, with rustc 1.97.1, and ran the four
targets. These runs belong to no task. The three changes still do not let the crate build, and
each of the 80 is still caught. Of the 28, 21 now fail in tests of `AT-020` and in no other
test, two stop `tests/local_keys.rs` from building, and five still pass all 40 tests:

| Kind of change, of the 28 | Changes | Now |
|---------------------------|---------|-----|
| A lock form, or the private function that puts a key into the tree, used on a key that is already there leaves keys above or below it locked | 7 | A test of `AT-020` fails. |
| A lock form used on a key that is already in the tree together with a key above or below it does not run its callback | 6 | A test of `AT-020` fails. |
| `with_locked_recursive`, or that private function, used on a key that is already in the tree leaves the tree itself locked for reading | 2 | A test of `AT-020` fails: the watchdog ends it after 30 s. |
| The one-key asynchronous form or the two-key synchronous form removes its key and every key below it when it is done | 2 | A test of `AT-020` fails. |
| A two-key form used when exactly one of its two keys is in the tree does not run its callback or never releases one claim | 4 | A test of `AT-020` fails. |
| `Debug` asked of a key type as a supertrait of `HasMax`, or by the `Ord` implementation of `SearchKey` | 2 | `tests/local_keys.rs` does not build. |
| A two-key form takes a second claim although its two keys lie on one path, and then waits for its own first claim | 2 | Not noticed: all 40 tests pass. |
| Keys more than one level away from a form's key left locked: below, by the private function that refreshes the time stamps of the keys under a key, which both two-key forms and the one-key asynchronous form call, and above, by `with_locked_recursive` | 2 | Not noticed: all 40 tests pass. |
| The conversion of a path into a key of borrowed parts asks for a `'static` path | 1 | Not noticed: all 40 tests pass. |

The contract names the last three kinds under "What the Contract Tests Do Not Do".

**What the two `unsafe` searches do not read.** They read files named `*.rs`, within the limits
that the contract's Review Contract states, and no text that `include!` or a `#[path]` attribute
takes from a file of another name. At 20:41:19Z the executor ran
`rg -n 'include!|#\[path' --glob '*.rs' .` in the working tree. It printed nothing (exit status
1). This search belongs to no task. The checks for the three limits that the Review Contract
has from the review of this execution, a file with a NUL byte, a symbolic link, and a path in
`Cargo.toml`, are at the end of this record under "Checks made after the execution".

**What the compiler answers for the fixtures of that check.** The compile-time check of `AT-006`
relies on a key type and on callbacks that have none of the five auto traits of stable Rust. No
test asserts that. A scratch program outside the repository that defines the key type and the
value as `tests/local_keys.rs` does, and closures that own the value as the callbacks there do,
asked the compiler with a probe built like that of `tests/auto_traits.rs` and extended to `Unpin`,
`UnwindSafe`, and `RefUnwindSafe`. The answers were the same with rustc 1.97.1, 1.88.0, and
`nightly-2026-10-29`:

| Type | `Send` | `Sync` | `Unpin` | `UnwindSafe` | `RefUnwindSafe` |
|------|------|------|------|------|------|
| `NoAutoTrait`, the value that each callback owns | no | no | no | no | no |
| `BareKey`, the key type | no | no | no | no | no |
| a closure that owns a `NoAutoTrait` | no | no | no | no | no |
| an `async` closure that owns a `NoAutoTrait` | no | no | no | no | no |

### The review of the third execution

After this record had been written, four reviewers compared it with its logs, the documents with
each other and with the tests, and the tests with what the documents say of them. For each of
the four, a second reviewer then tried to refute its findings. There were 18 findings; 17 were
confirmed and one in part.

Nine concern this record. No exit status, number of tests, or printed line that it reports of a
command was found wrong, and no checksum that the reviewers could compute. Four of the state
before the revision they could not, because the copy was not among what they were given: that
of `CHANGELOG.md`, which the output of the restore step prints, and those of the three test
files, which no log prints. The last paragraph of this record has the executor's comparison of
that copy with the checksums. Two statements of the record were wrong: the sensitivity runs
began at 20:20Z and not at 20:22Z, and the listing of the tree's own `target/` shows three
bursts of writes after 20:30:25Z and not two. Six were worded more widely or less exactly than
what had been done or seen. Seven findings concern the other documents. All that was changed
in response is text: this record, plan.md, research.md, data-model.md, quickstart.md, the
wording of T039, and the contract under "What the Contract Tests Do Not Do" and in its Review
Contract.

Two findings concern comments in test files and are open, because a test file that is changed
is no longer the file these results belong to. `tests/local_keys.rs:164`–`165` says that the
other test targets pass the two keys of a two-key form in ascending order; the two-key closure
of the macro `futures_are_send_over!` in `tests/auto_traits.rs`, which is never called, passes
the same key expression twice. `tests/thread_safe.rs:318`–`319` says that moving the lock needs
`RangeLock<char>: Send` "and nothing else"; `thread::spawn` also asks for `'static`.

**Changes that the reviewers made.** Each was applied alone to a copy of the corrected source,
with rustc 1.97.1, by a reviewer. Where two reviewers are named, the second ran the change
again in a copy of its own. The executor ran none of them.

- *The helper with a weaker bound and without `unsafe`.* Two rewrites (plan.md, "Consequences of
  the two production edits"). With each, all 40 tests pass, both searches print their four and
  twelve lines, and the fifth program of `contracts/rejected_programs.rs` is accepted.
  `tests::test_delete` fails in three runs of three for the rewrite that takes the lock out of
  its `Arc` (two reviewers) and passes in three of three for the one that starts its thread for
  one key type only (one reviewer).
- *Manual implementations where neither search prints them.* `Send` and `Sync` implementations
  for `RangeLock` with the bounds of the contract table, in a file named `*.rs` that has a NUL
  byte in it, in a file named `*.rs` that is a symbolic link, and in a crate root that
  `Cargo.toml` names and that does not end in `.rs` (two reviewers each). With each, all 40
  tests pass, both searches print their four and twelve lines, and the search for `include!` and
  `#[path]` prints nothing.
- *A lock form that deletes the node of a key it was given when it is done.* For `with_locked`
  a test of `AT-016` fails. For each of the other four forms all 40 tests pass, and both
  searches print what they print for the unchanged source: the one-key asynchronous form by two
  reviewers, as among the 250 changes above, and the other three by one.
- *A range operation and the keys above its key.* With `delete_lock_recursive` also removing
  the keys above its key, all of them or the one a level above, all 40 tests pass, and so do the
  unit tests in three runs of three. With `keys_recursive` also listing the keys above its key,
  all 40 tests pass, and the unit test `tests::test_recursive_range` fails in three runs of
  three (two reviewers each). The only key above in that unit test is the root, two levels up:
  with `keys_recursive` also listing just the key one level above, the unit tests pass as well
  (one reviewer, in the check of the corrections).
- *The other changes of one reviewer.* That reviewer made 56 single changes in all. The crate
  builds with each. 27 stop a test target from building, 20 fail a test, and 9 pass all 40
  tests: the three of the point before, and six more. The six: `key_exists` answering yes when
  the key above exists; `delete_lock_recursive` removing one level only; a lock from `Default`
  that starts with a key; the two-key synchronous form removing a key that was in the tree
  before, when only one of its two was; the private function that puts a key into the tree never
  doing so; and `locked` asking only the node of its key. For the last two a unit test fails in
  three runs of three. For the other four the unit tests pass.

The contract now names the kinds of the second, third, and fourth points, and plan.md those of
the first. Of the six, the fourth is of the kind of the third point. The contract does not name
the kinds of the other five.

**The check of the corrections.** Two more reviewers then checked the corrected record and the
corrected documents against the findings, and for each a second reviewer tried to refute what
it had found. There were 19 findings; 17 were confirmed and two in part. One sentence of the
corrected record was wrong: it gave the checksums that the first reviewers could not compute as
three, and they are four. One had no log behind it, the comparison of the copy with those
checksums; it was made again at 22:02Z with a log. A paragraph of this record on what the
searches read had been left as it was, and the sentences of plan.md and of the contract on what
the contract's two lists hold said more than is the case. The other findings were on wording,
in places wider than the verdicts of the first review support, on an entry that the revision
history of plan.md lacked, and on a question that the plan had put to the owner without saying
where it stood; the plan now gives its reading as its own. All were answered in the text of
this record, of plan.md, and of the contract.

**The last check.** One more reviewer then read those answers, and a second reviewer tried to
refute what it found. There were seven findings; six were confirmed and one in part. The
reviewer rated none as a false statement of fact. Five were of sentences that said more than
the evidence or were less exact than it: two of plan.md, on whether the second list of the
contract is complete and on how many of the contract's new points come from the reviewers'
changes, and three of this record, on which limits of the Review Contract were checked after the
execution, on the findings of the check before, and on the comparison of the copy, whose log of
22:02Z names the five files and their result and not the values. That comparison was run
once more with its list kept, and the next paragraph gives that run. The other two were of a
change that this record had given to a reviewer of the wrong review, and of the words "No test"
used in two senses in one list of the contract. All were answered in the text of this record,
of plan.md, and of the contract. These last answers were not reviewed again.

**Checks made after the execution.** They belong to no task. At 21:26Z the executor ran
both `unsafe` searches of T041 in the working tree with `-a -L` added, so that a file with a NUL
byte is read to its end and symbolic links are followed. They printed the four and the twelve
lines of T041. `rg -n '\b(path|build)\s*=' Cargo.toml` printed nothing (exit status 1), and
`find . -type l -not -path './target/*' -not -path './.git/*'` printed nothing. At 22:36Z
the executor ran `sha256sum -c` in the copy of the state before the revision, on a list of the
five checksums that the table of files gives for that state. All five agree. The list is kept
with the log.
