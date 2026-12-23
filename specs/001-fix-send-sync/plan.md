# Implementation Plan: Restore Sound Thread-Safety Guarantees

**Branch**: `main` while the work was done; it was committed on a separate branch (Spec Kit feature identifier: `001-fix-send-sync`; Spec Kit created no feature branch because no branch hook is installed) | **Date**: 2026-08-12 | **Revised**: 2026-12-22 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `/specs/001-fix-send-sync/spec.md`

## Summary

Restore the conditional `Send` and `Sync` contracts of `RangeLock<T>` through two independent public
tracer bullets. An executing capability-probe test first fails by assertion because the lock claims a
capability its key lacks; the matching GREEN removes only the corresponding manual unsafe
implementation and states the bound that the compiler then requires on the background helper. After
both cycles, Rust derives the auto traits from `RangeLock`'s fields. Preserve cross-thread use for
thread-safe keys, ownership transfer for send-only keys, and local use for non-thread-safe keys.

The plan was revised on 2026-12-22, after implementation and review. The production change is as
implemented on 2026-08-18; the revision replaces the test mechanism and corrects the documents. See
[Revision History](#revision-history).

## Technical Context

**Language/Version**: Rust 2021; validated with `rustc 1.97.1` and `cargo 1.97.1`. The repository pins
no toolchain. The four integration targets are also run with Rust 1.88.0, an older stable release
on which the withdrawn diagnostics comparison failed, and with `nightly-2026-10-29`, to show that
their results do not depend on the compiler release. The toolchains each validation run used are
listed in the Execution Record of [tasks.md](tasks.md).

**Terms**: A *lock form* is what the specification calls a public locking operation. There are five:
`with_locked`, `with_locked_recursive`, `with_locked_recursive_and_nonrecursive`,
`with_locked_recursive_async`, and `with_locked_recursive_and_nonrecursive_async`. The *contract
table* is the four-row table at the top of the [contract](contracts/auto-trait-contract.md); a *key
profile* is one of its rows.

**Primary Dependencies**: Existing standard-library synchronization primitives and Tokio. No
dependency is added. A development-only `trybuild = "1.0"` dependency, added on 2026-08-18, is
withdrawn by the revision.

**Storage**: N/A; this is a type-level library contract with no persisted data

**Testing**: Cargo's built-in test runner; executing capability probes in `tests/auto_traits.rs`; public runtime
integration tests in `tests/thread_safe.rs`, `tests/local_keys.rs`, and `tests/borrowed_keys.rs`; and
the existing unit/benchmark target suite

**First Behavioral Slice**: Through the public `RangeLock<T>` type, a lock whose valid key contains
`Rc<u8>` is not `Send`, so it cannot be moved into `std::thread::spawn`

**RED Evidence**: After the test-support step (the probe, the fixture keys and callbacks, and the
five tests that check them, all passing against the unmodified source), add only `AT-001` and run
`cargo test --test auto_traits range_lock_rejects_non_send_key_transfer`. The integration-test target
must compile and execute, then fail by assertion because the lock is measured `Send` under the manual
unsafe `Send` implementation.

**Minimal GREEN**: Delete only the unconditional manual `unsafe impl<T> Send for RangeLock<T>` block
and state `T: Send` only on the `impl` block of `start_delete_expired_keys_async`, the existing
helper whose body moves an `Arc<RangeLock<T>>` into a thread it starts. Rerun the focused test. Leave
the manual `Sync` implementation untouched until the second RED is observed.

**REFACTOR Candidates**: None in production code. In the tests, the watchdog and the runtime builder
that the three runtime targets share live once, in `tests/common/mod.rs`.

**Target Platform**: Any platform supported by the Rust standard library and the crate's current
dependencies

**Project Type**: Rust library crate

**Performance Goals**: Zero runtime overhead and no change to lock acquisition behavior; capability
probes and runtime characterizations execute only in test builds

**Constraints**: Preserve public constructors and lock-operation signatures; do not execute undefined
behavior; do not add global `T: Send + Sync` bounds (the one added bound sits on the `impl` block of
the background helper alone); keep every concurrency test deterministic and bounded, including the
tests that use scoped threads; do not change runtime exclusion algorithms

**Scale/Scope**: One public generic type; one capability-probe target (18 tests); three runtime
characterization targets (22 tests) with one shared support module; two removed unsafe trait
implementations; one narrowed helper bound; release documentation

**Compatibility/Release**: Callers whose code names a thread-safe key type require no source changes.
Callers that moved or shared `RangeLock<T>` while `T` lacked the corresponding auto trait will now
fail to compile, intentionally. Code that is generic over `T` and moves or shares the lock must now
state `T: Send` (to move it) or `T: Send + Sync` (to share it), even when it is only ever used with
thread-safe keys, because the removed implementations asked only for `T: 'static`.
`start_delete_expired_keys_async` now requires `T: Send + Sync`. Uses that were rejected only
because the manual implementations applied to `'static` key types compile for the first time: a
lock keyed by borrowed data can be moved into and shared with scoped threads, or passed to any
other API that asks for `Send` or `Sync` without `'static`, and a task that uses a lock whose key
type carries a lifetime can be handed to another thread.
Because removing exposed trait implementations can break compilation, plan a `0.3.0` release from
the current `0.2.0` line. Migration options are to keep the lock local, to make the key's nested
state thread-safe, or to add the missing bound in generic code.

**Recorded Baseline**:

- `cargo test --all-targets`: passes (23 unit tests; benchmark targets successful) on an idle
  machine. Eleven unit tests order their steps with sleeps:
  `tests::test_locking_root_simultaneously`, `tests::test_locking_independent_keys_simultaneously`,
  `tests::test_locking_multilevel`, `tests::test_locking_lock_in_range_not_recursive`,
  `tests::test_locking_lock_in_range_recursive`, `tests::with_locked_recursive_and_nonrecursive`,
  `tests::test_delete`, `thread_events::tests::test_thread_overlap`,
  `thread_events::tests::test_thread_no_overlap`, `id_thread_locals::tests::simple_flow`, and
  `named_thread_locals::tests::simple_flow`. On unmodified source they fail intermittently under CPU
  load: 8 of 60 runs failed at a load average of about 45 on 22 cores, most often in
  `tests::test_locking_lock_in_range_recursive`, `tests::test_locking_independent_keys_simultaneously`,
  and `tests::test_delete`. A twelfth unit test,
  `two_key_exclusion_tests::disjoint_ranges_still_run_concurrently`, orders no steps with a sleep
  but gives a second caller 200 ms to arrive (`src/lib.rs:1181`) and asserts that it did, so it can
  fail under load as well. All of this is pre-existing and out of scope. **Repeat rule**: a
  regression run whose only failures are among these twelve tests is repeated, at most five times;
  the step's result is the first run in which every test passes; every run is recorded with the
  tests that failed in it. A failure of any other test, or no clean run within five repeats, counts
  as a regression.
- `cargo clippy --all-targets --all-features`: passes with one pre-existing warning for the legacy
  `usize` import at `src/key/mod.rs:2`. The compiler of `nightly-2026-10-29` reports the same
  import by itself, as a deprecated module, in every build.
- `cargo fmt --all -- --check`: fails on pre-existing formatting differences in
  `benches/lock_benchmark.rs` and `src/lib.rs`. Global reformatting is out of scope; touched code must
  add no new formatting differences, and every new test file must be rustfmt-clean.
- The baseline suite contains no explicit async integration test; `AT-006`, `AT-008`, `AT-013`,
  `AT-014`, `AT-015`, `AT-017`, and `AT-020` add public async characterizations without changing
  production behavior.
- The private modules `src/id_thread_locals.rs` and `src/named_thread_locals.rs` hold `unsafe` code
  that concerns other types, predates this feature, and is not touched by it: four `unsafe impl`
  lines for `Send`/`Sync`, each pair under a `SAFETY` comment, and, in the implementation of
  `FixedNamedThreadLocals`, six `unsafe` blocks and one `unsafe fn`, of which only the `Drop`
  implementation, which holds the first block, stands under a `SAFETY` comment. This feature
  examines none of these justifications, relies on none, and adds none; outside the unit tests
  no other source file uses the two modules. All of it is out of scope here. The first search of
  the release review prints the four `unsafe impl` lines. The second prints twelve lines: those
  four, the seven lines of the blocks and the function, and one comment.
- No test of this feature lets a callback panic or drops the future of an asynchronous lock form
  before it has completed, and the unit tests in `src/lib.rs` contain no `should_panic`,
  `catch_unwind`, or `panic!`. Principle III names panic recovery and cancellation as
  correctness properties. The gap predates this feature and is left to a feature of its own
  (Revision History, item 10).
- `Cargo.lock` is ignored by `.gitignore`; it is not a deliverable of this feature.
- `.gitignore` itself was changed on 2026-08-18: ten ignore patterns were added, all of them among
  those `.specify/commands/speckit.implement.md` lists for Rust projects and for every project.
  That change is not a deliverable of this feature either.

## Constitution Check

*GATE: Passed before Phase 0 research and re-evaluated after Phase 1 design in August 2026, against
constitution 1.0.0. Re-evaluated on 2026-12-22 against constitution 1.1.0 for the revision.*

- [x] **(VI, settled first — CRITICAL if violated, never waivable)** No identifier, type, error,
      cargo feature, branch name, or spec directory or title carries a consumer's name or a term in a
      consumer's sense. No key format, separator or depth limit is taken from a consumer's layout.
      No API has a contract describable only in a consumer's concepts, or parameters encoding a
      consumer's call sequence. No locking scope, ordering or timing encodes a consumer's workflow.
      Consumer names appear only as marked provenance, and tests use consumer-shaped keys only as
      opaque paths. Motivating consumer: none; this is a library-internal soundness correction.
      It is to land on `main` before any consumer pins it; on 2026-12-22 it was committed on a
      separate branch (Revision History). The feature adds no public identifier and no consumer
      name: its tests use `String`, `&str`, and `char` keys and purpose-built key types named
      after their capabilities.
- [x] Every production behavior is observable through a public interface. The integration tests
  under `tests/` use only the published `RangeLock`, `SearchKey`, and `HasMax` API.
- [x] The first tracer bullet names one test and its expected RED failure:
  `range_lock_rejects_non_send_key_transfer` fails by assertion because the lock is measured `Send`.
  The second is `range_lock_rejects_non_sync_key_sharing`, failing because the lock is measured
  `Sync`. Both tests compile and run in RED; neither stores or compares compiler output.
- [x] Work is organized as two adjacent RED → GREEN cycles, not horizontal phases. The `Send` GREEN
  does not remove `Sync`; the second production edit waits for separate RED evidence.
  Characterizations follow only after both cycles are green. This item describes how the work is
  organized and how the revision replays it. That no RED result of the implementation of 2026-08-18
  was recorded is the first part of the point under
  [Complexity Tracking](#complexity-tracking), which T044 put to the owner and on which the owner
  has ruled.
- [x] Concurrency coverage includes the relevant sync/async cases. The feature changes no locking
  algorithm, so the identical/ancestor/descendant/disjoint matrix is not re-examined (see Out of
  Scope in the contract). All five lock forms (exact, recursive, and two-key synchronous; recursive
  and two-key asynchronous) are exercised across threads with thread-safe keys, on one thread with
  local-only keys, and on keys that are already in the tree. Every runtime scenario runs under a
  watchdog with a bounded wait, the
  scoped-thread scenarios included, and no test sleeps. Two tests check the watchdog itself. The
  probes of the asynchronous forms' futures build no lock and run no lock code.
- [x] Any unsafe code or new dependency is justified: none is added. Two `unsafe impl` blocks are
  removed. The tick is for what this feature adds. The pre-existing `unsafe` code of the two
  private modules (four `unsafe impl` lines, six blocks, one `unsafe fn`) is untouched. This plan
  records it and does not justify it (Recorded Baseline). The constitution asks that `unsafe`
  blocks have a concrete justification in `plan.md`, and for those blocks that is not met here;
  they are recorded under its rule for quality failures that predate a feature. That is this
  plan's own reading of the two rules. No approval of it is recorded: it was not part of the
  point that T044 put to the owner, and the ruling does not cover it.

## TDD Execution Design

### Test support — before the first RED

Create `tests/auto_traits.rs` with the probe, the fixture keys and callbacks, and five tests that
check them (T018). These tests call no TreeLock API and pass against the unmodified source. They show
that the probe answers "no" where the standard library documents a "no", that the assertion macro
fails on a wrong expectation, and that every fixture has the profile its name says, before any
contract test relies on them.

### Cycle 1 — A non-`Send` key prevents lock transfer

1. **RED — AT-001**: Add test `range_lock_rejects_non_send_key_transfer`, which asserts that
   `RangeLock<LocalOnlyKey>` is not `Send`. Run the named focused test and record that it fails by
   assertion: the lock is measured `Send` although its key is not.
2. **GREEN**: Remove only the manual unsafe `Send` implementation and add the compiler-required
   `T: Send` bound to the `impl` block of the background-thread cleanup helper. Rerun the focused
   test. Run `cargo test --all-targets` before the next RED.

### Cycle 2 — A `Send + !Sync` key prevents shared cross-thread access

1. **RED — AT-002**: Add test `range_lock_rejects_non_sync_key_sharing`, which asserts that the lock
   of an ordered key containing `Cell<u8>` is not `Sync`. Run only the new test and record that it
   fails by assertion under the remaining unsafe `Sync` implementation. Then run the whole
   `auto_traits` target and record that the new test is its only failure, so the first contract test
   passes.
2. **GREEN**: Remove only the manual unsafe `Sync` implementation, together with the safety comment
   that described both manual implementations, and extend the background-thread cleanup helper's
   bound to `T: Send + Sync`. Rerun the focused test, then run the whole `auto_traits` target and
   `cargo test --all-targets`.

### Characterize while green

Add and execute one case at a time without changing production code:

- `AT-003`: `RangeLock<String>`, `RangeLock<&'static str>`, and `RangeLock<char>` are measured
  `Send + Sync`.
- `AT-004`: `RangeLock<SendOnlyKey>` is measured `Send` and not `Sync`.
- `AT-005`: the lock of a `Sync + !Send` key built from
  `PhantomData<RwLockReadGuard<'static, ()>>` is measured neither `Send` nor `Sync`.
- `AT-006`: an `Rc`-backed valid key completes construction (through `new` and through `Default`),
  insertion, query, deletion, and every lock form on the thread that created its lock. A deletion
  or a listing leaves alone the keys that the tests place around its key, which the contract
  names, and both two-key forms are called with a first key that sorts after the second. Two
  functions that are generic over the key type use all
  of these and the methods of `SearchKey`, the methods under what `SearchKey` itself asks of a key
  type and the rest under the ordinary key bounds. The function that uses the lock gives every
  lock form a callback that has no auto trait, and the test names it for a key type that has
  none either. Nothing of them runs, and the case is that the test target builds.
- `AT-007`: each synchronous lock form runs on a worker thread sharing an `Arc<RangeLock<String>>`;
  the callback is observed running, its keys are reported held meanwhile and free afterwards, and a
  key that nobody holds is reported free meanwhile.
- `AT-008`: the same for both asynchronous lock forms, driven by a current-thread Tokio runtime
  owned by the worker thread.
- `AT-009`: the complete existing target suite remains green.
- `AT-010`: the lock of an `Rc`-backed key is measured neither `Send` nor `Sync`, completing the
  eight cells of the contract table.
- `AT-011`: a key that is not thread-safe only through state its ordering ignores still limits its
  lock.
- `AT-012`: code that is generic over the key is measured with four sets of bounds. `K: 'static`
  alone and `K: Sync` give neither capability, `K: Send` gives a `Send` lock, and `K: Send + Sync`
  gives a lock that is `Send` and `Sync`.
- `AT-013`: for a thread-safe key and a `Send` callback, the futures of both asynchronous lock forms
  are measured `Send` when the callback's future is `Send`, whether or not that future is also
  `Sync`, and not `Send` when it is not. They are also measured `Send` in a function that is
  generic over every `Send + Sync + 'static` key type. Over a lock whose key type is not
  `Send + Sync` both are measured not `Send`. This is the executing check for a guard, or anything
  else that is not `Send`, that the lock would store in its future across the callback's `await`.
  A key tree that stays locked without such a value in the future is what the insertions of
  `AT-015` detect.
- `AT-014`: an owned `RangeLock<char>` moves to another thread, runs all five lock forms there, and
  comes back with a key that was inserted before the move.
- `AT-015`: a future that uses both asynchronous lock forms is created on one thread and driven on
  another. Its callbacks are `Send` and not `Sync`, and each inserts a key while it runs.
- `AT-016`: a lock keyed by parts of a local `String` is shared with scoped threads and moved into
  one, where a key is also looked up and keys are listed and deleted by range.
- `AT-017`: a future holding `&str` keys with both asynchronous lock forms is driven on another
  thread, for keys borrowed from a local `String` (scoped thread) and for `&'static str` keys
  (`'static` task).
- `AT-018`: a function generic over every key type that is `Send + Sync + 'static` may call the
  background helper. Nothing runs; the case is that the test target builds.
- `AT-019`: `SearchKey<K>` is measured to have exactly the capabilities of `K` for the four key
  profiles.
- `AT-020`: all five lock forms are used twice on a lock into whose tree the test has put their
  keys, twice on a lock that already has the keys above and below theirs, and on locks that have
  one of the two keys of each two-key form. Every callback runs, and all of these keys are
  reported free afterwards.

If a characterization fails, stop and add a separately named RED/GREEN pair before any additional
production edit.

### Consequences of the two production edits

These follow from the two edits and from the compiler. None has a RED/GREEN cycle of its own. The
first two restrict callers and are forced by the compiler. The last two let programs compile that
did not compile before, so they are caller-visible changes, stated as FR-012 and FR-013. Before the
fix such a program does not compile, and the constitution accepts a compile failure as RED only for
a new public API. T043 therefore records that state as an observation, not as a RED; it is the
second part of the point under [Complexity Tracking](#complexity-tracking), on which the owner has
ruled.

- **The background helper requires `T: Send + Sync`** (FR-011). Without the bound the crate does not
  build once a manual implementation is gone, because the helper moves an `Arc<RangeLock<T>>` into a
  thread it starts; both GREEN steps record this. The refusal for other keys has no executing check:
  a probe can see such a bound only while it is written on the helper's `impl` block and stops
  compiling if it moves to the function, so it would not survive an equivalent refactor. T043
  records once that a consumer program asking for the helper with a send-only key is rejected. The
  accept side is covered by `AT-018`, which shows that the helper is offered to every key type that
  is `Send + Sync + 'static`, and by the unit test `tests::test_delete`, which runs it. The helper
  as it is written hands its `Arc` to the thread it starts, and with a weaker bound that does not
  compile. A manual implementation re-added to `RangeLock`, which would let it compile again, is
  what `AT-001`, `AT-002`, and the two `unsafe` searches of the release review guard against; the
  release review also reads the helper's bound. The second of those searches looks for the word
  `unsafe` in the files named `*.rs` of the repository, within the limits that the contract
  states. A helper that is written differently can have a weaker bound without `unsafe`. The
  review of the third execution wrote two: one takes the lock out of its `Arc` and moves it to
  the thread under `T: Send + 'static`, and one has neither `Send` nor `Sync` in its bound and
  starts its thread for one concrete key type only. None of the 40 tests and neither search
  noticed either, and `tests::test_delete` failed for the first and passed for the second. What
  notices both is the reading of the helper's bound in the release review, and the fifth program
  of T043 if it is compiled again: both rewrites accept it. The helper works in the
  other direction
  too: because it moves the lock to a thread for every `T: Send + Sync`, the crate stops building if
  `RangeLock` gains a field that is never `Send` or `Sync`.
- **Generic callers must state the bound they rely on** (`AT-012`, SC-005).
- **No `'static` requirement remains** (FR-012): pinned by `AT-016`, whose programs do not compile
  against the manual implementations (recorded by T043).
- **A task that uses a lock whose key type carries a lifetime can be handed to another thread**
  (FR-013): pinned by `AT-017`, whose programs do not compile against the manual implementations
  either (recorded by T043). Before, the futures of both forms were themselves `Send` for
  `&'static str` keys; what was rejected, in the common cases, was an `async` block or `async fn`
  whose own code names such a key type and that keeps the lock in a local variable or a parameter
  across an `await` or awaits one of the two forms directly.

`AT-016` and `AT-017` are ordinary programs. A regression makes their test target fail to build,
which is the only form a lifetime-dependent acceptance can take; a capability probe answers "yes" for
these types on every source state, because trait selection ignores lifetimes.

## Revision History

**2026-08-18 — implementation.** T001–T016 were executed with a `trybuild` compile-fail harness:
three rejected consumer fixtures with stored compiler diagnostics and two pass fixtures. The helper
bound entered this plan on the same day, during the first GREEN, when removing the manual `Send`
implementation alone did not compile; the earlier plan text did not mention the helper.

**2026-12-22 — revision after review.** Production code is unchanged by the revision.

1. *Snapshot harness withdrawn.* The stored diagnostics were compared as complete text. They failed
   on another compiler version, on the same compiler without its optional standard-library sources,
   and after an equivalent move of a private field, while every fixture was still rejected for the
   intended reason. That contradicts Principle II ("Tests MUST describe behavior and survive internal
   refactoring"). Capability probes replace them (research.md, Decision 2). The cost is stated in the
   contract: the suite no longer compiles a rejected consumer program and keeps no reviewed
   diagnostic text.
2. *Contract tests completed.* All eight cells of the contract table are asserted (six were), plus
   `AT-011` to `AT-013`, `AT-018`, and `AT-019`.
3. *Runtime characterizations strengthened.* The earlier ones passed with the callbacks dropped
   unrun, covered two of five lock forms, and used no lock form at all for local-only keys.
4. *Documents corrected.* Generic callers, the two widenings, and the helper requirement are now in
   the specification, the contract, and the changelog; the Constitution Check is re-evaluated against
   1.1.0; the release review was given an unsafe-impl search with a stated expected result, a
   search for `unsafe` in the two files that define `RangeLock` and `SearchKey` (replaced in
   item 10 by a search of the files named `*.rs` of the repository), a search of the public
   statements, a search of the source comments, and a reading of the helper's bound.
5. *Both cycles replayed.* No RED result of 2026-08-18 was recorded. The revision replays both cycles
   with the replacement tests on an export of commit `cd14b15`, which was `HEAD` when the replay
   ran and on which the production change then sat uncommitted, and requires the replay to end in
   a `src/lib.rs` byte-identical to the implemented one. The `src/lib.rs` of `cd14b15` differs
   from that of `a29bf62`, the last commit before 2026-08-18, only in one rustdoc sentence,
   changed by `84c7116`. Commands and observed results are in the Execution Record of
   [tasks.md](tasks.md).
6. *Rejections observed.* The suite no longer compiles a program that must be rejected. T043 compiles
   five such consumer programs against an unmodified export of `cd14b15` and against a scratch copy
   of the corrected source, compiles the borrowed-key test target against that export, and records
   what the compiler does with each.
7. *Consistency analysis.* The revised documents and the replacement tests were analyzed for
   consistency before T018 was executed, and corrected where the analysis found them wrong or in
   disagreement.
8. *Verification pass and second execution.* On the same day the replacement tests, the documents,
   and the Execution Record of a first execution were reviewed adversarially, with source mutations
   among the means. The review confirmed that the record's statement about the order of its last
   four tasks was false, that one test could hang instead of failing, that several statements of
   the contract had no test that would notice their violation, and that the changelog entry was
   imprecise in several places. No exit status, count, or printed line that the record reported was
   found wrong; three of its other statements were wrong as worded or wider than what had been
   observed, and the Execution Record names them. In response the tests were strengthened, `AT-018`
   and `AT-019` were added with the tasks T034 and T038, the later tasks were renumbered, the
   changelog entry and these documents were corrected, and T017–T043 were executed again from the
   start. Before that second execution the strengthened tests and the corrected changelog entry
   were reviewed once more in the same way, and tightened where a source mutation survived the
   tests or a statement of the entry was narrower or wider than what the compiler does.
9. *Review of the second execution.* After the second execution its record, these documents, the
   answers to the earlier findings, and the documented procedures were reviewed adversarially once
   more. No exit status, count, or printed line of the record was found wrong, and no test, source,
   or changelog line was changed. Corrected were the record's account of what had happened to
   `Cargo.lock`, of when the comparison of T041 had been made, and of the changes that every test
   accepts, and statements of these documents that said more than the tests or the record show. The
   review also made changes to the source that no test and no search of the release review
   noticed. The contract named these limits, and the Execution Record listed the changes. At that
   point no test and no step of the release review was changed because of them, and no task was
   executed again.
10. *Third round and third execution.* The tests and the second search of the release review were
    changed so that the changes of item 9 are noticed, except those of one kind; the Execution
    Record gives the result for each kind. The second search now looks for the word `unsafe` in the
    files named `*.rs` of the repository and has a stated result of twelve lines; it replaces a
    search of the two files that define `RangeLock` and `SearchKey`. `AT-020` and T045 were added:
    every lock
    form is used on keys that are already in the tree. The compile-time check of `AT-006` now takes
    the methods of `SearchKey` under the bounds that `SearchKey` itself asks, for a key type
    without `Debug`, and uses callbacks and a key type that have none of the five auto traits
    (`Send`, `Sync`, `Unpin`, `UnwindSafe`, `RefUnwindSafe`). Three comments and one panic message
    of the tests that said more than the tests show were corrected, one assertion was added to the
    check of the fixture callbacks, and the test of `AT-018` was renamed. Of the changes of item 9,
    those that are still accepted are the ones in which a lock form does not release its keys when
    its callback panics or its future is dropped early. No test examines those cases, because they
    are not this feature's to settle: FR-009 asks for a callback that runs, with its keys held
    meanwhile and free afterwards, and the two production edits change no code that runs when a
    callback panics or a future is dropped early (Recorded Baseline). The contract names, under
    "What the Contract Tests Do Not Do" and in its Review Contract, kinds of change that the added
    tests and the wider search do not examine. The first of the two lists is not complete
    (item 11); the second is not known to be. The test code and this revision of the documents
    were reviewed
    before the execution, and the corrections of that review were made first; they include stronger
    tests of `AT-020` and of the compile-time check, for changes to the source that the review
    found accepted. The Execution Record gives the result for each of those changes, and the
    contract names the ones that are still accepted. Because test files changed, T017–T043 and T045
    were executed again from the start. The Execution Record in [tasks.md](tasks.md) is that of
    this third execution.
11. *Review of the third execution.* After the third execution its record, these documents, and
    the tests were reviewed adversarially once more, and the corrections were then checked in
    the same way. No exit status, number of tests, or printed line that the record reports of a
    command was found wrong. Two statements of the record were, and one of the corrected
    record; others in it and in these documents said more than had been done or seen. The last
    section of the Execution Record says which. Only text was corrected: the record, this plan,
    research.md, data-model.md, quickstart.md, the contract outside its three sections of
    guarantees, and the wording of T039. No test, source, or changelog line was changed, and no
    task was executed again. Two remarks on comments in test files are open for that reason.
    The reviewers also made changes to the source that all 40 tests accept and that neither
    search prints. The contract now has three new points among what the tests do not examine,
    which come from changes that the record had listed as noticed by nothing and from the
    reviewers' changes, and three ways past the searches in its Review Contract. "Consequences
    of the two production edits" names a helper that is written differently. The Execution
    Record lists five more accepted changes whose kinds the contract does not name.

**2026-12-22 — after the commits.** The Spec Kit scaffolding with the agent instructions, the
`.gitignore` change of the Recorded Baseline, and the feature were committed in three commits on a
separate branch, after the review of item 11. This plan, spec.md, research.md, and tasks.md outside
its Execution Record had statements that gave the state before that as the present one: `main` as
the feature's branch, `cd14b15` as the current `HEAD`, the feature as uncommitted, and `.gitignore`
as different from `HEAD`. They were reworded. The sentence of the Constitution Check on landing on
`main` now gives the landing as still to come and says that the feature was committed on a
separate branch. Only text was changed, the Execution Record was not, and no task was executed
again.

**2026-12-22 — the owner's ruling.** T044 put the point of Complexity Tracking to the owner in both
its parts. The owner accepted the replay and the observation as satisfying Principle II. The
question and the answer are quoted there, and it is said there that the Execution Record was in the
repository and was not attached to the question. T044 is ticked. The date is a local date; the times
of the Execution Record are UTC. The statements that gave the point as open, the ruling as still to
come, or the feature as not release-ready were reworded: the status line of spec.md, two items of
the Constitution Check, of which the one on `unsafe` code now also says that the ruling does not
cover it, the last sentence of the first paragraph of "Consequences of the two production edits",
the end of Complexity Tracking, and one sentence in the first paragraph of the Execution Record,
which said that T044 was open. Nothing else in the record was changed. The purpose of Phase 11 and
the text of T044 in tasks.md still say "the open point", and the checkpoint of Phase 11 and step 4
under "Revision" in the implementation strategy still speak of the ruling as to come; they say what
the tasks and their order were and are kept as written. No task was executed again.

## Project Structure

### Documentation (this feature)

```text
specs/001-fix-send-sync/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── checklists/
│   └── requirements.md
├── contracts/
│   ├── auto-trait-contract.md
│   └── rejected_programs.rs
└── tasks.md
```

`contracts/rejected_programs.rs` is Rust source that belongs to no Cargo target. T043 compiles it in
scratch copies of the crate; `cargo fmt` does not see it, so it is checked with `rustfmt --check`
when it changes.

### Source Code (repository root)

```text
Cargo.toml
CHANGELOG.md
src/
└── lib.rs
tests/
├── auto_traits.rs
├── borrowed_keys.rs
├── common/
│   └── mod.rs
├── local_keys.rs
└── thread_safe.rs
```

Withdrawn by the revision, and still named by T002–T007, T010, and T011 in tasks.md: the `trybuild`
entry in `Cargo.toml` and the directory `tests/ui/` with `range_lock_non_send.rs`,
`range_lock_non_send.stderr`,
`range_lock_non_sync.rs`, `range_lock_non_sync.stderr`, `range_lock_send_only.rs`,
`range_lock_send_sync.rs`, `range_lock_sync_only.rs`, and `range_lock_sync_only.stderr`.

**Structure Decision**: Keep the existing single-crate library layout. Capability probes and runtime
characterizations live in integration-test targets so they rely only on public APIs. Separate runtime
files keep unrelated user-story edits apart; the watchdog they share is one module.

## Complexity Tracking

No exception to Principles I–V is requested by this plan, and none has been approved.

One point is recorded here because the constitution reserves it to the owner's explicit decision. It
has two parts.

1. The RED results of T003 and T005 were not recorded when the change was implemented on 2026-08-18,
   so the original cycles are unattested. The revision replays both cycles with the replacement tests
   on an export of commit `cd14b15` and records commands and results in the Execution Record of
   [tasks.md](tasks.md).
2. FR-012 and FR-013 describe programs that compile for the first time. They follow from the same two
   edits and have no RED of their own: before the fix such a program does not compile, and the
   constitution accepts a compile failure as RED only for a new public API. T043 records that pre-fix
   state as an observation.

The owner could accept the replay and that observation as satisfying Principle II for the
implementation of 2026-08-18, enter them here as an approved exception, or decline both. This plan
did not decide that. T044 put the question to the owner, and until the ruling the feature was not
release-ready.

**Ruling of the owner, 2026-12-22 (a local date; the times of the Execution Record are UTC).** The
two parts were described to the owner, and then this question was put: "Do you accept both the
replay of the two cycles and the observation that the borrowed-key programs did not compile before
the fix as satisfying Principle II for the change of 2026-08-18, so that I tick T044, fast-forward
main to the branch, and push main to origin?" The owner answered: "yes, I accept both, tick T044 and
push". The replay of T019–T022 and the observation of T043 are therefore accepted as satisfying
Principle II for the implementation of 2026-08-18. No exception is entered, and the first sentence
of this section stands. T044 asks for the Execution Record as evidence. The record was not quoted in
or attached to the message that described the two parts and put the question; it was in tasks.md of
the repository for the owner to read. The ruling covers this point and nothing else in this plan.
