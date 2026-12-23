# Research: Restore Sound Thread-Safety Guarantees

Revised 2026-12-22. Decision 2 replaces the snapshot harness of the first implementation; Decisions
8, 9, and 10 are new. The reasons for the revision are in [plan.md](plan.md), Revision History.

## Decision 1: Restore compiler-derived auto traits incrementally

**Decision**: Remove the unconditional manual `unsafe impl Send` and `unsafe impl Sync` blocks from
`RangeLock<T>` in separate GREEN steps. Do not replace them with manually bounded implementations.

**Rationale**: Rust auto traits are inferred structurally from a type's fields when no explicit
implementation overrides that inference. `RangeLock<T>` stores `T` through `SearchKey<T>` inside
standard-library `RwLock`/`Mutex` containers. Compiler derivation tracks those fields if the internal
graph changes, while another manual unsafe promise can silently become stale. Separate removal steps
give the distinct transfer and sharing contracts independent RED evidence.

The removed implementations were written with `T: 'static` and no other bound on `T`'s thread safety.
Derived implementations carry no `'static` requirement, so the correction also accepts uses that
were rejected before (Decision 6).

**Alternatives considered**:

- Remove both implementations in one GREEN. Rejected because `Send` and `Sync` are separately
  observable public capabilities with distinct functional requirements.
- Keep unsafe implementations and add bounds. Rejected because safe compiler derivation can express
  the exact contract without a proof obligation.
- Add `T: Send + Sync` globally. Rejected because it prohibits valid local and send-only use.

## Decision 2: Use executing capability probes

**Decision**: Measure `Send` and `Sync` with a probe written in the test file, and assert the answers.
`tests/auto_traits.rs` defines `Probe<T>` with an inherent method `is_send` in `impl<T: Send>` that
returns `true`, and a trait with a method of the same name, implemented for every `Probe<T>`, that
returns `false`; likewise for `Sync`. The expression `probe::<X>().is_send()` is then `true` exactly
when `X: Send` can be proved where the expression is written. No dependency is added.

**Rationale**: Method resolution prefers an inherent method to a trait method of the same name, and
an inherent method exists only where the bounds of its `impl` hold. The probe therefore turns a
question that Rust has no operator for into a `bool` in safe, stable code. A test that asserts the
`bool` compiles and runs whether the contract holds or not, so a broken contract is a failing
assertion. This satisfies the constitution: RED is an executing public-interface test failure, not a
failure to compile the Cargo test target, and nothing in the test depends on compiler output or on
how `RangeLock` is laid out.

**Verified behaviour** (final test files; rustc 1.97.1, 1.88.0, and nightly 2026-10-29, with the
same outcomes on all three):

- Against commit `cd14b15`, which does not contain the fix, the `auto_traits` target builds and
  reports 11 passed and 7 failed, each failure an assertion; between the two cycles, with the
  manual `Send` implementation removed and `Send` added to the helper's bound, 12 passed and 6
  failed; against the fix, 18 passed.
- The four tests of `AT-013` are among those that pass in all three states. For the four fixture
  key types the probe answers the same for the futures of both asynchronous lock forms before and
  after the fix, so these tests record behaviour that the fix must keep; none of them is evidence
  that the fix was needed. What the fix changes for futures concerns key types that carry a
  lifetime. A probe cannot see that (see *Lifetimes* below); `AT-017` covers it.
- The tests stay green when a private field of `RangeLock` is moved or renamed, when the struct's
  bounds are rewritten equivalently, and when the helper's bound is moved from its `impl` block to
  the function.
- A manual `Sync` implementation conditioned only on `T: Sync` is caught by `AT-005` and by the
  `K: Sync` case of `AT-012`, and by no other test, which is why the sync-only profile is part of
  the contract tests.

**Limits and how each is covered**:

- *Generic context.* Inside a generic function the probe answers for the function's bounds, not for
  the type the function is later called with. Probes of concrete types are therefore written
  directly in tests, through a macro that accepts expected answers only as literals. A test keeps
  the effect as a running example, and `AT-012` uses it on purpose.
- *A constant probe.* A probe that always answers the same would make every "not `Send`" assertion
  pass. One test checks the probe against standard-library types with documented answers in all four
  combinations, and one checks each fixture key's own profile.
- *Lifetimes.* Trait selection ignores lifetimes, so a probe reports the same answers for
  `RangeLock<&str>` whether or not an implementation demands `T: 'static`. Manual implementations
  with the correct `Send`/`Sync` bounds plus `T: 'static` leave all 18 probe tests green. `AT-016`
  and `AT-017` are ordinary programs for that reason: against such implementations their target
  does not build.
- *Closures and `async` blocks.* A closure or `async` block written in the same function as a probe
  turns a "no" into a compile error at the probe. Callbacks under a probe are `async fn` items.
- *Probing a future.* A future has no name, so its probe is built from an expression. The lock form
  is named inside a closure that takes the lock as its argument, is handed to `probe_of_result`,
  and is never called. The probe needs only the type that closure would return, so no lock is
  built, no lock code runs, and nothing can block, whatever a lock form does when it is called.
- *Nothing is compiled that must be rejected.* The suite no longer shows a rejected consumer program
  and keeps no reviewed diagnostic. The step from "the lock is not `Send`" to "this `spawn` is
  rejected" rests on the signatures of `std::thread::spawn`, `std::thread::Scope::spawn`, and
  executor `spawn` functions, which require `Send`. During the revision that step was checked
  against the compiler with the five programs of `contracts/rejected_programs.rs`, compiled against
  each of the three source states. Four of them move or share a lock: a lock with a local-only key
  moved into `std::thread::spawn`, a lock with a send-only key and one with a sync-only key shared
  with a scoped thread, and a lock handed to a thread by code generic over `K: 'static`. In all
  twelve cases the compiler rejected the program exactly where the corresponding probe answers
  "no": none before the fix, the first and the fourth between the two cycles, all four after the
  fix. The fifth program asks for the background helper with a send-only key; it is accepted until
  the helper requires `T: Send + Sync`, that is, after the fix only. Decision 10 says where these
  programs are kept. T043 records the first and the last of the three states. The state between
  the two cycles belongs to no task; a run against it, made after the second execution, is in the
  Execution Record with the sensitivity checks.

**Alternatives considered**:

- `trybuild` with stored `.stderr` diagnostics, used by the first implementation and withdrawn. The
  stored text is compared whole. With every fixture still rejected for the intended reason, the
  harness failed on rustc 1.88.0, on rustc 1.97.1 without its optional standard-library sources
  (about a third of the stored lines are excerpts of them), after a private field of `RangeLock` was
  moved, and after the struct's bounds were rewritten equivalently. A pinned toolchain would address
  only the first two. The harness has no mode that checks for a rejection without comparing text,
  and its overwrite mode accepts a fixture that fails for the wrong reason.
- `static_assertions::assert_not_impl_any!`. Direct, but it fails at compile time, so its RED would
  be a test target that does not build, which the constitution permits only for a new public API.
- The `impls` crate. It yields a `bool` through the same inherent-over-trait rule as the probe, with
  an associated constant where the probe has a method. Rejected because it would add a dependency
  for about a dozen lines.
- A probe by autoref specialization. Equivalent in effect, but its call sites need an extra borrow
  that Clippy flags, and one borrow too many silently answers `false`.
- Rustdoc `compile_fail`. No added dependency, but the repository's required
  `cargo test --all-targets` does not execute doctests, and the reason for a rejection is checked
  only on a nightly toolchain.
- A runtime race. Rejected because it risks undefined behavior and cannot prove an auto-trait
  contract.

## Decision 3: Split transfer and sharing into two tracer bullets

**Decision**:

- Cycle 1 uses an `Rc`-backed key and asserts that its lock is not `Send`, which isolates transfer;
  its GREEN removes unsafe `Send`, leaves unsafe `Sync`, and adds `Send` to the helper's bound.
- Cycle 2 uses a `Cell`-backed key that is `Send + !Sync` and asserts that its lock is not `Sync`,
  which isolates sharing; its GREEN removes unsafe `Sync` and extends the helper's bound to
  `Send + Sync`.

**Rationale**: `Send` and `Sync` have different semantics and map to separate requirements. Each
test asserts one cell of the contract table, so the first is already green when the second is still
red. The send-only key ensures the second failure cannot be caused by a lack of `Send`.

## Decision 4: Characterize the complete capability matrix after GREEN

**Decision**: Assert both answers for each of these profiles, and exercise local runtime use:

| Key profile | Representative state | Expected `RangeLock<T>` |
|-------------|----------------------|-------------------------|
| `Send + Sync` | `String`, `&'static str`, `char` | `Send + Sync` |
| `Send + !Sync` | ordered key containing `Cell<u8>` | `Send + !Sync` |
| `!Send + Sync` | ordered key containing `PhantomData<RwLockReadGuard<'static, ()>>` | `!Send + !Sync` |
| `!Send + !Sync` | ordered key containing `Rc<u8>` | `!Send + !Sync`, locally usable |

**Rationale**: Negative cases alone could be satisfied by disabling all concurrency. The cells that
must stay `true` protect useful transfer and sharing, while a local runtime case protects generic-key
flexibility. The sync-only marker isolates the other half of the `RangeLock<T>: Sync` requirement:
sharing the wrapper requires the key to be both transferable and shareable, not merely `Sync`.

`RwLockReadGuard<'static, ()>` is a stable `Sync + !Send` marker. Wrapping it in `PhantomData` adds no
runtime value but propagates its auto traits to the ordered fixture key. The key derives its
clone/equality/ordering and implements `HasMax`, and a test asserts that the key itself is `Sync` and
not `Send`.

Two further cases follow from questions the table does not answer. `AT-011` uses a key whose
thread-unsafe state its ordering never reads, because a lock that inspected only what it compares
would get that case wrong. `AT-012` measures what generic code can rely on, because the removed
implementations made the lock `Send + Sync` for code that asked only for `T: 'static`.

## Decision 5: Bound sync and async runtime characterizations

**Decision**: Run every runtime scenario on a thread of its own under one watchdog,
`within_limit` in `tests/common/mod.rs`, which waits for the scenario with `recv_timeout` and fails
the test after 30 seconds. Inside a scenario, order steps with channels, a barrier, and joins. For
the async cases, the thread that drives a future owns a current-thread Tokio runtime. Everything
that calls into the crate happens inside a scenario, the building of keys included, so that a call
that never returns fails its test through the watchdog.

Each scenario observes behavior, not only completion. The five tests of `AT-007` and `AT-008` do it
in four steps: the callback reports that it is running; the test then asks the lock whether the
callback's keys are held, and whether a key that nobody holds is free; the callback is resumed and
reports that it reached its end; the keys are reported free after the lock form returned. In
`AT-015` and `AT-017` each callback asks the lock from the inside whether its keys are held, and the
test checks that they are free once the future has completed; in `AT-015` each callback also inserts
a key, which returns only if no lock form keeps the key tree locked. `AT-014` and the shared-lock
test of `AT-016` check that every callback ran and that no key is held afterwards; the moved-lock
test of `AT-016` checks that the callback ran, that a key is found, and that keys are listed and
deleted by range on the thread that took the lock. `AT-006` checks on one thread that every
callback ran and that its keys
are free afterwards, and for three of the five lock forms that they are held meanwhile (see the
contract). `AT-020` uses every lock form on a lock whose tree already holds keys, which are the
form's own, the keys above and below them, or one of the two keys of each two-key form, and
checks that every callback ran and that those keys are free afterwards. One more test of
`AT-006` runs nothing: it shows at compile time that neither a method of `SearchKey` nor any lock
operation except the background helper asks more of a key type than the ordinary key bounds,
that those bounds bring no auto trait with them, and that no lock form asks its callback for
one.

Two tests check the watchdog itself: it re-raises the panic of its scenario, and, given a limit of
50 ms, it fails a scenario that does not finish. That scenario's own wait is bounded as well, so a
watchdog that enforced no limit would fail the second test instead of hanging it.

**Rationale**: This verifies every lock form for `RangeLock<String>` across threads without sleeps or
unbounded waits. The earlier characterizations asserted only that a call returned in time and still
passed with the callbacks dropped unrun. The fix changes no runtime locking algorithm, so existing
exact, recursive, and two-key tests remain the primary regression suite for exclusion.

The limit is how long a hung regression may hold up its own test, not a tuning value: the stability
run in the Execution Record of [tasks.md](tasks.md) gives the slowest of several hundred repeated
runs of each test executable under load.

**Alternatives considered**:

- A barrier without a timeout. Rejected because a regression could hang the test indefinitely.
- `tokio::time::timeout`. Viable, but would require enabling another Tokio feature solely for tests;
  a standard channel with a bounded wait works with the existing `rt` feature.
- A multi-thread Tokio runtime to show that futures are `Send`. It needs another Tokio feature too.
  `std::thread::spawn` asks for the same `Send + 'static`, and `AT-013` measures `Send` directly.
- Clippy's `await_holding_lock` lint as the check for a guard kept across an `await`. The lint is on
  by default as a warning, so the Clippy step of the Final Verification already shows such a guard.
  It is not relied on: a warning does not fail a build, and `AT-013` fails for any guard that makes
  the future lose `Send`.

## Decision 6: Treat the correction as a compatibility boundary

**Decision**: Document the intentional compile failures and plan `0.3.0` from the current `0.2.0`
line. Migration guidance offers three paths: keep a non-thread-safe lock local, make nested key state
thread-safe before crossing threads, or add the missing bound in generic code.

**Rationale**: Removing publicly observable trait implementations can make previously compiling code
fail. Although such code relied on an unsound guarantee, release metadata must disclose the source
compatibility impact. Four consequences are disclosed in addition to the two obvious ones:

- Code that is generic over the key type and moves or shares the lock stops compiling until it
  states `T: Send` or `T: Send + Sync`, even when it is only ever used with thread-safe keys.
- A lock keyed by borrowed data can now, under the two conditions of the contract table, be moved
  into and shared with scoped threads, and passed to any other API that asks for `Send` or `Sync`
  without `'static`. The removed implementations required `T: 'static`.
- A task that uses a lock whose key type carries a lifetime, `&'static str` included, can now be
  handed to another thread under the two conditions of the contract table. Before, the futures of
  both asynchronous forms were themselves `Send` for `&'static str` keys, and a task written
  generically over the key type was accepted; what was rejected, in the common cases, was an
  `async` block or `async fn` whose own code names such a key type and that keeps the lock in a
  local variable or a parameter across an `await` or awaits one of the two forms directly. With
  keys borrowed from shorter-lived data nothing of the kind compiled.
- Code that is generic over the key type no longer has to state `T: 'static` beside `T: Send` or
  `T: Send + Sync` for these uses.

## Decision 7: Isolate pre-existing quality failures

**Decision**: Run every required check, record the existing formatting failure, the Clippy warning,
and the load-sensitive unit tests, and ensure touched code introduces no additional issues. Do not
reformat unrelated code.

**Rationale**: A narrow soundness change is easier to audit, and the constitution requires recorded
baseline separation.

## Decision 8: Do not add an executing check for the helper's refusal

**Decision**: State the requirement on `start_delete_expired_keys_async` in the specification
(FR-011) and in the contract, and rely on the compiler, the replay record, one consumer program
compiled outside the suite, and the release review for it. Add no test that offers the helper a key
it must refuse.

**Rationale**: Whether a function is callable for a key type can be probed only through the bounds
of the `impl` block it is written in. Such a probe stops compiling when the same bound is moved to
the function, which is an equivalent refactor, so it would break the rule that tests survive
internal refactoring. The bound also cannot be weakened by accident: the helper moves an
`Arc<RangeLock<T>>` into a thread it starts, so without `T: Send + Sync` the helper as it is
written does not compile unless a manual unsafe implementation returns, and that is what
`AT-001`, `AT-002`, and the two `unsafe` searches of the release review detect. A helper that is
written differently can have a weaker bound without `unsafe`; plan.md, "Consequences of the two
production edits", says what notices that. The accept side is checked by `AT-018` for every
key type that is `Send + Sync + 'static`, and exercised by the unit test `tests::test_delete`.

**Alternatives considered**:

- A probe through the `impl` block's bounds. Rejected for the reason above.
- A compile-fail fixture for this one case. Rejected with the snapshot harness (Decision 2). The same
  use is kept outside the suite instead, as the fifth rejected consumer program (Decision 10).

## Decision 9: Replay both cycles for the revision

**Decision**: Re-run both RED/GREEN cycles with the replacement tests on an export of commit
`cd14b15`, which was `HEAD` when the replay ran and on which the production change then sat
uncommitted. Record each command and its observed result in tasks.md, and require the replay to
end in a `src/lib.rs` byte-identical to the implemented one.

**Rationale**: The RED results of the first implementation were not recorded, and the tests that
would have produced them are withdrawn. A replay shows that each replacement test fails for the
intended reason against the code it is meant to guard and passes after exactly the planned edit. It
does not turn the first implementation into a recorded one; plan.md states that under Complexity
Tracking.

## Decision 10: Keep rejected programs outside the suite and compile them once for the record

**Decision**: Keep five uses that the compiler must reject in one file,
`contracts/rejected_programs.rs`, outside the crate's test targets. T043 compiles it in scratch
copies of the crate, against commit `cd14b15` and against the corrected source, and records the
result. The same task records that `tests/borrowed_keys.rs` does not build against `cd14b15`.

**Rationale**: FR-004, FR-005, and the refusal half of FR-011 say "rejected before execution". The
capability probes show that the capability is absent, and the step from there to a rejected program
is an argument about other people's signatures. Compiling the programs once shows the step itself.
Doing it outside the suite keeps the suite free of everything that made the snapshot harness
brittle: no test fails to build, no diagnostic text is compared, and the only expectation written
down is the error code. For FR-012 and FR-013 the observation runs the other way: programs that the
corrected source accepts did not build before.

**Alternatives considered**:

- Put the programs back into the suite with a compile-fail harness. Rejected in Decision 2.
- Describe the check in prose only, as the first draft of this revision did. Rejected because nobody
  could repeat it.

## Sources

- Rust Reference, auto traits:
  <https://doc.rust-lang.org/reference/special-types-and-traits.html#auto-traits>
- Rust Reference, method-call expressions (inherent methods take precedence over trait methods):
  <https://doc.rust-lang.org/reference/expressions/method-call-expr.html>
- Rust standard library, `Send`: <https://doc.rust-lang.org/core/marker/trait.Send.html>
- Rust standard library, `Sync`: <https://doc.rust-lang.org/core/marker/trait.Sync.html>
- Rust standard library, `PhantomData` auto traits:
  <https://doc.rust-lang.org/std/marker/struct.PhantomData.html>
- Rust standard library, `RwLockReadGuard` auto traits:
  <https://doc.rust-lang.org/std/sync/struct.RwLockReadGuard.html>
- Rust standard library, `std::thread::spawn`: <https://doc.rust-lang.org/std/thread/fn.spawn.html>
- Rust standard library, `std::thread::Scope`: <https://doc.rust-lang.org/std/thread/struct.Scope.html>
- `impls`, a crate built on the same inherent-over-trait rule: <https://docs.rs/impls/latest/impls/>
- `static_assertions::assert_not_impl_any!`:
  <https://docs.rs/static_assertions/latest/static_assertions/macro.assert_not_impl_any.html>
- Autoref specialization: <https://github.com/dtolnay/case-studies/blob/master/autoref-specialization/README.md>
- `trybuild` README, including its notes on diagnostic differences between toolchains:
  <https://github.com/dtolnay/trybuild/blob/master/README.md>
- Rustdoc documentation tests:
  <https://doc.rust-lang.org/rustdoc/write-documentation/documentation-tests.html>
- Rustdoc, error numbers for `compile_fail` doctests (nightly only):
  <https://doc.rust-lang.org/rustdoc/unstable-features.html#error-numbers-for-compile-fail-doctests>
- Cargo SemVer compatibility guidance:
  <https://doc.rust-lang.org/cargo/reference/semver.html>
