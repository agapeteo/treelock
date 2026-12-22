# Contract: `RangeLock<T>` Auto Traits

## Public Contract

`RangeLock<T>` never has a stronger cross-thread capability than its key type permits. It is `Send`
exactly when `T` is `Send`, and `Sync` exactly when `T` is `Send + Sync`. Nothing else about `T`
matters; in particular the contract does not ask for `T: 'static`.

| Key capability | Required lock capability |
|----------------|--------------------------|
| `T: Send + Sync` | `RangeLock<T>: Send + Sync` |
| `T: Send + !Sync` | `RangeLock<T>: Send + !Sync` |
| `T: !Send + Sync` | `RangeLock<T>: !Send + !Sync` |
| `T: !Send + !Sync` | `RangeLock<T>: !Send + !Sync` |

This is the contract table. It has eight cells: one `Send` and one `Sync` answer for each of the four
key profiles.

What a missing capability means for a caller follows from the signatures of the standard library and
of multi-thread executors, not from anything in this crate:

- `std::thread::spawn`, a scoped thread's `spawn`, and a multi-thread executor's `spawn` require
  what they are given to be `Send`. A closure or future that owns a lock that is not `Send` is
  rejected.
- `&L` is `Send` only when `L` is `Sync`, and `Arc<L>` is `Send` only when `L` is `Send + Sync`. A
  lock that is not `Sync` cannot be reached from a second thread through either.

## Invariants

1. Wrapping a key never upgrades its `Send` or `Sync` guarantees. This holds for `RangeLock<T>` and
   for `SearchKey<T>`, the wrapper the crate puts around the parts of a key.
2. Transfer and sharing are separate observable contracts with separate RED/GREEN cycles.
3. The final contract contains no manual unsafe auto-trait implementation for `RangeLock`.
4. Public constructors and exact, recursive, two-key, synchronous, and asynchronous signatures remain
   unchanged.
5. A non-thread-safe key satisfying ordinary key bounds remains usable on one thread, with both
   constructors, every lock form, and every other public operation except the background helper of
   Invariant 7.
6. Valid thread-safe callers retain their compile-time capabilities and runtime behavior.
7. `start_delete_expired_keys_async`, the one operation that itself runs the lock on a thread it
   starts, requires `T: Send + Sync` in addition to what it required before, and stays available for
   every key type that meets that.
8. The lifetime of the data a key refers to neither grants nor removes a capability.
9. The future of either asynchronous lock form is `Send` whenever the lock is `Sync` and the
   callback and the callback's future are `Send`: the lock keeps no standard-library guard across the
   callback's `await`. Neither the callback nor its future has to be `Sync`. Over a lock that is not
   `Sync`, which by the table is the lock of every key type that is not `Send + Sync`, neither
   future is `Send`, because both keep a reference to the lock.

## Contract Tests

Tests named `AT-001` to `AT-005`, `AT-010` to `AT-013`, and `AT-019` are in
`tests/auto_traits.rs`. They are capability probes: each asks the compiler whether a type is `Send`
or `Sync`, receives the answer as a `bool`, and asserts it. They compile and run on each of the three
source states of the replay (before the fix, between its two cycles, and after it), so a contract
broken in the way the fix repairs is a failing assertion and not a test target that stops building.
One other kind of regression stops the crate itself from building; plan.md describes it under
"Consequences of the two production edits". The same target checks the probe against
standard-library types with documented answers, checks the profile of each of its fixture keys,
checks that each fixture callback's future is `Send` or not as its name says, that the first of
these futures is also `Sync`, and that the send-only one is not, and checks that its assertion
macro fails on a wrong expectation, so a probe that always answers "yes" or always answers "no"
fails by itself.

### AT-001 — A non-`Send` key prevents ownership transfer

- `LocalOnlyKey` wraps `Rc<u8>` with valid ordering, cloning, and `HasMax` behavior, through the
  public API only.
- Test `range_lock_rejects_non_send_key_transfer` asserts that `RangeLock<LocalOnlyKey>` is not
  `Send`.
- RED: under the manual unsafe `Send` implementation the test compiles, runs, and fails by assertion
  with "RangeLock<LocalOnlyKey> is Send although LocalOnlyKey is not".
- GREEN: after removing unsafe `Send`, and adding `Send` to the bound of the `impl` block of
  `start_delete_expired_keys_async` as the compiler then requires, it passes. Unsafe `Sync` stays.

### AT-002 — A send-only key prevents shared access

- `SendOnlyKey` wraps `Cell<u8>`.
- Test `range_lock_rejects_non_sync_key_sharing` asserts that `RangeLock<SendOnlyKey>` is not `Sync`.
- RED: after Cycle 1 is green, the test fails by assertion under the remaining unsafe `Sync` with
  "RangeLock<SendOnlyKey> is Sync although SendOnlyKey is not", while `AT-001` passes.
- GREEN: after removing unsafe `Sync` and extending the helper's bound to `T: Send + Sync`, it
  passes.

### AT-003 — Thread-safe keys retain both capabilities

- Test `thread_safe_key_retains_send_and_sync` asserts `(Send, Sync) = (true, true)` for
  `RangeLock<String>`, `RangeLock<&'static str>`, and `RangeLock<char>`, the key types the crate
  itself provides.

### AT-004 — Send-only keys retain ownership transfer

- Test `send_only_key_retains_send` asserts `(true, false)` for `RangeLock<SendOnlyKey>`.
- Together with `AT-002`, this shows that transfer and sharing remain distinct.

### AT-005 — A sync-only key does not make the lock shareable

- `SyncOnlyKey` wraps `PhantomData<RwLockReadGuard<'static, ()>>`. The support test
  `fixture_keys_are_send_and_sync_as_their_names_say` asserts that the key itself is `Sync` and not
  `Send`.
- Test `sync_only_key_does_not_make_lock_sync` asserts `(false, false)` for
  `RangeLock<SyncOnlyKey>`: sharing the lock also requires the key to be `Send`.

### AT-006 — Local use remains valid

- `tests/local_keys.rs` uses locks over an `Rc`-backed key that never leave the thread that created
  them. Two of its four scenarios build their lock with `new` and two through `Default`.
- Tests `local_only_key_remains_usable_on_one_thread` and
  `local_only_keys_are_listed_and_deleted_by_range`: an inserted key exists and is listed under its
  prefix; after `delete_lock` or `delete_lock_recursive` it is gone. A key that the operation was
  not given stays: for `delete_lock` the key below the deleted one, the key above it, and an
  unrelated key; for the range operations one key that sorts before the range and one that sorts
  after it, neither of which is listed.
- Tests `local_only_key_works_with_every_sync_lock_form` and
  `local_only_key_works_with_both_async_lock_forms`: each of the five lock forms runs its callback,
  and its keys are reported free afterwards. The two-key form and both asynchronous forms also
  report their keys held from inside the callback. Both two-key forms are called with a first key
  that sorts after the second; the other targets call them with the keys in ascending order.
  `with_locked` and `with_locked_recursive` are not asked from inside: both hold standard-library
  guards while their callback runs, and a query from inside the callback could block.
- The same file holds two functions that are generic over the key type, and no test runs them.
  The first asks a key type only for what `SearchKey<K>` itself asks, which is the ordinary key
  bounds without `Debug`. It uses every constructor and method that `SearchKey<K>` has for every
  key type, and clones, compares, and orders keys. The second asks for the ordinary key bounds.
  It calls the first, prints a key, and uses both constructors of the lock, every lock operation,
  and all five lock forms. Each callback it gives a lock form owns a value that has none of
  `Send`, `Sync`, `Unpin`, `UnwindSafe`, and `RefUnwindSafe`, the auto traits of stable Rust.
- Test `every_operation_but_the_background_helper_asks_only_for_the_ordinary_key_bounds` names the
  second function for a key type that has the ordinary key bounds and none of those five auto
  traits, and the first for a key type that has no `Debug`, and runs nothing. This is a
  compile-time check of Invariant 5 for every key type. The target does not build if a
  constructor or method of `SearchKey`, its `Clone`, `PartialEq`, `PartialOrd`, `Ord`, or `Debug`
  implementation, a constructor of the lock, a lock operation, or a lock form asks a key type for
  more than the bounds of the function that uses it, `'static` included; if a lock form asks its
  callback for one of the five auto traits; or if `HasMax` gains one of the five, or `Debug`, as
  a supertrait. That no lock form asks its callback for `'static` is shown by the two scenarios
  above that use the lock forms, whose callbacks borrow from their scenario.

### AT-007 — Synchronous thread-safe use across threads

- Tests `with_locked_holds_its_key_on_another_thread`,
  `with_locked_recursive_holds_its_key_on_another_thread`, and
  `with_locked_recursive_and_nonrecursive_holds_both_keys_on_another_thread` in
  `tests/thread_safe.rs` each share an `Arc<RangeLock<String>>` with a worker thread that uses one
  synchronous lock form.
- The test observes, in this order: the callback reports that it is running; every key of the form
  is reported held, and a key that nobody holds is reported free; the callback, once resumed, runs
  to its end; every key is reported free after the worker has returned. For a synchronous form the
  third observation follows from the first and from the join. It can fail only for the asynchronous
  forms of `AT-008`, which could drop a suspended callback.
- Ordering comes from channels and joins. A watchdog with a bounded wait fails the test if the
  scenario does not finish; no test sleeps. Everything that calls into the crate happens inside
  the scenario, the building of the keys included. Two tests in the same file check the watchdog
  itself: `watchdog_re_raises_the_panic_of_its_scenario` and
  `watchdog_fails_a_scenario_that_does_not_finish`.

### AT-008 — Asynchronous thread-safe use across threads

- Tests `with_locked_recursive_async_holds_its_key_on_another_thread` and
  `with_locked_recursive_and_nonrecursive_async_holds_both_keys_on_another_thread` make the same four
  observations for the two asynchronous lock forms. The worker thread owns a current-thread Tokio
  runtime, and the callback suspends once before its first report.

### AT-009 — Existing behavior remains green

- Run `cargo test --all-targets`; every existing safe-key test and benchmark target succeeds.

### AT-010 — A local-only key makes the lock neither transferable nor shareable

- Test `local_only_key_makes_lock_neither_send_nor_sync` asserts `(false, false)` for
  `RangeLock<LocalOnlyKey>`. With `AT-003` to `AT-005` it completes the eight cells of the table.

### AT-011 — State that a key's ordering ignores still limits the lock

- `AnnotatedKey` orders and compares by a `String` and also carries an `Rc<str>` that its ordering
  never reads.
- Test `state_ignored_by_key_ordering_still_limits_the_lock` asserts `(false, false)` for
  `RangeLock<AnnotatedKey>`.

### AT-012 — Generic callers must state the bound they rely on

- Test `generic_caller_must_state_send_and_sync_bounds` measures `RangeLock<K>` inside four generic
  functions that differ only in what they ask of `K`, each called with `String`.
- `K: 'static` alone gives `(false, false)`; adding `K: Send` gives `(true, false)`; adding `K: Sync`
  instead gives `(false, false)`; adding `K: Send + Sync` gives `(true, true)`.

### AT-013 — The futures of the asynchronous lock forms are `Send` when the callback's future is

- Tests `recursive_async_future_is_send_exactly_when_its_callback_is` and
  `two_key_async_future_is_send_exactly_when_its_callback_is` probe the type of each form's future
  over `RangeLock<String>` with three callbacks: one whose future is `Send` and `Sync`, one whose
  future is `Send` only because it keeps a `Cell` across an `await`, and one whose future keeps an
  `Rc` across an `await`.
- The first two futures are asserted `Send`, the third not `Send`. The third assertion shows that
  the first two do not pass by default.
- Test `async_future_is_send_for_every_thread_safe_key` measures both futures, with the first
  callback, inside a function that is generic over the key type and asks only for the ordinary key
  bounds and `Send + Sync + 'static`. Both are asserted `Send`, so the answer holds for every such
  key type and not only for `String`.
- Test `async_future_is_send_only_over_a_thread_safe_key` probes both futures, with the first
  callback, over `RangeLock<SendOnlyKey>`, `RangeLock<SyncOnlyKey>`, and `RangeLock<LocalOnlyKey>`,
  and asserts that none of the six is `Send`. It first asks the same question, in the same way, over
  `RangeLock<String>` and asserts that both futures are `Send`, which shows that the six assertions
  do not pass by default.
- The three callbacks are functions, and a function is itself `Send` and `Sync`. A callback that is
  `Send` and not `Sync` is the subject of `AT-015`.
- The probes build no lock and run no lock code. Each lock form is named inside a closure that
  takes the lock as its argument and is never called, so these tests take no claim and cannot
  block.
- These four tests pass in all three source states of the replay. They pin a property that the
  correction has to keep and are not regression tests for the defect: with a thread-safe key the
  futures were `Send` before, and over the three other fixture keys they were not `Send` before
  either, although the lock itself was then `Send` and `Sync`.

### AT-014 — An owned lock moves to another thread and back

- Test `char_keyed_lock_is_moved_to_another_thread_and_back` moves a `RangeLock<char>` itself, not a
  handle to it, into a spawned thread, runs all five lock forms there, and takes the lock back.
- Afterwards every callback has run, a key that was inserted before the move and that no lock form
  uses still exists, and no key is reported held. No key is asked about while a callback runs.

### AT-015 — A future is created on one thread and driven on another

- Test `future_using_both_async_forms_is_created_on_one_thread_and_driven_on_another` creates one
  future that uses both asynchronous lock forms and hands it to `std::thread::spawn`, which accepts
  it only if it is `Send + 'static`. Each callback owns a `Cell` across its suspension, so the
  callback and its future are `Send` and not `Sync`.
- Each callback runs once with its keys reported held; the keys are reported free after the future
  completed. That the callbacks run on the driving thread follows from how the test is built and
  shows nothing about the lock.
- After its suspension each callback inserts a key that no lock form holds, and one more key is
  inserted after both forms have completed. `insert_lock` returns only if the key tree is not kept
  locked, so a lock form that keeps the tree locked while its callback runs, or leaves it locked,
  fails the test through the watchdog.

### AT-016 — A lock keyed by borrowed data crosses scoped threads

- `tests/borrowed_keys.rs` keys a `RangeLock<&str>` by parts of a local `String`.
- In test `lock_keyed_by_parts_of_a_local_string_is_shared_by_scoped_threads`, three scoped threads
  share the lock and each run one synchronous lock form. All three callbacks ran, and every key is
  reported free afterwards.
- Test `lock_keyed_by_parts_of_a_local_string_is_moved_into_a_scoped_thread` builds the lock
  through `Default` and moves it into a scoped thread. That thread runs `with_locked`, asks for a
  key with `key_exists`, lists a key and the key below it with `keys_recursive`, and deletes them
  with `delete_lock` and `delete_lock_recursive`. The callback ran, the key was found, both keys
  were listed, and none is left.
- These are ordinary programs. Against the manual implementations, which required `T: 'static`, they
  do not compile.

### AT-017 — A future over keys that carry a lifetime is driven on another thread

- A future that holds `&str` keys with both asynchronous lock forms is driven on a scoped thread
  when the keys borrow a local `String`
  (`future_over_a_lock_keyed_by_parts_of_a_local_string_is_driven_on_a_scoped_thread`), and through
  `std::thread::spawn` as a `'static` task when the keys are `&'static str`
  (`task_holding_static_str_keys_with_both_async_forms_is_driven_on_another_thread`).
- Each callback runs once with its keys reported held; the keys are reported free afterwards.
- These are ordinary programs. Against the manual implementations they do not compile.

### AT-018 — The background helper is offered to every `Send + Sync + 'static` key type

- `tests/thread_safe.rs` holds a function that is generic over the key type, asks for the ordinary
  key bounds and `Send + Sync + 'static`, and calls `start_delete_expired_keys_async`. Test
  `background_helper_is_offered_to_every_static_thread_safe_key_type` names that function for
  `String`.
- This is a compile-time check of the accept side of Invariant 7: if the helper asked for anything
  more, the target would not build. The helper is not started, because its thread never ends; the
  unit test `tests::test_delete` runs it.

### AT-019 — The key wrapper has the capabilities of its key

- Test `search_key_has_the_capabilities_of_its_key` asserts that `SearchKey<K>` has the
  `(Send, Sync)` answers of `K` itself for the four key profiles.
- The answers that are `false` are Invariant 1 for the wrapper. The answers that are `true` show
  that the wrapper takes no capability away, which callers that pass keys between threads rely on
  (Invariant 6).

### AT-020 — Every lock form works on keys that are already in the tree

- Test `every_lock_form_works_twice_on_keys_that_already_exist` in `tests/thread_safe.rs` uses all
  five lock forms on one `RangeLock<String>`, each with keys of its own, and then uses all five a
  second time with the same keys. Before each of the two rounds it puts those keys into the tree
  with `insert_lock`, so that no use is the one that creates its keys. In each round every
  callback runs, and every key is reported free after the round. The test then inserts one more
  key, which needs the tree for writing and so returns only if no lock form left the tree locked.
- Test `every_lock_form_leaves_the_keys_above_and_below_its_own_free` first inserts, for every key
  that a lock form is about to hold, the key above it and a key below it. Then it uses all five
  forms twice: once while their own keys are not in the tree, and once after the test has put
  them there. In each round every callback runs, and each key above and below is reported free
  afterwards and is still in the tree.
- Test `every_lock_form_works_when_one_key_of_each_two_key_form_already_exists` uses all five
  forms on a lock that has exactly one of the two keys of each two-key form, on one lock the
  first key of each and on another the second. Every callback runs, and every key is reported
  free afterwards.
- The three tests keep their lock on one thread, under the watchdog, and ask about no key while a
  callback runs. They belong to Invariant 6: a lock form runs its callback and leaves its keys
  free whether or not those keys, or keys around them, were in the tree before.

## What the Contract Tests Do Not Do

- They do not compile a program that must be rejected. That a lock without a capability cannot
  cross a thread boundary is the rule of the function that starts the thread or task (see Public
  Contract); the tests measure the capability. No compiler diagnostic is stored or compared. Five
  programs that must be rejected are listed in [quickstart.md](../quickstart.md); T043 compiles them
  once and records the compiler's answer in the Execution Record of [tasks.md](../tasks.md). They
  are not part of the suite.
- A probe does not see lifetimes: it reports the same answers for `RangeLock<&str>` whether or not
  an implementation demands `T: 'static`. `AT-016` and `AT-017` cover that part by being ordinary
  programs, so a regression there is a `borrowed_keys` target that no longer builds.
- No test offers `start_delete_expired_keys_async` a key it must refuse (Invariant 7); one of the
  five programs above does. The reasons are in plan.md, "Consequences of the two production edits".
- `tests/local_keys.rs` defines its own `Rc`-backed `LocalOnlyKey`. Its profile follows from `Rc` and
  is not asserted in that file; the fixture of the same name in `tests/auto_traits.rs` is asserted.
  The key type and the callbacks of the compile-time check of `AT-006` are said to have none of
  the five auto traits. That follows from `Rc`, `Cell`, and `PhantomPinned` and is not asserted
  by a test either; the Execution Record in [tasks.md](../tasks.md) gives what the compiler
  answered for them.
- The scenarios of `tests/local_keys.rs` run the operations that FR-007 lists. Six methods of
  `SearchKey` that those operations do not need (`as_slice`, `first`, `get`,
  `prefix_keys_exclusive`, `append_key`, `common_prefix_with`) are compiled for every key type by
  the generic functions of `AT-006`, and are not run with a key that is not thread-safe.
- No test creates the future of an asynchronous lock form without driving it at once. Whether such
  a form takes its claim when it is called or when its future is first polled is lock behavior that
  this feature neither changes nor specifies. Every callback that the tests give such a form is an
  `async` closure or an `async fn`, which does nothing when it is called, so whether a form calls
  its callback before or after it takes its claim is not observed either.
- Exclusion between holders is not examined (see Out of Scope). The runtime tests observe one
  holder at a time.
- Each of the three fixture callbacks is itself `Send`: they are `async fn` items, and what
  differs between them is the future they return. That the future of an asynchronous form is not
  `Send` when the callback itself is not, as with a closure that owns an `Rc`, is not asserted.
  It holds today because such a future owns its callback until it calls it. Making it `Send`
  while it owns a callback that is not takes `unsafe` code. The Review Contract says where its
  second search reports such code and where it does not: not, for one, in a dependency that
  offers a wrapper of that kind.
- The signatures of the lock forms (Invariant 4) are examined only in that the calls the tests
  write compile. A change that leaves those calls compiling is not noticed: a callback that must
  live as long as the borrow of the lock, for one, or a type parameter of an asynchronous form
  that gets a name.
- Whether a lock form leaves a key that it was given in the tree is examined for `with_locked`
  only: `AT-016` lists the keys after that form has returned. Each of the other four forms can
  delete the node of a key it was given when it is done, and all 40 tests still pass.
- The keys that `AT-006` places around the key of an operation are the ones its description
  names. No test of the four targets has a key above the key that `keys_recursive` or
  `delete_lock_recursive` is given, so they do not examine whether those two leave the keys above
  their key alone. The unit test `tests::test_recursive_range` has one such key for
  `keys_recursive`: the root, two levels above the key it lists from. No unit test has one for
  `delete_lock_recursive` either.
- `AT-020` examines keys that are already in the tree only after a lock form has returned. That
  such keys are reported held while the callback runs is not examined; `AT-007`, `AT-008`,
  `AT-015`, and `AT-017` examine that for keys that the form itself puts into the tree.
- The keys above and below in `AT-020` are one level away from a form's keys, and the two keys
  that a two-key form gets there do not lie on one path. No test runs a two-key form with one key
  under the other or with the same key twice. The compile-time check of `AT-006` writes a call
  with one key under the other for each two-key form and runs none.
- No test builds a key from a path, so what the two `TryFrom` conversions of `SearchKey` ask of a
  path is not examined.
- No test lets a callback panic, and none drops the future of an asynchronous lock form before it
  has completed (see Out of Scope). Whether a lock form releases its keys in those cases is not
  examined.

A review after the second execution made changes to the source that no test and no search of the
release review noticed. The Execution Record in [tasks.md](../tasks.md) lists them and gives, for
each kind, what the tests and the searches report since the third round. The changes that are
still accepted are those of the last point. A review of the tests of the third round, made
before the third execution, found more changes that those tests accepted. The tests were
strengthened for most of them. The Execution Record gives the result for each, and those that
are still accepted are those of the two points before the last. The three points on signatures,
on a key that a form was given, and on the keys above the key of a range operation come from
changes that the Execution Record lists as noticed by nothing, and from a review after the third
execution. The list is not complete: the last section of the Execution Record lists five more
changes that all 40 tests accept and whose kinds are not named here.

## Compatibility Contract

- Existing callers whose code names a key type that implements `Send + Sync` require no source
  changes.
- Code that is generic over `T` and moves the lock to another thread must state `T: Send`; code that
  shares it must state `T: Send + Sync`. This holds even when the code is only ever used with
  thread-safe keys, because the removed implementations asked only for `T: 'static`. Such code no
  longer has to state `T: 'static` beside them where nothing else asks for it, as within scoped
  threads.
- A lock with `T: Send + !Sync` remains movable but cannot be shared by reference across threads.
- A lock with `T: !Send` cannot be moved or shared across threads but remains usable locally.
- `start_delete_expired_keys_async` requires `T: Send + Sync`. A lock with any other key type has no
  expiry sweep; its keys are removed with `delete_lock` or `delete_lock_recursive`.
- Uses that were rejected only because the removed implementations applied to `'static` key types
  alone are accepted for the first time; the two conditions of the table are the only ones left. A
  lock keyed by borrowed data can be moved into scoped threads, shared with them, and passed to any
  other API that asks for `Send` or `Sync` without `'static`, and a future that uses such a lock
  can be driven on a scoped thread. A task that uses a lock whose key type carries a lifetime,
  `&'static str` included, can be handed to another thread. Before, the futures of both
  asynchronous forms were themselves `Send` for `&'static str` keys, and a task written generically
  over the key type was accepted; what the compiler rejected, in the common cases, was an `async`
  block or `async fn` whose own code names such a key type and that keeps the lock in a local
  variable or a parameter across an `await` or awaits one of the two forms directly.
- Migration options are to keep the lock local, to make nested key state thread-safe, or to add the
  missing bound in generic code.
- Release notes identify the fix as a soundness correction with source-compatibility impact.

## Review Contract

Completion requires a repository-wide review for unconditional `RangeLock` thread-safety promises:

- search the files named `*.rs` for unsafe trait implementations with the unsafe-impl search in
  [quickstart.md](../quickstart.md), which finds a header whose `unsafe` and `impl` are separated
  by white space, on one line or over several; it must print exactly four lines, the `Send` and
  `Sync` implementations for `IdThreadLocals` and for `FixedNamedThreadLocals`;
- search the files named `*.rs` for the word `unsafe` with the second search given there; it must
  print exactly the twelve lines listed there, with their line numbers: two in
  `src/id_thread_locals.rs` and ten in `src/named_thread_locals.rs`, the four of the first search
  among them, and none in `src/lib.rs` or `src/key/mod.rs`, the two files that define `RangeLock`
  and `SearchKey`;
- read the `impl` block of `start_delete_expired_keys_async` and confirm that it requires
  `T: Send + Sync`;
- review public Rustdoc, source comments, and changelog statements for unconditional guarantees,
  with the two further searches given there, plus a README if one is added later;
- confirm that no public statement goes beyond this contract: the contract table, the invariants,
  and the Compatibility Contract.

Which files the two searches read is said below, with the files and the text that reviews found
they do not read. The first search alone does not find a header that is written through a macro
or that has a comment between `unsafe` and `impl`, and it does not find an `unsafe` block. The
second search prints every
line that has the word in a file named `*.rs` that it reads, in whatever module, so it reports
these as well. The two searches are there for two things that the tests cannot notice: manual
implementations for `RangeLock` that have exactly the bounds of the contract table and so leave
every answer of the table as it is, and `unsafe` code that makes the future of an asynchronous lock
form `Send` although its callback is not (see "What the Contract Tests Do Not Do"). The first
search reports them only where an `unsafe impl` header is written plainly. The second reports them
wherever the word stands in a file that it reads.

The second search has limits of its own. Code that is added inside one of the `unsafe` blocks or
the `unsafe fn` that `src/named_thread_locals.rs` already has adds no line that has the word. The
search shows such code only where it changes the text of one of the twelve lines or the line
number of a later one. Neither search reads the dependencies or what a macro, a derive, or an
attribute of a dependency expands to. The library sources call two macros of dependencies:
`lazy_static!`, for one string in `src/key/mod.rs`, and `tokio::pin!`, once in `src/lib.rs`.
Neither search reads a file in a directory that ripgrep does not enter, which is a hidden
directory or one that an ignore file such as `.gitignore` excludes (`target/`, for example), nor
text that `include!` or a `#[path]` attribute takes from a file that is not named `*.rs`. On
2026-12-22 no `*.rs` file that the searches read had `include!` or `#[path]` in it; the Execution
Record has that search.

A review after the third execution found three more ways in which code is compiled and neither
search prints it. Ripgrep treats a file that has a NUL byte in it as a binary file; in a trial
with ripgrep 15.1.0 it printed no line of a small file of that kind. It does not follow a
symbolic link, so it
does not read a file named `*.rs` that is one. And `Cargo.toml` can give a target a path that
does not end in `.rs`. On 2026-12-22, after the execution, both searches printed their four and
twelve lines also when they were told to read such files and to follow links (`-a -L`), the
working tree had no symbolic link outside `target/` and `.git/`, and `Cargo.toml` gave no path;
the Execution Record has these checks. This list of limits holds what reviews found. It is not
known to be complete.

## Out of Scope

- Changes to conflict semantics among identical, ancestor, descendant, or disjoint keys.
- Changes to exact, recursive, or two-key interoperability.
- Changes to scheduling, cancellation, panic, or poisoning algorithms.
- Runtime attempts to reproduce undefined behavior.
- The `unsafe` code of the two private modules: the four `unsafe impl` lines for other types, and
  the blocks and the function of `FixedNamedThreadLocals`.
