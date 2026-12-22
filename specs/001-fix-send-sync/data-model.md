# Data Model: Thread-Safety Capability Contract

This feature has no persisted data model. Its model is a compile-time relationship among a caller's
key type, the public `RangeLock<T>` wrapper, standard Rust auto traits, and the capabilities a
caller's code can rely on.

## Entity: Key Capability Profile

| Field | Type | Meaning |
|-------|------|---------|
| `sendable` | boolean | An owned key value may cross a thread boundary (`T: Send`). |
| `shareable` | boolean | Shared references to the key may cross threads (`T: Sync`). |
| `fixture` | Rust type | Representative key type defined by a test through the public API. |

Validation rules:

- Every fixture satisfies the ordinary public `RangeLock` key bounds independently of thread safety.
- Ordering and `HasMax` behavior do not access cross-thread state.
- `String` represents `Send + Sync`; `&'static str` and `char` are measured alongside it.
- A custom ordered key containing `Cell<u8>` represents `Send + !Sync`.
- A custom ordered key containing `PhantomData<RwLockReadGuard<'static, ()>>` represents
  `!Send + Sync`.
- A custom ordered key containing `Rc<u8>` represents `!Send + !Sync`.
- A custom key that orders by a `String` and also carries an `Rc<str>` represents a key that is not
  thread-safe only through state its ordering ignores.
- A test asserts the profile of each fixture key in `tests/auto_traits.rs`, so a fixture there that
  drifts from its name fails by itself. `tests/local_keys.rs` repeats the `Rc`-backed key without
  that check; its profile follows from `Rc`.
- `tests/local_keys.rs` also defines a key type that has the ordinary key bounds and none of
  `Send`, `Sync`, `Unpin`, `UnwindSafe`, and `RefUnwindSafe`, the auto traits of stable Rust,
  and a key type that has no `Debug`. Only the compile-time check of `AT-006` uses them. The
  profile of the first follows from `Rc`, `Cell`, and `PhantomPinned` and is not asserted by a
  test.
- The three fixture callbacks are `async fn` items whose futures are `Send + Sync`, `Send` only (a
  `Cell` is alive across an `await`), and not `Send` (an `Rc` is). A test asserts each: the first
  is `Send` and `Sync`, the second `Send` and not `Sync`, the third not `Send`.

## Entity: RangeLock Capability Contract

| `T: Send` | `T: Sync` | `RangeLock<T>: Send` | `RangeLock<T>: Sync` | Required behavior |
|-----------|-----------|----------------------|----------------------|-------------------|
| yes | yes | yes | yes | Preserve valid transfer and sharing. |
| yes | no | yes | no | Permit ownership transfer; reject shared cross-thread access. |
| no | no | no | no | Reject transfer and sharing; preserve local use. |
| no | yes | no | no | Reject both because the lock's keys cannot move safely. |

Invariants:

1. `RangeLock<T>` never has a stronger capability than its key type permits, and neither does
   `SearchKey<T>`, the wrapper around the parts of a key.
2. `RangeLock<T>: Sync` requires the key type to support both safe transfer and safe sharing.
3. Removing `Send` eligibility does not preempt the independent `Sync` RED/GREEN cycle.
4. The absence of either auto trait does not prevent local construction or operation.
5. Public constructors and locking-operation signatures remain unchanged.
6. The background helper `start_delete_expired_keys_async` is offered exactly for key types that are
   `Send + Sync` and meet its earlier requirements.
7. The capabilities depend only on the key type's `Send` and `Sync`; the lifetime of data a key
   refers to neither grants nor removes them.
8. The future of an asynchronous lock form is `Send` when the lock is `Sync` and the callback and
   its future are `Send`, and is not `Send` when the lock is not `Sync`.

## Entity: Contract Case

| Field | Values | Meaning |
|-------|--------|---------|
| `id` | `AT-001` through `AT-020` | Stable traceability identifier. |
| `key_profile` | safe, send-only, sync-only, local-only, annotated, generic, or borrowed | Key capability profile. |
| `mode` | capability probe, bounded runtime, ordinary program, accepted program, existing suite | Verification mechanism. An ordinary program must be accepted by the compiler and then runs as a bounded runtime test. An accepted program must be accepted by the compiler and is not run. |
| `observation` | text | What the case observes. |
| `requirements` | FR identifiers | The functional requirements the case gives evidence for. |

## Contract Cases

| ID | Profile | Mode | Observation | Requirements |
|----|---------|------|-------------|--------------|
| `AT-001` | local-only (`Rc`) | capability probe | The lock is measured not `Send`, so an owned lock cannot move to a spawned thread | FR-001, FR-003, FR-004, FR-010 |
| `AT-002` | send-only (`Cell`) | capability probe | The lock is measured not `Sync`, so a lock reference cannot be shared with another thread | FR-002, FR-003, FR-005, FR-010 |
| `AT-003` | safe (`String`, `&'static str`, `char`) | capability probe | The lock is measured `Send` and `Sync` | FR-006, FR-010 |
| `AT-004` | send-only (`Cell`) | capability probe | The lock is measured `Send` and not `Sync` | FR-001, FR-002, FR-010 |
| `AT-005` | sync-only (`PhantomData<RwLockReadGuard>`) | capability probe | The lock of a key that is `Sync` and not `Send` is measured neither `Send` nor `Sync` | FR-001, FR-002, FR-003, FR-005, FR-010 |
| `AT-006` | local-only (`Rc`); generic (`K` with the ordinary key bounds) | bounded runtime; accepted program | Construction through `new` and `Default`, insertion, query, deletion, range operations, and all five lock forms succeed on one thread; a deletion or a listing leaves alone the keys that the tests place around its key; both two-key forms also hold their keys when the first sorts after the second; code that knows only the ordinary key bounds may use all of them, and code that knows only what the key wrapper asks may use its methods; neither a key type nor a callback needs one of the five auto traits | FR-007, FR-008, FR-010 |
| `AT-007` | safe (`String`) | bounded runtime | Each synchronous lock form, on a worker thread, runs its callback with its keys reported held and a key that nobody holds reported free, and the keys are reported free afterwards | FR-006, FR-009 |
| `AT-008` | safe (`String`) | bounded runtime | Each asynchronous lock form, likewise | FR-006, FR-009 |
| `AT-009` | existing safe keys | existing suite | All existing targets continue to pass | FR-008–FR-010 |
| `AT-010` | local-only (`Rc`) | capability probe | The lock is measured neither `Send` nor `Sync` | FR-001, FR-002, FR-010 |
| `AT-011` | annotated (`String` ordering, `Rc<str>` extra) | capability probe | The lock is measured neither `Send` nor `Sync` | FR-001, FR-002, FR-003 |
| `AT-012` | generic (`K` with stated bounds) | capability probe | Measured with four sets of bounds: `K: 'static` alone and `K: Sync` give neither capability, `K: Send` gives a `Send` lock, `K: Send + Sync` gives both | FR-003, FR-006, FR-012 |
| `AT-013` | safe (`String`), generic (`K: Send + Sync + 'static`), send-only, sync-only, local-only | capability probe | Each asynchronous form's future is measured `Send` when the callback's future is `Send`, whether or not that future is also `Sync`, and not `Send` when it is not; it is measured `Send` in code that is generic over every `Send + Sync + 'static` key type; over a lock whose key type is not `Send + Sync` it is measured not `Send` | FR-002, FR-013 |
| `AT-014` | safe (`char`) | bounded runtime | An owned lock moves to another thread, runs all five lock forms there, and comes back; afterwards every callback has run, a key inserted before the move is still there, and no key is held | FR-001, FR-006 |
| `AT-015` | safe (`String`) | bounded runtime | A future using both asynchronous forms, with callbacks that are `Send` and not `Sync`, is created on one thread and driven on another; each callback sees its keys reported held and inserts another key | FR-009, FR-013 |
| `AT-016` | borrowed (`&str` into a local `String`) | ordinary program | The lock is shared with scoped threads and moved into one, where a key is also looked up and keys are listed and deleted by range | FR-006, FR-012 |
| `AT-017` | borrowed and `&'static str` | ordinary program | A future holding the keys with both asynchronous forms is driven on another thread; each callback sees its keys reported held | FR-012, FR-013 |
| `AT-018` | generic (`K: Send + Sync + 'static`) | accepted program | Code that is generic over every `Send + Sync + 'static` key type may start the background helper | FR-011 |
| `AT-019` | safe, send-only, sync-only, local-only | capability probe | `SearchKey<K>` is measured to have exactly the capabilities of `K` | FR-003, FR-006 |
| `AT-020` | safe (`String`) | bounded runtime | Every lock form runs its callback and leaves its keys reported free when those keys, or one of the two keys of a two-key form, were already in the tree, and leaves keys above and below them that were already there in the tree and reported free | FR-009 |

The accept side of FR-011 is `AT-018`, which shows that the helper is offered to every
`Send + Sync + 'static` key type, together with the existing unit test `tests::test_delete`, which
runs it. The refusal has
no contract case: it is observed once, by a consumer program that T043 compiles. See plan.md,
"Consequences of the two production edits".

## State Transitions

The type capabilities do not change at runtime. The implementation transitions in two verified
steps:

1. Manual `Send + Sync` → compiler-derived `Send` plus remaining manual `Sync`.
2. Remaining manual `Sync` → fully compiler-derived `Send + Sync` profile.
