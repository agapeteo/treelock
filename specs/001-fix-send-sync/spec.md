# Feature Specification: Restore Sound Thread-Safety Guarantees

**Feature Branch**: `main` while the work was done; it was committed on a separate branch (Spec Kit
feature identifier: `001-fix-send-sync`; Spec Kit created no feature branch because no branch hook
is installed)

**Created**: 2026-08-12

**Status**: Implemented. Not release-ready until the owner's ruling on the open point is recorded
([plan.md](plan.md), Complexity Tracking; T044 in [tasks.md](tasks.md)). Revised 2026-12-22; see
Revision History in [plan.md](plan.md).

**Input**: User description: "fix P0 Unsound Send/Sync implementations permit undefined behavior"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Reject Unsound Cross-Thread Use (Priority: P1)

As a TreeLock consumer, I need a lock whose key contains non-thread-safe state to be rejected when I
attempt to transfer or share that lock across threads, so safe caller code cannot enter undefined
behavior through an incorrect thread-safety guarantee.

**Why this priority**: This is the P0 soundness defect. The current contract can allow memory-unsafe
execution from otherwise safe caller code, so preventing that use is the release-blocking outcome.

**Independent Test**: Define valid, orderable key types with distinct transfer and sharing
capabilities, then verify that a lock over each of them is reported transferable exactly when its key
is transferable, and shareable exactly when its key is both transferable and shareable, while
requiring no unsafe operation in the caller.

**Acceptance Scenarios**:

1. **Given** a key type that cannot safely move between threads, **When** a consumer attempts to move
   a lock containing that key to another thread, **Then** the program is rejected before execution.
2. **Given** a key type that cannot safely be shared between threads, **When** a consumer attempts to
   share a lock containing that key between threads, **Then** the program is rejected before
   execution.
3. **Given** a key that embeds non-thread-safe shared state but otherwise meets TreeLock's ordering
   and cloning requirements, **When** it is wrapped in a lock, **Then** the wrapper does not upgrade
   the key's thread-safety capabilities.
4. **Given** a key that is not safe to transfer and share, **When** a consumer asks for a library
   operation that itself runs the lock on a background thread, **Then** the program is rejected
   before execution.

---

### User Story 2 - Preserve Thread-Safe Cross-Thread Use (Priority: P2)

As an existing TreeLock consumer using thread-safe path or key values, I need locks to remain
transferable and shareable across threads so the soundness correction does not break valid concurrent
programs.

**Why this priority**: Rejecting every cross-thread use would close the soundness hole but remove the
library's primary concurrency value. Valid callers must retain their current capability.

**Independent Test**: Define a thread-safe key, transfer and share its lock across bounded worker
scenarios, and verify for every synchronous and asynchronous public locking operation that the
caller's callback runs while its keys are reported held and that the keys are reported free
afterwards.

**Acceptance Scenarios**:

1. **Given** a key safe to transfer and share, **When** a consumer transfers its lock to another
   thread, **Then** the program is accepted, the operation runs the caller's callback, and it
   completes.
2. **Given** a key safe to transfer and share, **When** a consumer shares its lock among multiple
   threads, **Then** the program is accepted. Call sites that name a thread-safe key type need no
   change; code that is generic over the key type must itself require a transferable and shareable
   key.
3. **Given** existing thread-safe path-key callers, **When** they rebuild against the corrected
   release, **Then** their public locking operations retain the same signatures and runtime
   semantics.
4. **Given** a key safe to transfer and share, **When** a consumer starts a library operation that
   itself runs the lock on a background thread, **Then** the program is accepted and the operation
   runs.

---

### User Story 3 - Preserve Single-Thread Key Flexibility (Priority: P3)

As a consumer that uses TreeLock only within one thread, I need non-thread-safe key types to remain
usable locally so the fix restricts only the unsafe cross-thread capability rather than rejecting
otherwise valid single-threaded use.

**Why this priority**: This keeps the correction proportional to the defect and avoids imposing
unnecessary global restrictions on the generic key type.

**Independent Test**: Construct a lock with a non-thread-safe but otherwise valid key and, entirely on
one thread, insert, query, and delete keys and run every public locking operation, verifying that
each is accepted, that inserted keys are found and listed and deleted keys are gone, and that every
locking operation runs its callback and leaves its keys free.

**Acceptance Scenarios**:

1. **Given** a non-thread-safe key satisfying TreeLock's ordinary key requirements, **When** a
   consumer constructs and uses its lock on one thread, **Then** the program is accepted.
2. **Given** such a single-threaded lock, **When** the consumer inserts, queries, and deletes keys,
   **Then** inserted keys are found and listed, and deleted keys are gone.
3. **Given** such a single-threaded lock, **When** the consumer runs any synchronous or asynchronous
   locking operation on that thread, **Then** the callback runs and its keys are free afterwards. For
   the operations whose callback may query the lock, the keys are also reported held while the
   callback runs.

### Edge Cases

- A key that is safe to transfer but not safe to share may permit ownership of an unaliased lock to
  move to another thread, but must not permit concurrent sharing.
- A key that is safe to share but not safe to transfer must not make the containing lock shareable;
  lock sharing must not bypass the key's missing transfer capability.
- A key whose non-thread-safe state is nested inside another user-defined type must not gain stronger
  guarantees merely because its ordering ignores that state.
- A key may be owned for the lifetime of the program and still be non-thread-safe; ownership lifetime
  alone must not qualify it for cross-thread use.
- A key may refer to data that lives shorter than the program and still be safe to transfer and
  share; the lifetime of that data alone must not disqualify its lock from threads that end before
  the data does.
- Corrected compile-time restrictions must not change exact, recursive, two-key, synchronous, or
  asynchronous locking behavior for valid thread-safe keys.
- The correction must cover every key the lock keeps, whether it belongs to a registered entry or to
  a range that is currently held.
- A library operation that itself runs the lock on a background thread must be offered only for keys
  that are safe to transfer and share.
- The pending result of an asynchronous locking operation must be transferable to another thread
  whenever the lock is shareable and both the caller's callback and the pending work that callback
  returns are transferable, including when the key type carries a lifetime.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: A lock's transfer capability MUST reflect the transfer capability of its key type.
- **FR-002**: A lock's shared-reference capability MUST reflect both the transfer and shared-reference
  capabilities of its key type.
- **FR-003**: Wrapping a key in TreeLock MUST NOT grant that key stronger thread-safety guarantees than
  the key has on its own.
- **FR-004**: Attempts to transfer a lock containing a non-transferable key across threads MUST be
  rejected before execution.
- **FR-005**: Attempts to share a lock containing a non-shareable key across threads MUST be rejected
  before execution.
- **FR-006**: Locks containing keys that are safe to transfer and share MUST remain usable in existing
  cross-thread scenarios: without a source change where the caller's code names the key type, and
  after stating the requirement it relies on where the caller's code is generic over the key type.
- **FR-007**: Keys that are valid for TreeLock but not thread-safe MUST remain usable when the lock
  stays within a single thread: constructing the lock, inserting, querying, and deleting keys, and
  every synchronous and asynchronous locking operation.
- **FR-008**: The correction MUST preserve existing public constructors and locking operation
  signatures.
- **FR-009**: The correction MUST preserve thread-safe-key runtime behavior, demonstrated by the
  complete existing suite plus bounded characterizations of every synchronous and asynchronous public
  locking operation that observe the caller's callback running while its keys are reported held and
  the keys reported free afterwards.
- **FR-010**: Regression coverage MUST include, for each of the four key profiles (see Key Entities),
  both the capabilities the lock must lack and the capabilities it must keep, so a future change
  cannot silently overstate or unnecessarily narrow the lock's capabilities.
- **FR-011**: A library operation that itself runs the lock on a background thread MUST remain
  available for keys that are safe to transfer and share and MUST NOT be offered for any other key.
- **FR-012**: A lock's transfer and sharing capabilities MUST depend only on the transfer and sharing
  capabilities of its key type; how long the data a key refers to lives MUST neither grant nor remove
  them.
- **FR-013**: The pending result of an asynchronous locking operation MUST be transferable to another
  thread whenever the lock is shareable and both the caller's callback and the pending work that
  callback returns are transferable.

### Key Entities

- **Lock instance**: The generic hierarchical lock whose thread-safety capabilities are exposed to
  consumers.
- **Key type**: The caller-provided ordered value the lock keeps; its own capabilities determine
  whether the containing lock may cross thread boundaries.
- **Key profile**: One of the four combinations of a key type's capabilities: transferable and
  shareable; transferable only; shareable only; neither. The regression suite uses one representative
  key type for each profile.
- **Thread-safety contract**: The compile-time relationship between the key's capabilities and the
  lock's permitted transfer or sharing behavior.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: For each of the four key profiles, every lock capability that the contract withholds is
  verified absent by the regression suite; a program that needs such a capability is therefore
  rejected before execution.
- **SC-002**: For each of the four key profiles, every lock capability that the contract grants is
  verified present by the regression suite.
- **SC-003**: A non-thread-safe key completes all specified single-thread construction, insertion,
  query, deletion, and locking scenarios successfully.
- **SC-004**: One hundred percent of the existing TreeLock regression suite continues to pass, and
  for every synchronous and asynchronous public locking operation a new bounded thread-safe-key
  characterization observes the callback running while its keys are reported held, and the keys
  reported free afterwards.
- **SC-005**: Existing consumers whose code names a thread-safe key type require zero source changes
  to rebuild and use the corrected release. Code that is generic over the key type must require the
  key type to be transferable where it moves the lock, and transferable and shareable where it shares
  the lock; it needs no other change.
- **SC-006**: Review finds no public guarantee that claims unconditional cross-thread safety
  independently of the key type.
- **SC-007**: A pending asynchronous locking operation over thread-safe keys is handed to another
  thread and completes there, including when the key type carries a lifetime.
- **SC-008**: A lock keyed by data borrowed from a shorter-lived owner is shared with, and moved into,
  threads that end before that owner does.
- **SC-009**: The operation that runs the lock on a background thread is started for a thread-safe
  key by the existing suite, and is verified to be offered for every key type that is safe to
  transfer and share and meets the operation's earlier requirements. A program that asks for it with
  a key that is not safe to transfer and share is rejected before execution.

## Assumptions

- Existing `String`, `&str`, character, and ordinary path-component key use is intended to remain
  cross-thread capable when the key itself supports it.
- Existing callers that cross thread boundaries with a non-thread-safe key are relying on an unsound
  contract; rejecting those call sites is the intended compatibility correction.
- The scope is limited to the P0 thread-safety guarantee. Runtime lock-range interoperability and
  unrelated findings are separate features.
- No new public locking operation is required; the implementation mechanism will be selected during
  planning.
- Whether a lock has a transfer or sharing capability is decided at compile time. Regression checks
  that report that decision are the authoritative validation; runtime stress tests cannot prove a
  type-level safety guarantee.
- A program that needs a capability the lock lacks is rejected before execution by the language's own
  thread-boundary rules. The regression suite measures the capability and does not itself compile
  rejected programs; the rejection of representative programs is observed once by compiling them,
  and that observation is kept in the feature's execution record.
