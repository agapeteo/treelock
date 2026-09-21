<!--
Sync Impact Report
- Version change: 1.0.0 -> 1.1.0 (MINOR: principle added, mandatory review
  guidance expanded; nothing removed or weakened)
- Added principles:
  - VI. Consumer-Agnostic Library (NON-NEGOTIABLE)
- Principle II is unchanged: a VI removal takes its RED from the public
  behaviour the consumer-specific code prevents. Exempting removals from II
  instead would weaken a principle, which Governance classifies as MAJOR.
- Modified sections:
  - Spec Kit Development Workflow: reviews settle Principle VI first.
  - Governance: the exception process covers Principles I-V only.
- Dependent templates and commands:
  - .specify/templates/plan-template.md: updated (VI is the first gate item)
  - AGENTS.md: pending (add VI to the workflow and review summary)
  - SPEC_KIT.md: pending (a Spec Kit refresh must reapply the VI gate in
    plan-template.md along with the TDD customizations)
  - .specify/commands/speckit.implement.md: pending (a VI removal task pairs
    with a RED test of the public behaviour the removed code prevents)
- Compatibility impact: none on the public API.
- Baseline: 1.0.0, previously untracked, was committed unchanged as e92cbef
  immediately before this amendment, so this change reads as a diff.
- Documentation debt at adoption (the closed list Principle VI refers to),
  rewritten before this amendment was committed, by 84c7116:
  - src/lib.rs rustdoc on with_locked_recursive_and_nonrecursive_async said
    "Unused by penpack today", which described a consumer's usage rather than
    a defect it found.
-->
# TreeLock Constitution

## Core Principles

### I. Public Contracts First

TreeLock is a Rust library. Every feature and fix MUST begin with an observable
caller-facing behavior expressed through the public API. Specifications MUST describe
hierarchical key semantics, exact versus recursive scope, sync/async behavior, and failure
behavior without depending on private implementation details. Public API changes MUST include
migration guidance and follow semantic versioning.

### II. RED-GREEN-REFACTOR TDD (NON-NEGOTIABLE)

Every production behavior change MUST use a vertical TDD cycle:

1. **RED**: Add exactly one focused behavioral test through a public interface. Run it and
   record that it fails for the expected reason. A compile failure is acceptable when the
   behavior requires a new public API.
2. **GREEN**: Add the smallest production change that makes that one test pass. Run the focused
   test and the relevant existing suite.
3. **REFACTOR**: Only while green, improve names, structure, duplication, or performance without
   changing behavior. Run the tests after every refactor step.

Then repeat for the next behavior. Plans and task lists MUST pair each RED task with its GREEN
task; they MUST NOT batch all tests before all implementation. Tests MUST describe behavior and
survive internal refactoring. Prefer integration-style tests through `RangeLock`, `SearchKey`, and
other public APIs. Mock only true system boundaries. Documentation-only and mechanical metadata
changes are exempt from producing a failing test, but still require relevant validation.

### III. Concurrency Correctness and Soundness

Mutual exclusion, progress, cancellation, poisoning, and panic recovery are public correctness
properties. Each locking change MUST test identical, ancestor, descendant, and disjoint keys under
deterministic coordination; sleeps alone MUST NOT establish test ordering. Unsafe code is allowed
only when safe Rust cannot express the requirement, with explicit invariants, sound generic bounds,
and regression coverage. Standard-library guards MUST NOT live across `.await` points.

### IV. Sync/Async and Lock-Form Parity

Exact, recursive, and two-key operations—sync and async—MUST share a coherent conflict model.
Whenever one form changes, the plan MUST enumerate interoperability tests against every other
affected form in both acquisition orders. A state-reporting API such as `locked()` MUST agree with
actual acquisition behavior. Fixing one path while leaving a behaviorally equivalent twin broken is
not acceptable.

### V. Small, Reviewable Increments

Prefer the smallest design that satisfies the current behavioral test. Do not add speculative
abstractions or unrelated cleanup during GREEN. Keep generated specifications, plans, and tasks
traceable by user story and test name. Each completed increment MUST leave the repository buildable,
its tests green, and the diff narrow enough to review as one behavior change.

### VI. Consumer-Agnostic Library (NON-NEGOTIABLE)

TreeLock is a general-purpose hierarchical lock library. Its consumers — penpack, and every
application built on penpack — MUST NOT be visible in it. Its public API, key types, semantics,
errors, tests, branch names, and spec directory names and titles MUST be stated in the library's own
vocabulary: keys, paths, ranges, exact and recursive scope, locks, guards and callbacks.

A change is consumer-specific, and MUST be refused, if it adds:

- a consumer's or application's name, or a term used in a consumer's sense (penpack itself;
  penpack's hosts, tenants, content versions or VFS directories, whatever they are called; any
  application's terms), in an identifier, type, error, cargo feature, branch name, or spec
  directory or title. A general word such as `version` or `directory` is not a hit when its meaning
  is defined entirely by the library's contract;
- a key format, separator or depth limit taken from one consumer's layout;
- an API whose contract can only be described in a consumer's concepts, or whose parameters encode
  one consumer feature's sequence of calls;
- locking scope, ordering or timing that encodes one consumer's workflow.

A primitive motivated by one consumer is admissible only when it is stated in the library's own
vocabulary, any consumer can use it unchanged through the public API, it lands as its own
specification and change on this repository's `main` branch before any consumer pins it, and it
satisfies Principles I–V on its own. The change description MUST name the motivating consumer. Prose
MAY name a consumer only as provenance — a marked Motivation note, cross-project verification
evidence, or a rustdoc or changelog note citing the consumer defect a fix addresses (for example
"penpack V029") or the consumer whose compatibility a constraint protects — and every stated
contract MUST hold with the name removed. Tests MAY use
consumer-shaped keys only as opaque paths. Concealing the motivating consumer is itself a violation,
and classification is of the aggregate: a set of changes whose only combined use is one consumer
feature is judged as one change.

Consumer names in prose committed before version 1.1.0 were documentation debt, not CRITICAL
defects; each is listed in the Sync Impact Report and was rewritten before this principle was
committed. That list is closed: a consumer name found later is a violation, not debt.

A violation is a **CRITICAL architectural defect**. It blocks merge and release however correct or
well tested the code is. It is outside the exception process under Governance: no approval given for
one feature and no Complexity Tracking entry waives it; only an amendment of this principle can.
Consumer-specific code is removed, not repaired in place, and a public API already shipped is never
removed to cure prose. A removal follows Principle II: its RED is a test through the public interface
that fails while the consumer-specific behaviour exists — a key or depth the copied layout refuses, an
ordering the consumer's workflow imposes — and removing public API also follows Principle I's
semantic-versioning and migration rules.

**Rationale**: penpack's merge `961ab82` (2026-09-18, rolled back 2026-09-21) brought one
application's administration feature into penpack and moved penpack's storage dependency to a
revision developed on a branch named for that application. TreeLock was not touched, but it sits
under the same consumer, and a library that learns one consumer's layout stops being a library for
anyone else.

## Technical and Quality Constraints

- Language and build system: Rust 2021 and Cargo as declared in `Cargo.toml`.
- Required verification for code changes: focused RED/GREEN commands, `cargo test --all-targets`,
  `cargo fmt --all -- --check`, and `cargo clippy --all-targets --all-features`.
- Concurrency tests MUST use barriers, channels, atomics, or bounded timeouts to prove ordering and
  prevent hangs. Timing sleeps may widen a window but MUST NOT be the sole proof.
- New public APIs MUST have rustdoc explaining semantics, blocking/yielding behavior, panic or
  cancellation behavior, and at least one useful example when non-obvious.
- Dependencies and unsafe blocks MUST have a concrete justification in `plan.md`.
- Pre-existing quality failures MUST be recorded in the plan; touched code MUST NOT add new ones.

## Spec Kit Development Workflow

1. `/speckit.specify` defines prioritized, independently testable behaviors and acceptance
   scenarios.
2. `/speckit.plan` names the public interface, deterministic test strategy, expected RED failure,
   minimal GREEN approach, and relevant regression suite. The Constitution Check is a hard gate.
3. `/speckit.tasks` emits ordered tracer bullets. Each production behavior has adjacent RED and
   GREEN tasks followed by an optional REFACTOR task or checkpoint.
4. `/speckit.analyze` verifies that every requirement maps to a test cycle and that no implementation
   task precedes its RED evidence.
5. `/speckit.implement` executes one RED-GREEN-REFACTOR cycle at a time and records the commands and
   observed results in progress reporting.

Reviews MUST settle Principle VI first, before correctness or concurrency, by scanning the whole
change for consumer and application vocabulary and naming the motivating consumer; a review that
reports no Principle VI classification is incomplete. Reviews MUST reject unobserved RED states,
implementation-first changes, tests coupled to private details, unbounded concurrency tests, or task
plans that use horizontal test/implementation phases.

## Governance

This constitution overrides conflicting generated template guidance. Amendments require a documented
rationale, updated dependent templates/commands, and a semantic version change: MAJOR for removing or
weakening a principle, MINOR for adding a principle or materially expanding enforcement, and PATCH for
clarification. Every plan and review MUST verify compliance. Exceptions to Principles I–V require
explicit user approval and must be recorded under Complexity Tracking in the feature plan; Principle
VI admits no exception.

**Version**: 1.1.0 | **Ratified**: 2026-08-11 | **Last Amended**: 2026-09-21
