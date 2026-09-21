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

Reviews MUST reject unobserved RED states, implementation-first changes, tests coupled to private
details, unbounded concurrency tests, or task plans that use horizontal test/implementation phases.

## Governance

This constitution overrides conflicting generated template guidance. Amendments require a documented
rationale, updated dependent templates/commands, and a semantic version change: MAJOR for removing or
weakening a principle, MINOR for adding a principle or materially expanding enforcement, and PATCH for
clarification. Every plan and review MUST verify compliance. Exceptions require explicit user approval
and must be recorded under Complexity Tracking in the feature plan.

**Version**: 1.0.0 | **Ratified**: 2026-08-11 | **Last Amended**: 2026-08-11
