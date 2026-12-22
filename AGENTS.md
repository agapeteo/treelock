# TreeLock Agent Instructions

## Spec Kit workflow

This repository uses GitHub Spec Kit. Project infrastructure lives in `.specify/`, and feature
artifacts live in `specs/`.

Follow this sequence for feature work:

1. Read `.specify/memory/constitution.md`.
2. Use `.specify/commands/speckit.specify.md` to create the specification.
3. Use `.specify/commands/speckit.plan.md` to create the implementation plan.
4. Use `.specify/commands/speckit.tasks.md` to generate vertical TDD tasks.
5. Use `.specify/commands/speckit.analyze.md` to check artifact consistency.
6. Use `.specify/commands/speckit.implement.md` to execute the tasks.

The `.agents/` and `.codex/` paths may be app-managed read-only mounts. The canonical, tracked
command definitions are therefore kept under `.specify/commands/` using Spec Kit's generic
integration. Treat a request such as `/speckit.specify`, `/speckit.plan`, `/speckit.tasks`, or
`/speckit.implement` as an instruction to read and follow the matching command file.

## Mandatory TDD policy

All production behavior changes use one vertical RED-GREEN-REFACTOR cycle at a time:

1. RED: write one public-interface behavioral test and run it to observe the expected failure.
2. GREEN: write the minimum production code to pass that test, then run focused and regression tests.
3. REFACTOR: only while green, improve structure and rerun tests.
4. Repeat for the next behavior.

Do not batch all tests before all implementation. Prefer integration-style tests through public
APIs, do not test private details, and mock only true system boundaries.

For Rust code changes, finish with:

```bash
cargo test --all-targets
cargo fmt --all -- --check
cargo clippy --all-targets --all-features
```
