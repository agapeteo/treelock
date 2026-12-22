# Spec Kit in TreeLock

This project is initialized with GitHub Spec Kit `0.15.2.dev0`. The generated infrastructure is in
`.specify/`; new feature specifications are created under `specs/`.

## Workflow

Ask the coding agent to follow the matching tracked command definition:

```text
/speckit.specify <feature description>
/speckit.plan
/speckit.tasks
/speckit.analyze
/speckit.implement
```

Optional commands are `/speckit.clarify`, `/speckit.checklist`, `/speckit.converge`, and
`/speckit.taskstoissues`.

The project constitution makes RED-GREEN-REFACTOR mandatory. Generated tasks must use vertical
tracer bullets: one failing behavioral test, the minimum implementation to pass it, then optional
refactoring while green. Tests are not an optional phase and must not be generated in bulk ahead of
implementation.

## Updating Spec Kit

Review project-specific files before refreshing generated infrastructure, especially:

- `.specify/memory/constitution.md`
- `.specify/templates/plan-template.md`
- `.specify/templates/tasks-template.md`
- `.specify/commands/speckit.tasks.md`
- `.specify/commands/speckit.implement.md`

The Codex app mounts `.agents/` and `.codex/` read-only in this workspace, so initialization uses
Spec Kit's generic integration with tracked command definitions in `.specify/commands/`. Run a
refresh with:

```bash
specify init --here --force --integration generic \
  --integration-options="--commands-dir .specify/commands"
```

After refreshing, reapply and review the project-specific TDD customizations above before committing.
