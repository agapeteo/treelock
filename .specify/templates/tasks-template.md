---

description: "Task list template for feature implementation"
---

# Tasks: [FEATURE NAME]

**Input**: Design documents from `/specs/[###-feature-name]/`

**Prerequisites**: plan.md (required), spec.md (required for user stories), research.md, data-model.md, contracts/

**Tests**: Tests are MANDATORY for production behavior. Organize work as repeated, vertical
RED → GREEN → REFACTOR tracer bullets; never as all tests followed by all implementation.

**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (e.g., US1, US2, US3)
- Include exact file paths in descriptions

## Path Conventions

- **Single project**: `src/`, `tests/` at repository root
- **Web app**: `backend/src/`, `frontend/src/`
- **Mobile**: `api/src/`, `ios/src/` or `android/src/`
- Paths shown below assume single project - adjust based on plan.md structure

<!--
  ============================================================================
  IMPORTANT: The tasks below are SAMPLE TASKS for illustration purposes only.

  The /speckit.tasks command MUST replace these with actual tasks based on:
  - User stories from spec.md (with their priorities P1, P2, P3...)
  - Feature requirements from plan.md
  - Entities from data-model.md
  - Endpoints from contracts/

  Tasks MUST be organized by user story so each story can be:
  - Implemented independently
  - Tested independently
  - Delivered as an MVP increment

  DO NOT keep these sample tasks in the generated tasks.md file.
  ============================================================================
-->

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Project initialization and basic structure

- [ ] T001 Create project structure per implementation plan
- [ ] T002 Initialize [language] project with [framework] dependencies
- [ ] T003 [P] Configure linting and formatting tools

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core infrastructure that MUST be complete before ANY user story can be implemented

**⚠️ CRITICAL**: No user story work can begin until this phase is complete

Examples of foundational tasks (adjust based on your project):

- [ ] T004 Setup database schema and migrations framework
- [ ] T005 [P] Implement authentication/authorization framework
- [ ] T006 [P] Setup API routing and middleware structure
- [ ] T007 Create base models/entities that all stories depend on
- [ ] T008 Configure error handling and logging infrastructure
- [ ] T009 Setup environment configuration management

**Checkpoint**: Foundation ready - user story implementation can now begin in parallel

---

## Phase 3: User Story 1 - [Title] (Priority: P1) 🎯 MVP

**Goal**: [Brief description of what this story delivers]

**Independent Test**: [How to verify this story works on its own]

### Tracer Bullet 1: [Smallest Observable Behavior]

> **RED**: Add one test through the public interface, run it, and confirm it fails for the expected
> reason. **GREEN**: Implement only enough to pass. **REFACTOR**: Clean up only after GREEN.

- [ ] T010 [US1] RED: Add focused behavioral test `[test_name]` in [test file]; run `[focused command]` and confirm `[expected failure]`
- [ ] T011 [US1] GREEN: Implement the minimum behavior in [source file]; run `[focused command]` and the relevant regression suite
- [ ] T012 [US1] REFACTOR: Improve [specific design concern] while green and rerun tests (omit when no cleanup is justified)

### Tracer Bullet 2: [Next Observable Behavior]

- [ ] T013 [US1] RED: Add focused behavioral test `[next_test_name]` in [test file]; run it and confirm `[expected failure]`
- [ ] T014 [US1] GREEN: Implement only the next behavior in [source file] and rerun focused/regression tests

**Checkpoint**: At this point, User Story 1 should be fully functional and testable independently

---

## Phase 4: User Story 2 - [Title] (Priority: P2)

**Goal**: [Brief description of what this story delivers]

**Independent Test**: [How to verify this story works on its own]

### Tracer Bullet 1: [Smallest Observable Behavior]

- [ ] T015 [US2] RED: Add focused behavioral test `[test_name]` in [test file]; run it and confirm `[expected failure]`
- [ ] T016 [US2] GREEN: Implement the minimum behavior in [source file] and rerun focused/regression tests
- [ ] T017 [US2] REFACTOR: Improve [specific design concern] while green and rerun tests (omit when unnecessary)

**Checkpoint**: At this point, User Stories 1 AND 2 should both work independently

---

## Phase 5: User Story 3 - [Title] (Priority: P3)

**Goal**: [Brief description of what this story delivers]

**Independent Test**: [How to verify this story works on its own]

### Tracer Bullet 1: [Smallest Observable Behavior]

- [ ] T018 [US3] RED: Add focused behavioral test `[test_name]` in [test file]; run it and confirm `[expected failure]`
- [ ] T019 [US3] GREEN: Implement the minimum behavior in [source file] and rerun focused/regression tests
- [ ] T020 [US3] REFACTOR: Improve [specific design concern] while green and rerun tests (omit when unnecessary)

**Checkpoint**: All user stories should now be independently functional

---

[Add more user story phases as needed, following the same pattern]

---

## Phase N: Polish & Cross-Cutting Concerns

**Purpose**: Improvements that affect multiple user stories

- [ ] TXXX [P] Documentation updates in docs/
- [ ] TXXX Cross-cutting cleanup performed only while the full suite is green
- [ ] TXXX Performance optimization across all stories
- [ ] TXXX Add any remaining regression coverage through public interfaces before related fixes
- [ ] TXXX Security hardening
- [ ] TXXX Run quickstart.md validation

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies - can start immediately
- **Foundational (Phase 2)**: Depends on Setup completion - BLOCKS all user stories
- **User Stories (Phase 3+)**: All depend on Foundational phase completion
  - User stories can then proceed in parallel (if staffed)
  - Or sequentially in priority order (P1 → P2 → P3)
- **Polish (Final Phase)**: Depends on all desired user stories being complete

### User Story Dependencies

- **User Story 1 (P1)**: Can start after Foundational (Phase 2) - No dependencies on other stories
- **User Story 2 (P2)**: Can start after Foundational (Phase 2) - May integrate with US1 but should be independently testable
- **User Story 3 (P3)**: Can start after Foundational (Phase 2) - May integrate with US1/US2 but should be independently testable

### Within Each User Story

- Each RED task MUST be run and fail for the expected reason before its paired GREEN task starts
- Each GREEN task MUST be minimal and make its focused test pass
- Optional REFACTOR follows GREEN; tests run again before the next RED
- Never write several RED tests in advance
- Story complete before moving to next priority

### Parallel Opportunities

- All Setup tasks marked [P] can run in parallel
- All Foundational tasks marked [P] can run in parallel (within Phase 2)
- Once Foundational phase completes, all user stories can start in parallel (if team capacity allows)
- A RED/GREEN pair is sequential and MUST NOT be marked `[P]`
- Independent completed-green stories may proceed in parallel across developers
- Different user stories can be worked on in parallel by different team members

---

## Vertical TDD Example: User Story 1

```bash
Task: "RED: add one failing public behavior test"
Task: "GREEN: implement the minimum change and pass focused/regression tests"
Task: "REFACTOR: clean up while green, then rerun tests"
# Only now begin the next RED task.
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1: Setup
2. Complete Phase 2: Foundational (CRITICAL - blocks all stories)
3. Complete Phase 3: User Story 1
4. **STOP and VALIDATE**: Test User Story 1 independently
5. Deploy/demo if ready

### Incremental Delivery

1. Complete Setup + Foundational → Foundation ready
2. Add User Story 1 → Test independently → Deploy/Demo (MVP!)
3. Add User Story 2 → Test independently → Deploy/Demo
4. Add User Story 3 → Test independently → Deploy/Demo
5. Each story adds value without breaking previous stories

### Parallel Team Strategy

With multiple developers:

1. Team completes Setup + Foundational together
2. Once Foundational is done:
   - Developer A: User Story 1
   - Developer B: User Story 2
   - Developer C: User Story 3
3. Stories complete and integrate independently

---

## Notes

- [P] tasks = different files, no dependencies
- [Story] label maps task to specific user story for traceability
- Each user story should be independently completable and testable
- Record the focused command and expected RED failure before implementing
- Complete one RED → GREEN → REFACTOR cycle before starting the next
- Commit after each task or logical group
- Stop at any checkpoint to validate story independently
- Avoid: vague tasks, same file conflicts, cross-story dependencies that break independence
