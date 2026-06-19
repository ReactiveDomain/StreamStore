# PostgreSQL Port — Stage Review Process

_Date: 2026-06-19. Companion to [postgres-implementation-plan.md](postgres-implementation-plan.md)._

## Purpose

Each implementation **layer** (0–6) has an **automated gate** (tests, grep checks, CI) and a **user review gate** (formal stage review document). The automated gate proves mechanics; the stage review records human judgment that scope, semantics, and risk are acceptable before the next layer starts.

## When to write a stage review

| Trigger | Action |
|---|---|
| Layer N automated gate is green | Author `docs/postgres-stage-reviews/stage-review-layer-NN-<short-name>.md` |
| Layer N review **approved** | Update [postgres-stage-reviews/README.md](postgres-stage-reviews/README.md) index |
| Layer N+1 work begins | Prior layer review must be **Approved** or **Approved with conditions** |

Do **not** start layer N+1 until layer N stage review is filed and acknowledged.

## Roles

| Role | Responsibility |
|---|---|
| **Author** | Engineer who completed the layer; fills evidence and self-assessment |
| **Reviewer** | Tech lead or designated reviewer; records decision and conditions |
| **Observer** | Optional; ops, security, or product for layers 4–6 |

## Document location and naming

```
docs/postgres-stage-reviews/
  README.md                              # index of all stage reviews
  stage-review-layer-00-foundation.md
  stage-review-layer-01-write-core.md
  ...
  stage-review-layer-06-ops-signoff.md
```

**Naming:** `stage-review-layer-NN-<kebab-case-short-name>.md` where `NN` is `00`–`06`.

## Stage review template

Copy the block below into a new file for each layer. Replace bracketed placeholders.

---

```markdown
# Stage Review — Layer [N]: [Title]

| Field | Value |
|---|---|
| **Layer** | [0–6] |
| **Title** | [e.g. Write core] |
| **Author** | [name] |
| **Reviewer** | [name or _pending_] |
| **Review date** | [YYYY-MM-DD] |
| **Decision** | _Pending_ / **Approved** / **Approved with conditions** / **Rejected** |
| **Plan reference** | [postgres-implementation-plan.md](../postgres-implementation-plan.md) § Implementation sequence, Layer [N] |
| **PR / branch** | [link or branch name] |

## Summary

[2–4 sentences: what this layer delivered and why it matters.]

## Scope

### In scope (completed)

- [ ] …

### Explicitly out of scope (verified absent)

- [ ] …

## Automated gate evidence

| Check | Command / artifact | Result | Date |
|---|---|---|---|
| Layer gate tests | | Pass / Fail | |
| SQLite regression | `dotnet test --filter "Backend!=SqliteOnly"` | | |
| Postgres gate (if applicable) | | | |
| Accumulated Postgres suite (optional) | | | |

## Layer-specific review checklist

[Copy checklist from implementation plan “User review gate” row for this layer. Mark each item Pass / Fail / N/A with one-line evidence.]

## Code and design notes

[Non-obvious decisions, dialect splits, files touched, anything reviewers must not miss.]

## Risks and mitigations

| Risk | Severity | Mitigation / follow-up |
|---|---|---|
| | | |

## Conditions (if Approved with conditions)

1. …

## Open items carried forward

- [ ] …

## Reviewer sign-off

**Decision:** [Approved / Approved with conditions / Rejected]

**Reviewer:** [name]

**Date:** [YYYY-MM-DD]

**Comments:**

> …
```

---

## Review decision definitions

| Decision | Meaning |
|---|---|
| **Approved** | Layer N complete; layer N+1 may start |
| **Approved with conditions** | Layer N+1 may start; listed conditions must be tracked to closure before production sign-off |
| **Rejected** | Layer N incomplete; fix and re-submit review |

## Linking reviews to the plan

After each review is **Approved**:

1. Add a row to [postgres-stage-reviews/README.md](postgres-stage-reviews/README.md).
2. Optionally note in PR: `Layer N review: approved — see docs/postgres-stage-reviews/stage-review-layer-NN-….md`.

## Production sign-off

Layer 6 stage review **Approved** is necessary but not sufficient for production. The implementation plan [sign-off criteria](postgres-implementation-plan.md#sign-off-criteria) (CI on Postgres, scale `EXPLAIN`, ops notes) must also be complete.

## Related documents

- [postgres-implementation-plan.md](postgres-implementation-plan.md) — layers, gates, sign-off checklist
- [postgres-implementation-research.md](postgres-implementation-research.md) — rationale and ops constraints
- [postgres-stage-reviews/](postgres-stage-reviews/) — filed stage reviews
