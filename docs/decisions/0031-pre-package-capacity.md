# 0031: Pre-package capacity admission

Purpose: supersede only capacity aspects of [0030](0030-archive-retention-and-delete-safety.md).

Date: 2026-11-30

## Decision

- Decision: measure used space as `used / (used + unprivileged available)`, excluding root-reserved blocks.
- Decision: before local packaging, estimate required bytes from eligible unregistered closed packs plus overhead. If available bytes are insufficient, safely prune oldest eligible packs before packaging, even below the high-water threshold.
- Preserve 0030 safeguards and policy: 90% high / 80% low hysteresis, newest-day preservation, prune cap, manifest safeguards, post-archive verification and raw cleanup.
- If capacity remains insufficient, skip packaging and log the reason. Serialize local pack and archive operations.
- No routine scheduling change.

## Why

- Inferred: pre-admission prevents a pack attempt that cannot fit while avoiding unnecessary pruning when enough space remains.

## Consequences

- Inferred: pack and archive work cannot overlap locally; no new timer or recurring schedule is introduced.
