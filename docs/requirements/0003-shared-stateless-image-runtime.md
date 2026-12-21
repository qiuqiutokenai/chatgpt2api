# 0003: Shared stateless image runtime

Status: pending-verification

- Owner: unassigned
- Created: 2026-12-21
- Updated: 2026-12-21
- Related issues/ADRs: [ADR 0005](../adr/0005-share-image-runtime-across-instances.md)

## Problem and user outcome

The service must run as multiple API instances behind a load balancer so
bandwidth can be spread across machines. Those instances must share Upstream
Account membership, per-account image concurrency, and the current image-quota
window. Image responses stay `b64_json`, so generated files may remain on the
instance that created them.

## Current behavior and evidence

Before this change, account records could already live in PostgreSQL, but
image slot counts, quota consumption, and the in-memory account snapshot were
process-local. Image selection also preflighted upstream quota on every
request. See `services/account_service.py` and ADR 0004.

## Scope

- In scope: shared PostgreSQL runtime for image slots and quota windows
- In scope: revision-based account snapshot refresh across instances
- In scope: keep first-account selection order
- In scope: skip per-request upstream quota preflight
- In scope: allow unknown quota until an upstream error pauses the account
- In scope: cluster-leader account lifecycle maintenance

## Non-goals

- Shared gallery files, Image Tasks, or live monitor windows
- Shared proxy-node image concurrency
- Shared Account Processing Concurrency
- Redis or another coordination service

## Domain language

Use existing terms from [`../../CONTEXT.md`](../../CONTEXT.md). The shared
runtime owns image slot leases and the current quota window; it does not own
Upstream Account identity.

## Unique owners

| Concern | Authoritative owner | Interface consumed by others | Forbidden mirror or fallback |
| --- | --- | --- | --- |
| Account membership and durable status | `AccountService` / Account Repository | Account snapshots and revisions | Process-only account copies as scheduling truth |
| Image slot occupancy | `ImageAccountRuntimeRepository` | `try_acquire` / `release_lease` | Process-local `_image_inflight` as the cluster limit |
| Current quota window | `ImageAccountRuntimeRepository` | `consume_quota` / `replace_quota` | Lifetime `success` counts |
| Image selection order | `AccountService` | `get_available_access_token` | Per-instance round robin |

## Backend Modules and Interfaces

`AccountService.get_available_access_token` remains the selection Interface.
It now acquires a shared lease and renews the Access Token when needed.
`mark_image_result` releases the lease and consumes shared quota when the
attempt used quota.

## Frontend interaction and responsive behavior

The accounts page continues to render backend `image_inflight` and quota
projections. No layout change is required.

## Persistence impact

New Application Database tables: `image_account_runtime`,
`image_account_slot_leases`, and `image_runtime_instances`. Existing databases
receive them through `create_all` at startup. Runtime rows can be rebuilt from
account snapshots; leases are ephemeral.

## Concurrency, security, and failure behavior

Acquire and consume use short database transactions. A busy account is skipped
so selection can continue from the next account. Waiters poll through one
coordinator per instance. Instance crash recovery depends on lease TTL and
heartbeat expiry. Tokens are not written to the new tables.

## Acceptance criteria

- [ ] Two services sharing one database cannot exceed `image_account_concurrency` on the same account.
- [ ] A known quota of 1 consumed on one instance makes the other instance skip that account.
- [ ] Unknown quota accounts remain selectable until an upstream error pauses them.
- [ ] Deleting an account on one instance removes it from the other instance's next selection.
- [ ] Selection still starts from the first eligible account.

## Verification matrix

| Acceptance criterion | Verification level | Evidence required | Status |
| --- | --- | --- | --- |
| Shared concurrency | unit | `tests/test_shared_image_account_runtime.py` passed | passed |
| Shared known quota | unit | `tests/test_shared_image_account_runtime.py` passed | passed |
| Unknown quota allowed | unit | `tests/test_shared_image_account_runtime.py` passed | passed |
| Cross-instance delete | unit | `tests/test_shared_image_account_runtime.py` passed | passed |
| First-account order | unit | `tests/test_image_account_first_match.py` passed | passed |

## Documentation and CHANGELOG impact

Update `CONTEXT.md`, ADR 0005, storage, deployment, backend/system maps,
image-failure handling, and `CHANGELOG.md`.

## ADR requirement

Required. Shared runtime ownership changes the persistence and concurrency
boundary recorded by ADR 0004.

## Rollback

Stop the extra instances and keep a single process. Runtime tables can remain;
they are unused as cluster coordination when only one process writes leases.

## Unresolved questions

- None
