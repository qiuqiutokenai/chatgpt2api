---
status: accepted
---

# Share image runtime state across instances

Image account concurrency, the current image-quota window, and in-flight slot
leases are cluster runtime state. They live in the Application Database so
every stateless API instance observes the same remaining capacity. Account
records remain in the Account Repository; the new runtime tables do not become
a second account store.

Image selection no longer preflights upstream quota on every request. A known
remaining quota is decremented in the shared runtime after a consumed image.
When that remaining count reaches zero, the account is marked `限流`. Unknown
or unlimited windows stay selectable until an upstream error pauses the
account for verification. Selection still starts from the first eligible
account in pool order.

Each instance heartbeats its leases. Expired leases and stale instance
heartbeats return capacity to the pool. Account lifecycle maintenance runs on
one leader instance at a time.

## Consequences

Multi-instance deployments must share one PostgreSQL Application Database.
SQLite remains valid for a single process. Image files, Image Tasks, and live
monitor windows stay instance-local; public image APIs that return `b64_json`
do not need shared asset reads. Proxy-node image concurrency and Account
Processing Concurrency remain process-local.
