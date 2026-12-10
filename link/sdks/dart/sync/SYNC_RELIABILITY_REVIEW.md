# Sync interruption and recovery review

This review accompanies PR #527. The changes improve safety and reuse; they do
not establish a lossless, automatically recovering synchronization protocol for
all failure cases. Keep that distinction when evaluating release readiness.

## Shared implementation

`KalamSyncCoordinator` and `Kalam.catchUp` call `applyKalamBatch` for ordering,
checkpoint validation, transactional duplicate filtering, projection writes,
checkpoint commit, and post-commit acknowledgment. Their lifetime policies are
different: a foreground subscription stays open; a catch-up pass has a deadline
and row budget.

Native SDKs share Rust subscription routing, cursor selection, acknowledgment
gating, reconnect, and buffer handling. Dart owns its Drift transaction and the
adapter to application projectors. The Dart bridge honors stream pauses and
reuses decoded event rows when deriving checkpoints. There is no second HTTP
sync engine.

## Failure matrix

| Interruption or fault | Required behavior | Status in this change |
| --- | --- | --- |
| Socket closes before subscribe acknowledgment | Surface/retry the connection failure without advancing a durable cursor | Existing Rust connection lifecycle; full device test still required |
| Connection drops after delivering an uncommitted page | Resume from committed progress, never the received page maximum | Shared Rust cursor and explicit acknowledgment path hardened |
| Application throws halfway through a database transaction | Roll back projected rows and checkpoint together; no acknowledgment | Shared Dart applier with rollback regression tests |
| Commit succeeds but acknowledgment fails | Keep the durable commit; ignore repeated delivery when retrying | Shared Dart applier with lost-ACK regression test |
| Duplicate/late acknowledgment | Do not fetch another page or acknowledge a newer subscription generation | Rust generation/epoch and page matching tests |
| Slow local consumer | Pause pulling; bound queued work; never block all socket commands behind one consumer | Dart pause handling; Rust nonblocking bounded delivery and bounded snapshot buffering |
| Malformed, oversized, or failed-decompression frame | Do not discard it and later acknowledge beyond it | Shared native decoder interrupts the connection |
| Timeout during projection | Stop further delivery; allow the in-flight local transaction to finish before cleanup | Catch-up cancellation and transaction-wait tests |
| Background pass ends early | Report incomplete work so scheduling can retry | `hasMore`/`timedOut` behavior retained and tested |
| One live consumer fails while another succeeds | Do not clear the failed consumer's error and claim all sync is healthy | Per-consumer failure state retained |
| Two devices reuse the same consumer name | Route replay to the exact account, connection, and subscription | Server index lookup uses full `LiveQueryId` |
| Row leaves a WHERE/RLS filter | Deliver removal using the triggering change version | Server revoke payload corrected |
| Update assigns NULL | Preserve the null assignment in the delta | Server projection corrected |
| Replay history is evicted during lookup | Report expired history; do not turn it into an empty successful replay | Coverage and capture use one replay-log lock |
| Initial snapshot interrupted before its fence is safely established | Never substitute a state scan for guaranteed event replay | Uncovered `from` returns `CURSOR_EXPIRED`; automatic reconciliation remains required |
| Process killed, phone rebooted, or background execution revoked | Restart from persisted state when the OS permits another job | OS scheduling belongs in the platform integration; no Android device test performed here |

These are conditional guarantees. Atomicity requires the projector and
checkpoint to use the same database transaction. External effects need durable,
idempotent execution. Tests using thrown exceptions or reopened SQLite files do
not substitute for Android process termination and power-loss tests.

## Why a partial snapshot needs a richer cursor

Suppose a snapshot begins at server version 1000. A device commits its first
page through version 50, then stops. A row in that committed page is deleted at
version 1001. Scanning only currently existing rows after version 50 cannot
describe that deletion. Saving `50` alone does not preserve the original
snapshot fence or prove that the missing change history is still available.

This change makes a `from` request require complete retained events. The server
returns `CURSOR_EXPIRED` when it cannot satisfy that contract. Explicit-ACK
consumers retain their checkpoint and receive the error. This intentionally
changes the previous fallback that could silently use a latest-state scan.
Automatic UI subscriptions can still use their existing explicit fresh-snapshot
recovery policy; a durable event consumer must not infer that lost history was
reconstructed.

A shared subscription that authorization now denies entirely has no indexed
replay handle and returns an error on resume. Treating that as an empty,
successful replay could leave previously visible rows in the local cache.
Route-aware authorization reconciliation remains part of the recovery work.

## Required automatic recovery design

The reusable recovery policy should live in the SDK and server, not be
reimplemented in every application. The remaining coordinated work is:

1. **Durable cursor identity.** Persist the table version domain, query/parameter
   identity, phase, snapshot identifier/fence, last committed snapshot page, and
   last committed replay position. Validate them before comparing versions.
2. **Resumable initial snapshot.** Keep a stable snapshot generation and the
   associated change-history fence. Persist each page atomically. After the last
   page, apply retained changes from the fence before exposing completion.
3. **Finite replay protocol.** Capture a high-water mark, deliver replay in
   bounded pages, and send a completion barrier after all changes through that
   mark. Use the same delivery/commit/acknowledgment engine for live and bounded
   sessions. Never use a quiet socket or initial snapshot marker as completion.
4. **History retention and explicit expiry.** A durable server log or equivalent
   retained tombstones must cover the supported offline window. Current replay
   history is process-local, with 16,384 events per scope and at most 64 scopes.
   Retention policies must define what happens across restart, eviction, table
   recreation, and long offline periods.
5. **Automatic state reconciliation.** For table projections, build an
   account-scoped replacement generation in staging, reconcile deletions, catch
   up from its fence, then atomically publish the replacement. Preserve unsent
   actions and optimistic overlays. Do not erase the active projection before
   replacement succeeds. Arbitrary event consumers cannot reconstruct
   discarded intermediate events from a current-state snapshot.
6. **Byte budgets and fair retry.** Bound decoded bytes, concurrent subscriptions,
   and replay pages as well as event count. Large backlogs must progress in
   bounded passes instead of repeatedly overflowing a fixed replay buffer.
7. **One platform scheduling adapter.** Provide a reusable integration that
   coalesces wake-ups per account, preserves pending work, retries transient
   failures with backoff, and resumes after OS interruption. Network reconnect
   within an active session remains in shared Rust. Authentication failures and
   history gaps must be distinguishable from transient network failures.

The server currently queues retained replay before the WebSocket handler sends
its initial marker and does not paginate that replay by `batchSize`. The
per-subscription pending buffer can overflow before all retained events fit.
This change reports that failure and stops extra conversion work; it does not
claim to make an oversized backlog converge automatically.

## Verification and release gate

The accompanying regression tests cover shared Rust cursor/ACK/buffer logic,
server replay routing and payloads, and Dart transactional application,
cancellation, ownership, and failure reporting. The PR description records the
commands actually completed and any environment blockers. A dedicated PR
workflow runs the focused Dart suites against the checked-out `kalam_link`.

Before release, run the tests with the matching built server and native bridge,
then exercise a real Android device with a slow network, network transitions,
process termination during each transaction boundary, duplicate push bursts,
expired authentication, replay overflow, and server restart. Measure peak
resident memory and completion latency. No device benchmark or universal
no-message-loss claim is made by this change.
