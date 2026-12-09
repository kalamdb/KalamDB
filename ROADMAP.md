# KalamDB roadmap

[Home](README.md) · [Documentation](https://kalamdb.org/docs) · [Releases](https://github.com/kalamdb/KalamDB/releases) · [Open issues](https://github.com/kalamdb/KalamDB/issues)

KalamDB brings PostgreSQL-compatible SQL, realtime queries, server functions, durable messaging and distributed storage together in a single Rust binary. Our direction is to make that foundation more useful for web, mobile, cloud-native and AI applications: richer live SQL, safe development branches, flexible data placement and a consistent developer experience across languages.

This is a living roadmap, not a release schedule or a commitment to specific delivery dates. Features described as planned or exploratory are not advertised as available today. Linked issues hold the implementation details, dependencies and acceptance criteria.

## At a glance

| Workstream | Direction | Tracking |
| --- | --- | --- |
| [Advanced realtime SQL](#advanced-realtime-sql) | JOINs, aggregates and resilient subscriptions | [#414](https://github.com/kalamdb/KalamDB/issues/414) |
| [Database branching and merging](#database-branching-and-merging) | Isolated data and schema branches, review, rebase and merge | [#363](https://github.com/kalamdb/KalamDB/issues/363) |
| [Distributed database](#distributed-database) | Colocation, configurable sharding and cross-group transactions | [#440](https://github.com/kalamdb/KalamDB/issues/440) |
| [SDK ecosystem and local-first apps](#sdk-ecosystem-and-local-first-apps) | Java and Go SDKs, stronger offline sync and cross-language contracts | [#459](https://github.com/kalamdb/KalamDB/issues/459), [#424](https://github.com/kalamdb/KalamDB/issues/424) |
| [Search and AI](#search-and-ai) | Full-text and vector search, hybrid retrieval and graph queries | [#330](https://github.com/kalamdb/KalamDB/issues/330), [#333](https://github.com/kalamdb/KalamDB/issues/333), [#378](https://github.com/kalamdb/KalamDB/issues/378) |
| [Serverless and cloud](#serverless-and-cloud) | Faster startup, lower resource usage and isolated instances | [#465](https://github.com/kalamdb/KalamDB/issues/465), [#466](https://github.com/kalamdb/KalamDB/issues/466) |
| [Security and operational maturity](#security-and-operational-maturity) | Stronger access policies, runtime limits, compatibility and reliability | [#377](https://github.com/kalamdb/KalamDB/issues/377), [#384](https://github.com/kalamdb/KalamDB/issues/384) |
| [Storage and query performance](#storage-and-query-performance) | Streaming results, efficient versioned storage and evaluation of new formats | [#420](https://github.com/kalamdb/KalamDB/issues/420), [#469](https://github.com/kalamdb/KalamDB/issues/469) |

```mermaid
flowchart TD
    A["KalamDB today<br/>SQL · Realtime · Functions · Pub/Sub · Raft"]
    A --> B["Richer application APIs"]
    A --> C["Safer development workflows"]
    A --> D["Scalable data infrastructure"]
    B --> E["Live JOINs and aggregates"]
    B --> F["Java and Go SDKs · Offline sync"]
    B --> G["Text, vector and hybrid search"]
    C --> H["Data and schema branches"]
    H --> I["Review · Rebase · Merge"]
    D --> J["Placement and sharding"]
    J --> K["Cross-group transactions"]
    D --> L["Serverless and storage efficiency"]
```

*Conceptual workstreams, not a release timeline. Security, correctness, compatibility and operational readiness apply across all of them.*

## Foundation already delivered

The roadmap builds on the capabilities in the existing releases. These are highlights, not an exhaustive changelog or a claim of full PostgreSQL feature parity.

| Milestone | Highlights |
| --- | --- |
| [0.6 release line](https://github.com/kalamdb/KalamDB/tree/v0.6.0-rc.0) | USER, SHARED and STREAM tables; live queries; durable topics and consumers; per-user storage isolation; vector embeddings; tiered RocksDB/Parquet storage; Raft clustering; PostgreSQL extension; CLI, admin UI and SDKs. |
| [0.7 release line](https://github.com/kalamdb/KalamDB/tree/v0.7.1) | SQL-defined server functions and durable topic triggers, nested types and shared serialization, scalar secondary indexes, schema-first generated application contracts and CLI development workflows. |
| [0.8 release line](https://github.com/kalamdb/KalamDB/blob/main/docs/releases/0.8.0.md) | Unified PostgreSQL dialect and PGWire execution path, schemas and PostgreSQL types, prepared statements, transaction/savepoint support, catalog introspection and shared binary framing. |
| [0.9 release line](https://github.com/kalamdb/KalamDB/blob/main/docs/releases/0.9.0.md) | Unified versioned table processing, atomic commits inside one Raft group, OpenRaft 0.10, optimized SQL and storage hot paths; continuing SDK and offline-sync improvements. |

The current SDK ecosystem includes TypeScript/JavaScript, React, Dart/Flutter, Rust and Python. Flutter offline synchronization and Python schema-generated bindings are documented in the [Flutter Sync README](link/sdks/dart/sync/README.md) and [Python SDK README](link/sdks/python/README.md). Cross-Raft-group atomic transactions and live multi-table SQL remain roadmap items.

## Advanced realtime SQL

**Goal:** subscribe to a relational query once and keep its result up to date, without manually stitching together multiple subscriptions.

- [ ] Support live queries containing eligible multi-table `JOIN` expressions.
- [ ] Support reactive `GROUP BY`, `HAVING`, and aggregate results (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`).
- [ ] Reevaluate or update the query result when a committed change affects any of its dependent tables.
- [ ] Retain the efficient single-table delta path; use bounded client-side joins where safe and coalesced server refresh for more complex eligible queries.
- [ ] Preserve authorization, per-user isolation, snapshot-to-live handoff, reconnect behavior and bounded resource usage.
- [ ] Improve durable checkpoints, replay, acknowledgement and flow control across SDKs.

For example, an application could subscribe to a conversation and its message count with one SQL query:

```sql
-- Illustrative future live subscription; not a currently supported live query shape.
SELECT c.id, c.title, COUNT(m.id) AS message_count
FROM chat.conversations AS c
LEFT JOIN chat.messages AS m ON m.conversation_id = c.id
GROUP BY c.id, c.title;
```

```mermaid
flowchart LR
    A["Conversations"] --> C["Authorized live query"]
    B["Messages"] --> C
    C --> D["Bounded JOIN or<br/>change-triggered refresh"]
    D --> E["One logical result"]
    E --> F["App / SDK"]
```

The initial design prioritizes correct results over a general incremental SQL engine. Unsupported or unbounded query shapes must fail explicitly instead of returning partial results.

**Tracking:** [Live JOINs and aggregates #414](https://github.com/kalamdb/KalamDB/issues/414) · [Subscription readiness #428](https://github.com/kalamdb/KalamDB/issues/428) · [Durable acknowledgements #368](https://github.com/kalamdb/KalamDB/issues/368).

## Database branching and merging

**Goal:** give developers and AI agents an isolated, production-derived environment where they can modify both data and application definitions, test the result, and safely publish reviewed changes.

- [ ] Create a branch from a consistent data and catalog snapshot without copying the entire database.
- [ ] Keep branch writes, schema changes, views, functions, triggers, indexes and policies isolated from the parent.
- [ ] Support branch-bound clients and isolated live subscriptions for supported query shapes.
- [ ] Compare a branch against its base and the current parent; preview data and schema differences.
- [ ] Rebase long-lived branches and surface concurrent changes or conflicts.
- [ ] Generate a reviewable merge plan, validate constraints and migrations, and merge approved changes back into the parent.
- [ ] Keep branch-only test data out of development publishes unless explicitly selected.
- [ ] Discard branches, release retained history and keep normal parent tiering/compaction working.
- [ ] Explore optional Git/CLI integration for branch and pull-request workflows.

```mermaid
flowchart TD
    A["Main at fork point<br/>Data + catalog snapshot"] --> B["Main continues serving traffic"]
    A --> C["Isolated development branch"]
    C --> D["Modify data, schema and functions"]
    D --> E["Test and preview"]
    E --> F["Compare BASE / BRANCH / MAIN"]
    B --> F
    F --> G{"Conflicts or blockers?"}
    G -->|Yes| H["Resolve or rebase"]
    H --> E
    G -->|No| I["Review merge plan"]
    I --> J["Publish approved changes to main"]
    E -->|Discard| K["Release branch"]
```

A branch is more than a copy of a database: the proposed workflow is an isolated development environment with explicit publishing semantics. Merge operations must respect supported transaction boundaries, and production-derived data remains subject to authorization.

**Tracking:** [Full branching design #363](https://github.com/kalamdb/KalamDB/issues/363) · [Versioning and replay #359](https://github.com/kalamdb/KalamDB/issues/359).

## Distributed database

**Goal:** scale from a single process to a cluster while keeping common operations local and providing explicit, recoverable guarantees for distributed operations.

Today, supported explicit transactions commit atomically within a single owning Raft group. Cross-group writes are rejected rather than silently committed in separate groups.

- [ ] Unify USER and SHARED group placement for standalone and colocated workloads.
- [ ] Support explicit colocation of related tables and transaction-aware placement.
- [ ] Add declarative placement and configurable hash/range sharding with stable routing.
- [ ] Make query planning shard-aware and expose placement in query diagnostics.
- [ ] Add crash-safe migrations, online resharding and data rebalancing.
- [ ] Implement recoverable Raft-backed cross-group transactions while preserving the single-group fast path.
- [ ] Define consistent distributed snapshot visibility and commit-aware live cursors separately from atomic commit.
- [ ] Explore replicated reference tables for efficient local reads and joins.
- [ ] Add prepared transactions and XA interoperability for external transaction coordinators, separately from internal cross-group commit.

```mermaid
flowchart TD
    A["SQL transaction"] --> B["Placement-aware planning"]
    B --> C{"One owning Raft group?"}
    C -->|Yes| D["Single-group atomic commit"]
    C -->|No| E["Planned distributed coordinator"]
    E --> F["Raft group A"]
    E --> G["Raft group B"]
    F --> H["Durable commit or abort decision"]
    G --> H
```

The distributed branch in this diagram is a future design. Both atomic outcomes and snapshot visibility require independent correctness and recovery tests.

**Tracking:** [Placement and distributed transactions epic #440](https://github.com/kalamdb/KalamDB/issues/440) · [Colocation #442](https://github.com/kalamdb/KalamDB/issues/442) · [Sharding #443](https://github.com/kalamdb/KalamDB/issues/443) · [Routing #444](https://github.com/kalamdb/KalamDB/issues/444) · [Resharding #446](https://github.com/kalamdb/KalamDB/issues/446) · [Cross-group 2PC #447](https://github.com/kalamdb/KalamDB/issues/447) · [Distributed MVCC #448](https://github.com/kalamdb/KalamDB/issues/448) · [Hash/range partitions #449](https://github.com/kalamdb/KalamDB/issues/449) · [Reference tables #450](https://github.com/kalamdb/KalamDB/issues/450) · [XA #432](https://github.com/kalamdb/KalamDB/issues/432).

## SDK ecosystem and local-first apps

**Goal:** expose the same KalamDB concepts through idiomatic APIs across languages rather than make applications implement the realtime protocol, retry handling or authentication themselves.

| SDK | Direction |
| --- | --- |
| [TypeScript / JavaScript](link/sdks/typescript/client/) and [React](link/sdks/typescript/react/) | Available; continue improving typed SQL, subscriptions and consumer APIs. |
| [Dart / Flutter](link/sdks/dart/link/) and [Flutter Sync](link/sdks/dart/sync/) | Available; strengthen offline recovery, outbox and resume handling, and expand platform coverage. |
| [Rust](link/sdks/rust/) | Available; continue evolving shared protocol and client capabilities. |
| [Python](link/sdks/python/) | Available; expand generated schema contracts and workflows for agents and services. |
| **Java (JVM)** | Planned native KalamDB client, with Kotlin-friendly APIs. JDBC access is already supported through PGWire. |
| **Go** | Planned client for cloud-native services, microservices, workers and infrastructure. |
| **.NET / C#** | Exploratory; evaluate demand and maintenance cost. |

- [ ] Build Java and Go SDKs for SQL, authentication, live subscriptions, consumer groups and reconnect/resume.
- [ ] Evaluate schema generation and typed function/table contracts for the new SDKs.
- [ ] Maintain protocol and cross-language conformance tests, including lossless 64-bit identifiers and version checkpoints.
- [ ] Unify SDK authentication and document server/SDK compatibility.
- [ ] Strengthen offline-first sync, durable outbox, snapshot/replay and recovery on Flutter.
- [ ] Expand Flutter desktop and web support with runtime and packaging tests.
- [ ] Improve project templates, migration tooling and documentation.

Java and Go are proposed new SDK deliverables; detailed implementation issues, package names and release targets have not yet been assigned.

**Tracking:** [Offline sync reliability #459](https://github.com/kalamdb/KalamDB/issues/459) · [Flutter platform support #424](https://github.com/kalamdb/KalamDB/issues/424) · [64-bit contracts #426](https://github.com/kalamdb/KalamDB/issues/426) · [Unified authentication #342](https://github.com/kalamdb/KalamDB/issues/342) · [SDK compatibility #500](https://github.com/kalamdb/KalamDB/issues/500).

## Search and AI

**Goal:** enable richer retrieval and relationship-aware applications using the same database, SQL model and authorization rules.

- [ ] Add full-text search with dedicated Tantivy indexes, including index lifecycle for cold storage.
- [ ] Align vector search with native DataFusion capabilities and improve query/index integration.
- [ ] Explore combining full-text, vector similarity and relational filters in hybrid retrieval.
- [ ] Explore SQL/PGQ property graph queries over existing relational tables.
- [ ] Evaluate performance, access control and index correctness across hot and cold data.

Vector search is already part of KalamDB; this work expands the search experience. Hybrid retrieval is an exploratory direction, not a committed interface.

**Tracking:** [Full-text indexes #330](https://github.com/kalamdb/KalamDB/issues/330) · [Vector alignment #333](https://github.com/kalamdb/KalamDB/issues/333) · [Property graph proposal #378](https://github.com/kalamdb/KalamDB/issues/378).

## Serverless and cloud

**Goal:** make independent KalamDB instances economical to run on demand, with fast startup and predictable resource consumption.

- [ ] Benchmark and optimize cold startup and first-query latency.
- [ ] Reduce idle memory and CPU usage and evaluate safe idle shutdown and wake-up.
- [ ] Improve isolation of storage, network and compute resources between instances.
- [ ] Evaluate lifecycle orchestration for lightweight on-demand deployments.
- [ ] Keep local self-hosting and single-binary deployment first-class.

Managed-cloud capabilities and lifecycle targets are design directions; no hosting availability or service-level guarantees are implied.

**Tracking:** [Cold startup #465](https://github.com/kalamdb/KalamDB/issues/465) · [Instance resource isolation #466](https://github.com/kalamdb/KalamDB/issues/466).

## Security and operational maturity

**Goal:** continuously improve correctness, least-privilege access and the operational experience as the engine expands.

- [ ] Extend access policies to row, column and operation-level authorization.
- [ ] Add configurable per-function execution time, memory and warm-isolate limits.
- [ ] Unify scheduled function execution with job tracking and retries.
- [ ] Continue PostgreSQL compatibility verification across drivers, tools, catalogs, SQL semantics and permissions.
- [ ] Continue security hardening, dependency maintenance, isolation tests and deployment guidance.
- [ ] Improve observability, backup/restore verification, upgrade tooling and failure recovery.

**Tracking:** [Access policies #377](https://github.com/kalamdb/KalamDB/issues/377) · [Function limits #384](https://github.com/kalamdb/KalamDB/issues/384) · [Scheduled jobs #416](https://github.com/kalamdb/KalamDB/issues/416) · [PostgreSQL compatibility #397](https://github.com/kalamdb/KalamDB/issues/397) · [Release readiness #398](https://github.com/kalamdb/KalamDB/issues/398) · [Deployment security #471](https://github.com/kalamdb/KalamDB/issues/471).

## Storage and query performance

**Goal:** preserve the simple single-engine architecture while reducing latency, memory, storage costs and unnecessary data copies.

- [ ] Optimize versioned-table MVCC merging, Arrow batching and DML allocations.
- [ ] Stream SQL record batches end to end instead of collecting complete result sets before transmission.
- [ ] Evaluate index-backed current-row, change-log and history access patterns using the existing storage engine.
- [ ] Optimize the V8/Rust function data boundary with profiling and schema-aware serialization.
- [ ] Explore Vortex columnar storage and Foyer hot-storage alternatives; adopt only if measured benefits justify the complexity.
- [ ] Continue benchmarking hot/cold queries, transactions, live subscriptions, startup and cluster operations.

**Tracking:** [Versioned-table optimization #469](https://github.com/kalamdb/KalamDB/issues/469) · [History access #468](https://github.com/kalamdb/KalamDB/issues/468) · [RecordBatch streaming #420](https://github.com/kalamdb/KalamDB/issues/420) · [Function boundary #452](https://github.com/kalamdb/KalamDB/issues/452) · [Vortex #36](https://github.com/kalamdb/KalamDB/issues/36) · [Foyer #34](https://github.com/kalamdb/KalamDB/issues/34).

## Contributing to the roadmap

The items above may evolve as feedback, implementation constraints and benchmarks clarify their scope. We welcome use cases, design feedback, test cases and contributions. A feature should graduate from the roadmap to the README's available capabilities only when its supported scope is implemented, tested and documented.

- Follow or discuss the linked tracking issues.
- [Open a feature request](https://github.com/kalamdb/KalamDB/issues/new) for new ideas.
- See the [development setup](docs/development/development-setup.md) to contribute code.
- Follow [releases](https://github.com/kalamdb/KalamDB/releases) for shipped functionality.

[Back to the README](README.md)
