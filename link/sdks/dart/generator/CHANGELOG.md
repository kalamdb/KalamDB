## 0.9.3

- Align the package with the 0.9.3 server and SDK cohort. This release includes the 0.9.4 through 0.9.9 generator work. Require kalam_sync 0.9.3 or later in the 0.9 series.

## 0.9.9

- Generate startup and scoped feed bindings and Drift projections with typed converters from the same schema.

## 0.9.8

- Generate a repository registration from KalamRowCommand getters, preserve Drift type names during clean builds and support scheduled row and standalone operations.

## 0.9.7

- Read @KalamTable policies and @KalamOnReceive, generate joinable queries, scoped history, optimistic flags and row action bindings. Infer action names and optional module namespaces.

## 0.9.6

- Generate local, replica and synced Drift repositories, an opt-in subscription group, occurrence matching, typed patch restrictions and row policy hooks.

## 0.9.5

- Generate Drift bases, editable table and action stubs, an initial database and typed action phases. Accept SQL files, folders or existing CLI models.

## 0.9.4

- Generate per-operation key constants, event queues backed by enqueueForEvent and context-only actions for work without a payload.
- Preserve dotted wire names on migrations and support typed IDs with a string JSON representation.

- Bind existing request models to annotated module codec getters. Accept nested JSON models and expose transactional applyOptimistic callbacks.
- Generate typed device-only tables with @KalamLocalTable on the matching sync runtime.

## 0.9.2+2

- Point SQL queue setup at the editable local Dart handlers. Require kalam_sync 0.9.2+2 or later in the 0.9 series.

## 0.9.2

- Bind generated custom queues with `Queue.forDatabase(db)` alongside the CLI-generated SQL queues.
- Require kalam_sync 0.9.2 or later in the 0.9 series.

## 0.9.1

- Require kalam_sync 0.9.1 or later in the 0.9 series for generated action payload codecs, module
  registration, and typed queue methods.

## 0.5.6-rc.0

- Initial generator for annotated action payload codecs, definitions, and
  typed queue methods.
