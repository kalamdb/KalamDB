import 'dart:async';
import 'dart:convert';

import 'package:drift/drift.dart';
import 'package:kalam_link/kalam_link.dart';

import '../database/kalam_sync_database.dart';
import '../models/kalam_action_draft.dart';
import '../models/kalam_action_record.dart';
import '../models/kalam_action_status.dart';
import '../models/kalam_checkpoint.dart';
import '../models/kalam_cached_row.dart';
import '../models/kalam_optimistic_row.dart';
import '../models/kalam_row_overlay.dart';
import '../models/kalam_row_sync_state.dart';

typedef KalamClock = DateTime Function();

/// Single-writer access to Kalam's private persistence tables.
final class KalamSyncStore {
  KalamSyncStore(this.database, {KalamClock? clock})
    : _tables = database as KalamSyncTables,
      _clock = clock ?? DateTime.now;

  final GeneratedDatabase database;
  final KalamSyncTables _tables;
  final KalamClock _clock;

  /// Bind the durable queue to an independently verified server partition.
  /// Call under exclusive ownership, before starting the action runner.
  /// The marker survives logout alongside the actions. It never authorizes
  /// a connection. A changed generation quarantines old receipts and work.
  Future<bool> bindVerifiedPartition({
    required String accountKey,
    required String generation,
    String? previousGeneration,
  }) {
    if (generation.trim().isEmpty) throw ArgumentError('Empty generation');
    const tableId = '@kalam/partition';
    const key = 'generation';
    return database.transaction(() async {
      final rows = _tables.kalamCachedRows;
      final saved =
          await (database.selectOnly(rows)
                ..addColumns([rows.valuesJson])
                ..where(
                  rows.accountKey.equals(accountKey) &
                      rows.tableId.equals(tableId) &
                      rows.rowKey.equals(key),
                ))
              .map((row) => row.read(rows.valuesJson)!)
              .getSingleOrNull();
      final value = jsonEncode(generation);
      final changed =
          (saved != null && saved != value) ||
          (previousGeneration != null && previousGeneration != generation);
      if (changed) {
        final retired = jsonEncode([
          '@kalam/retired',
          accountKey,
          saved ?? previousGeneration,
        ]);
        await (database.update(_tables.kalamActions)
              ..where((action) => action.accountKey.equals(accountKey)))
            .write(KalamActionsCompanion(accountKey: Value(retired)));
        await (database.delete(
          _tables.kalamRowStates,
        )..where((state) => state.accountKey.equals(accountKey))).go();
        await (database.delete(
          rows,
        )..where((row) => row.accountKey.equals(accountKey))).go();
        await (database.delete(
          _tables.kalamCheckpoints,
        )..where((row) => row.accountKey.equals(accountKey))).go();
      }
      if (changed || saved == null) {
        await upsertCachedRow(
          accountKey: accountKey,
          tableId: tableId,
          rowKey: key,
          valuesJson: value,
        );
      }
      return changed;
    });
  }

  // A temporary queued step is proof of never having been claimed. Attempts
  // alone are insufficient because manual retry resets the attempt budget.
  static const _mergeStep = '@kalam/pending-merge';

  Future<StoredAction?> _pending({
    required String accountKey,
    required String actionKey,
    required String kind,
    required int version,
    required String? orderingKey,
    required String coalescingKey,
    required String? id,
  }) async {
    final actions = _tables.kalamActions;
    final steps = _tables.kalamActionSteps;
    final query =
        database.select(actions).join([
            innerJoin(
              steps,
              steps.actionId.equalsExp(actions.id),
              useColumns: false,
            ),
          ])
          ..where(
            actions.accountKey.equals(accountKey) &
                actions.actionKey.equals(actionKey) &
                actions.kind.equals(kind) &
                actions.version.equals(version) &
                (orderingKey == null
                    ? actions.orderingKey.isNull()
                    : actions.orderingKey.equals(orderingKey)) &
                actions.status.equals(KalamActionStatus.queued.name) &
                actions.attemptCount.equals(0) &
                steps.name.equals(_mergeStep) &
                steps.status.equals(KalamActionStatus.queued.name) &
                steps.resultJson.equals(coalescingKey),
          )
          ..orderBy([OrderingTerm.desc(actions.queuePosition)])
          ..limit(1);
    if (id != null) query.where(actions.id.equals(id));
    return (await query.getSingleOrNull())?.readTable(actions);
  }

  /// Cancel only a matching enrolled action that has never been claimed.
  Future<bool> cancelPending({
    required String accountKey,
    required String actionKey,
    required int version,
    required String? orderingKey,
    required String coalescingKey,
    required String? id,
    Future<void> Function()? applyLocal,
  }) => database.transaction(() async {
    final pending = await _pending(
      accountKey: accountKey,
      actionKey: actionKey,
      kind: 'custom',
      version: version,
      orderingKey: orderingKey,
      coalescingKey: coalescingKey,
      id: id,
    );
    if (pending == null) return false;
    // Keep the ID reserved so a stale producer cannot resurrect a cancelled send.
    await (database.update(
      _tables.kalamActions,
    )..where((row) => row.id.equals(pending.id))).write(
      KalamActionsCompanion(
        status: Value(KalamActionStatus.cancelled.name),
        payloadJson: const Value('{}'),
        updatedAt: Value(_clock()),
      ),
    );
    await (database.delete(_tables.kalamActionSteps)..where(
          (s) => s.actionId.equals(pending.id) & s.name.equals(_mergeStep),
        ))
        .go();
    await applyLocal?.call();
    return true;
  });

  Future<KalamActionRecord> enqueue(
    KalamActionDraft draft, {
    String? coalescingKey,
    String Function(String)? merge,
    bool requireExisting = false,
    KalamOptimisticRow? optimisticRow,
    Future<void> Function()? applyOptimistic,
  }) {
    if ((coalescingKey == null && merge != null) ||
        (requireExisting && merge == null) ||
        (coalescingKey != null &&
            (coalescingKey.isEmpty ||
                optimisticRow != null ||
                draft.notBefore != null))) {
      throw ArgumentError('Invalid pending merge');
    }
    if (draft.id.trim().isEmpty) {
      throw ArgumentError.value(draft.id, 'actionId');
    }
    return database.transaction(() async {
      final existing = await (database.select(
        _tables.kalamActions,
      )..where((row) => row.id.equals(draft.id))).getSingleOrNull();
      if (existing != null && !requireExisting) {
        if (existing.accountKey != draft.accountKey ||
            existing.actionKey != draft.actionKey ||
            existing.version != draft.version ||
            existing.kind != draft.kind ||
            !_sameJson(existing.payloadJson, draft.payloadJson) ||
            existing.orderingKey != draft.orderingKey ||
            existing.rowTableId != optimisticRow?.tableId ||
            existing.rowKey != optimisticRow?.rowKey) {
          throw StateError('Action ID is already bound to a different request');
        }
        return _toActionRecord(existing);
      }

      final now = _clock();
      if (merge != null) {
        final actions = _tables.kalamActions;
        final pending = await _pending(
          accountKey: draft.accountKey,
          actionKey: draft.actionKey,
          kind: draft.kind,
          version: draft.version,
          orderingKey: draft.orderingKey,
          coalescingKey: coalescingKey!,
          id: requireExisting ? draft.id : null,
        );
        if (pending != null) {
          final payload = merge(pending.payloadJson);
          await (database.update(
            actions,
          )..where((a) => a.id.equals(pending.id))).write(
            KalamActionsCompanion(
              payloadJson: Value(payload),
              updatedAt: Value(now),
            ),
          );
          await applyOptimistic?.call();
          return _toActionRecord(
            pending.copyWith(payloadJson: payload, updatedAt: now),
          );
        }
        if (requireExisting) {
          throw StateError('Action is no longer editable');
        }
      }
      // Drift defaults to whole-second SQLite timestamps. Round up so the
      // database can never release a future command a fraction too early.
      final requested = draft.notBefore?.toUtc();
      final due = requested == null || !requested.isAfter(now)
          ? null
          : DateTime.fromMicrosecondsSinceEpoch(
              requested.microsecondsSinceEpoch +
                  (-requested.microsecondsSinceEpoch %
                      Duration.microsecondsPerSecond),
              isUtc: true,
            );
      final maxPosition = _tables.kalamActions.queuePosition.max();
      final positionQuery = database.selectOnly(_tables.kalamActions)
        ..addColumns([maxPosition]);
      final highestPosition = await positionQuery
          .map((row) => row.read(maxPosition))
          .getSingle();
      await database
          .into(_tables.kalamActions)
          .insert(
            KalamActionsCompanion.insert(
              id: draft.id,
              accountKey: draft.accountKey,
              actionKey: draft.actionKey,
              version: Value(draft.version),
              kind: Value(draft.kind),
              payloadJson: draft.payloadJson,
              status: KalamActionStatus.queued.name,
              nextAttemptAt: Value(due),
              orderingKey: Value(draft.orderingKey),
              rowTableId: Value(optimisticRow?.tableId),
              rowKey: Value(optimisticRow?.rowKey),
              queuePosition: Value((highestPosition ?? 0) + 1),
              createdAt: now,
              updatedAt: now,
            ),
          );

      if (coalescingKey != null) {
        await database
            .into(_tables.kalamActionSteps)
            .insert(
              KalamActionStepsCompanion.insert(
                actionId: draft.id,
                name: _mergeStep,
                status: KalamActionStatus.queued.name,
                resultJson: Value(coalescingKey),
                updatedAt: now,
              ),
            );
      }
      if (optimisticRow != null) {
        await database
            .into(_tables.kalamRowStates)
            .insertOnConflictUpdate(
              KalamRowStatesCompanion.insert(
                accountKey: draft.accountKey,
                tableId: optimisticRow.tableId,
                rowKey: optimisticRow.rowKey,
                phase: optimisticRow.phase.name,
                actionId: Value(draft.id),
                attemptCount: const Value(0),
                nextRetryAt: const Value(null),
                errorMessage: const Value(null),
                errorCode: const Value(null),
                lastServerSeq: const Value(null),
                pendingValuesJson: Value(optimisticRow.pendingValuesJson),
                tombstone: Value(optimisticRow.tombstone),
                updatedAt: now,
              ),
            );
      }

      await applyOptimistic?.call();

      final stored = await (database.select(
        _tables.kalamActions,
      )..where((row) => row.id.equals(draft.id))).getSingle();
      return _toActionRecord(stored);
    });
  }

  Stream<List<KalamActionRecord>> watchActions(
    String accountKey, {
    bool activeOnly = false,
    String? actionKey,
    String? orderingKey,
  }) {
    final query = database.select(_tables.kalamActions)
      ..where((row) => row.accountKey.equals(accountKey))
      ..orderBy([(row) => OrderingTerm.asc(row.queuePosition)]);
    if (actionKey != null) {
      query.where((row) => row.actionKey.equals(actionKey));
    }
    if (orderingKey != null) {
      query.where((row) => row.orderingKey.equals(orderingKey));
    }
    if (activeOnly) {
      query.where(
        (row) => row.status.isNotIn([
          KalamActionStatus.succeeded.name,
          KalamActionStatus.cancelled.name,
        ]),
      );
    }
    return query.watch().map(
      (rows) => rows.map(_toActionRecord).toList(growable: false),
    );
  }

  /// Latest receipt for this exact occurrence, without loading the outbox.
  Stream<KalamActionStatus?> watchActionStatus({
    required String accountKey,
    required String actionKey,
    required int version,
    required String payloadJson,
  }) {
    final t = _tables.kalamActions;
    final q = database.selectOnly(t)
      ..addColumns([t.status])
      ..where(
        t.accountKey.equals(accountKey) &
            t.actionKey.equals(actionKey) &
            t.version.equals(version) &
            t.payloadJson.equals(payloadJson),
      )
      ..orderBy([OrderingTerm.desc(t.queuePosition)])
      ..limit(1);
    return q
        .watchSingleOrNull()
        .map(
          (row) => row == null
              ? null
              : KalamActionStatus.values.byName(row.read(t.status)!),
        )
        .distinct();
  }

  Future<KalamActionRecord?> readAction(String id) async {
    final stored = await (database.select(
      _tables.kalamActions,
    )..where((row) => row.id.equals(id))).getSingleOrNull();
    return stored == null ? null : _toActionRecord(stored);
  }

  /// Abandon one observed custom request after explicit user confirmation.
  /// Unlike cancelPending this can stop retries of an attempted request. It
  /// cannot retract a remote effect. Check application receipts first.
  /// Keep the action ID reserved, but erase its payload and private steps.
  /// Optimistic table writes must use resolveFailure with a row rollback.
  Future<bool> discardUnresolved({
    required String accountKey,
    required KalamActionRecord observed,
    required Future<void> Function() applyLocal,
  }) async {
    if (observed.accountKey != accountKey ||
        observed.kind != 'custom' ||
        observed.rowTableId != null ||
        !const {
          KalamActionStatus.queued,
          KalamActionStatus.retryScheduled,
          KalamActionStatus.failed,
        }.contains(observed.status)) {
      return false;
    }
    return database.transaction(() async {
      final changed =
          await (database.update(_tables.kalamActions)..where(
                (row) =>
                    row.id.equals(observed.id) &
                    row.accountKey.equals(accountKey) &
                    row.kind.equals('custom') &
                    row.rowTableId.isNull() &
                    row.actionKey.equals(observed.actionKey) &
                    (observed.orderingKey == null
                        ? row.orderingKey.isNull()
                        : row.orderingKey.equals(observed.orderingKey!)) &
                    row.version.equals(observed.version) &
                    row.status.equals(observed.status.name) &
                    row.attemptCount.equals(observed.attemptCount) &
                    row.updatedAt.equals(observed.updatedAt) &
                    row.payloadJson.equals(observed.payloadJson),
              ))
              .write(
                KalamActionsCompanion(
                  status: Value(KalamActionStatus.cancelled.name),
                  payloadJson: const Value('{}'),
                  lastError: const Value(null),
                  nextAttemptAt: const Value(null),
                  updatedAt: Value(_clock()),
                ),
              );
      if (changed != 1) return false;
      await (database.delete(
        _tables.kalamActionSteps,
      )..where((s) => s.actionId.equals(observed.id))).go();
      await applyLocal();
      return true;
    });
  }

  /// Resolve a failure only for its owner. Never rewind a running request.
  /// A rollback runs on this same Drift connection and must not perform I/O.
  Future<bool> resolveFailure({
    required String accountKey,
    required String id,
    required bool retry,
    Future<void> Function(KalamActionRecord)? rollback,
  }) {
    return database.transaction(() async {
      final action =
          await (database.select(_tables.kalamActions)..where(
                (row) =>
                    row.id.equals(id) &
                    row.accountKey.equals(accountKey) &
                    row.status.equals(KalamActionStatus.failed.name),
              ))
              .getSingleOrNull();
      if (action == null) return false;
      final now = _clock();
      if (!retry && action.rowTableId != null && action.rowKey != null) {
        final state = await _readStoredRowState(
          accountKey: accountKey,
          tableId: action.rowTableId!,
          rowKey: action.rowKey!,
        );
        if (state?.actionId == id) {
          if (rollback == null) {
            throw StateError(
              'Restore or invalidate the optimistic row using rollback.',
            );
          }
          await rollback(_toActionRecord(action));
          await (database.delete(_tables.kalamRowStates)..where(
                (row) =>
                    row.accountKey.equals(accountKey) & row.actionId.equals(id),
              ))
              .go();
        }
      } else if (!retry && rollback != null) {
        await rollback(_toActionRecord(action));
      }
      await (database.update(
        _tables.kalamActions,
      )..where((row) => row.id.equals(id))).write(
        KalamActionsCompanion(
          status: Value(
            (retry ? KalamActionStatus.queued : KalamActionStatus.cancelled)
                .name,
          ),
          attemptCount: retry ? const Value(0) : const Value.absent(),
          nextAttemptAt: const Value(null),
          lastError: const Value(null),
          updatedAt: Value(now),
        ),
      );
      if (retry) {
        await _updateRowForAction(
          action,
          phase: KalamRowSyncPhase.pending,
          attemptCount: 0,
          now: now,
        );
      }
      return true;
    });
  }

  /// Returns and marks the oldest eligible action as running.
  ///
  /// Actions whose [orderingKey] is in [blockedOrderingKeys] are skipped so
  /// unrelated keys can flush concurrently. A null/empty ordering key shares
  /// one bucket (`''`) and stays FIFO with other unordered work.
  Future<KalamActionRecord?> claimNextAction(
    DateTime now, {
    String? accountKey,
    Set<String> blockedOrderingKeys = const {},
    Set<String> independentKeys = const {},
    bool sequential = false,
  }) {
    return database.transaction(() async {
      // Select only a lane head. Never materialize the whole outbox (and
      // all of its payloads) to claim a single action.
      final actions = _tables.kalamActions;
      final lane = coalesce([actions.orderingKey, const Constant('')]);
      // Independent operations each form their own group, including rows
      // persisted before an upgrade. Keep the indexed head lookup below.
      final independent = actions.actionKey.isIn(independentKeys);
      final heads = database.selectOnly(actions)
        ..addColumns([actions.queuePosition.min()])
        ..where(
          actions.status.isNotIn([
                KalamActionStatus.succeeded.name,
                KalamActionStatus.cancelled.name,
              ]) &
              (lane.equals('').not() |
                  actions.status.equals(KalamActionStatus.failed.name).not()),
        )
        ..groupBy([
          actions.accountKey,
          lane,
          if (!sequential && independentKeys.isNotEmpty)
            actions.queuePosition.iif(independent, const Constant(0)),
        ]);
      if (accountKey != null) {
        heads.where(actions.accountKey.equals(accountKey));
      }
      if (blockedOrderingKeys.isNotEmpty) {
        heads.where(independent | lane.isNotIn(blockedOrderingKeys));
      }
      // Choose the oldest ordered head *before* checking retry time. A
      // retry in backoff must not be overtaken by a later ordered write.
      var eligible = actions.queuePosition.isInQuery(heads);
      if (sequential) {
        heads.where(independent.not());
        final first = database.selectOnly(actions)
          ..addColumns([actions.queuePosition.min()])
          ..where(
            eligible &
                actions.status.equals(KalamActionStatus.failed.name).not(),
          );
        eligible = independent | actions.queuePosition.isInQuery(first);
      }
      final query = database.select(actions)
        ..where(
          (row) =>
              eligible &
              ((row.status.equals(KalamActionStatus.queued.name) &
                      row.nextAttemptAt.isNull()) |
                  (row.status.isIn([
                        KalamActionStatus.queued.name,
                        KalamActionStatus.retryScheduled.name,
                      ]) &
                      row.nextAttemptAt.isSmallerOrEqualValue(now))),
        )
        ..orderBy([(row) => OrderingTerm.asc(row.queuePosition)])
        ..limit(1);
      if (accountKey != null) {
        query.where((row) => row.accountKey.equals(accountKey));
      }
      final stored = await query.getSingleOrNull();
      if (stored == null) return null;

      await (database.delete(_tables.kalamActionSteps)..where(
            (s) =>
                s.actionId.equals(stored.id) &
                s.name.equals(_mergeStep) &
                s.status.equals(KalamActionStatus.queued.name),
          ))
          .go();
      await (database.update(
        _tables.kalamActions,
      )..where((row) => row.id.equals(stored.id))).write(
        KalamActionsCompanion(
          status: Value(KalamActionStatus.running.name),
          attemptCount: Value(stored.attemptCount + 1),
          nextAttemptAt: const Value(null),
          updatedAt: Value(now),
        ),
      );
      if (stored.rowTableId != null && stored.rowKey != null) {
        await _updateRowForAction(
          stored,
          phase: KalamRowSyncPhase.sending,
          attemptCount: stored.attemptCount + 1,
          now: now,
        );
      }
      return _toActionRecord(
        stored.copyWith(
          status: KalamActionStatus.running.name,
          attemptCount: stored.attemptCount + 1,
          nextAttemptAt: const Value(null),
          updatedAt: now,
        ),
      );
    });
  }

  /// Makes interrupted work eligible after a process/runtime restart.
  Future<int> recoverRunningActions(
    DateTime now, {
    String? accountKey,
    bool retryScheduled = false,
    bool Function(KalamActionRecord)? recoverFailed,
  }) {
    return database.transaction(() async {
      final table = _tables.kalamActions;
      final query = database.select(table)
        ..where(
          (row) => row.status.isIn([
            KalamActionStatus.running.name,
            if (retryScheduled) KalamActionStatus.retryScheduled.name,
            if (recoverFailed != null) KalamActionStatus.failed.name,
          ]),
        );
      if (accountKey != null) {
        query.where((row) => row.accountKey.equals(accountKey));
      }
      var changed = 0;
      for (final action in await query.get()) {
        final failed = action.status == KalamActionStatus.failed.name;
        if (failed && !recoverFailed!(_toActionRecord(action))) {
          continue;
        }
        await (database.update(
          table,
        )..where((row) => row.id.equals(action.id))).write(
          KalamActionsCompanion(
            status: Value(KalamActionStatus.queued.name),
            nextAttemptAt: const Value(null),
            attemptCount: failed ? const Value(0) : const Value.absent(),
            lastError: const Value(null),
            updatedAt: Value(now),
          ),
        );
        await _updateRowForAction(
          action,
          phase: KalamRowSyncPhase.pending,
          attemptCount: failed ? 0 : action.attemptCount,
          now: now,
        );
        changed++;
      }
      return changed;
    });
  }

  Future<void> completeAction(String id, DateTime now) {
    return _setActionStatus(
      id,
      KalamActionStatus.succeeded,
      now,
      clearError: true,
      rowPhase: KalamRowSyncPhase.awaitingServerEcho,
    );
  }

  Future<void> failAction(
    String id,
    String error,
    DateTime now, {
    String? code,
  }) {
    return _setActionStatus(
      id,
      KalamActionStatus.failed,
      now,
      error: error,
      code: code,
      rowPhase: KalamRowSyncPhase.failed,
    );
  }

  Future<void> scheduleRetry(String id, String error, DateTime retryAt) {
    return _setActionStatus(
      id,
      KalamActionStatus.retryScheduled,
      _clock(),
      error: error,
      retryAt: retryAt,
      rowPhase: KalamRowSyncPhase.pending,
    );
  }

  Stream<List<KalamRowOverlay>> watchRowOverlays({
    required String accountKey,
    required String tableId,
  }) {
    final query = database.select(_tables.kalamRowStates)
      ..where(
        (row) =>
            row.accountKey.equals(accountKey) & row.tableId.equals(tableId),
      );
    return query.watch().map(
      (rows) => rows.map(_toRowOverlay).toList(growable: false),
    );
  }

  /// Resolve the current optimistic overlay before reading a single cache key.
  Future<String?> readVisibleRow({
    required String accountKey,
    required String tableId,
    required String rowKey,
  }) {
    return database.transaction(() async {
      final state = await _readStoredRowState(
        accountKey: accountKey,
        tableId: tableId,
        rowKey: rowKey,
      );
      if (state?.tombstone ?? false) return null;
      if (state?.pendingValuesJson != null) return state!.pendingValuesJson;
      final row =
          await (database.select(_tables.kalamCachedRows)..where(
                (row) =>
                    row.accountKey.equals(accountKey) &
                    row.tableId.equals(tableId) &
                    row.rowKey.equals(rowKey),
              ))
              .getSingleOrNull();
      return row?.valuesJson;
    });
  }

  Stream<String?> watchCachedRow({
    required String accountKey,
    required String tableId,
    required String rowKey,
  }) {
    return (database.select(_tables.kalamCachedRows)..where(
          (row) =>
              row.accountKey.equals(accountKey) &
              row.tableId.equals(tableId) &
              row.rowKey.equals(rowKey),
        ))
        .watchSingleOrNull()
        .map((row) => row?.valuesJson)
        .distinct();
  }

  Stream<List<KalamCachedRow>> watchCachedRows({
    required String accountKey,
    required String tableId,
  }) {
    final query = database.select(_tables.kalamCachedRows)
      ..where(
        (row) =>
            row.accountKey.equals(accountKey) & row.tableId.equals(tableId),
      )
      ..orderBy([(row) => OrderingTerm.asc(row.rowKey)]);
    return query.watch().map(
      (rows) => [
        for (final row in rows)
          KalamCachedRow(rowKey: row.rowKey, valuesJson: row.valuesJson),
      ],
    );
  }

  Future<void> upsertCachedRow({
    required String accountKey,
    required String tableId,
    required String rowKey,
    required String valuesJson,
  }) {
    return database
        .into(_tables.kalamCachedRows)
        .insertOnConflictUpdate(
          KalamCachedRowsCompanion.insert(
            accountKey: accountKey,
            tableId: tableId,
            rowKey: rowKey,
            valuesJson: valuesJson,
            updatedAt: _clock(),
          ),
        );
  }

  Future<void> deleteCachedRows({
    required String accountKey,
    required String tableId,
  }) {
    return (database.delete(_tables.kalamCachedRows)..where(
          (row) =>
              row.accountKey.equals(accountKey) & row.tableId.equals(tableId),
        ))
        .go();
  }

  Future<void> clearSyncedStates({
    required String accountKey,
    required String tableId,
  }) =>
      (database.delete(_tables.kalamRowStates)..where(
            (row) =>
                row.accountKey.equals(accountKey) &
                row.tableId.equals(tableId) &
                row.phase.equals(KalamRowSyncPhase.synced.name),
          ))
          .go();

  Future<void> deleteCachedRow({
    required String accountKey,
    required String tableId,
    required String rowKey,
  }) {
    return (database.delete(_tables.kalamCachedRows)..where(
          (row) =>
              row.accountKey.equals(accountKey) &
              row.tableId.equals(tableId) &
              row.rowKey.equals(rowKey),
        ))
        .go();
  }

  /// Supply confirmedActionId only for a backend receipt identifying the
  /// exact action. Ordinary row deliveries must leave it unset.
  Future<void> markRowSynced({
    String? confirmedActionId,
    required String accountKey,
    required String tableId,
    required String rowKey,
    required VersionId seq,
  }) {
    return database.transaction(() async {
      final existing = await _readStoredRowState(
        accountKey: accountKey,
        tableId: tableId,
        rowKey: rowKey,
      );
      if (confirmedActionId != null) {
        if (existing == null ||
            existing.actionId != confirmedActionId ||
            existing.tombstone) {
          return;
        }
        final confirmed =
            await (database.update(_tables.kalamActions)..where(
                  (row) =>
                      row.accountKey.equals(accountKey) &
                      row.id.equals(confirmedActionId) &
                      row.status.isIn([
                        KalamActionStatus.running.name,
                        KalamActionStatus.retryScheduled.name,
                        KalamActionStatus.succeeded.name,
                      ]),
                ))
                .write(
                  KalamActionsCompanion(
                    status: Value(KalamActionStatus.succeeded.name),
                    nextAttemptAt: const Value(null),
                    lastError: const Value(null),
                    updatedAt: Value(_clock()),
                  ),
                );
        if (confirmed != 1) return;
      } else if (!await _canReconcile(existing, deleting: false, seq: seq)) {
        return;
      }
      await database
          .into(_tables.kalamRowStates)
          .insertOnConflictUpdate(
            KalamRowStatesCompanion.insert(
              accountKey: accountKey,
              tableId: tableId,
              rowKey: rowKey,
              phase: KalamRowSyncPhase.synced.name,
              actionId: const Value(null),
              attemptCount: const Value(0),
              nextRetryAt: const Value(null),
              errorCode: const Value(null),
              errorMessage: const Value(null),
              lastServerSeq: Value(seq.toString()),
              pendingValuesJson: const Value(null),
              tombstone: const Value(false),
              updatedAt: _clock(),
            ),
          );
    });
  }

  Future<void> removeRowState({
    VersionId? seq,
    required String accountKey,
    required String tableId,
    required String rowKey,
  }) {
    return database.transaction(() async {
      final existing = await _readStoredRowState(
        accountKey: accountKey,
        tableId: tableId,
        rowKey: rowKey,
      );
      if (!await _canReconcile(existing, deleting: true, seq: seq)) return;
      await (database.delete(_tables.kalamRowStates)..where(
            (row) =>
                row.accountKey.equals(accountKey) &
                row.tableId.equals(tableId) &
                row.rowKey.equals(rowKey),
          ))
          .go();
    });
  }

  Future<String?> readCompletedStep(String actionId, String name) async {
    final step =
        await (database.select(_tables.kalamActionSteps)..where(
              (row) => row.actionId.equals(actionId) & row.name.equals(name),
            ))
            .getSingleOrNull();
    return step?.status == KalamActionStatus.succeeded.name
        ? step?.resultJson
        : null;
  }

  Future<void> completeStep(String actionId, String name, String resultJson) {
    return database
        .into(_tables.kalamActionSteps)
        .insertOnConflictUpdate(
          KalamActionStepsCompanion.insert(
            actionId: actionId,
            name: name,
            status: KalamActionStatus.succeeded.name,
            resultJson: Value(resultJson),
            updatedAt: _clock(),
          ),
        );
  }

  Future<void> failStep(String actionId, String name, String error) {
    return database
        .into(_tables.kalamActionSteps)
        .insertOnConflictUpdate(
          KalamActionStepsCompanion.insert(
            actionId: actionId,
            name: name,
            status: KalamActionStatus.failed.name,
            lastError: Value(error),
            updatedAt: _clock(),
          ),
        );
  }

  Future<KalamCheckpoint?> readCheckpoint({
    required String accountKey,
    required String subscriptionId,
  }) async {
    final stored =
        await (database.select(_tables.kalamCheckpoints)..where(
              (row) =>
                  row.accountKey.equals(accountKey) &
                  row.subscriptionId.equals(subscriptionId),
            ))
            .getSingleOrNull();
    return stored == null ? null : _checkpoint(stored);
  }

  static KalamCheckpoint _checkpoint(StoredCheckpoint stored) {
    final result = stored.seq.startsWith('{')
        ? jsonDecode(stored.seq) as Map<String, dynamic>
        : null;
    return KalamCheckpoint(
      accountKey: stored.accountKey,
      subscriptionId: stored.subscriptionId,
      seq: VersionId.parseCheckpoint(
        result?['applied'] as String? ?? stored.seq,
      ),
      result: result == null ? null : SyncCheckpoint.fromJson(result),
      updatedAt: stored.updatedAt.toUtc(),
    );
  }

  String _encodeResult(VersionId applied, SyncCheckpoint receipt) =>
      jsonEncode({...receipt.toJson(), 'applied': applied.encodeCheckpoint()});

  /// A replacement can move backwards or change history, even to no rows.
  /// Keep the live high-water mark separate from the server's receipt.
  Future<void> commitResult({
    required String accountKey,
    required String subscriptionId,
    required KalamCheckpoint? expected,
    required SyncCheckpoint receipt,
    required bool replace,
    required Future<void> Function() apply,
  }) => database.transaction(() async {
    final current = await readCheckpoint(
      accountKey: accountKey,
      subscriptionId: subscriptionId,
    );
    if (current?.result?.token != expected?.result?.token ||
        current?.seq != expected?.seq) {
      throw StateError('A newer sync already committed');
    }
    final previous = current?.seq;
    await apply();
    var applied = receipt.from ?? const VersionId.zero();
    if (!replace && previous != null && previous > applied) applied = previous;
    await database
        .into(_tables.kalamCheckpoints)
        .insertOnConflictUpdate(
          KalamCheckpointsCompanion.insert(
            accountKey: accountKey,
            subscriptionId: subscriptionId,
            seq: _encodeResult(applied, receipt),
            updatedAt: _clock(),
          ),
        );
  });

  /// Runs [apply] and advances its checkpoint in one SQLite transaction.
  ///
  /// Returns `false` without invoking [apply] for duplicate or stale events.
  Future<bool> applyAndCheckpoint({
    required String accountKey,
    required String subscriptionId,
    required VersionId seq,
    required FutureOr<Object?> Function() apply,
  }) => applyAndCheckpointWithCurrent(
    accountKey: accountKey,
    subscriptionId: subscriptionId,
    seq: seq,
    apply: (_) => apply(),
  );

  /// Like [applyAndCheckpoint], but passes the checkpoint read in the same
  /// write transaction to the projector. Batch consumers need not query it
  /// a second time, and cannot accidentally use a stale pre-transaction read.
  Future<bool> applyAndCheckpointWithCurrent({
    required String accountKey,
    required String subscriptionId,
    required VersionId seq,
    required FutureOr<Object?> Function(KalamCheckpoint? current) apply,
    String? syncToken,
  }) {
    return database.transaction(() async {
      final current = await readCheckpoint(
        accountKey: accountKey,
        subscriptionId: subscriptionId,
      );
      if (syncToken != null && current?.result?.token != syncToken) {
        throw StateError('A newer sync already committed');
      }
      if (current != null &&
          current.seq.versionDomain != null &&
          current.seq.versionDomain != seq.versionDomain) {
        throw StateError(
          'Checkpoint domain changed. Reconcile the replica before resuming.',
        );
      }
      if (current != null && current.seq >= seq) return false;

      await apply(current);
      final now = _clock();
      await database
          .into(_tables.kalamCheckpoints)
          .insertOnConflictUpdate(
            KalamCheckpointsCompanion.insert(
              accountKey: accountKey,
              subscriptionId: subscriptionId,
              seq: current?.result == null
                  ? seq.encodeCheckpoint()
                  : _encodeResult(seq, current!.result!),
              updatedAt: now,
            ),
          );
      return true;
    });
  }

  /// Writes [seq] only when this subscription has no checkpoint yet.
  Future<bool> seedCheckpointIfAbsent({
    required String accountKey,
    required String subscriptionId,
    required VersionId seq,
  }) {
    return database.transaction(() async {
      final existing = await readCheckpoint(
        accountKey: accountKey,
        subscriptionId: subscriptionId,
      );
      if (existing != null) return false;
      await database
          .into(_tables.kalamCheckpoints)
          .insert(
            KalamCheckpointsCompanion.insert(
              accountKey: accountKey,
              subscriptionId: subscriptionId,
              seq: seq.encodeCheckpoint(),
              updatedAt: _clock(),
            ),
          );
      return true;
    });
  }

  /// Drops checkpoints and the named action keys for one account.
  /// Other action keys stay queued.
  Future<void> resetProjection({
    required String accountKey,
    required Iterable<String> subscriptionIds,
    Iterable<String> actionKeys = const [],
  }) {
    return database.transaction(() async {
      for (final subscriptionId in subscriptionIds) {
        await deleteCheckpoint(
          accountKey: accountKey,
          subscriptionId: subscriptionId,
        );
      }
      for (final actionKey in actionKeys) {
        final ids = database.selectOnly(_tables.kalamActions)
          ..addColumns([_tables.kalamActions.id])
          ..where(
            _tables.kalamActions.accountKey.equals(accountKey) &
                _tables.kalamActions.actionKey.equals(actionKey),
          );
        await (database.delete(
          _tables.kalamActionSteps,
        )..where((step) => step.actionId.isInQuery(ids))).go();
        await (database.delete(_tables.kalamActions)..where(
              (action) =>
                  action.accountKey.equals(accountKey) &
                  action.actionKey.equals(actionKey),
            ))
            .go();
      }
    });
  }

  Future<void> deleteCheckpoint({
    required String accountKey,
    required String subscriptionId,
  }) {
    return (database.delete(_tables.kalamCheckpoints)..where(
          (row) =>
              row.accountKey.equals(accountKey) &
              row.subscriptionId.equals(subscriptionId),
        ))
        .go();
  }

  KalamActionRecord _toActionRecord(StoredAction stored) {
    return KalamActionRecord(
      id: stored.id,
      accountKey: stored.accountKey,
      actionKey: stored.actionKey,
      version: stored.version,
      kind: stored.kind,
      payloadJson: stored.payloadJson,
      status: KalamActionStatus.values.byName(stored.status),
      orderingKey: stored.orderingKey,
      rowTableId: stored.rowTableId,
      rowKey: stored.rowKey,
      attemptCount: stored.attemptCount,
      nextAttemptAt: stored.nextAttemptAt?.toUtc(),
      lastError: stored.lastError,
      createdAt: stored.createdAt.toUtc(),
      updatedAt: stored.updatedAt.toUtc(),
    );
  }

  Future<void> _setActionStatus(
    String id,
    KalamActionStatus status,
    DateTime now, {
    String? error,
    DateTime? retryAt,
    String? code,
    bool clearError = false,
    KalamRowSyncPhase? rowPhase,
  }) {
    return database.transaction(() async {
      final action = await (database.select(
        _tables.kalamActions,
      )..where((row) => row.id.equals(id))).getSingleOrNull();
      if (action == null) throw StateError('Unknown Kalam action "$id".');
      if (action.status == KalamActionStatus.succeeded.name ||
          action.status == KalamActionStatus.cancelled.name) {
        return;
      }

      await (database.update(
        _tables.kalamActions,
      )..where((row) => row.id.equals(id))).write(
        KalamActionsCompanion(
          status: Value(status.name),
          nextAttemptAt: Value(retryAt),
          lastError: clearError ? const Value(null) : Value(error),
          updatedAt: Value(now),
        ),
      );
      if (rowPhase != null) {
        await _updateRowForAction(
          action,
          phase: rowPhase,
          nextRetryAt: retryAt,
          errorMessage: error,
          errorCode: code,
          now: now,
        );
      }
    });
  }

  Future<void> _updateRowForAction(
    StoredAction action, {
    required KalamRowSyncPhase phase,
    required DateTime now,
    int? attemptCount,
    DateTime? nextRetryAt,
    String? errorMessage,
    String? errorCode,
  }) async {
    if (action.rowTableId == null || action.rowKey == null) return;
    if (phase == KalamRowSyncPhase.awaitingServerEcho) {
      final state = await _readStoredRowState(
        accountKey: action.accountKey,
        tableId: action.rowTableId!,
        rowKey: action.rowKey!,
      );
      if (state?.actionId != action.id) return;
      if (state!.lastServerSeq != null &&
          state.phase == KalamRowSyncPhase.sending.name) {
        final delivered = (database.delete(_tables.kalamRowStates)
          ..where(
            (row) =>
                row.accountKey.equals(action.accountKey) &
                row.actionId.equals(action.id),
          ));
        await delivered.go();
        return;
      }
    }
    await (database.update(_tables.kalamRowStates)..where(
          (row) =>
              row.accountKey.equals(action.accountKey) &
              row.tableId.equals(action.rowTableId!) &
              row.rowKey.equals(action.rowKey!) &
              row.actionId.equals(action.id),
        ))
        .write(
          KalamRowStatesCompanion(
            phase: Value(phase.name),
            lastServerSeq: phase == KalamRowSyncPhase.sending
                ? const Value(null)
                : const Value.absent(),
            attemptCount: attemptCount == null
                ? const Value.absent()
                : Value(attemptCount),
            nextRetryAt: Value(nextRetryAt),
            errorMessage: Value(errorMessage),
            errorCode: Value(errorCode),
            updatedAt: Value(now),
          ),
        );
  }

  KalamRowOverlay _toRowOverlay(StoredRowState stored) {
    return KalamRowOverlay(
      rowKey: stored.rowKey,
      sync: KalamRowSyncState(
        phase: KalamRowSyncPhase.values.byName(stored.phase),
        actionId: stored.actionId,
        attemptCount: stored.attemptCount,
        nextRetryAt: stored.nextRetryAt?.toUtc(),
        errorCode: stored.errorCode,
        errorMessage: stored.errorMessage,
        lastServerSeq: stored.lastServerSeq,
      ),
      pendingValuesJson: stored.pendingValuesJson,
      tombstone: stored.tombstone,
    );
  }

  Future<StoredRowState?> _readStoredRowState({
    required String accountKey,
    required String tableId,
    required String rowKey,
  }) {
    return (database.select(_tables.kalamRowStates)..where(
          (row) =>
              row.accountKey.equals(accountKey) &
              row.tableId.equals(tableId) &
              row.rowKey.equals(rowKey),
        ))
        .getSingleOrNull();
  }

  // The executor owns the action outcome. An early row delivery may
  // reconcile the overlay only after the request also succeeds.
  Future<bool> _canReconcile(
    StoredRowState? state, {
    required bool deleting,
    required VersionId? seq,
  }) async {
    final id = state?.actionId;
    if (id == null) return true;
    if (state!.tombstone != deleting) return false;
    if (state.phase == KalamRowSyncPhase.sending.name && seq != null) {
      await (database.update(_tables.kalamRowStates)..where(
            (row) =>
                row.accountKey.equals(state.accountKey) &
                row.actionId.equals(id),
          ))
          .write(KalamRowStatesCompanion(lastServerSeq: Value(seq.toString())));
    }
    return state.phase == KalamRowSyncPhase.awaitingServerEcho.name;
  }
}

// Action payloads are JSON values: object member order is not significant.
// Keep malformed legacy payloads comparable by their exact bytes only.
bool _sameJson(String left, String right) {
  if (left == right) return true;
  try {
    return _sameJsonValue(jsonDecode(left), jsonDecode(right));
  } on FormatException {
    return false;
  }
}

bool _sameJsonValue(Object? left, Object? right) {
  if (left is Map && right is Map) {
    if (left.length != right.length) return false;
    for (final key in left.keys) {
      if (!right.containsKey(key) || !_sameJsonValue(left[key], right[key])) {
        return false;
      }
    }
    return true;
  }
  if (left is List && right is List) {
    if (left.length != right.length) return false;
    for (var i = 0; i < left.length; i++) {
      if (!_sameJsonValue(left[i], right[i])) return false;
    }
    return true;
  }
  if (left is num && right is num && left.runtimeType != right.runtimeType) {
    return false;
  }
  return left == right;
}

/// Internal bulk read for one set of detached consumers. Do not retain
/// these rows across pauses: a background writer may have advanced them.
extension ResumeCheckpoints on KalamSyncStore {
  Future<Map<String, KalamCheckpoint>> readResumeCheckpoints(
    String accountKey,
    Iterable<String> ids,
  ) async {
    final query = database.select(_tables.kalamCheckpoints)
      ..where(
        (row) =>
            row.accountKey.equals(accountKey) & row.subscriptionId.isIn(ids),
      );
    return {
      for (final row in await query.get())
        row.subscriptionId: KalamSyncStore._checkpoint(row),
    };
  }
}
