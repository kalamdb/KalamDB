import 'dart:async';
import 'dart:convert';

import 'package:kalam_link/kalam_link.dart' show KalamPredicate;

import '../models/kalam_action_draft.dart';
import '../models/kalam_action_record.dart';
import '../models/kalam_change.dart';
import '../models/kalam_id.dart';
import '../models/kalam_optimistic_mutation.dart';
import '../models/kalam_optimistic_row.dart';
import '../models/kalam_row_sync_state.dart';
import '../models/kalam_sync_mode.dart';
import '../models/kalam_synced_row.dart';
import '../store/kalam_sync_store.dart';
import '../sync/kalam_event_consumer.dart';
import '../sync/kalam_sync_coordinator.dart';
import '../transport/kalam_remote_change.dart';
import 'kalam_projection.dart';
import 'kalam_replica_overlay.dart';
import 'kalam_table_spec.dart';

typedef KalamRowWatch<T> = Stream<List<T>> Function();
typedef KalamRowUpsert<T> = Future<void> Function(T row);
typedef KalamRowDelete = Future<void> Function(String rowKey);

/// Binds generated Drift row types to Kalam's durable table policy.
final class KalamTableBinding<T> {
  KalamTableBinding({
    required this.spec,
    required this.accountKey,
    required this.store,
    KalamSyncCoordinator? coordinator,
    KalamRowWatch<T>? watchLocal,
    KalamRowUpsert<T>? upsertLocal,
    KalamRowDelete? deleteLocal,
    Future<void> Function()? clearLocal,
  }) : _coordinator = coordinator,
       _custom =
           watchLocal != null ||
           upsertLocal != null ||
           deleteLocal != null ||
           clearLocal != null,
       _clearLocal =
           clearLocal ??
           (upsertLocal == null
               ? () => store.deleteCachedRows(
                   accountKey: accountKey,
                   tableId: spec.tableId,
                 )
               : null),
       _watchLocal =
           watchLocal ??
           (() => store
               .watchCachedRows(accountKey: accountKey, tableId: spec.tableId)
               .map(
                 (rows) => [
                   for (final row in rows)
                     spec.decode(
                       Map<String, Object?>.from(
                         jsonDecode(row.valuesJson) as Map,
                       ),
                     ),
                 ],
               )),
       _upsertLocal =
           upsertLocal ??
           ((row) => store.upsertCachedRow(
             accountKey: accountKey,
             tableId: spec.tableId,
             rowKey: spec.keyOf(row),
             valuesJson: jsonEncode(spec.encode(row)),
           )),
       _deleteLocal =
           deleteLocal ??
           ((rowKey) => store.deleteCachedRow(
             accountKey: accountKey,
             tableId: spec.tableId,
             rowKey: rowKey,
           )),
       _overlay = KalamReplicaOverlay(spec);

  static const dmlActionKey = 'kalam.dml';

  final KalamTableSpec<T> spec;
  final String accountKey;
  final KalamSyncStore store;
  final KalamRowWatch<T> _watchLocal;
  final KalamRowUpsert<T> _upsertLocal;
  final KalamRowDelete _deleteLocal;
  final KalamReplicaOverlay<T> _overlay;
  final Future<void> Function()? _clearLocal;

  final KalamSyncCoordinator? _coordinator;
  final bool _custom;

  KalamSyncCoordinator get _session {
    if (_custom || _coordinator == null) {
      throw StateError('Use explicit subscriptions for custom table storage.');
    }
    return _coordinator;
  }

  Stream<List<T>> watchLive() => _session.watchShared(consumer(), watch());

  Stream<List<KalamSyncedRow<T>>> watchLiveWithSyncState() =>
      _session.watchShared(consumer(), watchWithSyncState());

  KalamProjection<T> filter(KalamPredicate predicate) => KalamProjection(
    source: spec,
    predicate: predicate,
    sync: _session,
    store: store,
    accountKey: accountKey,
  );

  /// Cancel live listeners, clear server-owned cache state, then reattach
  /// for a fresh result. Pending requests and overlays are preserved.
  Future<void> clearCache() => _session.clearCache(
    tableId: spec.tableId,
    subscriptionId: spec.subscriptionId,
  );

  /// Read the local view including pending writes and tombstones.
  Future<T?> getById(String rowKey) async {
    if (!_custom) {
      final json = await store.readVisibleRow(
        accountKey: accountKey,
        tableId: spec.tableId,
        rowKey: rowKey,
      );
      return json == null
          ? null
          : spec.decode(jsonDecode(json) as Map<String, Object?>);
    }
    for (final row in await watch().first) {
      if (spec.keyOf(row) == rowKey) return row;
    }
    return null;
  }

  /// Capture the changed columns only. The caller supplies the original row
  /// and an edited copy with the same primary key.
  Future<KalamActionRecord> patch(T before, T after, {String? actionId}) {
    if (spec.keyOf(before) != spec.keyOf(after)) {
      throw ArgumentError('Primary key changed');
    }
    final original = spec.encode(before);
    final changes = Map<String, Object?>.of(spec.encode(after))
      ..removeWhere(
        (key, value) =>
            key == spec.keyColumn ||
            (original.containsKey(key) &&
                jsonEncode(original[key]) == jsonEncode(value)),
      );
    if (changes.isEmpty) throw ArgumentError('No changed columns');
    return _write('update', after, actionId ?? newKalamId(), changes: changes);
  }

  /// Atomic local enqueue. Remote execution remains per row.
  Future<List<KalamActionRecord>> insertAll(
    Iterable<T> rows, {
    String Function(T)? actionId,
  }) {
    _requireBidirectional();
    return store.database.transaction(
      () async => [
        for (final row in rows)
          await insert(row, actionId: actionId?.call(row)),
      ],
    );
  }

  Future<void> _replace() async {
    if (_clearLocal != null) {
      await _clearLocal();
    } else {
      // Compatibility for application-owned tables. Supply clearLocal to
      // use one scoped DELETE instead of materializing the local collection.
      for (final row in await _watchLocal().first) {
        await _deleteLocal(spec.keyOf(row));
      }
    }
    await store.clearSyncedStates(
      accountKey: accountKey,
      tableId: spec.tableId,
    );
  }

  Stream<List<T>> watch() =>
      watchWithSyncState().map((rows) => rows.map((row) => row.value).toList());

  Stream<List<KalamSyncedRow<T>>> watchWithSyncState() {
    return _combine(
      _watchLocal(),
      store.watchRowOverlays(accountKey: accountKey, tableId: spec.tableId),
      _overlay.merge,
    );
  }

  /// Creates a durable consumer that starts only when a widget/service uses it.
  KalamEventConsumer consumer({
    String? sql,
    int? batchSize,
    List<Object?>? params,
  }) {
    return KalamEventConsumer(
      id: spec.subscriptionId,
      sql: sql ?? spec.liveSql,
      apply: applyRemoteChange,
      onReplace: _replace,
      batchSize: batchSize,
      params: params,
    );
  }

  Future<KalamActionRecord> insert(T row, {String? actionId}) {
    return _write('insert', row, actionId ?? newKalamId());
  }

  /// Insert or update all non-key values on servers that permit ON CONFLICT.
  Future<KalamActionRecord> upsert(T row, {String? actionId}) {
    final values = spec.encode(row);
    if (!values.containsKey(spec.keyColumn) || values.length < 2) {
      throw ArgumentError('Upsert needs a primary key and writable columns.');
    }
    return _write('upsert', row, actionId ?? newKalamId());
  }

  KalamOptimisticMutation optimisticInsert(T row) {
    final rowKey = spec.keyOf(row);
    final valuesJson = jsonEncode(spec.encode(row));
    return KalamOptimisticMutation(
      row: KalamOptimisticRow(
        tableId: spec.tableId,
        rowKey: rowKey,
        phase: KalamRowSyncPhase.pending,
        pendingValuesJson: valuesJson,
      ),
      apply: () => _upsertLocal(row),
    );
  }

  KalamOptimisticMutation optimisticDelete(String rowKey) {
    return KalamOptimisticMutation(
      row: KalamOptimisticRow(
        tableId: spec.tableId,
        rowKey: rowKey,
        phase: KalamRowSyncPhase.pendingDelete,
        tombstone: true,
      ),
      apply: () => _deleteLocal(rowKey),
    );
  }

  Future<KalamActionRecord> update(T row, {String? actionId}) {
    return _write('update', row, actionId ?? newKalamId());
  }

  Future<KalamActionRecord> deleteById(String rowKey, {String? actionId}) =>
      delete(rowKey, actionId: actionId);

  Future<KalamActionRecord> delete(String rowKey, {String? actionId}) {
    actionId ??= newKalamId();
    _requireBidirectional();
    final payload = <String, Object?>{
      'operation': 'delete',
      'table': spec.tableId,
      'keyColumn': spec.keyColumn,
      'rowKey': rowKey,
    };
    return store.enqueue(
      KalamActionDraft(
        id: actionId,
        accountKey: accountKey,
        actionKey: dmlActionKey,
        kind: 'dml',
        payloadJson: jsonEncode(payload),
        orderingKey: '${spec.tableId}/$rowKey',
      ),
      optimisticRow: KalamOptimisticRow(
        tableId: spec.tableId,
        rowKey: rowKey,
        phase: KalamRowSyncPhase.pendingDelete,
        tombstone: true,
      ),
      applyOptimistic: () => _deleteLocal(rowKey),
    );
  }

  /// Applies a backend change and its resume checkpoint as one store operation.
  Future<bool> applyServerChange(KalamChange<T> change) {
    return store.applyAndCheckpoint(
      accountKey: accountKey,
      subscriptionId: spec.subscriptionId,
      seq: change.seq,
      apply: () => _applyChange(change),
    );
  }

  /// Applies one decoded transport row inside the coordinator's transaction.
  Future<void> applyRemoteChange(KalamRemoteChange remote) async {
    if (remote.kind == KalamChangeKind.delete) {
      final key = remote.row[spec.keyColumn];
      if (key == null) {
        throw FormatException('Delete event is missing ${spec.keyColumn}');
      }
      return _applyChange(
        KalamChange<T>(
          kind: remote.kind,
          rowKey: key.toString(),
          seq: remote.seq,
        ),
      );
    }
    final row = spec.decode({...?remote.oldRow, ...remote.row});
    return _applyChange(
      KalamChange(
        kind: remote.kind,
        rowKey: spec.keyOf(row),
        seq: remote.seq,
        row: row,
      ),
    );
  }

  Future<KalamActionRecord> _write(
    String operation,
    T row,
    String actionId, {
    Map<String, Object?>? changes,
  }) {
    _requireBidirectional();
    final rowKey = spec.keyOf(row);
    final values = spec.encode(row);
    return store.enqueue(
      KalamActionDraft(
        id: actionId,
        accountKey: accountKey,
        actionKey: dmlActionKey,
        kind: 'dml',
        payloadJson: jsonEncode({
          'operation': operation,
          'table': spec.tableId,
          'keyColumn': spec.keyColumn,
          'rowKey': rowKey,
          'values': changes ?? values,
        }),
        orderingKey: '${spec.tableId}/$rowKey',
      ),
      optimisticRow: KalamOptimisticRow(
        tableId: spec.tableId,
        rowKey: rowKey,
        phase: KalamRowSyncPhase.pending,
        pendingValuesJson: jsonEncode(values),
      ),
      applyOptimistic: () => _upsertLocal(row),
    );
  }

  Future<void> _applyChange(KalamChange<T> change) async {
    if (change.kind == KalamChangeKind.delete) {
      await _deleteLocal(change.rowKey);
      await store.removeRowState(
        seq: change.seq,
        accountKey: accountKey,
        tableId: spec.tableId,
        rowKey: change.rowKey,
      );
      return;
    }
    final row = change.row;
    if (row == null) throw StateError('${change.kind.name} requires a row.');
    await _upsertLocal(row);
    await store.markRowSynced(
      accountKey: accountKey,
      tableId: spec.tableId,
      rowKey: change.rowKey,
      seq: change.seq,
    );
  }

  void _requireBidirectional() {
    if (spec.mode == KalamSyncMode.replicaOnly) {
      throw StateError(
        '${spec.tableId} is replicaOnly. Enqueue a registered custom action '
        'with an optimistic row instead.',
      );
    }
  }
}

Stream<R> _combine<A, B, R>(
  Stream<A> first,
  Stream<B> second,
  R Function(A first, B second) combine,
) {
  late StreamController<R> controller;
  StreamSubscription<A>? firstSubscription;
  StreamSubscription<B>? secondSubscription;
  A? latestFirst;
  B? latestSecond;
  var hasFirst = false;
  var hasSecond = false;
  var done = 0;
  void finish() {
    if (++done == 2) unawaited(controller.close());
  }

  void emit() {
    if (hasFirst && hasSecond) {
      controller.add(combine(latestFirst as A, latestSecond as B));
    }
  }

  controller = StreamController<R>(
    onListen: () {
      firstSubscription = first.listen(
        (value) {
          latestFirst = value;
          hasFirst = true;
          emit();
        },
        onError: controller.addError,
        onDone: finish,
      );
      secondSubscription = second.listen(
        (value) {
          latestSecond = value;
          hasSecond = true;
          emit();
        },
        onError: controller.addError,
        onDone: finish,
      );
    },
    onCancel: () async {
      await firstSubscription?.cancel();
      await secondSubscription?.cancel();
    },
  );
  return controller.stream;
}
