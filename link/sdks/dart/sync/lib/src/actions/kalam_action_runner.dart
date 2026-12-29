import 'dart:convert';

import 'package:kalam_link/kalam_link.dart';

import '../models/kalam_action_draft.dart';
import '../models/kalam_action_failure.dart';
import '../models/kalam_action_record.dart';
import '../models/kalam_action_status.dart';
import '../models/kalam_optimistic_row.dart';
import '../models/kalam_optimistic_mutation.dart';
import '../models/kalam_retry_policy.dart';
import '../store/kalam_sync_store.dart';
import 'kalam_action_context.dart';
import 'kalam_coalescing.dart';
import 'kalam_action_registry.dart';
import 'kalam_outbox_policy.dart';

typedef KalamActionClock = DateTime Function();

/// Enqueues typed actions and flushes the durable outbox in FIFO order.
final class KalamActionRunner {
  KalamActionRunner({
    required this.store,
    required this.registry,
    required this.accountKey,
    this.policy = const KalamOutboxPolicy(),
    KalamActionClock? clock,
    Future<KalamClient> Function()? resolveClient,
  }) : _clock = clock ?? DateTime.now,
       _resolveClient = resolveClient {
    registry.checkDatabase(store.database);
  }

  final KalamSyncStore store;
  final KalamActionRegistry registry;
  final String accountKey;
  final KalamOutboxPolicy policy;
  bool _recover = true;

  /// Request one recovery pass before the next claim. Duplicate connection
  /// events and ordinary outbox notifications must not reset backoff.
  void connectionRestored() {
    _recover = true;
  }

  final KalamActionClock _clock;
  final Future<KalamClient> Function()? _resolveClient;
  Future<int>? _activeFlush;
  bool _disposed = false;
  static const _maxConcurrentActions = 8;

  /// Set when [enqueue] finishes writing. Cleared when a flush observes an
  /// empty eligible outbox. Lets resume drain work before watchActions catches up.
  bool outboxDirty = false;

  /// Whether a background worker still has delivery work, including delayed
  /// retries and failures eligible for recovery on the next connection.
  /// A permanent rejection only blocks later actions on its named key.
  Future<bool> needsDelivery() async {
    if (_disposed) throw StateError('KalamActionRunner is disposed.');
    final rows = await store.watchActions(accountKey, activeOnly: true).first;
    if (rows.isEmpty) return false;
    final blocked = <String>{};
    for (final row in rows) {
      final key = registry.orderingGroup(row);
      if (row.isTerminal) {
        if (policy.recoverFailed?.call(row) == true) return true;
        if (key != null && key.isNotEmpty) blocked.add(key);
      } else if (!blocked.contains(key)) {
        return true;
      }
    }
    return false;
  }

  Stream<List<KalamActionRecord>> watchPending() => store
      .watchActions(accountKey, activeOnly: true)
      .map(
        (rows) => rows.where((row) => !row.isTerminal).toList(growable: false),
      );

  Stream<List<KalamActionRecord>> watchFailed() => store
      .watchActions(accountKey, activeOnly: true)
      .map(
        (rows) => rows
            .where((row) => row.status == KalamActionStatus.failed)
            .toList(growable: false),
      );

  /// Retry the original payload and completed steps with a fresh attempt budget.
  Future<bool> retry(String id) async {
    if (_disposed) throw StateError('KalamActionRunner is disposed.');
    final changed = await store.resolveFailure(
      accountKey: accountKey,
      id: id,
      retry: true,
    );
    if (changed) outboxDirty = true;
    return changed;
  }

  /// Retry a snapshot of failures approved by the application. Only opt in
  /// operations whose remote effects are safe to replay.
  Future<int> retryAllFailed({
    required bool Function(KalamActionRecord) where,
  }) async {
    if (_disposed) throw StateError('KalamActionRunner is disposed.');
    final failures = await watchFailed().first;
    final ids = failures.where(where).map((row) => row.id).toList();
    var count = 0;
    for (final id in ids) {
      if (await retry(id)) count++;
    }
    return count;
  }

  /// Cancel only failed work. No remote side effect is undone.
  Future<bool> discard(
    String id, {
    Future<void> Function(KalamActionRecord)? rollback,
  }) {
    if (_disposed) throw StateError('KalamActionRunner is disposed.');
    return store.resolveFailure(
      accountKey: accountKey,
      id: id,
      retry: false,
      rollback: rollback,
    );
  }

  /// Cancel an editable action by ID or a merged action by target key.
  /// A missing or already claimed action returns false without local changes.
  Future<bool> cancelPending({
    required String actionKey,
    String? actionId,
    String? coalescingKey,
    String? orderingKey,
    Future<void> Function()? applyLocal,
  }) {
    if (_disposed) throw StateError('KalamActionRunner is disposed.');
    if ((actionId == null) == (coalescingKey == null)) {
      throw ArgumentError('Provide exactly one action ID or coalescing key.');
    }
    return store.cancelPending(
      accountKey: accountKey,
      actionKey: actionKey,
      version: registry[actionKey].version,
      orderingKey: orderingKey,
      id: actionId,
      coalescingKey: _target(coalescingKey, actionId),
      applyLocal: applyLocal,
    );
  }

  String _target(String? key, String? id) =>
      jsonEncode([key, if (key == null) id]);

  /// Run local work on this outbox's database without creating a receipt.
  Future<T> runLocal<T>(Future<T> Function() apply) {
    if (_disposed) throw StateError('KalamActionRunner is disposed.');
    return store.database.transaction(apply);
  }

  Future<KalamActionRecord> enqueue({
    required String actionKey,
    required String actionId,
    required Object? payload,
    String? orderingKey,
    KalamCoalescing<Object?>? coalescing,
    DateTime? notBefore,
    KalamOptimisticRow? optimisticRow,
    Future<void> Function()? applyOptimistic,
    KalamOptimisticMutation? optimistic,
  }) {
    if (_disposed) throw StateError('KalamActionRunner is disposed.');
    if (optimistic != null &&
        (optimisticRow != null || applyOptimistic != null)) {
      throw ArgumentError(
        'Use optimistic or optimisticRow/applyOptimistic, not both.',
      );
    }
    final definition = registry[actionKey];
    final local = definition.localStep(payload);
    if (coalescing != null &&
        (coalescing.key?.isEmpty == true ||
            optimistic != null ||
            optimisticRow != null ||
            notBefore != null ||
            local != null)) {
      throw ArgumentError(
        'Coalescing requires a key and an unscheduled custom action. Use applyOptimistic for local changes.',
      );
    }
    if (local != null &&
        (optimistic != null ||
            applyOptimistic != null ||
            optimisticRow != null)) {
      throw ArgumentError(
        'The registered action already owns its local transaction.',
      );
    }
    return store
        .enqueue(
          KalamActionDraft(
            id: actionId,
            accountKey: accountKey,
            actionKey: actionKey,
            version: definition.version,
            payloadJson: jsonEncode(definition.encodePayload(payload)),
            orderingKey: orderingKey,
            notBefore: notBefore,
          ),
          coalescingKey: coalescing == null
              ? null
              : _target(coalescing.key, actionId),
          requireExisting: coalescing?.requireExisting ?? false,
          merge:
              coalescing == null ||
                  (coalescing.key == null && !coalescing.requireExisting)
              ? null
              : (previous) {
                  final queued = definition.codec.decode(
                    jsonDecode(previous) as Map<String, Object?>,
                  );
                  return jsonEncode(
                    definition.encodePayload(
                      coalescing.combine(queued, payload),
                    ),
                  );
                },
          optimisticRow: optimistic?.row ?? optimisticRow,
          applyOptimistic: local ?? optimistic?.apply ?? applyOptimistic,
        )
        .then((record) {
          outboxDirty = true;
          return record;
        });
  }

  /// Flushes currently eligible work. Concurrent calls share the active flush.
  /// A bounded worker can stop further claims without interrupting a request.
  Future<int> flush({bool Function()? shouldContinue}) {
    if (_disposed) return Future.value(0);
    return _activeFlush ??= _flush(
      shouldContinue,
    ).whenComplete(() => _activeFlush = null);
  }

  /// Stop claiming work and drain started actions before closing their store.
  Future<void> dispose() async {
    _disposed = true;
    await _activeFlush;
  }

  Future<int> _flush(bool Function()? shouldContinue) async {
    var completed = 0;
    if (_recover) {
      _recover = false;
      try {
        await store.recoverRunningActions(
          _clock(),
          accountKey: accountKey,
          retryScheduled: policy.retryOnReconnect,
          recoverFailed: policy.recoverFailed,
        );
      } catch (_) {
        _recover = true;
        rethrow;
      }
    }
    final inFlight = <KalamActionRecord, Future<void>>{};

    Future<void> launch(KalamActionRecord action) {
      final future = _execute(action).whenComplete(() {
        inFlight.remove(action);
        completed++;
      });
      inFlight[action] = future;
      return future;
    }

    try {
      while (!_disposed && (shouldContinue?.call() ?? true)) {
        if (inFlight.length >=
            (policy.sequential ? 1 : _maxConcurrentActions)) {
          await Future.any(inFlight.values);
          continue;
        }
        final activeCount = inFlight.length;
        final blocked = inFlight.keys
            .map(registry.orderingGroup)
            .nonNulls
            .toSet();
        final action = await store.claimNextAction(
          _clock(),
          accountKey: accountKey,
          blockedOrderingKeys: blocked,
          independentKeys: registry.independentKeys,
          sequential: policy.sequential,
        );
        if (action == null) {
          // A completion during the query can free a key excluded from its
          // snapshot. Recheck before waiting on unrelated work or going idle.
          if (activeCount != inFlight.length) continue;
          if (inFlight.isEmpty) {
            outboxDirty = false;
            return completed;
          }
          await Future.any(inFlight.values);
          continue;
        }
        launch(action);
      }
    } finally {
      await Future.wait(inFlight.values.toList());
    }
    return completed;
  }

  Future<void> _execute(KalamActionRecord action) async {
    if (!registry.contains(action.actionKey)) {
      await store.failAction(
        action.id,
        'Missing action definition: ${action.actionKey}',
        _clock(),
      );
      return;
    }
    final definition = registry[action.actionKey];
    if (definition.version != action.version) {
      await store.failAction(
        action.id,
        'Action version ${action.version} is not registered.',
        _clock(),
      );
      return;
    }

    Map<String, Object?>? request;
    var executing = false;
    Future<void> reject(String reason, {String? code}) =>
        store.database.transaction(() async {
          if (request != null) await definition.undo(request);
          await store.failAction(action.id, reason, _clock(), code: code);
        });
    try {
      final decoded = jsonDecode(action.payloadJson);
      if (decoded is! Map<String, Object?>) {
        throw const FormatException('Action payload must be a JSON object.');
      }
      request = decoded;
      // Classify executor failures only. A local completion error after
      // successful publication must not be mistaken for a server rejection.
      executing = true;
      await definition.executePayload(
        KalamActionContext(
          actionId: action.id,
          accountKey: action.accountKey,
          attempt: action.attemptCount,
          store: store,
          resolveClient: _resolveClient,
        ),
        decoded,
      );
      executing = false;
      await store.completeAction(action.id, _clock());
    } on KalamPermanentActionException catch (error) {
      await reject(error.message, code: error.code);
    } catch (error) {
      final transient = error is KalamTransientActionException;
      final failure = executing && !transient ? _classify(error) : null;
      final reason = failure?.message ?? error.toString();
      if (failure?.retryable == false ||
          (!transient &&
              action.attemptCount >= definition.retryPolicy.maxAttempts)) {
        await reject(reason, code: failure?.code);
      } else {
        final retryAt = _clock().add(
          definition.retryPolicy.delayForAttempt(action.attemptCount),
        );
        await store.scheduleRetry(action.id, reason, retryAt);
      }
    }
  }

  KalamActionFailure? _classify(Object error) {
    try {
      return policy.classifyError?.call(error);
    } catch (_) {
      // A faulty mapper cannot strand the claim or leak the original error.
      return const KalamActionFailure(
        message: 'Action error classification failed',
        retryable: true,
      );
    }
  }
}
