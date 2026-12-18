import 'dart:convert';

import 'package:kalam_link/kalam_link.dart';

import '../models/kalam_action_draft.dart';
import '../models/kalam_action_record.dart';
import '../models/kalam_action_status.dart';
import '../models/kalam_optimistic_row.dart';
import '../models/kalam_optimistic_mutation.dart';
import '../models/kalam_retry_policy.dart';
import '../store/kalam_sync_store.dart';
import 'kalam_action_context.dart';
import 'kalam_action_registry.dart';

typedef KalamActionClock = DateTime Function();

/// Enqueues typed actions and flushes the durable outbox in FIFO order.
final class KalamActionRunner {
  KalamActionRunner({
    required this.store,
    required this.registry,
    required this.accountKey,
    KalamActionClock? clock,
    Future<KalamClient> Function()? resolveClient,
  }) : _clock = clock ?? DateTime.now,
       _resolveClient = resolveClient;

  final KalamSyncStore store;
  final KalamActionRegistry registry;
  final String accountKey;
  final KalamActionClock _clock;
  final Future<KalamClient> Function()? _resolveClient;
  Future<int>? _activeFlush;
  bool _disposed = false;
  static const _maxConcurrentActions = 8;

  /// Set when [enqueue] finishes writing. Cleared when a flush observes an
  /// empty eligible outbox. Lets resume drain work before watchActions catches up.
  bool outboxDirty = false;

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

  Future<KalamActionRecord> enqueue({
    required String actionKey,
    required String actionId,
    required Object? payload,
    String? orderingKey,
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
    return store
        .enqueue(
          KalamActionDraft(
            id: actionId,
            accountKey: accountKey,
            actionKey: actionKey,
            version: definition.version,
            payloadJson: jsonEncode(definition.encodePayload(payload)),
            orderingKey: orderingKey,
          ),
          optimisticRow: optimistic?.row ?? optimisticRow,
          applyOptimistic: optimistic?.apply ?? applyOptimistic,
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
    await store.recoverRunningActions(_clock(), accountKey: accountKey);
    final inFlight = <String, Future<void>>{};

    Future<void> launch(KalamActionRecord action) {
      final key = action.orderingKey ?? '';
      final future = _execute(action).whenComplete(() {
        inFlight.remove(key);
        completed++;
      });
      inFlight[key] = future;
      return future;
    }

    try {
      while (!_disposed && (shouldContinue?.call() ?? true)) {
        if (inFlight.length >= _maxConcurrentActions) {
          await Future.any(inFlight.values);
          continue;
        }
        final action = await store.claimNextAction(
          _clock(),
          accountKey: accountKey,
          blockedOrderingKeys: inFlight.keys.toSet(),
        );
        if (action == null) {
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

    try {
      final decoded = jsonDecode(action.payloadJson);
      if (decoded is! Map<String, Object?>) {
        throw const FormatException('Action payload must be a JSON object.');
      }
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
      await store.completeAction(action.id, _clock());
    } on KalamPermanentActionException catch (error) {
      await store.failAction(
        action.id,
        error.message,
        _clock(),
        code: error.code,
      );
    } catch (error) {
      if (action.attemptCount >= definition.retryPolicy.maxAttempts) {
        await store.failAction(action.id, error.toString(), _clock());
      } else {
        final retryAt = _clock().add(
          definition.retryPolicy.delayForAttempt(action.attemptCount),
        );
        await store.scheduleRetry(action.id, error.toString(), retryAt);
      }
    }
  }
}
