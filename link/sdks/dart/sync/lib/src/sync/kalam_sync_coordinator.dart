import 'dart:async';
import 'dart:io';

import 'package:connectivity_plus/connectivity_plus.dart';

import '../actions/kalam_action_runner.dart';
import '../models/kalam_action_status.dart';
import '../models/kalam_action_record.dart';
import '../models/kalam_sync_state.dart';
import '../store/kalam_sync_store.dart';
import '../transport/kalam_link_transport.dart';
import '../transport/kalam_remote_batch.dart';
import '../transport/kalam_sync_transport.dart';
import 'kalam_batch_applier.dart';
import 'kalam_consume_context.dart';
import 'kalam_consumer_stream.dart';
import 'kalam_event_consumer.dart';
import 'kalam_network_watch.dart';
import 'kalam_sync_subscription.dart';

/// Coordinates durable consumers, connection state, and outbox flushing.
final class KalamSyncCoordinator {
  /// Native Android and iOS sessions observe connectivity automatically.
  /// An injected [networkChanges] stream must support multiple listens and
  /// supply the current path on each listen, including after foregrounding.
  KalamSyncCoordinator({
    required this.accountKey,
    required this.store,
    required this.transport,
    required this.actions,
    this.pauseIdleTimeout = const Duration(seconds: 5),
    Stream<List<ConnectivityResult>>? networkChanges,
  }) {
    if (transport case final KalamNetworkAwareTransport sink
        when transport is KalamLinkTransport || networkChanges != null) {
      _network = KalamNetworkWatch(
        sink.notifyNetworkChange,
        events: networkChanges,
      );
    }
    _connectionSubscription = transport.connectionStates
        .asyncMap(_handleConnection)
        .listen(null, onError: _onError);
    _actionSubscription = store.watchActions(accountKey).listen(_onActions);
  }

  final String accountKey;
  final KalamSyncStore store;
  final KalamSyncTransport transport;
  final KalamActionRunner actions;
  final Duration pauseIdleTimeout;
  final Map<String, _ActiveConsumer> _consumers = {};
  final StreamController<KalamSyncState> _states = StreamController.broadcast();
  StreamSubscription<void>? _connectionSubscription;
  StreamSubscription<List<KalamActionRecord>>? _actionSubscription;
  KalamNetworkWatch? _network;
  Timer? _retryTimer;
  KalamSyncState _state = const KalamSyncState();
  bool _connected = false;
  bool _paused = false;
  bool _retryResume = false;
  bool _disposed = false;
  bool _flushInProgress = false;
  bool _connectInProgress = false;
  int _inFlightApplies = 0;
  int _lifecycleGeneration = 0;
  int _lastConsumerDeliveryGeneration = -1;

  KalamSyncState get state => _state;
  Stream<KalamSyncState> get states {
    // Forward updates before listen returns. Yielding the current state from
    // an async* generator suspends first, and the broadcast controller drops
    // any error emitted in that gap.
    return Stream<KalamSyncState>.multi((listener) {
      final updates = _states.stream.listen(
        listener.add,
        onError: listener.addError,
        onDone: listener.close,
      );
      listener.onCancel = updates.cancel;
      listener.add(_state);
    });
  }

  Future<KalamSyncSubscription> subscribe(KalamEventConsumer consumer) async {
    _ensureOpen();
    if (consumer.batchSize != null && consumer.batchSize! <= 0) {
      throw ArgumentError.value(consumer.batchSize, 'batchSize');
    }
    if (_consumers.containsKey(consumer.id)) {
      throw StateError('Consumer "${consumer.id}" is already subscribed.');
    }
    final active = _ActiveConsumer(consumer);
    _consumers[consumer.id] = active;
    _watchNetworkIfNeeded();
    if (!_paused) await _open(active);
    return KalamSyncSubscription(() async {
      _consumers.remove(consumer.id);
      active.cancelled = true;
      _watchNetworkIfNeeded();
      await active.detach();
    });
  }

  bool get _hasWork => _consumers.isNotEmpty || _state.hasPendingWork;

  void _watchNetworkIfNeeded() {
    if (_disposed || _paused || !_hasWork) {
      unawaited(_network?.stop());
    } else {
      _network?.start();
    }
  }

  Future<void> pause() async {
    if (_paused || _disposed) return;
    final generation = ++_lifecycleGeneration;
    _paused = true;
    _watchNetworkIfNeeded();
    // A new foreground session gets its own bounded cancellation recovery.
    for (final active in _consumers.values) {
      active.cancelRecoveries = 0;
    }
    _emit(_state.copyWith(phase: KalamSyncPhase.paused, clearError: true));
    await _waitForIdle(generation);
    if (generation != _lifecycleGeneration || _disposed || !_paused) return;
    await _detachAll();
    if (generation != _lifecycleGeneration || _disposed || !_paused) return;
    await transport.pause();
  }

  Future<void> resume() async {
    _ensureOpen();
    if (!_paused && !_retryResume) return;
    final generation = ++_lifecycleGeneration;
    _paused = false;
    _watchNetworkIfNeeded();
    _retryResume = false;
    if (generation != _lifecycleGeneration || _disposed || _paused) {
      return;
    }
    try {
      await transport.resume();
    } catch (error) {
      // Keep listening for native recovery. An explicit retry must also work
      // if the network returns before the next automatic attempt.
      if (generation == _lifecycleGeneration && !_disposed && !_paused) {
        _connected = false;
        _retryResume = true;
        _onError(error);
      }
      rethrow;
    }
    if (generation != _lifecycleGeneration || _disposed || _paused) return;
    // Mirror transport resume into coordinator state. Connection-stream
    // handlers can race pause/resume and leave pending outbox work stranded.
    _connected = true;
    await _openAll();
    if (generation != _lifecycleGeneration || _disposed || _paused) return;
    if (actions.outboxDirty || _state.pendingActions > 0) {
      await _flushWhenIdle(generation);
      if (generation != _lifecycleGeneration || _disposed || _paused) return;
    }
    // A consumer delivery during this resume already reached live. Forcing
    // catchingUp here is what made the chip drop back to connecting.
    if (_lastConsumerDeliveryGeneration != generation &&
        _state.phase != KalamSyncPhase.live) {
      _emit(
        _state.copyWith(phase: KalamSyncPhase.catchingUp, clearError: true),
      );
    }
  }

  Future<void> _flushWhenIdle(int generation) async {
    while ((_flushInProgress || _inFlightApplies > 0) &&
        !_disposed &&
        !_paused &&
        generation == _lifecycleGeneration) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
    if (generation != _lifecycleGeneration || _disposed || _paused) return;
    await _flushActions();
  }

  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _lifecycleGeneration++;
    await _network?.stop();
    await _detachAll();
    _consumers.clear();
    await _connectionSubscription?.cancel();
    await _actionSubscription?.cancel();
    _retryTimer?.cancel();
    // Subscription cancellation does not await asynchronous projectors.
    // They and the outbox still need the database until their writes finish.
    while (_inFlightApplies > 0) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
    await actions.dispose();
    await _states.close();
  }

  Future<void> _waitForIdle(int generation) async {
    final deadline = DateTime.now().add(pauseIdleTimeout);
    while ((_flushInProgress || _inFlightApplies > 0) &&
        DateTime.now().isBefore(deadline)) {
      if (generation != _lifecycleGeneration || _disposed || !_paused) return;
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
  }

  // Start every cancellation before awaiting any of them. A slow listener
  // must not leave another chat receiving changes on the old connection.
  Future<void> _detachAll() => Future.wait(
    _consumers.values.toList(growable: false).map((active) => active.detach()),
  );

  Future<void> _openAll() =>
      Future.wait(_consumers.values.toList(growable: false).map(_open));

  Future<void> _open(_ActiveConsumer active) async {
    while (!active.isCancelled && !_disposed && !_paused) {
      if (active.subscription != null) return;
      final inFlight = active.closing ?? active.opening;
      if (inFlight != null) {
        await inFlight;
        continue;
      }
      final opening = _startSubscription(active);
      active.opening = opening;
      try {
        await opening;
      } finally {
        if (identical(active.opening, opening)) active.opening = null;
      }
      return;
    }
  }

  Future<void> _startSubscription(_ActiveConsumer active) async {
    final initialGeneration = active.generation;
    final checkpoint = await store.readCheckpoint(
      accountKey: accountKey,
      subscriptionId: active.consumer.id,
    );
    if (_paused || active.isCancelled || _disposed) return;
    if (active.subscription != null || initialGeneration != active.generation) {
      return;
    }
    if (!_connected ||
        _state.phase != KalamSyncPhase.live ||
        active.consumer.onReplace != null) {
      _emit(
        _state.copyWith(phase: KalamSyncPhase.catchingUp, clearError: true),
      );
    }
    active.loadingResult =
        active.consumer.onReplace != null && transport is KalamLinkTransport;
    final generation = ++active.generation;
    active.subscription =
        openConsumerStream(
              transport: transport,
              store: store,
              accountKey: accountKey,
              consumer: active.consumer,
              checkpoint: checkpoint,
              batchSize: active.consumer.batchSize,
            )
            .asyncMap((batch) async {
              await _applyBatch(active, generation, batch);
              return batch.result == null || batch.snapshotComplete;
            })
            .where((complete) => complete)
            .listen(
              (_) {
                if (active.generation != generation ||
                    active.isCancelled ||
                    _disposed ||
                    _paused) {
                  return;
                }
                active.loadingResult = false;
                active.failure = null;
                active.cancelRecoveries = 0;
                if (_connected && !_paused) {
                  _lastConsumerDeliveryGeneration = _lifecycleGeneration;
                  _emit(
                    _state.copyWith(
                      phase: KalamSyncPhase.live,
                      lastSuccessfulSync: DateTime.now().toUtc(),
                      clearError: true,
                    ),
                  );
                }
              },
              onError: (Object error, StackTrace stackTrace) {
                if (active.generation != generation) return;
                active.subscription = null;
                unawaited(_handleSubscribeError(active, error, stackTrace));
              },
              onDone: () {
                if (active.generation != generation) return;
                active.subscription = null;
                if (!_disposed && !_paused && !active.isCancelled) {
                  const error = KalamSubscriptionException(
                    'STREAM_CLOSED',
                    'The live subscription ended before cancellation; reconnect '
                        'from its durable checkpoint.',
                  );
                  active.failure = error;
                  _onError(error);
                }
              },
              cancelOnError: true,
            );
  }

  Future<void> _handleSubscribeError(
    _ActiveConsumer active,
    Object error,
    StackTrace stackTrace,
  ) async {
    if (_disposed || active.isCancelled) return;
    if (active.consumer.onReplace != null &&
        transport is KalamLinkTransport &&
        (error is IOException ||
            error is TimeoutException ||
            error.toString().contains('DELIVERY_GAP'))) {
      active.failure = error;
      _onError(error, stackTrace);
      final generation = active.generation;
      final delay = 250 << active.cancelRecoveries.clamp(0, 6);
      active.cancelRecoveries++;
      await Future<void>.delayed(Duration(milliseconds: delay));
      if (generation == active.generation) await _open(active);
      return;
    }
    if (_isCancellation(error)) {
      if (_paused || !_connected) return;
      if (active.cancelRecoveries >= 1) {
        active.failure = error;
        _onError(error, stackTrace);
        return;
      }
      active.cancelRecoveries++;
      await _open(active);
      return;
    }
    // Lost replay history needs an explicit reconciliation policy. Deleting
    // the cursor and taking a snapshot silently loses deletes and events.
    active.failure = error;
    _onError(error, stackTrace);
  }

  Future<void> _applyBatch(
    _ActiveConsumer active,
    int generation,
    KalamRemoteBatch batch,
  ) async {
    if (_disposed ||
        _paused ||
        active.isCancelled ||
        active.generation != generation) {
      return;
    }
    _inFlightApplies++;
    try {
      await applyKalamBatch(
        accountKey: accountKey,
        store: store,
        consumer: active.consumer,
        context: KalamConsumeContext(actions: actions),
        batch: batch,
        shouldAcknowledge: (_) =>
            !_disposed &&
            !_paused &&
            !active.isCancelled &&
            active.generation == generation,
      );
    } finally {
      _inFlightApplies--;
    }
  }

  Future<void> _handleConnection(KalamTransportConnection connection) async {
    if (_disposed) return;
    _connected = connection == KalamTransportConnection.connected;
    if (_paused) return;
    if (!_connected) {
      // Shared Link retains its streams and acknowledged cursors during
      // recovery. Cancelling here would race its native resubscription.
      if (transport is KalamLinkTransport) {
        _emit(_state.copyWith(phase: KalamSyncPhase.offline));
        return;
      }
      await _detachAll();
      if (_paused || _disposed) return;
      _emit(_state.copyWith(phase: KalamSyncPhase.offline));
      if (_consumers.isNotEmpty) {
        unawaited(_ensureConnected());
      }
      return;
    }
    _retryResume = false;
    await _openAll();
    await _flushActions();
  }

  Future<void> _flushActions() async {
    if (_flushInProgress || !_connected || _paused || _disposed) return;
    _flushInProgress = true;
    _emit(_state.copyWith(phase: KalamSyncPhase.flushing, clearError: true));
    try {
      await actions.flush();
      if (_connected && !_paused) {
        _emit(
          _state.copyWith(
            phase: KalamSyncPhase.live,
            lastSuccessfulSync: DateTime.now().toUtc(),
            clearError: true,
          ),
        );
      }
    } catch (error) {
      _onError(error);
    } finally {
      _flushInProgress = false;
    }
  }

  void _onActions(List<KalamActionRecord> records) {
    var pending = 0;
    var failed = 0;
    for (final record in records) {
      final status = record.status;
      if (status == KalamActionStatus.failed) {
        failed++;
      } else if (!record.isTerminal) {
        pending++;
      }
    }
    _emit(_state.copyWith(pendingActions: pending, failedActions: failed));
    _watchNetworkIfNeeded();
    _scheduleRetry(records);
    if (pending > 0 && !_paused) {
      if (_connected) {
        _flushActions();
      } else {
        unawaited(_ensureConnected());
      }
    }
  }

  Future<void> _ensureConnected() async {
    if (_connectInProgress || _connected || _paused || _disposed) {
      return;
    }
    _connectInProgress = true;
    try {
      await transport.ensureConnected();
    } catch (error) {
      _onError(error);
    } finally {
      _connectInProgress = false;
    }
  }

  void _scheduleRetry(List<KalamActionRecord> records) {
    _retryTimer?.cancel();
    if (!_connected || _paused) return;
    DateTime? earliest;
    for (final record in records) {
      if (record.status != KalamActionStatus.retryScheduled ||
          record.nextAttemptAt == null) {
        continue;
      }
      if (earliest == null || record.nextAttemptAt!.isBefore(earliest)) {
        earliest = record.nextAttemptAt;
      }
    }
    if (earliest == null) return;
    final delay = earliest.difference(DateTime.now().toUtc());
    _retryTimer = Timer(
      delay.isNegative ? Duration.zero : delay,
      _flushActions,
    );
  }

  void _onError(Object error, [StackTrace? _]) {
    if (_disposed) return;
    final code = _errorCode(error);
    _emit(
      _state.copyWith(
        phase: KalamSyncPhase.error,
        error: error.toString(),
        errorCode: code,
      ),
    );
  }

  bool _isCancellation(Object error) {
    final text = error.toString().toLowerCase();
    return text.contains('operation cancelled') ||
        text.contains('operation canceled');
  }

  String? _errorCode(Object error) {
    if (error is KalamSubscriptionException) return error.code;
    final text = error.toString();
    if (text.contains('TOKEN_EXPIRED')) return 'TOKEN_EXPIRED';
    if (text.contains('UNAUTHORIZED')) return 'UNAUTHORIZED';
    return null;
  }

  void _emit(KalamSyncState next) {
    if (_disposed) return;
    if (next.phase == KalamSyncPhase.live &&
        _consumers.values.any((active) => active.loadingResult)) {
      next = next.copyWith(phase: KalamSyncPhase.catchingUp);
    }
    // One healthy table or an outbox flush cannot certify another consumer
    // that has stopped on an error. Keep that error until its own retry
    // delivers successfully or the consumer is explicitly removed.
    for (final active in _consumers.values) {
      final failure = active.failure;
      if (failure == null) continue;
      next = KalamSyncState(
        phase:
            next.phase == KalamSyncPhase.offline ||
                next.phase == KalamSyncPhase.paused
            ? next.phase
            : KalamSyncPhase.error,
        pendingActions: next.pendingActions,
        failedActions: next.failedActions,
        lastSuccessfulSync: _state.lastSuccessfulSync,
        error: failure.toString(),
        errorCode: _errorCode(failure),
      );
      break;
    }
    if (next == _state) return;
    _state = next;
    _states.add(next);
  }

  void _ensureOpen() {
    if (_disposed) throw StateError('KalamSyncCoordinator is disposed.');
  }
}

final class _ActiveConsumer {
  _ActiveConsumer(this.consumer);

  final KalamEventConsumer consumer;
  StreamSubscription<dynamic>? subscription;
  Future<void>? opening;
  Future<void>? closing;

  Future<void> detach() async {
    generation++;
    final current = subscription;
    subscription = null;
    if (current == null) {
      await closing;
      return;
    }
    final cancellation = current.cancel();
    closing = cancellation;
    try {
      await cancellation;
    } finally {
      closing = null;
    }
  }

  int generation = 0;
  int cancelRecoveries = 0;
  bool loadingResult = false;
  bool cancelled = false;
  Object? failure;

  bool get isCancelled => cancelled;
}
