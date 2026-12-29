import 'dart:async';
import 'dart:io';

import 'package:connectivity_plus/connectivity_plus.dart';

import '../actions/kalam_action_runner.dart';
import '../models/kalam_action_record.dart';
import '../models/kalam_action_status.dart';
import '../models/kalam_catch_up_mode.dart';
import '../models/kalam_catch_up_result.dart';
import '../models/kalam_checkpoint.dart';
import '../models/kalam_sync_error_source.dart';
import '../models/kalam_sync_state.dart';
import '../store/kalam_sync_store.dart';
import '../transport/kalam_link_transport.dart';
import '../transport/kalam_remote_batch.dart';
import '../transport/kalam_sync_transport.dart';
import 'kalam_batch_applier.dart';
import 'kalam_catch_up.dart';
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
        .listen(null, onError: (Object error) => _onError(error));
    _actionSubscription = store
        .watchActions(accountKey, activeOnly: true)
        .listen(_onActions);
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
  Timer? _connectRetry;
  int _connectAttempts = 0;
  List<KalamActionRecord> _latestActions = const [];
  KalamSyncState _state = const KalamSyncState();
  bool _connected = false;
  bool _paused = false;
  bool _retryResume = false;
  bool _disposed = false;
  bool _flushInProgress = false;
  bool _flushRequested = false;
  bool _connectInProgress = false;
  // Stream cancellation may finish before its last asynchronous projector.
  // Reserve only the affected IDs during that gap, including across reconnects.
  final _applying = <String, int>{};
  Completer<void>? _projectionsIdle;

  /// After pause, wait for any live projection or cache reset that outlasted
  /// the transport idle budget before handing the database to another engine.
  Future<void> drainProjections() {
    if (_applying.isEmpty && _clearing.isEmpty) return Future.value();
    return (_projectionsIdle ??= Completer<void>()).future;
  }

  void _projectionFinished() {
    if (_projectionsIdle == null ||
        _applying.isNotEmpty ||
        _clearing.isNotEmpty) {
      return;
    }
    _projectionsIdle!.complete();
    _projectionsIdle = null;
  }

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

  final _retiring = <String, Future<void>>{};
  final _clearing = <String>{};

  late final _batch = KalamBatchRunner(transport, actions, inUse: _inUse);
  bool _inUse(String id) =>
      _consumers.containsKey(id) ||
      _shared.containsKey(id) ||
      _retiring.containsKey(id) ||
      _applying.containsKey(id) ||
      _clearing.contains(id);

  /// Catch up inactive consumers on this connection without touching live
  /// feeds or flushing the outbox. Only one bounded pull may run at a time.
  Future<KalamCatchUpResult> pull({
    required Iterable<KalamEventConsumer> consumers,
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    KalamCatchUpMode mode = KalamCatchUpMode.replay,
  }) async {
    _ensureOpen();
    if (_paused) throw StateError('Session paused.');
    return _batch.pull(
      consumers: consumers,
      rowLimit: rowLimit,
      timeout: timeout,
      mode: mode,
    );
  }

  /// Borrow this session for one-shot reads of inactive consumers. A tap
  /// or pause can cancel this work through the same [cancelPull] barrier.
  Future<KalamCatchUpResult> syncOnce({
    required Iterable<KalamEventConsumer> consumers,
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    KalamCatchUpMode mode = KalamCatchUpMode.automatic,
    int concurrency = 8,
  }) async {
    _ensureOpen();
    if (_paused) throw StateError('Session paused.');
    return _batch.syncOnce(
      consumers: consumers,
      rowLimit: rowLimit,
      timeout: timeout,
      mode: mode,
      concurrency: concurrency,
    );
  }

  /// Stop waiting for network input while draining any started projection.
  Future<void> cancelPull() => _batch.cancel();

  /// Drop server state only after all readers have detached. Optimistic
  /// overlays, requests, named steps and other projections stay durable.
  Future<void> clearCache({
    required String tableId,
    required String subscriptionId,
  }) async {
    _ensureOpen();
    if (_inUse(subscriptionId) ||
        _batch.contains(subscriptionId) ||
        _applying.isNotEmpty ||
        !_clearing.add(subscriptionId)) {
      throw StateError(
        'Detach the subscription and let outstanding work finish first.',
      );
    }
    try {
      await store.database.transaction(() async {
        await store.deleteCachedRows(accountKey: accountKey, tableId: tableId);
        await store.clearSyncedStates(accountKey: accountKey, tableId: tableId);
        await store.deleteCheckpoint(
          accountKey: accountKey,
          subscriptionId: subscriptionId,
        );
      });
    } finally {
      _clearing.remove(subscriptionId);
      _projectionFinished();
    }
  }

  Future<KalamSyncSubscription> _acquire(KalamEventConsumer consumer) async {
    final previous = _retiring[consumer.id];
    if (previous != null) await previous;
    return subscribe(consumer);
  }

  Future<void> _release(Future<KalamSyncSubscription> pending) async {
    KalamSyncSubscription handle;
    try {
      handle = await pending;
    } catch (_) {
      // Opening failed and the error was already delivered to listeners.
      return;
    }
    await handle.cancel();
  }

  final _shared =
      <
        String,
        ({int count, Future<KalamSyncSubscription> handle, String sql})
      >{};

  /// Hold one reference until disposal, without listening to SQLite or
  /// materializing rows. Additional watchLive listeners share the same stream.
  Future<void> keepSynced(KalamEventConsumer consumer) async {
    final handle = await subscribe(consumer);
    _shared[consumer.id] = (
      count: 1,
      handle: Future.value(handle),
      sql: consumer.sql,
    );
  }

  /// Each listener owns its local stream and one reference to the remote
  /// subscription. Only use with SDK-owned, identically scoped projections.
  Stream<T> watchShared<T>(KalamEventConsumer consumer, Stream<T> local) {
    final id = consumer.id;
    late StreamController<T> output;
    StreamSubscription<T>? reader;
    var acquired = false;
    output = StreamController<T>(
      onListen: () {
        final current = _shared[id];
        if (_disposed || (current != null && current.sql != consumer.sql)) {
          output.addError(StateError('Unavailable consumer "$id"'));
          unawaited(output.close());
          return;
        }
        reader = local.listen(
          output.add,
          onError: output.addError,
          onDone: output.close,
        );
        final handle = current?.handle ?? _acquire(consumer);
        _shared[id] = (
          count: (current?.count ?? 0) + 1,
          handle: handle,
          sql: consumer.sql,
        );
        acquired = true;
        unawaited(
          handle.then<void>(
            (_) {},
            onError: (Object error, StackTrace stack) {
              if (acquired && !output.isClosed) {
                output.addError(error, stack);
                unawaited(output.close());
              }
            },
          ),
        );
      },
      onPause: () => reader?.pause(),
      onResume: () => reader?.resume(),
      onCancel: () async {
        if (!acquired) return;
        acquired = false;
        final current = _shared[id]!;
        if (current.count > 1) {
          _shared[id] = (
            count: current.count - 1,
            handle: current.handle,
            sql: current.sql,
          );
        } else {
          _shared.remove(id);
          final closing = _release(current.handle);
          _retiring[id] = closing;
          try {
            await closing;
          } finally {
            if (identical(_retiring[id], closing)) _retiring.remove(id);
            await reader?.cancel();
          }
          return;
        }
        await reader?.cancel();
      },
    );
    return output.stream;
  }

  Future<void> _retire(_ActiveConsumer active) async {
    active.isCancelled = true;
    try {
      await active.detach();
    } finally {
      _consumers.remove(active.consumer.id);
      _watchNetworkIfNeeded();
    }
  }

  Future<KalamSyncSubscription> subscribe(KalamEventConsumer consumer) async {
    _ensureOpen();
    if (consumer.batchSize != null && consumer.batchSize! <= 0) {
      throw ArgumentError.value(consumer.batchSize, 'batchSize');
    }
    if (_clearing.contains(consumer.id)) {
      throw StateError('Cache reset in progress');
    }
    if (_consumers.containsKey(consumer.id) || _batch.contains(consumer.id)) {
      throw StateError('Consumer "${consumer.id}" is already subscribed.');
    }
    final active = _ActiveConsumer(consumer);
    _consumers[consumer.id] = active;
    _watchNetworkIfNeeded();
    try {
      if (!_paused) await _open(active);
    } catch (_) {
      await _retire(active);
      rethrow;
    }
    return KalamSyncSubscription(() => _retire(active));
  }

  bool get _needsConnection {
    if (_state.hasPendingWork) return true;
    final canRecover = actions.policy.recoverFailed;
    return !_connected &&
        canRecover != null &&
        _latestActions.any(
          (row) => row.status == KalamActionStatus.failed && canRecover(row),
        );
  }

  bool get _hasWork => _consumers.isNotEmpty || _needsConnection;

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
    _retryTimer?.cancel();
    _resetConnectRetry();
    _watchNetworkIfNeeded();
    // A new foreground session gets its own bounded cancellation recovery.
    for (final active in _consumers.values) {
      active.cancelRecoveries = 0;
    }
    _emit(_state.copyWith(phase: KalamSyncPhase.paused, clearError: true));
    if (_batch.busy) await _batch.cancel();
    await _waitForIdle(generation);
    if (generation != _lifecycleGeneration || _disposed || !_paused) return;
    await _detachAll();
    if (generation != _lifecycleGeneration || _disposed || !_paused) return;
    await transport.pause();
  }

  bool _isCurrentResume(int generation) =>
      generation == _lifecycleGeneration && !_disposed && !_paused;

  Future<void> resume() async {
    _ensureOpen();
    if (!_paused && !_retryResume) return;
    final generation = ++_lifecycleGeneration;
    _paused = false;
    _watchNetworkIfNeeded();
    _retryResume = false;
    if (!_isCurrentResume(generation)) return;
    // Some transports keep the connection open while paused and emit no
    // new connected event. Prepare recovery before either path can flush.
    actions.connectionRestored();
    try {
      await transport.resume();
    } catch (error) {
      // Keep listening for native recovery. An explicit retry must also work
      // if the network returns before the next automatic attempt.
      if (_isCurrentResume(generation)) {
        _connected = false;
        _retryResume = true;
        _onError(error);
      }
      rethrow;
    }
    if (!_isCurrentResume(generation)) return;
    // Mirror transport resume into coordinator state. Connection-stream
    // handlers can race pause/resume and leave pending outbox work stranded.
    _connected = true;
    _scheduleRetry(_latestActions);
    await _openAll();
    if (!_isCurrentResume(generation)) return;
    if (actions.outboxDirty ||
        _state.pendingActions > 0 ||
        actions.policy.recoverFailed != null) {
      await _flushWhenIdle(generation);
      if (!_isCurrentResume(generation)) return;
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
    while ((_flushInProgress || _applying.isNotEmpty) &&
        _isCurrentResume(generation)) {
      await Future<void>.delayed(const Duration(milliseconds: 10));
    }
    if (!_isCurrentResume(generation)) return;
    await _flushActions();
  }

  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    _resetConnectRetry();
    _lifecycleGeneration++;
    await _network?.stop();
    await _batch.close();
    await _detachAll();
    _consumers.clear();
    await _connectionSubscription?.cancel();
    await _actionSubscription?.cancel();
    _retryTimer?.cancel();
    // Subscription cancellation does not await asynchronous projectors.
    // They and the outbox still need the database until their writes finish.
    await drainProjections();
    await actions.dispose();
    await _states.close();
  }

  Future<void> _waitForIdle(int generation) async {
    final deadline = DateTime.now().add(pauseIdleTimeout);
    while ((_flushInProgress || _applying.isNotEmpty) &&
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

  Future<void> _openAll() async {
    if (_disposed || _paused || _consumers.isEmpty) return;
    // A transport callback can race resume(). Only consumers with no open
    // or close in flight may share a read of their current checkpoints.
    final waiting = <Future<void>>[];
    final detached = <_ActiveConsumer>[];
    for (final active in _consumers.values) {
      if (active.subscription != null || active.isCancelled) continue;
      if (active.inFlight == null) {
        detached.add(active);
      } else {
        waiting.add(_open(active));
      }
    }

    const limit = 256; // Keep SQLite parameter counts bounded.
    for (var i = 0; i < detached.length; i += limit) {
      final end = (i + limit).clamp(i, detached.length);
      final group = detached.getRange(i, end);
      final checkpoints = group.length == 1
          ? null
          : store.readResumeCheckpoints(
              accountKey,
              group.map((a) => a.consumer.id),
            );
      for (final active in group) {
        waiting.add(_open(active, checkpoints: checkpoints));
      }
    }
    await Future.wait(waiting);
  }

  Future<void> _open(
    _ActiveConsumer active, {
    Future<Map<String, KalamCheckpoint>>? checkpoints,
  }) async {
    while (!active.isCancelled && !_disposed && !_paused) {
      if (active.subscription != null) return;
      final inFlight = active.inFlight;
      if (inFlight != null) {
        checkpoints = null;
        await inFlight;
        continue;
      }
      final opening = _startSubscription(active, checkpoints);
      active.opening = opening;
      try {
        await opening;
      } finally {
        if (identical(active.opening, opening)) active.opening = null;
      }
      return;
    }
  }

  Future<void> _startSubscription(
    _ActiveConsumer active,
    Future<Map<String, KalamCheckpoint>>? checkpoints,
  ) async {
    final initialGeneration = active.generation;
    final checkpoint = checkpoints != null
        ? (await checkpoints)[active.consumer.id]
        : await store.readCheckpoint(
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
    // A connected socket can still be discovering capabilities. Native event
    // streams deliver an ACK even for empty feeds. Wait for it (or the first
    // applied batch) before an unrelated outbox flush can publish live.
    active.loadingResult = transport is KalamLinkTransport;
    final generation = ++active.generation;
    var source = KalamSyncErrorSource.delivery;
    active.subscription =
        openConsumerStream(
              transport: transport,
              store: store,
              accountKey: accountKey,
              consumer: active.consumer,
              checkpoint: checkpoint,
              batchSize: active.consumer.batchSize,
            )
            // Classify only upstream failures. A local apply/ack timeout must
            // never be mistaken for a failed network registration.
            .handleError((Object error, StackTrace stack) {
              source = KalamSyncErrorSource.subscription;
              Error.throwWithStackTrace(error, stack);
            })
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
              onError: (Object error) {
                if (active.generation != generation) return;
                active.subscription = null;
                unawaited(_handleSubscribeError(active, error, source));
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
                  _consumerError(
                    active,
                    error,
                    KalamSyncErrorSource.subscription,
                  );
                }
              },
              cancelOnError: true,
            );
  }

  // The Rust bridge currently wraps a failed capability probe in
  // NetworkError(TimeoutError). Match its category, never SQL or user text.
  bool _isTransientTransportError(Object error) {
    if (error is SocketException || error is TimeoutException) return true;
    final text = error.toString();
    return text.startsWith('AnyhowException(Network error: Timeout:') ||
        text.startsWith('AnyhowException(Timeout:');
  }

  Future<void> _handleSubscribeError(
    _ActiveConsumer active,
    Object error,
    KalamSyncErrorSource source,
  ) async {
    // An upstream socket closing during pause belongs to the retired
    // connection. Preserve local projection failures and cursor errors.
    if (_disposed || active.isCancelled) return;
    if (_paused &&
        source == KalamSyncErrorSource.subscription &&
        (error is KalamSubscriptionException && error.code == 'STREAM_CLOSED' ||
            _isTransientTransportError(error))) {
      return;
    }
    if ((source == KalamSyncErrorSource.subscription &&
            _isTransientTransportError(error)) ||
        (active.consumer.onReplace != null &&
            transport is KalamLinkTransport &&
            (error is IOException ||
                error is TimeoutException ||
                error.toString().contains('DELIVERY_GAP')))) {
      _consumerError(active, error, source);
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
        _consumerError(active, error, source);
        return;
      }
      active.cancelRecoveries++;
      await _open(active);
      return;
    }
    // Lost replay history needs an explicit reconciliation policy. Deleting
    // the cursor and taking a snapshot silently loses deletes and events.
    _consumerError(active, error, source);
  }

  void _consumerError(
    _ActiveConsumer active,
    Object error,
    KalamSyncErrorSource source,
  ) {
    active.failure = (error: error, source: source);
    _onError(error, source: source);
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
    final id = active.consumer.id;
    _applying[id] = (_applying[id] ?? 0) + 1;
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
      final remaining = _applying[id]! - 1;
      if (remaining == 0) {
        _applying.remove(id);
        _projectionFinished();
      } else {
        _applying[id] = remaining;
      }
    }
  }

  Future<void> _handleConnection(KalamTransportConnection connection) async {
    if (_disposed) return;
    final wasConnected = _connected;
    _connected = connection == KalamTransportConnection.connected;
    if (_paused) return;
    if (!wasConnected && _connected) actions.connectionRestored();
    if (!_connected) {
      _retryTimer?.cancel();
      // Shared Link retains its streams and acknowledged cursors during
      // recovery. Cancelling here would race its native resubscription.
      if (transport is KalamLinkTransport) {
        _emit(_state.copyWith(phase: KalamSyncPhase.offline));
        return;
      }
      await _detachAll();
      if (_paused || _disposed) return;
      _emit(_state.copyWith(phase: KalamSyncPhase.offline));
      if (_hasWork) {
        unawaited(_ensureConnected());
      }
      return;
    }
    _resetConnectRetry();
    _retryResume = false;
    _scheduleRetry(_latestActions);
    await _openAll();
    // The connection stream serializes these callbacks. Waiting for an
    // executor here would queue disconnects behind the entire outbox.
    // Flushing is already single-flight and checks connectivity between claims.
    unawaited(_flushActions());
  }

  Future<void> _flushActions() async {
    if (!_connected || _paused || _disposed) return;
    if (_flushInProgress) {
      _flushRequested = true;
      return;
    }
    _flushInProgress = true;
    _emit(_state.copyWith(phase: KalamSyncPhase.flushing, clearError: true));
    try {
      await actions.flush(
        shouldContinue: () => _connected && !_paused && !_disposed,
      );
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
      _onError(error, source: KalamSyncErrorSource.outbox);
    } finally {
      _flushInProgress = false;
      if (_flushRequested) {
        _flushRequested = false;
        unawaited(_flushActions());
      }
    }
  }

  void _onActions(List<KalamActionRecord> records) {
    _latestActions = records;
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
    if (!_needsConnection) _resetConnectRetry();
    _scheduleRetry(records);
    if (_needsConnection && !_paused) {
      if (_connected) {
        _flushActions();
      } else {
        unawaited(_ensureConnected());
      }
    }
  }

  void _resetConnectRetry() {
    _connectRetry?.cancel();
    _connectRetry = null;
    _connectAttempts = 0;
  }

  Future<void> _ensureConnected() async {
    if (_connectRetry != null ||
        _connectInProgress ||
        _connected ||
        _paused ||
        _disposed) {
      return;
    }
    _connectInProgress = true;
    try {
      await transport.ensureConnected();
    } catch (error) {
      if (_paused || _disposed || _connected) return;
      _onError(error);
      // A cold start can fail before Link exists to handle reconnection.
      // A command-only session has no subscription to wake it back up.
      if (_needsConnection &&
          (error is IOException || error is TimeoutException)) {
        final delay = 250 << _connectAttempts.clamp(0, 6);
        _connectAttempts++;
        _connectRetry = Timer(Duration(milliseconds: delay), () {
          _connectRetry = null;
          if (_needsConnection) unawaited(_ensureConnected());
        });
      }
    } finally {
      _connectInProgress = false;
    }
  }

  void _scheduleRetry(List<KalamActionRecord> records) {
    _retryTimer?.cancel();
    if (!_connected || _paused || _disposed) return;
    DateTime? earliest;
    final seen = <String>{};
    var orderedHeadSeen = false;
    for (final record in records) {
      final group = actions.registry.orderingGroup(record);
      if (group == '' && record.isTerminal) continue;
      if (group != null && !seen.add(group)) continue;
      if (actions.policy.sequential && group != null && !record.isTerminal) {
        if (orderedHeadSeen) continue;
        orderedHeadSeen = true;
      }
      if ((record.status != KalamActionStatus.retryScheduled &&
              record.status != KalamActionStatus.queued) ||
          record.nextAttemptAt == null) {
        continue;
      }
      if (earliest == null || record.nextAttemptAt!.isBefore(earliest)) {
        earliest = record.nextAttemptAt;
      }
    }
    if (earliest == null) return;
    final deadline = earliest;
    final delay = deadline.difference(DateTime.now().toUtc());
    _retryTimer = Timer(delay.isNegative ? Duration.zero : delay, () {
      // Timer resolution and clock corrections can wake us before the SQL
      // predicate is true. An empty claim would produce no new watch event.
      if (DateTime.now().toUtc().isBefore(deadline)) {
        _scheduleRetry(_latestActions);
      } else {
        unawaited(_flushActions());
      }
    });
  }

  void _onError(
    Object error, {
    KalamSyncErrorSource source = KalamSyncErrorSource.connection,
  }) {
    if (_disposed) return;
    _emit(
      KalamSyncState(
        phase: KalamSyncPhase.error,
        pendingActions: _state.pendingActions,
        failedActions: _state.failedActions,
        lastSuccessfulSync: _state.lastSuccessfulSync,
        error: error.toString(),
        errorCode: _errorCode(error),
        errorSource: source,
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
        error: failure.error.toString(),
        errorCode: _errorCode(failure.error),
        errorSource: failure.source,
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
  bool isCancelled = false;
  ({Object error, KalamSyncErrorSource source})? failure;

  Future<void>? get inFlight => closing ?? opening;
}
