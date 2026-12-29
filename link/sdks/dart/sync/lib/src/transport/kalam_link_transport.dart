import 'dart:async';

import 'package:kalam_link/kalam_link.dart';

import '../models/kalam_change.dart';
import '../sync/kalam_result_stage.dart';
import 'kalam_remote_batch.dart';
import 'kalam_remote_change.dart';
import 'kalam_sync_transport.dart';

/// Routes SQL result projections and event subscriptions through Kalam Link.
final class KalamLinkTransport
    implements KalamSyncTransport, KalamNetworkAwareTransport {
  KalamLinkTransport._({
    required String url,
    this.verifySocket,
    this.onSocketRejected,
    required AuthProvider authProvider,
    required Duration? keepaliveInterval,
    KalamClient? client,
    required StreamController<KalamTransportConnection> connections,
    required KalamTransportConnection connection,
  }) : _url = url,
       _authProvider = authProvider,
       _keepaliveInterval = keepaliveInterval,
       _client = client,
       _connections = connections,
       _connection = connection;

  final String _url;
  final KalamSocketVerifier? verifySocket;
  final KalamSocketRejection? onSocketRejected;
  final AuthProvider _authProvider;
  final Duration? _keepaliveInterval;
  KalamClient? _client;
  Future<KalamClient>? _connecting;
  final StreamController<KalamTransportConnection> _connections;
  KalamTransportConnection _connection;
  var _disposed = false;
  var _connectCount = 0;

  /// Opens SQLite-side transport metadata without resolving auth or connecting.
  factory KalamLinkTransport.deferred({
    required String url,
    AuthProvider authProvider = _anonymousAuth,
    KalamSocketVerifier? verifySocket,
    KalamSocketRejection? onSocketRejected,
    Duration? keepaliveInterval,
  }) {
    return KalamLinkTransport._(
      url: url,
      authProvider: authProvider,
      verifySocket: verifySocket,
      onSocketRejected: onSocketRejected,
      keepaliveInterval: keepaliveInterval,
      connections: StreamController<KalamTransportConnection>.broadcast(),
      connection: KalamTransportConnection.disconnected,
    );
  }

  static Future<KalamLinkTransport> connect({
    required String url,
    AuthProvider authProvider = _anonymousAuth,
    KalamSocketVerifier? verifySocket,
    KalamSocketRejection? onSocketRejected,
    Duration? keepaliveInterval,
  }) async {
    final transport = KalamLinkTransport.deferred(
      url: url,
      authProvider: authProvider,
      verifySocket: verifySocket,
      onSocketRejected: onSocketRejected,
      keepaliveInterval: keepaliveInterval,
    );
    await transport.ensureClient();
    return transport;
  }

  KalamClient? get clientOrNull => _client;

  KalamClient get client {
    final client = _client;
    if (client == null) {
      throw StateError('KalamLinkTransport has not connected yet.');
    }
    return client;
  }

  int get connectCount => _connectCount;

  Future<KalamClient> ensureClient() {
    if (_disposed) {
      throw StateError('KalamLinkTransport is disposed.');
    }
    final existing = _client;
    if (existing != null) return Future.value(existing);
    return _connecting ??= _connectClient().whenComplete(() {
      _connecting = null;
    });
  }

  Future<KalamClient> _connectClient() async {
    _connectCount++;
    final connections = _connections;
    var current = _connection;
    void Function(KalamTransportConnection connection) emit = (connection) {
      current = connection;
      if (!connections.isClosed) connections.add(connection);
    };
    final client = await KalamClient.connect(
      url: _url,
      authProvider: _authProvider,
      verifySocket: verifySocket,
      onSocketRejected: onSocketRejected,
      authProviderMaxAttempts: verifySocket == null ? 3 : 1,
      wsLazyConnect: true,
      keepaliveInterval: _keepaliveInterval,
      connectionHandlers: ConnectionHandlers(
        onConnect: () => emit(KalamTransportConnection.connected),
        onDisconnect: (_) => emit(KalamTransportConnection.disconnected),
        onError: (_) => emit(KalamTransportConnection.disconnected),
      ),
    );
    if (_disposed) {
      await client.dispose();
      throw StateError('KalamLinkTransport was disposed while connecting.');
    }
    _client = client;
    _connection = current;
    emit = _emitConnection;
    return client;
  }

  @override
  Stream<KalamTransportConnection> get connectionStates {
    return Stream<KalamTransportConnection>.multi((listener) {
      // Subscribe before publishing the current value: an async* yield
      // otherwise leaves a gap where a broadcast disconnect can be lost.
      final updates = _connections.stream.listen(
        listener.add,
        onError: listener.addError,
        onDone: listener.close,
      );
      listener.onCancel = updates.cancel;
      listener.add(_connection);
    });
  }

  @override
  Stream<KalamRemoteBatch> subscribe({
    required String sql,
    required String subscriptionId,
    VersionId? from,
    int? batchSize,
    List<Object?>? params,
  }) async* {
    final client = await ensureClient();
    final seenSeqs = <int>{};
    yield* client
        .liveEventsWithAck(
          sql,
          subscriptionId: subscriptionId,
          from: from,
          batchSize: batchSize,
          params: params,
        )
        .map((delivery) {
          _emitConnection(KalamTransportConnection.connected);
          final batch = decodeDelivery(delivery);
          final changes = omitRepeatedSeqs(batch.changes, seenSeqs);
          if (identical(changes, batch.changes)) return batch;
          // An empty page, or a page whose watermark row was the repeat,
          // cannot be rewritten. The applier rejects a checkpoint that is
          // not the last row. The caller skips a version it already applied.
          if (changes.isEmpty || batch.checkpoint != changes.last.seq) {
            return batch;
          }
          return KalamRemoteBatch(
            changes: changes,
            checkpoint: batch.checkpoint,
            acknowledge: batch.acknowledge,
            snapshotComplete: batch.snapshotComplete,
            replayComplete: batch.replayComplete,
          );
        });
  }

  /// A version identifies one change. Resume can redeliver the cursor row.
  static List<KalamRemoteChange> omitRepeatedSeqs(
    List<KalamRemoteChange> changes,
    Set<int> seenSeqs,
  ) {
    if (changes.isEmpty) return changes;
    List<KalamRemoteChange>? kept;
    for (var index = 0; index < changes.length; index++) {
      final change = changes[index];
      if (seenSeqs.add(change.seq.value)) {
        kept?.add(change);
        continue;
      }
      kept ??= changes.sublist(0, index);
    }
    return kept ?? changes;
  }

  Stream<KalamRemoteBatch> sync(
    KalamResultStage stage, {
    int? batchSize,
    bool bounded = false,
  }) async* {
    final client = await ensureClient();
    final consumer = stage.consumer;
    String? liveToken;
    yield* client
        .sync(
          consumer.sql,
          // A bounded pull can close and reopen before late frames from
          // its old route arrive. Link allocates a fresh per-client wire ID.
          // The durable SQL receipt is still stored under consumer.id.
          subscriptionId: bounded ? null : consumer.id,
          checkpoint: stage.saved?.result,
          batchSize: batchSize ?? 1000,
          params: consumer.params,
        )
        .map((event) {
          if (event.checkpoint != null) liveToken = event.checkpoint!.token;
          if (event.mode != null) {
            return KalamRemoteBatch(
              changes: const [],
              checkpoint: null,
              result: (page: event, stage: stage),
              snapshotComplete: event.checkpoint != null,
              acknowledge: () async {
                if (event.checkpoint != null) {
                  _emitConnection(KalamTransportConnection.connected);
                }
              },
            );
          }
          final kind = KalamChangeKind.values.byName(event.changeType!);
          final changes = [
            for (final row in event.rows) KalamResultStage.decode(row, kind),
          ]..sort((a, b) => a.seq.compareTo(b.seq));
          return KalamRemoteBatch(
            changes: changes,
            checkpoint: changes.lastOrNull?.seq,
            syncToken: liveToken,
            acknowledge: () async {},
          );
        });
  }

  /// Preserve the snapshot boundary even when the batch has no rows.
  static KalamRemoteBatch decodeDelivery(LiveEventDelivery delivery) =>
      KalamRemoteBatch(
        changes: decodeEvent(delivery.event),
        checkpoint: delivery.checkpoint?.lastVersionId,
        acknowledge: delivery.acknowledge,
        snapshotComplete: switch (delivery.event) {
          InitialDataBatch(hasMore: false, status: 'replay_ready') => false,
          InitialDataBatch(hasMore: false) => true,
          _ => false,
        },
        replayComplete: switch (delivery.event) {
          InitialDataBatch(hasMore: false, status: 'replay_ready') => true,
          _ => false,
        },
      );

  @override
  Future<void> ensureConnected() async {
    final client = await ensureClient();
    if (!await client.isConnected) await client.reconnectWebSocket();
    if (await client.isConnected) {
      _emitConnection(KalamTransportConnection.connected);
    }
  }

  @override
  Future<void> notifyNetworkChange(List<String>? interfaces) async {
    final client = await ensureClient();
    if (!_disposed) await client.notifyNetworkChange(interfaces);
  }

  @override
  Future<void> pause() async {
    final client = _client;
    if (client == null) {
      _emitConnection(KalamTransportConnection.disconnected);
      return;
    }
    await client.disconnectWebSocket();
    _emitConnection(KalamTransportConnection.disconnected);
  }

  @override
  Future<void> resume() async {
    final client = await ensureClient();
    await client.reconnectWebSocket();
    // Always notify listeners on resume. A coalesced connected→connected
    // skip would leave the coordinator paused-offline with a full outbox.
    _emitConnection(
      await client.isConnected
          ? KalamTransportConnection.connected
          : KalamTransportConnection.disconnected,
      force: true,
    );
  }

  @override
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    try {
      await _client?.dispose();
    } finally {
      _client = null;
      await _connections.close();
    }
  }

  void _emitConnection(
    KalamTransportConnection connection, {
    bool force = false,
  }) {
    if (_connections.isClosed) return;
    if (!force && _connection == connection) return;
    _connection = connection;
    _connections.add(connection);
  }

  /// Converts one public kalam_link event into ordered, checkpointable rows.
  static List<KalamRemoteChange> decodeEvent(ChangeEvent event) {
    final changes = switch (event) {
      AckEvent() => <KalamRemoteChange>[],
      SubscriptionError(:final code, :final message) =>
        throw KalamSubscriptionException(code, message),
      InitialDataBatch(:final rows) => [
        for (final row in rows)
          _change(KalamChangeKind.insert, row, initial: true),
      ],
      InsertEvent(:final rows) => [
        for (final row in rows) _change(KalamChangeKind.insert, row),
      ],
      UpdateEvent(:final rows, :final oldRows) => [
        for (var index = 0; index < rows.length; index++)
          _change(
            KalamChangeKind.update,
            rows[index],
            oldRow: index < oldRows.length ? oldRows[index] : null,
          ),
      ],
      DeleteEvent(:final oldRows) => [
        for (final row in oldRows) _change(KalamChangeKind.delete, row),
      ],
    };
    for (var i = 1; i < changes.length; i++) {
      if (changes[i - 1].seq > changes[i].seq) {
        changes.sort((first, second) => first.seq.compareTo(second.seq));
        break;
      }
    }
    return changes;
  }

  static KalamRemoteChange _change(
    KalamChangeKind kind,
    Map<String, KalamCellValue> values, {
    Map<String, KalamCellValue>? oldRow,
    bool initial = false,
  }) {
    final seq =
        values['_version']?.asVersionId() ?? oldRow?['_version']?.asVersionId();
    if (seq == null) {
      throw const FormatException(
        'A synchronized KalamDB row must include its _version value.',
      );
    }
    return KalamRemoteChange(
      kind: kind,
      seq: seq,
      row: _plainRow(values),
      oldRow: oldRow == null ? null : _plainRow(oldRow),
      initial: initial,
    );
  }

  static Map<String, Object?> _plainRow(Map<String, KalamCellValue> values) {
    return {
      for (final entry in values.entries)
        if (entry.key != '_version') entry.key: entry.value.toJson(),
    };
  }
}

final class KalamSubscriptionException implements Exception {
  const KalamSubscriptionException(this.code, this.message);

  final String code;
  final String message;

  bool get isExpiredCursor {
    final haystack = '$code $message'.toLowerCase();
    return haystack.contains('expired') || haystack.contains('stale');
  }

  @override
  String toString() => 'KalamSubscriptionException($code): $message';
}

Future<Auth> _anonymousAuth() async => const Auth.none();
