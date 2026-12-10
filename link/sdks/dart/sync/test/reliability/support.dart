import 'dart:async';

import 'package:drift/native.dart';
import 'package:kalam_sync/drift.dart' hide isNotNull, isNull;
import 'package:kalam_sync/kalam_sync.dart';

/// Fake transport for Dart adapter glue only.
///
/// Do not use this to stand in for shared WS resume/replay protocol cases —
/// those live in `link-common` `reliability_tests.rs`.
final class ReliabilityTransport implements KalamSyncTransport {
  final connections = StreamController<KalamTransportConnection>.broadcast();
  final streams = <String, StreamController<KalamRemoteBatch>>{};
  final calls =
      <
        ({
          String id,
          String sql,
          VersionId? from,
          int? batchSize,
          List<Object?>? params,
        })
      >[];
  var pauseCount = 0;
  var resumeCount = 0;
  var ensureConnectedCount = 0;
  Duration subscribeDelay = Duration.zero;
  Future<void> Function()? onEnsureConnected;

  @override
  Stream<KalamTransportConnection> get connectionStates => connections.stream;

  @override
  Future<void> ensureConnected() async {
    ensureConnectedCount++;
    final hook = onEnsureConnected;
    if (hook != null) await hook();
  }

  @override
  Stream<KalamRemoteBatch> subscribe({
    required String sql,
    required String subscriptionId,
    VersionId? from,
    int? batchSize,
    List<Object?>? params,
  }) {
    calls.add((
      id: subscriptionId,
      sql: sql,
      from: from,
      batchSize: batchSize,
      params: params,
    ));
    // Register the controller synchronously so tests can publish immediately
    // after await coordinator.subscribe(...).
    final controller = streams.putIfAbsent(
      subscriptionId,
      StreamController.broadcast,
    );
    if (subscribeDelay <= Duration.zero) return controller.stream;
    final delayed = StreamController<KalamRemoteBatch>.broadcast();
    StreamSubscription<KalamRemoteBatch>? subscription;
    final timer = Timer(subscribeDelay, () {
      if (delayed.isClosed) return;
      subscription = controller.stream.listen(
        delayed.add,
        onError: delayed.addError,
        onDone: delayed.close,
      );
    });
    delayed.onCancel = () async {
      timer.cancel();
      await subscription?.cancel();
    };
    return delayed.stream;
  }

  @override
  Future<void> pause() async {
    pauseCount++;
    connections.add(KalamTransportConnection.disconnected);
  }

  @override
  Future<void> resume() async {
    resumeCount++;
    connections.add(KalamTransportConnection.connected);
  }

  Future<void> close() async {
    await connections.close();
    for (final stream in streams.values) {
      await stream.close();
    }
  }

  @override
  Future<void> dispose() => close();
}

final class ReliabilityHarness {
  ReliabilityHarness() {
    database = KalamSyncDatabase(NativeDatabase.memory());
    store = KalamSyncStore(database, clock: () => now);
    transport = ReliabilityTransport();
    coordinator = KalamSyncCoordinator(
      accountKey: accountKey,
      store: store,
      transport: transport,
      actions: KalamActionRunner(
        accountKey: accountKey,
        store: store,
        registry: KalamActionRegistry([]),
        clock: () => now,
      ),
    );
  }

  static const accountKey = 'server/user-a';

  late final KalamSyncDatabase database;
  late final KalamSyncStore store;
  late final ReliabilityTransport transport;
  late final KalamSyncCoordinator coordinator;
  final now = DateTime.utc(2026, 8, 16, 12);

  Future<void> dispose() async {
    await coordinator.dispose();
    await transport.dispose();
    await database.close();
  }

  Future<VersionId?> checkpoint(String subscriptionId) async =>
      (await store.readCheckpoint(
        accountKey: accountKey,
        subscriptionId: subscriptionId,
      ))?.seq;

  Future<void> eventually(
    bool Function() condition, {
    Duration timeout = const Duration(seconds: 2),
  }) async {
    final deadline = DateTime.now().add(timeout);
    while (!condition()) {
      if (DateTime.now().isAfter(deadline)) {
        throw TimeoutException('condition was not reached');
      }
      await Future<void>.delayed(const Duration(milliseconds: 5));
    }
  }
}

KalamRemoteChange reliabilityChange(int seq) {
  return KalamRemoteChange(
    kind: KalamChangeKind.insert,
    seq: VersionId(seq),
    row: {'id': 'message-$seq', '_version': seq},
  );
}

KalamRemoteBatch reliabilityBatch(
  List<int> sequences, {
  Future<void> Function()? acknowledge,
  bool snapshotComplete = false,
}) {
  return KalamRemoteBatch(
    changes: [for (final seq in sequences) reliabilityChange(seq)],
    checkpoint: sequences.isEmpty ? null : VersionId(sequences.last),
    acknowledge: acknowledge ?? () async {},
    snapshotComplete: snapshotComplete,
  );
}
