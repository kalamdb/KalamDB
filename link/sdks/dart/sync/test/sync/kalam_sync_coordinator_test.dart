import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' hide isNotNull, isNull;
import 'package:kalam_sync/kalam_sync.dart';

final class FakeTransport
    implements KalamSyncTransport, KalamNetworkAwareTransport {
  final paths = <List<String>?>[];

  @override
  Future<void> notifyNetworkChange(List<String>? interfaces) async {
    paths.add(interfaces);
  }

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
  var failResume = false;
  var ensureConnectedCount = 0;
  KalamRemoteBatch? emitOnSubscribe;

  @override
  Stream<KalamTransportConnection> get connectionStates => connections.stream;

  @override
  Future<void> ensureConnected() async => ensureConnectedCount++;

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
    final controller = streams.putIfAbsent(
      subscriptionId,
      StreamController.broadcast,
    );
    final batch = emitOnSubscribe;
    if (batch != null) {
      scheduleMicrotask(() {
        if (!controller.isClosed) controller.add(batch);
      });
    }
    return controller.stream;
  }

  @override
  Future<void> pause() async {
    pauseCount++;
    connections.add(KalamTransportConnection.disconnected);
  }

  @override
  Future<void> resume() async {
    resumeCount++;
    if (failResume) throw StateError('Handshake failed');
    // Match KalamLinkTransport: resume always emits connected so the
    // coordinator flushes the outbox even when already marked connected.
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

void main() {
  late KalamSyncDatabase database;
  late KalamSyncStore store;
  late FakeTransport transport;
  late KalamSyncCoordinator coordinator;
  final now = DateTime.utc(2026, 8, 16, 12);

  setUp(() {
    database = KalamSyncDatabase(NativeDatabase.memory());
    store = KalamSyncStore(database, clock: () => now);
    transport = FakeTransport();
    coordinator = KalamSyncCoordinator(
      accountKey: 'server/user-a',
      store: store,
      transport: transport,
      actions: KalamActionRunner(
        accountKey: 'server/user-a',
        store: store,
        registry: KalamActionRegistry([]),
        clock: () => now,
      ),
    );
  });

  tearDown(() async {
    await coordinator.dispose();
    await transport.dispose();
    await database.close();
  });

  test('a custom consumer starts only where it is subscribed', () async {
    expect(transport.calls, isEmpty);

    final subscription = await coordinator.subscribe(
      KalamEventConsumer(
        id: 'conversation-1/events',
        sql: 'SELECT * FROM app.events WHERE conversation_id = ?',
        apply: (_) async {},
      ),
    );

    expect(transport.calls.single.id, 'conversation-1/events');
    await subscription.cancel();
    expect(subscription.isCancelled, isTrue);
  });

  test(
    'native capability timeout retries only the affected event stream',
    () async {
      for (final id in ['messages', 'healthy']) {
        await coordinator.subscribe(
          KalamEventConsumer(
            id: id,
            sql: 'SELECT * FROM app.$id',
            apply: (_) {},
          ),
        );
      }
      transport.connections.add(KalamTransportConnection.connected);
      final committed = Completer<void>();
      transport.streams['messages']!.add(
        _batch([41], acknowledge: () async => committed.complete()),
      );
      await committed.future;
      final failed = coordinator.states.firstWhere(
        (s) => s.phase == KalamSyncPhase.error,
      );
      transport.streams['messages']!.addError(
        'AnyhowException(Network error: Timeout: Capability discovery timed out '
        'before credentials or the probe completed)',
      );
      await failed;
      await _eventually(() => transport.calls.length == 3);
      expect(transport.calls.last.id, 'messages');
      expect(transport.calls.last.from, const VersionId(41));
      expect(coordinator.state.phase, isNot(KalamSyncPhase.live));
      transport.streams['messages']!.add(_batch([42]));
      await _eventually(() => coordinator.state.phase == KalamSyncPhase.live);
      expect(coordinator.state.error, isNull);
    },
  );

  test(
    'local apply timeouts and authorization failures stay terminal',
    () async {
      for (final id in ['local', 'denied']) {
        await coordinator.subscribe(
          KalamEventConsumer(
            id: id,
            sql: 'SELECT * FROM app.$id',
            apply: (_) => throw TimeoutException('local storage'),
          ),
        );
      }
      final failed = coordinator.states.firstWhere(
        (s) => s.phase == KalamSyncPhase.error,
      );
      transport.streams['local']!.add(_batch([1]));
      transport.streams['denied']!.addError(
        const KalamSubscriptionException('UNAUTHORIZED', 'access denied'),
      );
      await failed;
      await Future<void>.delayed(const Duration(milliseconds: 350));
      expect(transport.calls, hasLength(2));
      expect(coordinator.state.phase, KalamSyncPhase.error);
    },
  );

  test('a paused session cancels a pending subscription retry', () async {
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (_) {},
      ),
    );
    final failed = coordinator.states.firstWhere(
      (s) => s.phase == KalamSyncPhase.error,
    );
    transport.streams['messages']!.addError(TimeoutException('opening'));
    await failed;
    await coordinator.pause();
    await Future<void>.delayed(const Duration(milliseconds: 350));
    expect(transport.calls, hasLength(1));
  });

  test('resumes a consumer from its committed local checkpoint', () async {
    await store.applyAndCheckpoint(
      accountKey: 'server/user-a',
      subscriptionId: 'messages',
      seq: const VersionId(41),
      apply: () => null,
    );

    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (_) {},
      ),
    );

    expect(transport.calls.single.from, const VersionId(41));
  });

  test(
    'an unexpected live stream end is not reported as synchronized',
    () async {
      await coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) {},
        ),
      );
      final failed = coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.error,
      );
      await transport.streams['messages']!.close();
      expect((await failed).errorCode, 'STREAM_CLOSED');
    },
  );

  test(
    'live batches without a valid checkpoint are never acknowledged',
    () async {
      var applies = 0;
      var acknowledgements = 0;
      await coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) => applies++,
        ),
      );
      final failed = coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.error,
      );
      transport.streams['messages']!.add(
        KalamRemoteBatch(
          changes: [_change(1)],
          checkpoint: null,
          acknowledge: () async => acknowledgements++,
        ),
      );
      await failed;
      expect(applies, 0);
      expect(acknowledgements, 0);
      expect(
        await store.readCheckpoint(
          accountKey: 'server/user-a',
          subscriptionId: 'messages',
        ),
        isNull,
      );
    },
  );

  test('commits an ordered batch before acknowledging its sequence', () async {
    final applied = <int>[];
    final acknowledged = Completer<void>();
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (change) {
          applied.add(change.seq.value);
        },
      ),
    );
    final events = transport.streams['messages']!;

    events.add(
      _batch(
        [1, 1, 2],
        acknowledge: () async {
          expect(
            (await store.readCheckpoint(
              accountKey: 'server/user-a',
              subscriptionId: 'messages',
            ))?.seq,
            const VersionId(2),
            reason: 'transport progress must follow the SQLite commit',
          );
          acknowledged.complete();
        },
      ),
    );
    await acknowledged.future;

    expect(applied, [1, 2]);
    expect(
      (await store.readCheckpoint(
        accountKey: 'server/user-a',
        subscriptionId: 'messages',
      ))?.seq,
      const VersionId(2),
    );
  });

  test('stops a consumer when apply fails without skipping ahead', () async {
    var acknowledgementCount = 0;
    final failed = coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.error,
    );
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (change) {
          if (change.seq == const VersionId(1)) {
            throw StateError('decode failed');
          }
        },
      ),
    );

    transport.streams['messages']!.add(
      _batch([1, 2], acknowledge: () async => acknowledgementCount++),
    );
    await failed;

    expect(acknowledgementCount, 0);
    expect(
      await store.readCheckpoint(
        accountKey: 'server/user-a',
        subscriptionId: 'messages',
      ),
      isNull,
    );
  });

  test('serializes racing batches and acknowledges them in order', () async {
    final firstStarted = Completer<void>();
    final releaseFirst = Completer<void>();
    final allAcknowledged = Completer<void>();
    final applied = <int>[];
    final acknowledgements = <int>[];
    var concurrentApplies = 0;
    var maximumConcurrentApplies = 0;

    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        batchSize: 128,
        apply: (change) async {
          concurrentApplies++;
          maximumConcurrentApplies =
              maximumConcurrentApplies < concurrentApplies
              ? concurrentApplies
              : maximumConcurrentApplies;
          if (change.seq == const VersionId(1)) {
            firstStarted.complete();
            await releaseFirst.future;
          }
          applied.add(change.seq.value);
          concurrentApplies--;
        },
      ),
    );
    expect(transport.calls.single.batchSize, 128);

    void recordAck(int seq) {
      acknowledgements.add(seq);
      if (acknowledgements.length == 2) allAcknowledged.complete();
    }

    final events = transport.streams['messages']!;
    events
      ..add(_batch([1], acknowledge: () async => recordAck(1)))
      ..add(_batch([2], acknowledge: () async => recordAck(2)));
    await firstStarted.future;
    await Future<void>.delayed(Duration.zero);
    expect(applied, isEmpty, reason: 'the first transaction is still open');

    releaseFirst.complete();
    await allAcknowledged.future;

    expect(applied, [1, 2]);
    expect(acknowledgements, [1, 2]);
    expect(maximumConcurrentApplies, 1);
  });

  test('one table failure does not block another table checkpoint', () async {
    final healthyAcknowledged = Completer<void>();
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (_) => throw StateError('bad message row'),
      ),
    );
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'conversations',
        sql: 'SELECT * FROM app.conversations',
        apply: (_) async {},
      ),
    );

    transport.streams['messages']!.add(_batch([3]));
    transport.streams['conversations']!.add(
      _batch([9], acknowledge: () async => healthyAcknowledged.complete()),
    );
    await healthyAcknowledged.future;

    expect(
      await store.readCheckpoint(
        accountKey: 'server/user-a',
        subscriptionId: 'messages',
      ),
      isNull,
    );
    expect(
      (await store.readCheckpoint(
        accountKey: 'server/user-a',
        subscriptionId: 'conversations',
      ))?.seq,
      const VersionId(9),
    );
  });

  test(
    'another consumer and outbox flush cannot hide a failed stream',
    () async {
      transport.connections.add(KalamTransportConnection.connected);
      await coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.live,
      );
      for (final id in ['messages', 'conversations']) {
        await coordinator.subscribe(
          KalamEventConsumer(
            id: id,
            sql: 'SELECT * FROM app.$id',
            apply: (_) {},
          ),
        );
      }
      final failed = coordinator.states.firstWhere(
        (state) => state.errorCode == 'CURSOR_EXPIRED',
      );
      transport.streams['messages']!.addError(
        const KalamSubscriptionException(
          'CURSOR_EXPIRED',
          'history unavailable',
        ),
      );
      await failed;
      final lastSuccessfulSync = coordinator.state.lastSuccessfulSync;

      final healthyAcknowledged = Completer<void>();
      transport.streams['conversations']!.add(
        _batch([9], acknowledge: () async => healthyAcknowledged.complete()),
      );
      await healthyAcknowledged.future;
      await Future<void>.delayed(Duration.zero);
      expect(coordinator.state.phase, KalamSyncPhase.error);
      expect(coordinator.state.errorCode, 'CURSOR_EXPIRED');
      expect(coordinator.state.lastSuccessfulSync, lastSuccessfulSync);

      // Reconnecting reopens the failed stream and flushes the outbox. Neither
      // operation is evidence that the failed consumer has caught up.
      transport.connections.add(KalamTransportConnection.connected);
      await _eventually(() => transport.calls.length == 3);
      await Future<void>.delayed(Duration.zero);
      expect(coordinator.state.phase, KalamSyncPhase.error);
      expect(coordinator.state.errorCode, 'CURSOR_EXPIRED');

      final recovered = coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.live && state.error == null,
      );
      transport.streams['messages']!.add(_batch([10]));
      await recovered;
      expect(coordinator.state.errorCode, isNull);
    },
  );

  test('applies a multi-row table batch in one SQLite transaction', () async {
    final acknowledged = Completer<void>();
    final binding = KalamTableBinding<Map<String, Object?>>(
      spec: KalamTableSpec(
        tableId: 'app.messages',
        keyColumn: 'id',
        subscriptionId: 'messages',
        mode: KalamSyncMode.replicaOnly,
        keyOf: (row) => row['id']! as String,
        encode: (row) => row,
        decode: (json) => json,
      ),
      accountKey: 'server/user-a',
      store: store,
    );
    final rowsReady = binding.watch().firstWhere((rows) => rows.length == 2);
    await coordinator.subscribe(
      binding.consumer(sql: 'SELECT * FROM app.messages', batchSize: 2),
    );

    transport.streams['messages']!.add(
      KalamRemoteBatch(
        changes: [_change(1), _change(2)],
        checkpoint: const VersionId(2),
        acknowledge: () async => acknowledged.complete(),
      ),
    );

    await acknowledged.future;
    expect(await rowsReady, hasLength(2));
  });

  test(
    'acknowledgement loss resumes from the already committed SQLite checkpoint',
    () async {
      final applyStarted = Completer<void>();
      final releaseApply = Completer<void>();
      final failed = coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.error,
      );
      await coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) async {
            applyStarted.complete();
            await releaseApply.future;
          },
        ),
      );

      transport.streams['messages']!.add(
        _batch([
          5,
        ], acknowledge: () => throw StateError('connection lost before ack')),
      );
      await applyStarted.future;
      releaseApply.complete();
      await failed;

      expect(
        (await store.readCheckpoint(
          accountKey: 'server/user-a',
          subscriptionId: 'messages',
        ))?.seq,
        const VersionId(5),
      );

      transport.connections.add(KalamTransportConnection.connected);
      await _eventually(() => transport.calls.length == 2);

      expect(transport.calls.last.from, const VersionId(5));
    },
    timeout: const Timeout(Duration(seconds: 5)),
  );

  test(
    'disconnect during apply resumes from the completed transaction',
    () async {
      final applyStarted = Completer<void>();
      final releaseApply = Completer<void>();
      var acknowledgementCount = 0;
      await coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) async {
            applyStarted.complete();
            await releaseApply.future;
          },
        ),
      );
      transport.streams['messages']!.add(
        _batch([7], acknowledge: () async => acknowledgementCount++),
      );
      await applyStarted.future;

      final offline = coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.offline,
      );
      transport.connections.add(KalamTransportConnection.disconnected);
      await Future<void>.delayed(Duration.zero);
      releaseApply.complete();
      await offline;

      expect(
        acknowledgementCount,
        0,
        reason: 'the disconnected transport cannot be acknowledged',
      );
      expect(
        (await store.readCheckpoint(
          accountKey: 'server/user-a',
          subscriptionId: 'messages',
        ))?.seq,
        const VersionId(7),
      );

      transport.connections.add(KalamTransportConnection.connected);
      await _eventually(() => transport.calls.length == 2);
      expect(transport.calls.last.from, const VersionId(7));
    },
    timeout: const Timeout(Duration(seconds: 5)),
  );

  test(
    'resume batches current account cursors and registers each route once',
    () async {
      await coordinator.pause();
      // Include a missing cursor and cross the SQLite chunk boundary.
      for (var i = 0; i < 258; i++) {
        await coordinator.subscribe(
          KalamEventConsumer(
            id: 'route-$i',
            sql: 'SELECT * FROM app.events',
            apply: (_) {},
          ),
        );
      }
      expect(transport.calls, isEmpty);
      for (final i in [0, 255, 256]) {
        await store.seedCheckpointIfAbsent(
          accountKey: 'server/user-a',
          subscriptionId: 'route-$i',
          seq: VersionId(i + 1),
        );
      }
      await store.seedCheckpointIfAbsent(
        accountKey: 'server/user-b',
        subscriptionId: 'route-257',
        seq: const VersionId(99),
      );
      await coordinator.resume();
      final from = {for (final call in transport.calls) call.id: call.from};
      expect(from.length, 258);
      expect(transport.calls.length, 258);
      expect(from['route-0'], const VersionId(1));
      expect(from['route-255'], const VersionId(256));
      expect(from['route-256'], const VersionId(257));
      expect(from['route-257'], isNull);
    },
  );

  test('connection and lifecycle changes are exposed as sync state', () async {
    transport.connections.add(KalamTransportConnection.connected);
    await coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.live,
    );

    transport.connections.add(KalamTransportConnection.disconnected);
    await coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.offline,
    );

    await coordinator.pause();
    expect(coordinator.state.phase, KalamSyncPhase.paused);
    expect(transport.pauseCount, 1);

    await coordinator.resume();
    expect(transport.resumeCount, 1);
  });

  test(
    'a late state listener immediately receives the current state',
    () async {
      transport.connections.add(KalamTransportConnection.connected);
      await coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.live,
      );

      expect((await coordinator.states.first).phase, KalamSyncPhase.live);
    },
  );

  test(
    'unexpected disconnect reconnects while consumers are subscribed',
    () async {
      await coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) {},
        ),
      );
      transport.connections.add(KalamTransportConnection.connected);
      await Future<void>.delayed(Duration.zero);

      final offline = coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.offline,
      );
      transport.connections.add(KalamTransportConnection.disconnected);
      await offline;
      await Future<void>.delayed(Duration.zero);

      expect(
        transport.ensureConnectedCount,
        1,
        reason: 'live consumers must reconnect after a socket drop',
      );
    },
  );

  test('paused sessions do not reconnect on transport disconnect', () async {
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (_) {},
      ),
    );
    await coordinator.pause();
    transport.connections.add(KalamTransportConnection.disconnected);
    await Future<void>.delayed(Duration.zero);

    expect(transport.ensureConnectedCount, 0);
  });

  test('pending actions wake the connection without a consumer', () async {
    final action = await store.enqueue(
      const KalamActionDraft(
        id: 'action-1',
        accountKey: 'server/user-a',
        actionKey: 'messages.send',
        payloadJson: '{}',
      ),
    );

    await coordinator.store
        .watchActions('server/user-a')
        .firstWhere(
          (records) => records.any((record) => record.id == action.id),
        );
    await Future<void>.delayed(Duration.zero);

    expect(transport.ensureConnectedCount, 1);
  });

  test('forwards live bind params to the transport', () async {
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM public.messages WHERE conversation_id = \$1',
        params: const ['conversation-1'],
        apply: (_) {},
      ),
    );

    expect(transport.calls.single.params, ['conversation-1']);
  });

  test('consume enqueues follow-up work with the checkpoint', () async {
    final fetchCalls = <String>[];
    final runner = KalamActionRunner(
      accountKey: 'server/user-a',
      store: store,
      registry: KalamActionRegistry([
        KalamActionDefinition<Map<String, Object?>>(
          key: 'conversations.fetch',
          codec: KalamActionCodec(
            encode: (payload) => payload,
            decode: (json) => json,
          ),
          execute: (_, payload) async {
            fetchCalls.add(payload['id']! as String);
          },
        ),
      ]),
      clock: () => now,
    );
    final local = KalamSyncCoordinator(
      accountKey: 'server/user-a',
      store: store,
      transport: transport,
      actions: runner,
    );
    addTearDown(local.dispose);

    final acknowledged = Completer<void>();
    await local.subscribe(
      KalamEventConsumer.consume(
        id: 'mailbox',
        sql: 'SELECT * FROM public.user_updates',
        onEvent: (change, context) async {
          await context.enqueue(
            actionKey: 'conversations.fetch',
            actionId: 'fetch-1',
            payload: {'id': change.row['target_id']},
          );
        },
      ),
    );

    transport.streams['mailbox']!.add(
      KalamRemoteBatch(
        changes: [
          const KalamRemoteChange(
            kind: KalamChangeKind.insert,
            seq: VersionId(4),
            row: {'id': 'conversation:c1', 'target_id': 'c1'},
          ),
        ],
        checkpoint: const VersionId(4),
        acknowledge: () async => acknowledged.complete(),
      ),
    );
    await acknowledged.future;

    expect(fetchCalls, isEmpty);
    expect(
      (await store.readAction('fetch-1'))?.status,
      KalamActionStatus.queued,
    );
    expect(
      (await store.readCheckpoint(
        accountKey: 'server/user-a',
        subscriptionId: 'mailbox',
      ))?.seq,
      const VersionId(4),
    );

    await runner.flush();
    expect(fetchCalls, ['c1']);
  });

  test(
    'an expired cursor preserves progress and requires reconciliation',
    () async {
      await store.applyAndCheckpoint(
        accountKey: 'server/user-a',
        subscriptionId: 'messages',
        seq: const VersionId(41),
        apply: () => null,
      );
      await coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM public.messages',
          apply: (_) {},
        ),
      );
      expect(transport.calls.single.from, const VersionId(41));

      final failed = coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.error,
      );
      transport.streams['messages']!.addError(
        const KalamSubscriptionException('CURSOR_EXPIRED', 'stale from'),
      );
      final state = await failed;
      expect(state.errorCode, 'CURSOR_EXPIRED');
      expect(transport.calls, hasLength(1));
      expect(
        (await store.readCheckpoint(
          accountKey: 'server/user-a',
          subscriptionId: 'messages',
        ))?.seq,
        const VersionId(41),
      );
    },
  );

  test(
    'disconnect detaches both feeds before waiting for slow cancellation',
    () async {
      final started = Completer<void>();
      final release = Completer<void>();
      transport.streams['list'] = StreamController<KalamRemoteBatch>(
        onCancel: () {
          started.complete();
          return release.future;
        },
      );
      final subscriptions = <KalamSyncSubscription>[];
      for (final id in ['list', 'thread']) {
        subscriptions.add(
          await coordinator.subscribe(
            KalamEventConsumer(
              id: id,
              sql: 'SELECT * FROM app.$id',
              apply: (_) {},
            ),
          ),
        );
      }
      final offline = coordinator.states.firstWhere(
        (s) => s.phase == KalamSyncPhase.offline,
      );
      transport.connections.add(KalamTransportConnection.disconnected);
      await started.future;
      try {
        expect(transport.streams['thread']!.hasListener, isFalse);
        // Closing the thread during the disconnect must not change a live iterator.
        await subscriptions.last.cancel();
      } finally {
        release.complete();
      }
      await offline;
      await subscriptions.first.cancel();
      expect(coordinator.state.error, isNull);
    },
  );

  test(
    'foreground retry after a failed handshake reopens each feed once',
    () async {
      for (final id in ['list', 'thread']) {
        await coordinator.subscribe(
          KalamEventConsumer(
            id: id,
            sql: 'SELECT * FROM app.$id',
            apply: (_) {},
          ),
        );
      }
      await coordinator.pause();
      transport.failResume = true;
      await expectLater(coordinator.resume(), throwsStateError);
      transport.failResume = false;
      await coordinator.resume();
      expect(transport.resumeCount, 2);
      expect(transport.calls.map((c) => c.id), [
        'list',
        'thread',
        'list',
        'thread',
      ]);
    },
  );

  group('network handoff', () {
    late StreamController<List<ConnectivityResult>> routes;

    setUp(() async {
      await coordinator.dispose();
      routes = StreamController<List<ConnectivityResult>>.broadcast(sync: true);
      addTearDown(routes.close);
      coordinator = KalamSyncCoordinator(
        accountKey: 'server/user-a',
        store: store,
        transport: transport,
        actions: KalamActionRunner(
          accountKey: 'server/user-a',
          store: store,
          registry: KalamActionRegistry([]),
        ),
        networkChanges: routes.stream,
      );
    });

    Future<KalamSyncSubscription> watch(String id) => coordinator.subscribe(
      KalamEventConsumer(id: id, sql: 'SELECT * FROM app.$id', apply: (_) {}),
    );

    test(
      'two feeds share one OS listener and keep both subscriptions',
      () async {
        expect(routes.hasListener, isFalse);
        final inbox = await watch('list');
        final thread = await watch('thread');
        routes.add([ConnectivityResult.wifi, ConnectivityResult.vpn]);
        routes.add([ConnectivityResult.vpn, ConnectivityResult.wifi]);
        routes.add([ConnectivityResult.mobile]);
        await _eventually(() => transport.paths.length == 3);
        expect(transport.paths, [
          ['wifi', 'vpn'],
          ['vpn', 'wifi'],
          ['mobile'],
        ]);
        expect(transport.calls, hasLength(2));
        expect(transport.pauseCount, 0);
        expect(transport.resumeCount, 0);
        await thread.cancel();
        expect(routes.hasListener, isTrue);
        await inbox.cancel();
        expect(routes.hasListener, isFalse);
      },
    );

    test('distinguishes offline from observer failure and recovery', () async {
      await watch('list');
      routes.add([ConnectivityResult.none]);
      routes.addError(StateError('Platform listener stopped'));
      routes.add([ConnectivityResult.mobile]);
      await _eventually(() => transport.paths.length == 3);
      expect(transport.paths, [
        <String>[],
        null,
        ['mobile'],
      ]);
    });

    test(
      'pause and disposal remove the route listener without waking the session',
      () async {
        await watch('list');
        routes.add([ConnectivityResult.wifi]);
        await coordinator.pause();
        expect(routes.hasListener, isFalse);
        routes.add([ConnectivityResult.mobile]);
        expect(transport.resumeCount, 0);
        await coordinator.resume();
        routes.add([ConnectivityResult.mobile]);
        await Future<void>.delayed(Duration.zero);
        expect(transport.resumeCount, 1);
        await coordinator.dispose();
        expect(routes.hasListener, isFalse);
      },
    );
  });

  test('resume opens each consumer once', () async {
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM public.messages',
        apply: (_) {},
      ),
    );
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'notifications',
        sql: 'SELECT * FROM public.notifications',
        apply: (_) {},
      ),
    );
    transport.connections.add(KalamTransportConnection.connected);
    await coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.live,
    );

    final subscribed = transport.calls.length;
    await coordinator.pause();
    await coordinator.resume();
    await Future<void>.delayed(Duration.zero);

    expect(transport.calls.length, subscribed + 2);
    expect(coordinator.state.phase, isNot(KalamSyncPhase.error));
    expect(coordinator.state.error, isNull);
  });

  test('cancellation recovery is renewed after pause and resume', () async {
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM public.messages',
        apply: (_) {},
      ),
    );
    transport.connections.add(KalamTransportConnection.connected);
    await coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.live,
    );
    transport.streams['messages']!.addError(
      Exception('AnyhowException(Operation cancelled)'),
    );
    await _eventually(() => transport.calls.length == 2);

    await coordinator.pause();
    await coordinator.resume();
    await _eventually(() => transport.calls.length == 3);
    transport.streams['messages']!.addError(
      Exception('AnyhowException(Operation cancelled)'),
    );
    await _eventually(() => transport.calls.length == 4);
    expect(coordinator.state.phase, isNot(KalamSyncPhase.error));
  });

  test('a cancelled live query resumes without an error phase', () async {
    final states = <KalamSyncPhase>[];
    final statesSubscription = coordinator.states.listen(
      (state) => states.add(state.phase),
    );
    addTearDown(statesSubscription.cancel);

    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM public.messages',
        apply: (_) {},
      ),
    );
    transport.connections.add(KalamTransportConnection.connected);
    await coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.live,
    );

    transport.streams['messages']!.addError(
      Exception('AnyhowException(Operation cancelled)'),
    );
    await _eventually(() => transport.calls.length == 2);
    await Future<void>.delayed(const Duration(milliseconds: 20));

    expect(transport.calls.length, 2);
    expect(states, isNot(contains(KalamSyncPhase.error)));
    expect(coordinator.state.phase, isNot(KalamSyncPhase.error));
  });

  test('resume keeps live after a consumer delivery during catch-up', () async {
    await coordinator.dispose();
    coordinator = KalamSyncCoordinator(
      accountKey: 'server/user-a',
      store: store,
      transport: transport,
      actions: KalamActionRunner(
        accountKey: 'server/user-a',
        store: store,
        registry: KalamActionRegistry([
          KalamActionDefinition<Map<String, Object?>>(
            key: 'messages.markRead',
            codec: KalamActionCodec(
              encode: (payload) => payload,
              decode: (json) => json,
            ),
            execute: (_, _) async {
              await Future<void>.delayed(const Duration(milliseconds: 30));
            },
          ),
        ]),
        clock: () => now,
      ),
    );

    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM public.messages',
        apply: (_) {},
      ),
    );
    transport.connections.add(KalamTransportConnection.connected);
    await coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.live,
    );
    await coordinator.pause();
    await coordinator.actions.enqueue(
      actionKey: 'messages.markRead',
      actionId: 'action-resume-1',
      payload: <String, Object?>{'messageId': 'm1'},
    );
    transport.emitOnSubscribe = _batch([4]);

    await coordinator.resume();

    expect(coordinator.state.phase, KalamSyncPhase.live);
    expect(coordinator.state.error, isNull);
  });

  test('resume cancels an in-flight pause before disconnect', () async {
    final applyStarted = Completer<void>();
    final releaseApply = Completer<void>();
    await coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM public.messages',
        apply: (_) async {
          applyStarted.complete();
          await releaseApply.future;
        },
      ),
    );
    transport.streams['messages']!.add(_batch([1]));
    await applyStarted.future;

    final pausing = coordinator.pause();
    await coordinator.resume();
    releaseApply.complete();
    await pausing;

    expect(transport.pauseCount, 0);
    expect(coordinator.state.phase, isNot(KalamSyncPhase.paused));
  });

  test('resume flushes actions that were queued while paused', () async {
    var executed = 0;
    await coordinator.dispose();
    coordinator = KalamSyncCoordinator(
      accountKey: 'server/user-a',
      store: store,
      transport: transport,
      actions: KalamActionRunner(
        accountKey: 'server/user-a',
        store: store,
        registry: KalamActionRegistry([
          KalamActionDefinition<Map<String, Object?>>(
            key: 'messages.markRead',
            codec: KalamActionCodec(
              encode: (payload) => payload,
              decode: (json) => json,
            ),
            execute: (_, _) async {
              executed++;
            },
          ),
        ]),
        clock: () => now,
      ),
    );

    transport.connections.add(KalamTransportConnection.connected);
    await coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.live,
    );
    await coordinator.pause();
    expect(coordinator.state.phase, KalamSyncPhase.paused);

    await coordinator.actions.enqueue(
      actionKey: 'messages.markRead',
      actionId: 'action-offline-1',
      payload: <String, Object?>{'messageId': 'm1'},
    );
    await Future<void>.delayed(Duration.zero);
    expect(executed, 0, reason: 'paused sessions must not flush the outbox');

    await coordinator.resume();
    await _eventually(() => executed == 1);
    expect(executed, 1);
  });
}

KalamRemoteChange _change(int seq) {
  return KalamRemoteChange(
    kind: KalamChangeKind.insert,
    seq: VersionId(seq),
    row: {'id': 'message-$seq', '_version': seq},
  );
}

KalamRemoteBatch _batch(
  List<int> sequences, {
  Future<void> Function()? acknowledge,
}) {
  return KalamRemoteBatch(
    changes: [for (final seq in sequences) _change(seq)],
    checkpoint: sequences.isEmpty ? null : VersionId(sequences.last),
    acknowledge: acknowledge ?? () async {},
  );
}

Future<void> _eventually(bool Function() condition) async {
  final deadline = DateTime.now().add(const Duration(seconds: 2));
  while (!condition()) {
    if (DateTime.now().isAfter(deadline)) {
      throw TimeoutException('condition was not reached');
    }
    await Future<void>.delayed(const Duration(milliseconds: 5));
  }
}
