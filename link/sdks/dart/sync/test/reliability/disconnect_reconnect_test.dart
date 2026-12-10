import 'dart:async';

import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/kalam_sync.dart';

import 'support.dart';

void main() {
  late ReliabilityHarness harness;

  setUp(() {
    harness = ReliabilityHarness();
    harness.transport.connections.add(KalamTransportConnection.connected);
  });
  tearDown(() => harness.dispose());

  test('repeated disconnect/reconnect cycles keep the durable cursor', () async {
    final applied = <int>[];
    await harness.coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (change) => applied.add(change.seq.value),
      ),
    );

    for (var cycle = 0; cycle < 5; cycle++) {
      final seq = (cycle + 1) * 10;
      final acknowledged = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([
          seq,
        ], acknowledge: () async => acknowledged.complete()),
      );
      await acknowledged.future;

      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await harness.coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.offline,
      );
      harness.transport.connections.add(KalamTransportConnection.connected);
      await harness.eventually(
        () => harness.transport.calls.length == cycle + 2,
      );
      expect(harness.transport.calls.last.from, VersionId(seq));
    }

    expect(applied, [10, 20, 30, 40, 50]);
    expect(await harness.checkpoint('messages'), const VersionId(50));
  });

  test(
    'reconnect after a delayed network restore resumes from the last commit',
    () async {
      final applied = <int>[];
      await harness.coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (change) => applied.add(change.seq.value),
        ),
      );

      final firstAck = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([3], acknowledge: () async => firstAck.complete()),
      );
      await firstAck.future;

      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await harness.coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.offline,
      );

      // Model "internet is still down" — ensureConnected is called but stays
      // offline until the delayed restore below.
      final restore = Completer<void>();
      harness.transport.onEnsureConnected = () => restore.future;
      await harness.eventually(
        () => harness.transport.ensureConnectedCount >= 1,
      );
      expect(harness.coordinator.state.phase, KalamSyncPhase.offline);
      expect(await harness.checkpoint('messages'), const VersionId(3));

      await Future<void>.delayed(const Duration(milliseconds: 40));
      restore.complete();
      harness.transport.connections.add(KalamTransportConnection.connected);
      await harness.eventually(() => harness.transport.calls.length == 2);
      expect(harness.transport.calls.last.from, const VersionId(3));

      final secondAck = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([4, 5], acknowledge: () async => secondAck.complete()),
      );
      await secondAck.future;
      expect(applied, [3, 4, 5]);
      expect(await harness.checkpoint('messages'), const VersionId(5));
    },
  );

  test(
    'flapping connection during an in-flight apply keeps the committed page',
    () async {
      final applyStarted = Completer<void>();
      final releaseApply = Completer<void>();
      var acknowledgements = 0;

      await harness.coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) async {
            if (!applyStarted.isCompleted) applyStarted.complete();
            await releaseApply.future;
          },
        ),
      );

      harness.transport.streams['messages']!.add(
        reliabilityBatch([11], acknowledge: () async => acknowledgements++),
      );
      await applyStarted.future;

      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await Future<void>.delayed(Duration.zero);
      harness.transport.connections.add(KalamTransportConnection.connected);
      await Future<void>.delayed(Duration.zero);
      harness.transport.connections.add(KalamTransportConnection.disconnected);
      releaseApply.complete();

      await harness.eventually(
        () => harness.coordinator.state.phase == KalamSyncPhase.offline,
      );
      expect(acknowledgements, 0);
      expect(await harness.checkpoint('messages'), const VersionId(11));

      harness.transport.connections.add(KalamTransportConnection.connected);
      await harness.eventually(() => harness.transport.calls.length >= 2);
      expect(harness.transport.calls.last.from, const VersionId(11));
    },
  );

  test(
    'subscribe during reconnect delay still resumes from durable progress',
    () async {
      await harness.store.applyAndCheckpoint(
        accountKey: ReliabilityHarness.accountKey,
        subscriptionId: 'messages',
        seq: const VersionId(42),
        apply: () => null,
      );

      harness.transport.subscribeDelay = const Duration(milliseconds: 50);
      final subscription = harness.coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) {},
        ),
      );

      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await Future<void>.delayed(const Duration(milliseconds: 10));
      harness.transport.connections.add(KalamTransportConnection.connected);
      await subscription;

      await harness.eventually(() => harness.transport.calls.isNotEmpty);
      expect(harness.transport.calls.last.from, const VersionId(42));
    },
  );
}
