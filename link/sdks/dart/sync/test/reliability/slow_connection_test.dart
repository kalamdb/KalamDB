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

  test(
    'slow first page still commits before requesting more work',
    () async {
      final applied = <int>[];
      var acknowledgements = 0;
      await harness.coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (change) => applied.add(change.seq.value),
        ),
      );

      // Delayed delivery after subscribe models a high-latency link.
      await Future<void>.delayed(const Duration(milliseconds: 60));
      final firstAck = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([
          1,
          2,
        ], acknowledge: () async {
          await Future<void>.delayed(const Duration(milliseconds: 30));
          acknowledgements++;
          firstAck.complete();
        }),
      );
      await firstAck.future.timeout(const Duration(seconds: 2));
      expect(applied, [1, 2]);
      expect(acknowledgements, 1);
      expect(await harness.checkpoint('messages'), const VersionId(2));
    },
  );

  test(
    'slow local apply delays acknowledgement without advancing early',
    () async {
      final applyStarted = Completer<void>();
      final releaseApply = Completer<void>();
      final acknowledged = Completer<void>();

      await harness.coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) async {
            applyStarted.complete();
            await releaseApply.future;
          },
        ),
      );

      harness.transport.streams['messages']!.add(
        reliabilityBatch([
          9,
        ], acknowledge: () async => acknowledged.complete()),
      );
      await applyStarted.future.timeout(const Duration(seconds: 2));
      // Do not touch the store while apply holds the write transaction — that
      // deadlocks a single Drift connection. ACK readiness is the signal.
      expect(acknowledged.isCompleted, isFalse);

      await Future<void>.delayed(const Duration(milliseconds: 40));
      expect(acknowledged.isCompleted, isFalse);
      releaseApply.complete();
      await acknowledged.future.timeout(const Duration(seconds: 2));
      expect(await harness.checkpoint('messages'), const VersionId(9));
    },
  );

  test(
    'subscribe delay plus disconnect before first page keeps empty cursor',
    () async {
      harness.transport.subscribeDelay = const Duration(milliseconds: 80);
      final subscriptionFuture = harness.coordinator.subscribe(
        KalamEventConsumer(
          id: 'messages',
          sql: 'SELECT * FROM app.messages',
          apply: (_) {},
        ),
      );

      await Future<void>.delayed(const Duration(milliseconds: 10));
      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await subscriptionFuture.timeout(const Duration(seconds: 2));
      await harness.coordinator.states
          .firstWhere((state) => state.phase == KalamSyncPhase.offline)
          .timeout(const Duration(seconds: 2));

      expect(await harness.checkpoint('messages'), isNull);
      harness.transport.connections.add(KalamTransportConnection.connected);
      await harness.eventually(() => harness.transport.calls.isNotEmpty);
      expect(harness.transport.calls.last.from, isNull);
    },
  );
}
