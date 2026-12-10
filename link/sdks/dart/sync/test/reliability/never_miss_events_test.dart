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
    'events published while offline are requested from the durable cursor',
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
        reliabilityBatch([1, 2], acknowledge: () async => firstAck.complete()),
      );
      await firstAck.future;
      expect(applied, [1, 2]);

      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await harness.coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.offline,
      );

      // While the socket is down the server advanced. After reconnect the
      // transport must ask from the last committed cursor, not from zero and
      // not from an uncommitted speculative high-water mark.
      harness.transport.connections.add(KalamTransportConnection.connected);
      await harness.eventually(() => harness.transport.calls.length == 2);
      expect(harness.transport.calls.last.from, const VersionId(2));

      final catchUpAck = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([
          3,
          4,
          5,
        ], acknowledge: () async => catchUpAck.complete()),
      );
      await catchUpAck.future;
      expect(applied, [1, 2, 3, 4, 5]);
      expect(await harness.checkpoint('messages'), const VersionId(5));
    },
  );

  test(
    'duplicate redelivery after reconnect does not drop or duplicate rows',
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
        reliabilityBatch([10], acknowledge: () async => firstAck.complete()),
      );
      await firstAck.future;

      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await harness.coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.offline,
      );
      harness.transport.connections.add(KalamTransportConnection.connected);
      await harness.eventually(() => harness.transport.calls.length == 2);

      // Server redelivers the committed page before newer work.
      final duplicateAck = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([
          10,
        ], acknowledge: () async => duplicateAck.complete()),
      );
      await duplicateAck.future;

      final newerAck = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([11], acknowledge: () async => newerAck.complete()),
      );
      await newerAck.future;

      expect(applied, [10, 11]);
      expect(await harness.checkpoint('messages'), const VersionId(11));
    },
  );

  test(
    'two consumers reconnect independently without losing either cursor',
    () async {
      final messages = <int>[];
      final conversations = <int>[];
      for (final entry in [
        ('messages', messages),
        ('conversations', conversations),
      ]) {
        await harness.coordinator.subscribe(
          KalamEventConsumer(
            id: entry.$1,
            sql: 'SELECT * FROM app.${entry.$1}',
            apply: (change) => entry.$2.add(change.seq.value),
          ),
        );
      }

      final messageAck = Completer<void>();
      final conversationAck = Completer<void>();
      harness.transport.streams['messages']!.add(
        reliabilityBatch([7], acknowledge: () async => messageAck.complete()),
      );
      harness.transport.streams['conversations']!.add(
        reliabilityBatch([
          70,
        ], acknowledge: () async => conversationAck.complete()),
      );
      await Future.wait([messageAck.future, conversationAck.future]);

      harness.transport.connections.add(KalamTransportConnection.disconnected);
      await harness.coordinator.states.firstWhere(
        (state) => state.phase == KalamSyncPhase.offline,
      );
      harness.transport.connections.add(KalamTransportConnection.connected);
      await harness.eventually(() => harness.transport.calls.length == 4);

      final resumes = {
        for (final call in harness.transport.calls.skip(2)) call.id: call.from,
      };
      expect(resumes['messages'], const VersionId(7));
      expect(resumes['conversations'], const VersionId(70));
      expect(await harness.checkpoint('messages'), const VersionId(7));
      expect(await harness.checkpoint('conversations'), const VersionId(70));
    },
  );
}
