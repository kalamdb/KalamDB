import 'dart:async';

import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/kalam_sync.dart';

import 'support.dart';

/// Dart owns only Drift/coordinator glue.
///
/// WebSocket resume/replay protocol cases live in
/// `link/link-common/src/connection/shared/reliability_tests.rs`. Do not
/// re-implement those with FakeTransport — that bypasses the shared native path
/// other SDKs depend on.
void main() {
  late ReliabilityHarness harness;

  setUp(() {
    harness = ReliabilityHarness();
    harness.transport.connections.add(KalamTransportConnection.connected);
  });
  tearDown(() => harness.dispose());

  test('resubscribe after durable apply passes the store checkpoint as from', () async {
    final acknowledged = Completer<void>();
    await harness.coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (_) async {},
      ),
    );

    harness.transport.streams['messages']!.add(
      reliabilityBatch([10], acknowledge: () async => acknowledged.complete()),
    );
    await acknowledged.future;
    expect(await harness.checkpoint('messages'), const VersionId(10));

    harness.transport.connections.add(KalamTransportConnection.disconnected);
    await harness.coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.offline,
    );
    harness.transport.connections.add(KalamTransportConnection.connected);
    await harness.eventually(() => harness.transport.calls.length == 2);

    expect(
      harness.transport.calls.last.from,
      const VersionId(10),
      reason: 'Dart adapter must surface the Drift checkpoint; cursor math is Rust-owned',
    );
  });

  test('failed apply does not advance the Drift checkpoint used on resubscribe', () async {
    await harness.coordinator.subscribe(
      KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (_) async => throw StateError('local apply failed'),
      ),
    );

    harness.transport.streams['messages']!.add(reliabilityBatch([7]));
    await harness.coordinator.states.firstWhere(
      (state) => state.phase == KalamSyncPhase.error,
    );
    expect(await harness.checkpoint('messages'), isNull);

    harness.transport.connections.add(KalamTransportConnection.disconnected);
    harness.transport.connections.add(KalamTransportConnection.connected);
    await harness.eventually(() => harness.transport.calls.length >= 2);
    expect(
      harness.transport.calls.last.from,
      isNull,
      reason: 'uncommitted Drift work must not invent a resume cursor for the native transport',
    );
  });
}
