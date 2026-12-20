import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' show KalamSyncDatabase;
import 'package:kalam_sync/kalam_sync.dart';

class _Wire implements KalamSyncTransport {
  @override
  Stream<KalamTransportConnection> get connectionStates => const Stream.empty();
  final batches = <KalamRemoteBatch>[];
  int calls = 0;
  @override
  Stream<KalamRemoteBatch> subscribe({
    required String sql,
    required String subscriptionId,
    VersionId? from,
    int? batchSize,
    List<Object?>? params,
  }) {
    calls++;
    expect(from?.versionDomain, 'scope');
    return Stream.fromIterable(batches);
  }

  @override
  Future<void> dispose() async {}
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

void main() {
  const identity = KalamAccountIdentity(serverUrl: 'test', subject: 'a');
  late _Wire wire;
  late KalamTableEvents<String> events;
  int acks = 0;
  setUp(() {
    wire = _Wire();
    acks = 0;
    final session = Kalam.fromComponents(
      identity: identity,
      database: KalamSyncDatabase(NativeDatabase.memory()),
      transport: wire,
    );
    addTearDown(session.dispose);
    events = KalamTableEvents(
      session,
      KalamTableSpec(
        tableId: 'demo.issues',
        keyColumn: 'id',
        mode: KalamSyncMode.replicaOnly,
        keyOf: (id) => id,
        encode: (id) => {'id': id},
        decode: (row) => row['id'] as String,
      ),
    );
  });
  KalamCheckpoint receipt({
    String table = 'demo.issues',
    String? domain = 'scope',
  }) => KalamCheckpoint(
    accountKey: identity.accountKey,
    subscriptionId: table,
    seq: VersionId(5, versionDomain: domain),
    updatedAt: DateTime.utc(2026),
  );
  KalamRemoteBatch batch({bool end = false, bool snapshot = false}) =>
      KalamRemoteBatch(
        changes: end
            ? []
            : [
                KalamRemoteChange(
                  kind: KalamChangeKind.delete,
                  seq: const VersionId(6),
                  row: const {'id': 'abc'},
                  initial: snapshot,
                ),
              ],
        checkpoint: const VersionId(6, versionDomain: 'scope'),
        replayComplete: end,
        snapshotComplete: snapshot,
        acknowledge: () async {
          acks++;
        },
      );
  test(
    'bounded event reader stops at replay barrier and acknowledges each page',
    () async {
      wire.batches.addAll([batch(), batch(end: true), batch()]);
      final changes = await events.changesSince(receipt()).toList();
      expect(changes.single.kind, KalamChangeKind.delete);
      expect(acks, 2);
    },
  );
  test(
    'incomplete history and replacement cannot pass as a complete replay',
    () async {
      wire.batches.add(batch(snapshot: true));
      await expectLater(
        events.changesSince(receipt()).drain<void>(),
        throwsStateError,
      );
      expect(acks, 0);
      wire.batches.clear();
      await expectLater(
        events.changesSince(receipt()).drain<void>(),
        throwsStateError,
      );
    },
  );
  test(
    'a naked number and another table are rejected before connecting',
    () async {
      await expectLater(
        events.changesSince(receipt(domain: null)).drain<void>(),
        throwsStateError,
      );
      await expectLater(
        events.changesSince(receipt(table: 'demo.other')).drain<void>(),
        throwsArgumentError,
      );
      expect(wire.calls, 0);
    },
  );
}
