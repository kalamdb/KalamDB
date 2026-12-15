import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/kalam_sync.dart';

void main() {
  test('preserves the final empty snapshot boundary', () {
    KalamRemoteBatch batch(ChangeEvent event) =>
        KalamLinkTransport.decodeDelivery(
          LiveEventDelivery(
            event: event,
            checkpoint: null,
            acknowledge: () async {},
          ),
        );
    expect(
      batch(
        const AckEvent(
          subscriptionId: 'messages',
          totalRows: 0,
          schema: [],
          batchNum: 0,
          hasMore: false,
          status: 'ready',
        ),
      ).snapshotComplete,
      isFalse,
    );
    expect(
      batch(
        InitialDataBatch(
          subscriptionId: 'messages',
          rowsJson: const [],
          batchNum: 0,
          hasMore: true,
          status: 'loading',
        ),
      ).snapshotComplete,
      isFalse,
    );
    expect(
      batch(
        InitialDataBatch(
          subscriptionId: 'messages',
          rowsJson: const [],
          batchNum: 1,
          hasMore: false,
          status: 'ready',
        ),
      ).snapshotComplete,
      isTrue,
    );
  });
  test('a replay barrier is distinct from a snapshot boundary', () {
    final batch = KalamLinkTransport.decodeDelivery(
      LiveEventDelivery(
        event: InitialDataBatch(
          subscriptionId: 'messages',
          rowsJson: const [],
          batchNum: 1,
          hasMore: false,
          status: 'replay_ready',
        ),
        checkpoint: null,
        acknowledge: () async {},
      ),
    );
    expect(batch.replayComplete, isTrue);
    expect(batch.snapshotComplete, isFalse);
  });

  test('decodes initial rows and removes the internal sequence column', () {
    final changes = KalamLinkTransport.decodeEvent(
      InitialDataBatch(
        subscriptionId: 'messages',
        rowsJson: const ['{"id":"message-1","text":"hello","_version":12}'],
        batchNum: 1,
        hasMore: false,
        status: 'ok',
      ),
    );

    expect(changes.single.initial, isTrue);
    expect(changes.single.seq, const VersionId(12));
    expect(changes.single.row, {'id': 'message-1', 'text': 'hello'});
    expect(changes.single.rowWithVersion, {
      'id': 'message-1',
      'text': 'hello',
      '_version': 12,
    });
  });

  test('sorts batched changes by sequence before local application', () {
    final changes = KalamLinkTransport.decodeEvent(
      InsertEvent(
        subscriptionId: 'messages',
        rowsJson: const [
          '{"id":"message-2","_version":2}',
          '{"id":"message-1","_version":1}',
        ],
      ),
    );

    expect(changes.map((change) => change.seq), [
      const VersionId(1),
      const VersionId(2),
    ]);
  });

  test('keeps old update values available for reconciliation', () {
    final change = KalamLinkTransport.decodeEvent(
      UpdateEvent(
        subscriptionId: 'messages',
        rowsJson: const ['{"id":"message-1","text":"new","_version":2}'],
        oldRowsJson: const ['{"id":"message-1","text":"old","_version":1}'],
      ),
    ).single;

    expect(change.kind, KalamChangeKind.update);
    expect(change.oldRow, {'id': 'message-1', 'text': 'old'});
  });

  test('surfaces subscription errors', () {
    expect(
      () => KalamLinkTransport.decodeEvent(
        const SubscriptionError(
          subscriptionId: 'messages',
          code: 'CURSOR_EXPIRED',
          message: 'checkpoint is outside retention',
        ),
      ),
      throwsA(isA<KalamSubscriptionException>()),
    );
  });

  test('a resumed subscription presents each version once', () {
    final seen = <int>{};
    KalamRemoteChange change(int seq) => KalamRemoteChange(
      kind: KalamChangeKind.insert,
      seq: VersionId(seq),
      row: {'id': '$seq'},
    );

    final original = [change(1), change(2)];
    final first = KalamLinkTransport.omitRepeatedSeqs(original, seen);
    final replay = KalamLinkTransport.omitRepeatedSeqs([
      change(2),
      change(3),
    ], seen);

    expect(identical(first, original), isTrue);
    expect(replay.map((row) => row.seq.value), [3]);

    final resumed = <int>{2};
    final cursorOnly = KalamRemoteBatch(
      changes: [change(2)],
      checkpoint: const VersionId(2),
      acknowledge: () async {},
    );
    expect(KalamLinkTransport.presentOnce(cursorOnly, resumed), isNull);

    final replayPage = KalamRemoteBatch(
      changes: [change(2), change(3)],
      checkpoint: const VersionId(3),
      acknowledge: () async {},
    );
    final presented = KalamLinkTransport.presentOnce(replayPage, resumed);
    expect(presented?.changes.map((row) => row.seq.value), [3]);
    expect(presented?.checkpoint, const VersionId(3));
  });

  test('rejects synchronized rows without a sequence', () {
    expect(
      () => KalamLinkTransport.decodeEvent(
        InsertEvent(
          subscriptionId: 'messages',
          rowsJson: const ['{"id":"message-1"}'],
        ),
      ),
      throwsFormatException,
    );
  });
}
