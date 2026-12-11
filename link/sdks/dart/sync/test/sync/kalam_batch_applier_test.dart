import 'dart:io';

import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' hide isNotNull, isNull;
import 'package:kalam_sync/kalam_sync.dart';
import 'package:kalam_sync/src/sync/kalam_batch_applier.dart';

void main() {
  late KalamSyncDatabase database;
  late KalamSyncStore store;
  late KalamActionRunner actions;
  late KalamConsumeContext context;
  late KalamEventConsumer consumer;
  final applied = <int>[];
  int? failAt;

  setUp(() async {
    database = KalamSyncDatabase(NativeDatabase.memory());
    store = KalamSyncStore(database);
    actions = KalamActionRunner(
      accountKey: 'account',
      store: store,
      registry: KalamActionRegistry([]),
    );
    context = KalamConsumeContext(actions: actions);
    applied.clear();
    failAt = null;
    await database.customStatement(
      'CREATE TABLE projected (seq INTEGER PRIMARY KEY)',
    );
    consumer = KalamEventConsumer(
      id: 'messages',
      sql: 'SELECT * FROM app.messages',
      apply: (change) async {
        if (change.seq.value == failAt) throw StateError('interrupted apply');
        await database.customStatement(
          'INSERT INTO projected (seq) VALUES (?)',
          [change.seq.value],
        );
        applied.add(change.seq.value);
      },
    );
  });

  tearDown(() async {
    await actions.dispose();
    await database.close();
  });

  Future<int> apply(
    KalamRemoteBatch batch, {
    bool Function(int)? shouldAcknowledge,
  }) => applyKalamBatch(
    accountKey: 'account',
    store: store,
    consumer: consumer,
    context: context,
    batch: batch,
    shouldAcknowledge: shouldAcknowledge,
  );

  Future<VersionId?> checkpoint() async => (await store.readCheckpoint(
    accountKey: 'account',
    subscriptionId: 'messages',
  ))?.seq;

  Future<List<int>> rows() async =>
      (await database
              .customSelect('SELECT seq FROM projected ORDER BY seq')
              .get())
          .map((row) => row.read<int>('seq'))
          .toList();

  test(
    'failed mid-batch transaction rolls back rows and cursor, then retries',
    () async {
      var acknowledgements = 0;
      failAt = 2;
      await expectLater(
        apply(_batch([1, 2, 3], acknowledge: () async => acknowledgements++)),
        throwsStateError,
      );
      expect(await rows(), isEmpty);
      expect(await checkpoint(), isNull);
      expect(acknowledgements, 0);

      failAt = null;
      expect(
        await apply(
          _batch([1, 2, 3], acknowledge: () async => acknowledgements++),
        ),
        3,
      );
      expect(await rows(), [1, 2, 3]);
      expect(await checkpoint(), const VersionId(3));
      expect(acknowledgements, 1);
    },
  );

  test(
    'lost ACK replays without repeating committed projection work',
    () async {
      await expectLater(
        apply(
          _batch([1, 2], acknowledge: () => throw StateError('socket closed')),
        ),
        throwsStateError,
      );
      expect(await checkpoint(), const VersionId(2));
      expect(await apply(_batch([1, 2])), 0);
      expect(applied, [1, 2]);
      expect(await rows(), [1, 2]);
    },
  );

  test(
    'overlapping workers read progress inside their write transaction',
    () async {
      expect(
        await Future.wait([
          apply(_batch([1, 2])),
          apply(_batch([2, 3])),
        ]),
        [2, 1],
      );
      expect(applied, [1, 2, 3]);
      expect(await checkpoint(), const VersionId(3));
    },
  );

  test('late duplicate batch cannot regress progress', () async {
    await apply(_batch([1, 2, 3]));
    expect(await apply(_batch([1, 2])), 0);
    expect(await checkpoint(), const VersionId(3));
    expect(applied, [1, 2, 3]);
  });

  test(
    'unordered custom batch is normalized without changing its list',
    () async {
      final batch = _batch([3, 1, 2], checkpoint: const VersionId(3));
      expect(await apply(batch), 3);
      expect(applied, [1, 2, 3]);
      expect(batch.changes.map((change) => change.seq.value), [3, 1, 2]);
    },
  );

  test(
    'invalid row checkpoints fail before any projection or acknowledgement',
    () async {
      var acknowledgements = 0;
      for (final checkpoint in [null, const VersionId(1), const VersionId(9)]) {
        final batch = KalamRemoteBatch(
          changes: [_change(2)],
          checkpoint: checkpoint,
          acknowledge: () async => acknowledgements++,
        );
        await expectLater(apply(batch), throwsStateError);
      }
      expect(await rows(), isEmpty);
      expect(await checkpoint(), isNull);
      expect(acknowledgements, 0);
    },
  );

  test('empty snapshot marker cannot fast-forward replay progress', () async {
    await apply(_batch([1]));
    await expectLater(
      apply(
        KalamRemoteBatch(
          changes: [],
          checkpoint: const VersionId(10),
          snapshotComplete: true,
          acknowledge: () async {},
        ),
      ),
      throwsStateError,
    );
    expect(await checkpoint(), const VersionId(1));
    expect(
      await apply(
        KalamRemoteBatch(
          changes: [],
          checkpoint: null,
          snapshotComplete: true,
          acknowledge: () async {},
        ),
      ),
      0,
    );
    expect(await checkpoint(), const VersionId(1));
  });

  test(
    'cancel after commit leaves durable progress without fetching next page',
    () async {
      var acknowledgements = 0;
      await apply(
        _batch([1, 2], acknowledge: () async => acknowledgements++),
        shouldAcknowledge: (_) => false,
      );
      expect(await checkpoint(), const VersionId(2));
      expect(acknowledgements, 0);
      expect(await apply(_batch([2, 3])), 1);
      expect(await rows(), [1, 2, 3]);
    },
  );

  test('acknowledgement sees a committed database transaction', () async {
    await apply(
      _batch(
        [1, 2],
        acknowledge: () async {
          expect(await checkpoint(), const VersionId(2));
          expect(await rows(), [1, 2]);
        },
      ),
    );
  });

  test('a reopened SQLite file resumes after rollback and lost ACK', () async {
    final directory = await Directory.systemTemp.createTemp(
      'kalam-sync-reopen-',
    );
    addTearDown(() => directory.delete(recursive: true));
    final file = File('${directory.path}/sync.sqlite');
    int? failAtVersion;

    Future<void> withConnection(
      Future<void> Function(
        KalamSyncDatabase database,
        KalamSyncStore store,
        Future<int> Function(KalamRemoteBatch) apply,
      )
      body,
    ) async {
      final durableDatabase = KalamSyncDatabase(NativeDatabase(file));
      final durableStore = KalamSyncStore(durableDatabase);
      final runner = KalamActionRunner(
        accountKey: 'account',
        store: durableStore,
        registry: KalamActionRegistry([]),
      );
      final durableConsumer = KalamEventConsumer(
        id: 'messages',
        sql: 'SELECT * FROM app.messages',
        apply: (change) async {
          if (change.seq.value == failAtVersion) {
            throw StateError('interrupted transaction');
          }
          await durableDatabase.customStatement(
            'INSERT INTO projected (seq) VALUES (?)',
            [change.seq.value],
          );
        },
      );
      try {
        await body(
          durableDatabase,
          durableStore,
          (batch) => applyKalamBatch(
            accountKey: 'account',
            store: durableStore,
            consumer: durableConsumer,
            context: KalamConsumeContext(actions: runner),
            batch: batch,
          ),
        );
      } finally {
        await runner.dispose();
        await durableDatabase.close();
      }
    }

    await withConnection((db, store, apply) async {
      await db.customStatement(
        'CREATE TABLE projected (seq INTEGER PRIMARY KEY)',
      );
      await apply(_batch([1]));
      failAtVersion = 3;
      await expectLater(apply(_batch([2, 3])), throwsStateError);
    });

    failAtVersion = null;
    await withConnection((db, store, apply) async {
      expect(
        (await store.readCheckpoint(
          accountKey: 'account',
          subscriptionId: 'messages',
        ))?.seq,
        const VersionId(1),
      );
      expect(
        (await db.customSelect('SELECT seq FROM projected').get()).map(
          (row) => row.read<int>('seq'),
        ),
        [1],
      );
      await expectLater(
        apply(_batch([2, 3], acknowledge: () => throw StateError('lost ACK'))),
        throwsStateError,
      );
    });

    await withConnection((db, store, apply) async {
      expect(
        (await store.readCheckpoint(
          accountKey: 'account',
          subscriptionId: 'messages',
        ))?.seq,
        const VersionId(3),
      );
      expect(await apply(_batch([2, 3, 4])), 1);
      expect(
        (await db.customSelect('SELECT seq FROM projected ORDER BY seq').get())
            .map((row) => row.read<int>('seq')),
        [1, 2, 3, 4],
      );
    });
  });
}

KalamRemoteChange _change(int seq) => KalamRemoteChange(
  kind: KalamChangeKind.insert,
  seq: VersionId(seq),
  row: {'id': '$seq'},
);

KalamRemoteBatch _batch(
  List<int> seqs, {
  VersionId? checkpoint,
  Future<void> Function()? acknowledge,
}) => KalamRemoteBatch(
  changes: [for (final seq in seqs) _change(seq)],
  checkpoint: checkpoint ?? VersionId(seqs.last),
  acknowledge: acknowledge ?? () async {},
);
