import 'dart:convert';
import 'dart:io';

import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' show KalamSyncDatabase;
import 'package:kalam_sync/kalam_sync.dart';

import 'support.dart';

typedef Row = Map<String, Object?>;

final spec = KalamTableSpec<Row>(
  tableId: 'app.messages',
  keyColumn: 'id',
  mode: KalamSyncMode.bidirectional,
  keyOf: (row) => row['id'] as String,
  encode: (row) => row,
  decode: (row) => row,
);
const thread = KalamColumn<String>('thread');
const draft = {'id': '1', 'body': 'hello', 'thread': 'a'};
const account = ReliabilityHarness.accountKey;

void main() {
  late ReliabilityHarness h;
  late KalamTableBinding<Row> table;
  late DateTime now;
  late List<String> sent;
  late KalamActionRunner runner;

  group('in-memory queue and projections', () {
    setUp(() {
      h = ReliabilityHarness();
      now = h.now;
      sent = [];
      table = KalamTableBinding(
        spec: spec,
        store: h.store,
        accountKey: account,
        coordinator: h.coordinator,
      );
      runner = KalamActionRunner(
        store: h.store,
        accountKey: account,
        clock: () => now,
        registry: KalamActionRegistry([
          KalamActionDefinition<Row>(
            key: 'send',
            codec: KalamActionCodec(encode: (v) => v, decode: (v) => v),
            execute: (context, payload) async {
              sent.add(context.actionId);
              if (payload['fail'] == true) {
                throw const KalamPermanentActionException(
                  'denied',
                  code: '42501',
                );
              }
              if (payload['delay'] == true && context.attempt == 1) {
                throw StateError('offline');
              }
            },
          ),
        ]),
      );
    });
    tearDown(() async {
      await runner.dispose();
      await h.dispose();
    });

    Future<KalamActionRecord> send(
      String id,
      String key, [
      Row payload = const {},
    ]) => runner.enqueue(
      actionKey: 'send',
      actionId: id,
      orderingKey: key,
      payload: payload,
    );

    test(
      'a sleeping retry blocks only its lane and retains FIFO on wake',
      () async {
        await send('create', 'a', {'delay': true});
        await send('message', 'a');
        await send('other', 'b');
        expect(await runner.flush(), 2);
        expect(sent, unorderedEquals(['create', 'other']));
        expect(await runner.flush(), 0);
        now = now.add(const Duration(seconds: 2));
        expect(await runner.flush(), 2);
        expect(sent.skip(2), ['create', 'message']);
      },
    );

    test('failed head holds dependent writes until explicit discard', () async {
      await send('denied', 'a', {'fail': true});
      await send('dependent', 'a');
      await runner.flush();
      expect((await runner.watchFailed().first).single.id, 'denied');
      expect((await runner.watchPending().first).single.id, 'dependent');
      expect(await runner.discard('dependent'), isFalse);
      expect(await runner.discard('denied'), isTrue);
      expect(await runner.retry('denied'), isFalse);
      await runner.flush();
      expect(sent, ['denied', 'dependent']);
    });

    test(
      'selective retry preserves payload and isolates foreign failures',
      () async {
        for (final id in ['one', 'two']) {
          await send(id, id, {'foo': id});
          await h.store.failAction(id, 'error', now);
        }
        await h.store.enqueue(
          const KalamActionDraft(
            id: 'other',
            accountKey: 'foreign',
            actionKey: 'send',
            payloadJson: '{}',
          ),
        );
        await h.store.failAction('other', 'error', now);
        expect(await runner.retry('other'), isFalse);
        expect(await runner.discard('other'), isFalse);
        expect(await runner.retryAllFailed(where: (r) => r.id == 'one'), 1);
        expect(await runner.retry('one'), isFalse);
        final record = (await runner.watchPending().first).single;
        expect(jsonDecode(record.payloadJson), {'foo': 'one'});
        expect(record.lastError, isNull);
        expect((await runner.watchFailed().first).single.id, 'two');
        expect(
          (await h.store.readAction('other'))!.status,
          KalamActionStatus.failed,
        );
      },
    );

    test(
      'rollback exception preserves the failed intent and optimistic cache',
      () async {
        await runner.enqueue(
          actionKey: 'send',
          actionId: 'bad',
          payload: {'fail': true},
          optimistic: table.optimisticInsert(draft),
        );
        await runner.flush();
        expect(
          (await table.watchWithSyncState().first).single.sync.errorCode,
          '42501',
        );
        await expectLater(runner.discard('bad'), throwsStateError);
        Future<void> remove(KalamActionRecord row) => h.store.deleteCachedRow(
          accountKey: account,
          tableId: spec.tableId,
          rowKey: row.rowKey!,
        );
        await expectLater(
          runner.discard(
            'bad',
            rollback: (r) async {
              await remove(r);
              throw StateError('rollback');
            },
          ),
          throwsStateError,
        );
        expect((await runner.watchFailed().first).single.id, 'bad');
        expect(
          (await h.store
              .watchCachedRows(accountKey: account, tableId: spec.tableId)
              .first),
          hasLength(1),
        );
        expect(await runner.discard('bad', rollback: remove), isTrue);
        expect(await table.getById('1'), isNull);
      },
    );

    test(
      'older failure, discard and stale echo cannot overwrite a newer edit',
      () async {
        await table.insert(draft, actionId: 'old');
        final edited = {...draft, 'body': 'edited'};
        final patch = await table.patch(draft, edited, actionId: 'new');
        expect(jsonDecode(patch.payloadJson)['values'], {'body': 'edited'});
        await h.store.failAction('old', 'denied', now);
        await runner.discard('old', rollback: (_) async => fail('newer owner'));
        await table.applyRemoteChange(
          const KalamRemoteChange(
            kind: KalamChangeKind.insert,
            seq: VersionId(7),
            row: draft,
          ),
        );
        expect(await table.getById('1'), edited);
        expect(
          (await table.watchWithSyncState().first).single.sync.phase,
          KalamRowSyncPhase.pending,
        );
        expect(
          (await h.store.readAction('new'))!.status,
          KalamActionStatus.queued,
        );
      },
    );

    Future<void> receipt(String id, {String owner = account}) =>
        h.store.markRowSynced(
          accountKey: owner,
          tableId: spec.tableId,
          rowKey: '1',
          seq: const VersionId(9),
          confirmedActionId: id,
        );

    test('a receipt must match the running action and account', () async {
      await table.insert(draft, actionId: 'send-1');
      await receipt('send-1');
      expect(
        (await h.store.readAction('send-1'))!.status,
        KalamActionStatus.queued,
      );
      await h.store.claimNextAction(now);
      await receipt('send-1', owner: 'foreign');
      await receipt('unrelated');
      expect(
        (await h.store.readAction('send-1'))!.status,
        KalamActionStatus.running,
      );
      await receipt('send-1');
      await receipt('send-1');
      expect(
        (await h.store.readAction('send-1'))!.status,
        KalamActionStatus.succeeded,
      );
      expect(
        (await table.watchWithSyncState().first).single.sync.phase,
        KalamRowSyncPhase.synced,
      );
    });

    test('a row receipt cannot clear an in-flight delete', () async {
      await table.applyRemoteChange(
        const KalamRemoteChange(
          kind: KalamChangeKind.insert,
          seq: VersionId(8),
          row: draft,
        ),
      );
      await table.deleteById('1', actionId: 'remove-1');
      await h.store.claimNextAction(now);
      await receipt('remove-1');
      expect(
        (await h.store.readAction('remove-1'))!.status,
        KalamActionStatus.running,
      );
      expect(await table.getById('1'), isNull);
    });

    test('early delivery cannot mask an executor rejection', () async {
      await table.insert(draft, actionId: 'one');
      await h.store.claimNextAction(now);
      await table.applyRemoteChange(
        const KalamRemoteChange(
          kind: KalamChangeKind.insert,
          seq: VersionId(4),
          row: draft,
        ),
      );
      expect(
        (await h.store.readAction('one'))!.status,
        KalamActionStatus.running,
      );
      await h.store.failAction('one', 'rejected', now);
      expect(
        (await table.watchWithSyncState().first).single.sync.isFailed,
        isTrue,
      );
    });

    test(
      'batch collision rolls back cache and actions, new requests get distinct IDs',
      () async {
        await expectLater(
          table.insertAll([
            draft,
            {...draft, 'id': '2'},
          ], actionId: (_) => 'same'),
          throwsStateError,
        );
        expect(await runner.watchPending().first, isEmpty);
        expect(await table.getById('1'), isNull);
        final a = await table.upsert(draft);
        final b = await table.deleteById('1');
        expect(a.id, isNot(b.id));
        expect(await table.getById('1'), isNull);
        await table.clearCache();
        expect(await runner.watchPending().first, hasLength(2));
      },
    );

    test(
      'shared live filters isolate caches, reconnect cursors and cancellation',
      () async {
        final a = table.filter(thread.eq('a'));
        final copy = table.filter(thread.eq('a'));
        final b = table.filter(thread.eq('b'));
        expect(a.subscriptionId, copy.subscriptionId);
        expect(a.subscriptionId, isNot(b.subscriptionId));
        final first = a.watchLive().listen((_) {});
        final second = copy.watchLive().listen((_) {});
        final other = b.watchLive().listen((_) {});
        await h.eventually(() => h.transport.calls.length == 2);
        expect(
          h.transport.calls.map((c) => c.params!.single),
          unorderedEquals(['a', 'b']),
        );
        await expectLater(a.clearCache(), throwsStateError);
        h.transport.streams[a.subscriptionId]!.add(reliabilityBatch([1, 2]));
        h.transport.streams[b.subscriptionId]!.add(reliabilityBatch([9]));
        expect(
          (await a.watch().firstWhere((r) => r.length == 2)).first['id'],
          'message-1',
        );
        expect(
          (await b.watch().firstWhere((r) => r.isNotEmpty)).single['id'],
          'message-9',
        );
        await first.cancel();
        expect(h.transport.streams[a.subscriptionId]!.hasListener, isTrue);
        await h.coordinator.pause();
        await h.coordinator.resume();
        await h.eventually(() => h.transport.calls.length >= 4);
        for (final call in h.transport.calls.skip(2)) {
          expect(call.from?.value, call.id == a.subscriptionId ? 2 : 9);
        }
        await second.cancel();
        expect(h.transport.streams[a.subscriptionId]!.hasListener, isFalse);
        await a.clearCache();
        expect(await a.watch().first, isEmpty);
        expect(await h.checkpoint(a.subscriptionId), isNull);
        expect(await h.checkpoint(b.subscriptionId), const VersionId(9));
        expect(await b.watch().first, hasLength(1));
        await other.cancel();
      },
    );
  });
  test(
    'offline restart recovers interrupted claim and stable id before reconnect',
    () async {
      final sent = <String>[];
      final now = DateTime.utc(2026, 8, 16);
      final dir = await Directory.systemTemp.createTemp('kalam_outbox_');
      addTearDown(() => dir.delete(recursive: true));
      final file = File('${dir.path}/cache.db');
      var db = KalamSyncDatabase(NativeDatabase(file));
      final store = KalamSyncStore(db);
      final old = KalamTableBinding(
        spec: spec,
        accountKey: account,
        store: store,
      );
      await old.insert(draft, actionId: 'stable');
      await store.claimNextAction(now);
      await db.close();
      db = KalamSyncDatabase(NativeDatabase(file));
      addTearDown(db.close);
      final reopened = KalamSyncStore(db);
      final binding = KalamTableBinding(
        spec: spec,
        accountKey: account,
        store: reopened,
      );
      expect(await binding.getById('1'), draft);
      final transport = ReliabilityTransport();
      addTearDown(transport.dispose);
      final actions = KalamActionRunner(
        accountKey: account,
        store: reopened,
        registry: KalamActionRegistry([
          KalamActionDefinition<Row>(
            key: 'kalam.dml',
            codec: KalamActionCodec(encode: (r) => r, decode: (r) => r),
            execute: (c, _) async {
              sent.add(c.idempotencyKey);
            },
          ),
        ]),
      );
      final sync = KalamSyncCoordinator(
        accountKey: account,
        store: reopened,
        transport: transport,
        actions: actions,
      );
      addTearDown(sync.dispose);
      await actions.watchPending().first;
      expect(sent, isEmpty);
      transport.connections.add(KalamTransportConnection.connected);
      await actions.watchPending().firstWhere((r) => r.isEmpty);
      expect(sent, ['stable']);
      expect((await reopened.readAction('stable'))!.attemptCount, 2);
      expect(
        (await binding.watchWithSyncState().first).single.sync.phase,
        KalamRowSyncPhase.awaitingServerEcho,
      );
      await binding.applyRemoteChange(
        const KalamRemoteChange(
          kind: KalamChangeKind.insert,
          seq: VersionId(10),
          row: draft,
        ),
      );
      expect(
        (await binding.watchWithSyncState().first).single.isSynced,
        isTrue,
      );
    },
  );
}
