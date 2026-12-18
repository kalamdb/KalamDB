import 'dart:async';
import 'dart:io';

import 'package:drift/native.dart';
import 'package:flutter/foundation.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' show KalamSyncDatabase;
import 'package:kalam_sync/kalam_sync.dart';

import '../../../link/test/sync_bridge.dart';

// Run with link/tests/sync/verify.mjs. The fixture supplies isolated data.
void main() {
  final url = Platform.environment['KALAM_SYNC_URL'];
  test(
    'SQLite result sync, interrupted load, live handoff and offline deletes',
    () async {
      debugDefaultTargetPlatformOverride = TargetPlatform.macOS;
      addTearDown(() => debugDefaultTargetPlatformOverride = null);
      await initializeTestBridge();
      Future<Auth> auth() async =>
          Auth.jwt(Platform.environment['KALAM_SYNC_TOKEN']!);
      final scratch = Platform.environment['KALAM_SYNC_SCRATCH']!;
      final database = KalamSyncDatabase(
        NativeDatabase(File('$scratch/replica.sqlite')),
      );
      addTearDown(database.close);
      final kalam = await Kalam.open(
        url: url!,
        subject: 'alice',
        authProvider: auth,
        database: database,
      );
      addTearDown(kalam.dispose);
      final writer = await KalamClient.connect(url: url, authProvider: auth);
      addTearDown(writer.dispose);
      final binding = kalam.table(
        KalamTableSpec<Map<String, Object?>>(
          tableId: 'masky.notes',
          keyColumn: 'message_id',
          mode: KalamSyncMode.replicaOnly,
          keyOf: (row) => row['message_id'] as String,
          encode: (row) => row,
          decode: (row) => row,
        ),
      );
      final consumer = binding.consumer(batchSize: 1);
      Future<KalamCheckpoint?> checkpoint() => kalam.store.readCheckpoint(
        accountKey: kalam.identity.accountKey,
        subscriptionId: consumer.id,
      );
      Future<KalamCatchUpResult> sync({int limit = 10}) => Kalam.catchUp(
        url: url,
        subject: 'alice',
        authProvider: auth,
        transport: kalam.transport,
        database: database,
        consumers: [consumer],
        rowLimit: limit,
        timeout: const Duration(seconds: 10),
      );
      Future<void> expectRows(List<String> expected) async {
        await binding
            .watch()
            .map((rows) => rows.map((r) => r['body']).toList()..sort())
            .firstWhere((rows) => orderedEquals(expected).matches(rows, {}))
            .timeout(
              const Duration(seconds: 5),
              onTimeout: () => throw StateError(
                'Expected $expected, state ${kalam.syncState.error}',
              ),
            );
      }

      final partial = await sync(limit: 1);
      expect(partial.hasMore, isTrue);
      expect(partial.appliedCount, 0);
      expect(await checkpoint(), isNull);
      await expectRows([]);
      expect((await sync()).appliedCount, 2);
      await expectRows(['one', 'two']);
      final initial = (await checkpoint())!.result!;
      expect(initial.from, isNotNull);
      final empty = await sync();
      expect(empty.hasMore, isFalse);
      expect(empty.appliedCount, 0);
      final resumed = (await checkpoint())!.result!;
      expect(resumed.token, isNot(initial.token));
      expect(resumed.from, initial.from);

      await writer.query(
        "UPDATE masky.notes SET body='edited' WHERE message_id='a'",
      );
      // A server can invalidate the result token after an UPDATE and
      // return a full replacement. Check the count for the negotiated mode.
      final updatePage = await writer
          .sync(consumer.sql, checkpoint: resumed, batchSize: 1)
          .first;
      expect(updatePage.mode, anyOf(SyncMode.merge, SyncMode.replace));
      expect(
        (await sync()).appliedCount,
        updatePage.mode == SyncMode.replace ? 2 : 1,
      );
      await expectRows(['edited', 'two']);
      final before = (await checkpoint())!.result!;
      final subscription = await kalam.subscribe(consumer);
      final until = DateTime.now().add(const Duration(seconds: 5));
      while ((await checkpoint())!.result!.token == before.token ||
          kalam.syncState.phase != KalamSyncPhase.live) {
        if (DateTime.now().isAfter(until)) {
          throw StateError('Failed to connect: ${kalam.syncState.error}');
        }
        await Future<void>.delayed(const Duration(milliseconds: 25));
      }
      final ready = (await checkpoint())!.result!;
      final link = (kalam.transport as KalamLinkTransport).client;
      final ordinary = StreamIterator(
        link.liveEvents(consumer.sql, subscriptionId: 'ordinary'),
      );
      final other = StreamIterator(
        link.sync(consumer.sql, subscriptionId: 'other', batchSize: 1),
      );
      expect(await ordinary.moveNext(), isTrue);
      expect(await other.moveNext(), isTrue);
      expect(other.current.checkpoint, isNull);
      await File('$scratch/Dart').writeAsString('ready');
      while (!await File('$scratch/Dart-checked').exists()) {
        await Future<void>.delayed(const Duration(milliseconds: 20));
      }
      await other.cancel();
      await ordinary.cancel();
      await writer.query(
        "INSERT INTO masky.notes (message_id,body) VALUES ('c','live')",
      );
      await expectRows(['edited', 'live', 'two']);
      expect((await checkpoint())!.result!.from, ready.from);
      await writer.query(
        "UPDATE masky.notes SET body='updated' WHERE message_id='c'",
      );
      await expectRows(['edited', 'two', 'updated']);
      await writer.query("DELETE FROM masky.notes WHERE message_id='c'");
      await expectRows(['edited', 'two']);
      await writer.query(
        "INSERT INTO masky.notes (message_id,body) VALUES ('c','live')",
      );
      await expectRows(['edited', 'live', 'two']);
      await subscription.cancel();
      await writer.query("DELETE FROM masky.notes WHERE message_id='a'");
      final interrupted = await sync(limit: 1);
      expect(interrupted.hasMore, isTrue);
      await expectRows(['edited', 'live', 'two']);
      expect((await checkpoint())!.result!.token, ready.token);
      // Fail after the clear and one projected row. Both data and receipt
      // must roll back, even with multiple pages already staged in SQLite.
      var writes = 0;
      final broken = KalamEventConsumer(
        id: consumer.id,
        sql: consumer.sql,
        batchSize: 1,
        onReplace: consumer.onReplace,
        apply: (change) async {
          if (++writes == 2) throw StateError('projector failed');
          await binding.applyRemoteChange(change);
        },
      );
      await expectLater(
        Kalam.catchUp(
          url: url,
          subject: 'alice',
          authProvider: auth,
          database: database,
          consumers: [broken],
        ),
        throwsStateError,
      );
      expect(writes, 2);
      await expectRows(['edited', 'live', 'two']);
      expect((await checkpoint())!.result!.token, ready.token);
      expect((await sync()).appliedCount, 2);
      await expectRows(['live', 'two']);
      await writer.query(
        "DELETE FROM masky.notes WHERE message_id IN ('b','c')",
      );
      expect((await sync()).hasMore, isFalse);
      await expectRows([]);
      expect((await checkpoint())!.result!.from, isNull);

      await writer.query(
        "INSERT INTO masky.notes (message_id,body) VALUES ('b','restart')",
      );
      final reconnecting = await kalam.subscribe(consumer);
      await expectRows(['restart']);
      final saved = (await checkpoint())!.result!;
      final resumedLive = StreamIterator(
        link.liveEvents(consumer.sql, subscriptionId: 'across-restart'),
      );
      expect(await resumedLive.moveNext(), isTrue);
      await File('$scratch/restart').writeAsString('ready');
      await binding
          .watch()
          .firstWhere(
            (rows) =>
                rows.length == 1 && rows.single['body'] == 'after-restart',
          )
          .timeout(const Duration(seconds: 20));
      expect((await checkpoint())!.result!.token, isNot(saved.token));
      final afterRestart = StreamIterator(link.sync(consumer.sql));
      expect(await afterRestart.moveNext(), isTrue);
      expect(afterRestart.current.rows.single['body'], 'after-restart');
      await File('$scratch/Dart-reconnected').writeAsString('ready');
      while (!await File('$scratch/Dart-reconnected-checked').exists()) {
        await Future<void>.delayed(const Duration(milliseconds: 20));
      }
      await afterRestart.cancel();
      await resumedLive.cancel();
      await reconnecting.cancel();

      final total = int.parse(
        Platform.environment['KALAM_SYNC_ROWS'] ?? '1001',
      );
      var pages = 0;
      var count = 0;
      await for (final page in writer.sync(
        'SELECT * FROM masky.paged',
        batchSize: 100,
      )) {
        expect(page.rows.length, lessThanOrEqualTo(100));
        count += page.rows.length;
        pages++;
        if (page.checkpoint != null) break;
      }
      expect(count, total);
      expect(pages, (total + 99) ~/ 100);
      final paged = kalam.table(
        KalamTableSpec<Map<String, Object?>>(
          tableId: 'masky.paged',
          keyColumn: 'message_id',
          mode: KalamSyncMode.replicaOnly,
          keyOf: (row) => row['message_id'] as String,
          encode: (row) => row,
          decode: (row) => row,
        ),
      );
      final initialRss = ProcessInfo.currentRss;
      final elapsed = Stopwatch()..start();
      final large = await Kalam.catchUp(
        url: url,
        subject: 'alice',
        authProvider: auth,
        database: database,
        consumers: [paged.consumer(batchSize: 100)],
        rowLimit: total,
        timeout: const Duration(seconds: 55),
      );
      elapsed.stop();
      debugPrint(
        'Dart Sync rows=$total pages=$pages elapsedMs=${elapsed.elapsedMilliseconds} process RSS bytes '
        'before=$initialRss after=${ProcessInfo.currentRss} peak=${ProcessInfo.maxRss}',
      );
      expect(large.appliedCount, total);
      expect(large.hasMore, isFalse);
      final staged = await database
          .customSelect('SELECT count(*) AS n FROM temp.kalam_sync_pages')
          .getSingle();
      expect(staged.read<int>('n'), 0);

      final shared = kalam.table(
        KalamTableSpec<Map<String, Object?>>(
          tableId: 'masky.shared_messages',
          keyColumn: 'message_id',
          mode: KalamSyncMode.replicaOnly,
          keyOf: (row) => row['message_id'] as String,
          encode: (row) => row,
          decode: (row) => row,
        ),
      );
      final group = shared.consumer(
        sql:
            "SELECT * FROM masky.shared_messages WHERE conversation_id='group1'",
        batchSize: 1,
      );
      Future<KalamCatchUpResult> refreshGroup() => Kalam.catchUp(
        url: url,
        subject: 'alice',
        authProvider: auth,
        database: database,
        consumers: [group],
      );
      expect((await refreshGroup()).appliedCount, 3);
      expect((await refreshGroup()).appliedCount, 0);
      expect(await shared.watch().first, hasLength(3));
      await File('$scratch/revoke').writeAsString('ready');
      while (!await File('$scratch/revoked').exists()) {
        await Future<void>.delayed(const Duration(milliseconds: 30));
      }
      expect((await refreshGroup()).hasMore, isFalse);
      expect(await shared.watch().first, isEmpty);
      await expectRows(['after-restart']);
    },
    skip: url == null,
    timeout: const Timeout(Duration(seconds: 75)),
  );
}
