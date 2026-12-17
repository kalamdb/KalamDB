import 'dart:async';
import 'dart:io';

import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' hide isNotNull, isNull;
import 'package:kalam_sync/kalam_sync.dart';

import '../../../link/test/e2e/helpers.dart';
import '../fixtures/queued/kalam.dart';

// Apply test/fixtures/queued/schema.sql to the chat namespace on a disposable
// server. This test writes one unique message, then deletes only that message.
void main() {
  final skip =
      integrationEnabled && Platform.environment['KALAM_QUEUE_TEST'] == '1'
      ? false
      : 'Requires KALAM_INTEGRATION_TEST=1, KALAM_QUEUE_TEST=1 and the queued fixture.';
  test(
    'a headless pass reopens the same queue with the generated registry',
    () async {
      await ensureSdkReady();
      final database = KalamSyncDatabase(NativeDatabase.memory());
      addTearDown(database.close);
      Future<Auth> auth() async => Auth.basic(adminUser, adminPass);
      final db = await kalamSchema.open(
        url: serverUrl,
        subject: adminUser,
        namespace: 'chat',
        authProvider: auth,
        database: database,
      );
      await db.pause();
      final request = await db.queue.chat.countMessages();
      await db.dispose();
      final result = await kalamSchema.catchUp(
        url: serverUrl,
        subject: adminUser,
        namespace: 'chat',
        authProvider: auth,
        database: database,
        consumers: const [],
        flushOutbox: true,
      );
      expect(result.timedOut, isFalse);
      final stored = await KalamSyncStore(database).readAction(request.id);
      expect(
        stored!.status,
        KalamActionStatus.succeeded,
        reason: stored.lastError,
      );
    },
    skip: skip,
  );

  for (final sync in [true, false]) {
    test(
      'cold offline restart replays generated requests (syncTables: $sync)',
      () async {
        await ensureSdkReady();
        final temp = await Directory.systemTemp.createTemp('kalam-queue-');
        final file = File('${temp.path}/queue.db');
        addTearDown(() => temp.delete(recursive: true));
        final unavailable = Completer<void>();
        var offline = false;
        Future<Kalam> open() => kalamSchema.open(
          url: serverUrl,
          subject: adminUser,
          namespace: 'chat',
          authProvider: () async {
            if (offline) {
              if (!unavailable.isCompleted) unavailable.complete();
              throw const SocketException('Offline at startup');
            }
            return Auth.basic(adminUser, adminPass);
          },
          syncTables: sync ? [KalamTables.messages] : [],
          databaseConstructor: KalamSyncDatabase.new,
          openExecutor: (_) async => NativeDatabase(file),
        );
        final id = Kalam.id();
        final request = SendMessageRequest(messageId: id, content: 'Hi');
        final row = Messages(id: id, body: 'Hi');
        final first = await open();
        try {
          await first.pause();
          await first.queue.chat.sendMessage(
            request,
            actionId: id,
            optimistic: first.table(KalamTables.messages).optimisticInsert(row),
          );
          expect((await first.outbox.watchPending().first).single.id, id);
        } finally {
          await first.dispose();
        }

        offline = true;
        final db = await open();
        addTearDown(db.dispose);
        final messages = db.table(KalamTables.messages);
        await unavailable.future.timeout(const Duration(seconds: 5));
        final pending = (await messages.watchWithSyncState().first).single;
        expect(pending.value.body, 'Hi');
        expect(pending.sync.isPending, isTrue);
        expect((await db.outbox.watchPending().first).single.id, id);

        // No new write, manual flush, resume, or registration should be needed.
        offline = false;
        Future<void> waitForDrain() async {
          await db.outbox
              .watchPending()
              .firstWhere((rows) => rows.isEmpty)
              .timeout(const Duration(seconds: 20));
          expect(
            (await db.outbox.watchFailed().first).map((r) => r.lastError),
            isEmpty,
          );
        }

        await waitForDrain();
        final client = await db.client;
        addTearDown(() async {
          await client.query(
            r'DELETE FROM chat.messages WHERE id = $1',
            params: [id],
          );
        });
        // A retry after a lost response can hit the server twice. Exercise
        // remote deduplication independently of the local outbox ID.
        await db.queue.chat.sendMessage(request);
        await db.queue.chat.countMessages();
        await waitForDrain();
        final count = await KalamFunctions(client).chat.countMessages();
        expect(count, greaterThanOrEqualTo(1));
        final result = await client.query(
          r'SELECT body FROM chat.messages WHERE id = $1',
          params: [id],
        );
        expect(result.success, isTrue, reason: result.error?.toString());
        expect(result.rows, hasLength(1));
        if (sync) {
          await messages
              .watchWithSyncState()
              .firstWhere(
                (rows) => rows.any((r) => r.value.id == id && r.isSynced),
              )
              .timeout(const Duration(seconds: 10));
          // Verify server edits replace the local overlay, with no UI listener.
          await client.query(
            r'UPDATE chat.messages SET body = $1 WHERE id = $2',
            params: ['Updated', id],
          );
          await messages
              .watch()
              .firstWhere(
                (rows) => rows.any((r) => r.id == id && r.body == 'Updated'),
              )
              .timeout(const Duration(seconds: 10));
        }
      },
      skip: skip,
    );
  }
}
