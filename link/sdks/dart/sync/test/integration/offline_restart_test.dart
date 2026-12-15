import 'dart:io';

import 'package:drift/native.dart';
import 'package:kalam_sync/drift.dart' hide isNotNull, isNull;
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/kalam_sync.dart';

void main() {
  test(
    'a scoped shared checkpoint survives a fresh SQLite connection',
    () async {
      final directory = await Directory.systemTemp.createTemp('kalam_cursor_');
      addTearDown(() => directory.delete(recursive: true));
      final file = File('${directory.path}/sync.sqlite');
      var db = KalamSyncDatabase(NativeDatabase(file));
      var store = KalamSyncStore(db);
      const cursor = VersionId(
        123,
        versionDomain: '{"history_incarnation":"one:two","scope_id":10}',
      );
      await store.applyAndCheckpoint(
        accountKey: 'a',
        subscriptionId: 'group',
        seq: cursor,
        apply: () => null,
      );
      await db.close();
      db = KalamSyncDatabase(NativeDatabase(file));
      addTearDown(db.close);
      store = KalamSyncStore(db);
      final restored = await store.readCheckpoint(
        accountKey: 'a',
        subscriptionId: 'group',
      );
      expect(restored!.seq.versionDomain, cursor.versionDomain);
      expect(restored.seq.toString(), '123');
      expect(VersionId.parseCheckpoint('42').value, 42);
      await expectLater(
        store.applyAndCheckpoint(
          accountKey: 'a',
          subscriptionId: 'group',
          seq: const VersionId(124, versionDomain: 'different'),
          apply: () => fail('wrong domain applied'),
        ),
        throwsStateError,
      );
    },
  );

  test(
    'offline action survives restart with the same idempotency key',
    () async {
      final directory = await Directory.systemTemp.createTemp(
        'kalam_sync_test_',
      );
      final file = File('${directory.path}/sync.sqlite');
      final now = DateTime.utc(2026, 8, 16, 12);
      var database = KalamSyncDatabase(NativeDatabase(file));
      var store = KalamSyncStore(database, clock: () => now);

      await store.enqueue(
        const KalamActionDraft(
          id: 'stable-action-id',
          accountKey: 'server/user-a',
          actionKey: 'messages.send',
          payloadJson: '{"text":"hello"}',
        ),
        optimisticRow: const KalamOptimisticRow(
          tableId: 'app.messages',
          rowKey: 'message-1',
          phase: KalamRowSyncPhase.pending,
          pendingValuesJson: '{"id":"message-1","text":"hello"}',
        ),
      );
      await database.close();

      database = KalamSyncDatabase(NativeDatabase(file));
      store = KalamSyncStore(database, clock: () => now);
      final seenKeys = <String>[];
      final runner = KalamActionRunner(
        accountKey: 'server/user-a',
        store: store,
        registry: KalamActionRegistry([
          KalamActionDefinition<Map<String, Object?>>(
            key: 'messages.send',
            codec: KalamActionCodec(
              encode: (payload) => payload,
              decode: (json) => json,
            ),
            execute: (context, _) async => seenKeys.add(context.idempotencyKey),
          ),
        ]),
        clock: () => now,
      );

      expect(await runner.flush(), 1);
      expect(seenKeys, ['stable-action-id']);
      expect(
        (await store.readAction('stable-action-id'))?.status,
        KalamActionStatus.succeeded,
      );
      final overlays = await store
          .watchRowOverlays(
            accountKey: 'server/user-a',
            tableId: 'app.messages',
          )
          .first;
      expect(overlays.single.sync.phase, KalamRowSyncPhase.awaitingServerEcho);

      await database.close();
      await directory.delete(recursive: true);
    },
  );
}
