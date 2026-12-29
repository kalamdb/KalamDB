import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' show KalamSyncDatabase;
import 'package:kalam_sync/kalam_sync.dart';

import '../../../link/test/e2e/helpers.dart';

typedef Row = Map<String, Object?>;

void main() {
  test(
    'filtered listeners stay isolated across offline SQL writes and reconnect',
    () async {
      final client = await connectJwtClient();
      addTearDown(client.dispose);
      final ns = uniqueName('mobile');
      await client.query('CREATE SCHEMA $ns');
      addTearDown(() async {
        await client.query('DROP SCHEMA $ns CASCADE');
      });
      final created = await client.query(
        "CREATE TABLE $ns.items (id TEXT PRIMARY KEY, team TEXT NOT NULL, body TEXT NOT NULL) WITH (TYPE='USER')",
      );
      expect(created.success, isTrue, reason: created.error?.toString());
      final database = KalamSyncDatabase(NativeDatabase.memory());
      addTearDown(database.close);
      final db = await Kalam.open(
        url: serverUrl,
        subject: adminUser,
        namespace: ns,
        database: database,
        authProvider: () async => Auth.basic(adminUser, adminPass),
      );
      addTearDown(db.dispose);
      final items = db.table(
        KalamTableSpec<Row>(
          tableId: '$ns.items',
          keyColumn: 'id',
          mode: KalamSyncMode.bidirectional,
          keyOf: (r) => r['id'] as String,
          encode: (r) => r,
          decode: (r) => r,
        ),
      );
      const team = KalamColumn<String>('team');
      final a = items.filter(team.eq('a'));
      final b = items.filter(team.eq('b'));
      final base = items.watchLive().listen((_) {});
      final left = a.watchLive().listen((_) {});
      final right = b.watchLive().listen((_) {});
      addTearDown(base.cancel);
      addTearDown(left.cancel);
      addTearDown(right.cancel);
      Future<void> expectBodies(
        KalamProjection<Row> view,
        List<String> expected,
      ) async {
        await view
            .watch()
            .map((rows) => rows.map((r) => r['body']).toList()..sort())
            .firstWhere((rows) => orderedEquals(expected).matches(rows, {}))
            .timeout(
              const Duration(seconds: 12),
              onTimeout: () => throw StateError(
                'Expected $expected, sync ${db.syncState.phase} / ${db.syncState.error}, failed ${db.syncState.failedActions}',
              ),
            );
      }

      const one = {'id': '1', 'team': 'a', 'body': 'first'};
      const two = {'id': '2', 'team': 'b', 'body': 'second'};
      await items.insertAll([one, two]);
      await expectBodies(a, ['first']);
      await expectBodies(b, ['second']);
      await db.pause();
      await items.patch(one, {...one, 'body': 'offline'});
      await items.deleteById('2');
      expect((await items.getById('1'))!['body'], 'offline');
      expect(await items.getById('2'), isNull);
      expect(await db.outbox.watchPending().first, hasLength(2));
      await db.resume();
      await expectBodies(a, ['offline']);
      await expectBodies(b, []);
      await items.upsert({...one, 'body': 'updated'});
      await expectBodies(a, ['updated']);
      expect(await db.outbox.watchFailed().first, isEmpty);
      expect(await b.watch().first, isEmpty);
    },
    skip: skipIfNoIntegration,
    timeout: const Timeout(Duration(seconds: 70)),
  );
}
