import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' show KalamSyncDatabase;
import 'package:kalam_sync/kalam_sync.dart';

void main() {
  final source = KalamSource(
    id: 'members',
    sql: 'SELECT * FROM members',
    keys: const ['room', 'user'],
    dates: const ['created'],
    decode: (fields) => fields,
  );
  final scoped = KalamScopedFeed<Map<String, Object?>, String>(source, 'room');
  late KalamConsumeContext context;
  late bool open;
  final inserted = <Map<String, Object?>>[], deleted = <Map<String, Object?>>[];
  late KalamEventConsumer feed;
  setUp(() {
    open = true;
    inserted.clear();
    deleted.clear();
    final db = KalamSyncDatabase(NativeDatabase.memory());
    addTearDown(db.close);
    final actions = KalamActionRunner(
      accountKey: 'a',
      store: KalamSyncStore(db),
      registry: KalamActionRegistry.of([]),
    );
    addTearDown(actions.dispose);
    context = KalamConsumeContext(actions: actions);
    feed = scoped.forScope(
      'a',
      epoch: 'one',
      check: () {
        if (!open) throw StateError('closed');
      },
      receive: (row, _, _) async {
        inserted.add(row);
      },
      remove: (fields, _) async {
        deleted.add(fields);
      },
    );
  });
  Future<void> apply(
    Map<String, Object?> row, {
    Map<String, Object?>? old,
    KalamChangeKind kind = KalamChangeKind.update,
  }) async {
    await feed.handle(
      KalamRemoteChange(
        seq: const VersionId(7),
        kind: kind,
        row: row,
        oldRow: old,
      ),
      context,
    );
  }

  const base = {
    'room': 'a',
    'user': 'bob',
    'created': '2026-03-01T00:00:00Z',
    'role': 'member',
  };
  test(
    'patches are completed before decoding and tombstones bypass required fields',
    () async {
      await apply({'role': 'admin'}, old: base);
      expect(inserted.single['created'], DateTime.utc(2026, 3));
      expect(inserted.single['role'], 'admin');
      await apply({'_deleted': true}, old: base);
      await apply({}, old: base, kind: KalamChangeKind.delete);
      expect(deleted, hasLength(2));
      expect(inserted, hasLength(1));
    },
  );
  test(
    'rejects incomplete, mutated or foreign composite keys and expired callbacks',
    () async {
      await expectLater(apply({'room': 'a'}), throwsFormatException);
      await expectLater(
        apply({'user': 'other'}, old: base),
        throwsFormatException,
      );
      await expectLater(
        apply({...base, 'room': 'b'}, kind: KalamChangeKind.delete),
        throwsStateError,
      );
      await expectLater(
        apply({...base, 'created': 'broken'}),
        throwsFormatException,
      );
      open = false;
      await expectLater(apply(base), throwsStateError);
      expect(inserted, isEmpty);
      expect(deleted, isEmpty);
    },
  );
}
