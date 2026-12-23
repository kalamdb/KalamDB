import 'dart:convert';

import 'package:drift/drift.dart';
import 'package:kalam_link/kalam_link.dart';

import '../models/kalam_change.dart';
import '../models/kalam_checkpoint.dart';
import '../store/kalam_sync_store.dart';
import '../transport/kalam_remote_change.dart';
import 'kalam_consume_context.dart';
import 'kalam_event_consumer.dart';

/// SQLite owns incomplete pages. Never keep a write transaction open while
/// waiting for a network read. TEMP rows disappear on database close.
final class KalamResultStage {
  KalamResultStage(this.store, this.accountKey, this.consumer, this.saved);

  final KalamSyncStore store;
  final String accountKey;
  final KalamEventConsumer consumer;
  final KalamCheckpoint? saved;
  static int _nextId = 0;
  final int _id = ++_nextId;
  int _pages = 0;
  int received = 0;

  Future<void> discard() async {
    if (_pages == 0) return;
    await store.database.customStatement(
      'DELETE FROM temp.kalam_sync_pages WHERE session = ?',
      [_id],
    );
    _pages = 0;
  }

  Future<int> apply(SyncEvent page, KalamConsumeContext context) async {
    final db = store.database;
    received += page.rows.length;
    final receipt = page.checkpoint;
    if (receipt == null) {
      if (_pages == 0) {
        await db.customStatement(
          'CREATE TEMP TABLE IF NOT EXISTS kalam_sync_pages '
          '(session INTEGER, page INTEGER, payload TEXT, PRIMARY KEY(session, page))',
        );
      }
      await db.customStatement(
        'INSERT INTO temp.kalam_sync_pages VALUES (?, ?, ?)',
        [_id, _pages, jsonEncode(page.rows)],
      );
      _pages++;
      return 0;
    }

    final replace = page.mode == SyncMode.replace;
    var applied = 0;
    await store.commitResult(
      accountKey: accountKey,
      subscriptionId: consumer.id,
      expected: saved,
      receipt: receipt,
      replace: replace,
      apply: () async {
        if (replace) await consumer.onReplace!();
        Future<void> project(List<Map<String, dynamic>> rows) async {
          for (final row in rows) {
            final change = decode(row, KalamChangeKind.insert, initial: true);
            // A later live version on another key does not prove this
            // row was delivered before a gap. Merge by primary key.
            await consumer.handle(change, context);
            applied++;
          }
        }

        for (var index = 0; index < _pages; index++) {
          final data = await db
              .customSelect(
                'SELECT payload FROM temp.kalam_sync_pages WHERE session = ? AND page = ?',
                variables: [Variable.withInt(_id), Variable.withInt(index)],
              )
              .getSingle();
          await project(
            (jsonDecode(data.read<String>('payload')) as List)
                .cast<Map<String, dynamic>>(),
          );
        }
        await project(page.rows);
        if (replace) await consumer.onReplaced?.call();
        if (applied > 0) await consumer.onBatch?.call(context);
      },
    );
    await discard();
    return applied;
  }

  static KalamRemoteChange decode(
    Map<String, dynamic> row,
    KalamChangeKind kind, {
    bool initial = false,
  }) => KalamRemoteChange(
    kind: kind,
    seq: VersionId(int.parse(row['_version'] as String)),
    row: Map<String, Object?>.of(row)..remove('_version'),
    initial: initial,
  );
}
