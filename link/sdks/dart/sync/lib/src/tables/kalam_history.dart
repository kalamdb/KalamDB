import 'package:drift/drift.dart';
import 'package:kalam_link/kalam_link.dart';
import '../kalam.dart';
import '../transport/kalam_remote_change.dart';
import '../models/kalam_change.dart';
import 'kalam_timeline.dart';

/// Explicit, authorized page source. No database lock is held during I/O.
typedef KalamPageQuery =
    Future<QueryResponse> Function(String sql, List<Object?> params);

/// Separate from live replay. Old pages never advance a subscription checkpoint.
/// One handle belongs to a single account and query, for the lifetime of a view.
final class KalamHistory<K extends Comparable<dynamic>> {
  KalamHistory({
    this.before,
    required this.database,
    required this.check,
    required this.query,
    required this.table,
    required this.time,
    required this.key,
    required this.since,
    required this.apply,
    required this.keyOf,
    required this.reconcile,
  });

  factory KalamHistory.forSession({
    KalamPosition<K>? before,
    required Kalam session,
    required GeneratedDatabase database,
    required void Function() check,
    required String table,
    required String time,
    required String key,
    required DateTime since,
    required Future<void> Function(KalamRemoteChange) apply,
    required K Function(Object) keyOf,
    required Future<void> Function(KalamPosition<K>?, KalamPosition<K>?, Set<K>)
    reconcile,
  }) {
    if (!identical(database, session.store.database)) {
      throw StateError('Different history database');
    }
    return KalamHistory(
      before: before,
      database: database,
      check: () {
        session.checkOpen();
        check();
      },
      query: (sql, params) async {
        final client = await session.client;
        check();
        return client.query(sql, params: params);
      },
      table: table,
      time: time,
      key: key,
      since: since,
      apply: apply,
      keyOf: keyOf,
      reconcile: reconcile,
    );
  }

  final GeneratedDatabase database;
  final void Function() check;
  final KalamPageQuery query;
  final String table, time, key;
  final DateTime since;
  final Future<void> Function(KalamRemoteChange) apply;
  final K Function(Object) keyOf;
  final Future<void> Function(KalamPosition<K>?, KalamPosition<K>?, Set<K>)
  reconcile;

  /// Optional starting position for resuming an older range.
  final KalamPosition<K>? before;
  late KalamPosition<K>? _before = before;
  KalamPosition<K>? get position => _before;
  Future<int>? _loading;
  bool _more = true;
  bool get hasMore => _more;
  Future<int> loadOlder({int limit = 50}) {
    if (limit < 1 || limit > 500) {
      throw RangeError.range(limit, 1, 500, 'limit');
    }
    check();
    if (!_more) return Future.value(0);
    return _loading ??= _load(limit).whenComplete(() => _loading = null);
  }

  Future<int> _load(int limit) async {
    final stamp = quoteKalamIdent(time), pk = quoteKalamIdent(key);
    final before = _before;
    if (before != null && before.$1 >= since.microsecondsSinceEpoch) {
      throw ArgumentError('History starts before the recent window');
    }
    final date = before == null
        ? since.toUtc()
        : DateTime.fromMicrosecondsSinceEpoch(before.$1, isUtc: true);
    final predicate = before == null
        ? '$stamp < \$1'
        : '($stamp < \$1 OR ($stamp = \$2 AND $pk < \$3))';
    final iso = date.toIso8601String();
    final response = await query(
      'SELECT *, _version AS kalam_remote_version FROM ${quoteKalamTable(table)} WHERE $predicate ORDER BY $stamp DESC, $pk DESC LIMIT ${limit + 1}',
      [
        iso,
        if (before != null) ...[iso, before.$2],
      ],
    );
    check();
    if (!response.success || response.results.length != 1) {
      throw StateError('Could not fetch older rows');
    }
    final rows = response.results.single.rows;
    if (rows.length != response.results.single.rowCount ||
        rows.length > limit + 1) {
      throw const FormatException('Unexpected history page size');
    }
    final keys = <K>{};
    final changes = <KalamRemoteChange>[];
    KalamPosition<K>? next;
    for (final row in rows.take(limit)) {
      final version = row['kalam_remote_version']?.asVersionId();
      final raw = row[key]?.toJson();
      final timestamp = row[time]?.asDate()?.microsecondsSinceEpoch;
      if (version == null || raw == null || timestamp == null) {
        throw const FormatException('Incomplete history page');
      }
      final id = keyOf(raw);
      final previous = next ?? before;
      if (!keys.add(id) ||
          timestamp >= since.microsecondsSinceEpoch ||
          previous != null &&
              (timestamp > previous.$1 ||
                  timestamp == previous.$1 && id.compareTo(previous.$2) >= 0)) {
        throw const FormatException('Unordered history page');
      }
      next = (timestamp, id);
      changes.add(
        KalamRemoteChange(
          kind: KalamChangeKind.insert,
          initial: true,
          seq: version,
          row: {
            for (final field in row.entries)
              if (field.key != 'kalam_remote_version' &&
                  field.key != '_version')
                field.key: field.value.toJson(),
          },
        ),
      );
    }
    final more = rows.length > limit;
    await database.transaction(() async {
      check();
      for (final change in changes) {
        await apply(change);
      }
      await reconcile(before, more ? next : null, keys);
      check();
    });
    if (next != null) _before = next;
    _more = more;
    return changes.length;
  }
}
