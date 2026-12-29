import 'dart:async';

import 'package:drift/drift.dart';
import 'package:kalam_link/kalam_link.dart' show KalamCellValue, VersionId;

import '../models/kalam_change.dart';
import '../sync/kalam_event_consumer.dart';
import '../tables/kalam_table_spec.dart';
import '../transport/kalam_remote_change.dart';

/// A source-owned projection on the same Drift connection as the checkpoint.
/// Replacement marks survivors while the SDK replays staged snapshot pages.
KalamEventConsumer kalamDriftFeed<T>({
  required KalamTableSpec<T> spec,
  String? sql,
  List<Object?>? params,
  required Future<T?> Function(String) lookup,
  required Future<void> Function(T, VersionId) put,
  required Future<void> Function(String, VersionId) remove,
  required Future<void> Function() begin,
  required Future<void> Function() finish,
  required List<String> dates,
  void Function()? check,
  Future<void> Function()? changed,
}) {
  Future<void> guarded(Future<void> Function() body) async {
    check?.call();
    await body();
    check?.call();
  }

  Future<void> accept(KalamRemoteChange event) async {
    final key = event.row[spec.keyColumn] ?? event.oldRow?[spec.keyColumn];
    if (key == null || key.toString().isEmpty) {
      throw FormatException('Missing ${spec.keyColumn}');
    }
    if (event.kind == KalamChangeKind.delete || event.row['_deleted'] == true) {
      await remove(key.toString(), event.seq);
    } else {
      final prior = event.isPartialUpdate ? await lookup(key.toString()) : null;
      final values = <String, Object?>{
        if (event.isPartialUpdate) ...?event.oldRow,
        if (prior != null) ...spec.encode(prior),
        ...event.row,
      };
      for (final field in dates) {
        if (values[field] != null) {
          values[field] =
              KalamCellValue.from(values[field]).asDate()?.toUtc() ??
              (throw FormatException('Invalid timestamp in $field'));
        }
      }
      final row = spec.decode(values);
      if (spec.keyOf(row) != key.toString()) {
        throw const FormatException('Mismatched row key');
      }
      await put(row, event.seq);
    }
    if (!event.initial) await changed?.call();
  }

  return KalamEventConsumer(
    id: spec.subscriptionId,
    sql: sql ?? spec.liveSql,
    params: params,
    apply: (event) => guarded(() => accept(event)),
    onReplace: () => guarded(begin),
    onReplaced: () => guarded(() async {
      await finish();
      await changed?.call();
    }),
  );
}

/// A keyset window. The oldest displayed key stays fixed while new rows arrive.
/// Each expansion reads at most one additional page. Listening reads the
/// visible range, so editing or deleting a row never leaves stale copies.
final class KalamWindow<R, K extends Object> {
  KalamWindow({
    required this.page,
    required this.watchThrough,
    required this.keyOf,
    this.pageSize = 30,
    this.fetchOlder,
  }) {
    if (pageSize < 1) throw ArgumentError.value(pageSize, 'pageSize');
  }

  final Future<List<R>> Function(K? before, int limit) page;
  final Stream<List<R>> Function(K? through) watchThrough;
  final K Function(R row) keyOf;
  final int pageSize;
  final _changes = StreamController<List<R>>();
  StreamSubscription<List<R>>? _live;
  Future<void>? _loading;
  K? _boundary;
  bool _closed = false;
  final Future<bool> Function(int)? fetchOlder;
  bool _cached = true;
  bool _exhausted = false;
  bool _fetchFailed = false;
  bool get fetchFailed => _fetchFailed;
  bool get hasMore => _cached || fetchOlder != null && !_exhausted;
  Stream<List<R>> get changes => _changes.stream;

  Future<void> loadMore() => _load(false);
  Future<void> refresh() => _load(true);
  Future<void> _load(bool reset) {
    if (_closed || !reset && !hasMore) return Future.value();
    return _loading ??= _expand(reset).whenComplete(() => _loading = null);
  }

  Future<void> _expand(bool reset) async {
    try {
      _fetchFailed = false;
      final before = reset ? null : _boundary;
      var rows = await page(before, pageSize + 1);
      if (_closed) return;
      if (rows.isEmpty && !reset && fetchOlder != null && !_exhausted) {
        try {
          _exhausted = !(await fetchOlder!(pageSize));
        } catch (_) {
          _fetchFailed = true;
          rethrow;
        }
        if (_closed) return;
        rows = await page(before, pageSize + 1);
      }
      if (_closed) return;
      _cached = rows.length > pageSize;
      if (rows.isEmpty && !reset && before != null) {
        // Older rows disappeared while the window was open.
        final current = await watchThrough(_boundary).first;
        if (!_closed) _changes.add(current);
        return;
      }
      _boundary = rows.isEmpty
          ? null
          : keyOf(rows[_cached ? pageSize - 1 : rows.length - 1]);
      await _live?.cancel();
      if (_closed) return;
      final emptyStart = _boundary == null;
      _live = watchThrough(_boundary).listen((items) {
        if (_closed) return;
        if (emptyStart) {
          _cached = items.length > pageSize;
          final visible = _cached ? items.sublist(0, pageSize) : items;
          _boundary = visible.isEmpty ? null : keyOf(visible.last);
          _changes.add(visible);
        } else {
          _changes.add(items);
        }
      }, onError: _changes.addError);
    } catch (e, st) {
      if (!_closed) _changes.addError(e, st);
    }
  }

  Future<void> close() async {
    _closed = true;
    await _live?.cancel();
    unawaited(_changes.close());
  }
}

/// Run a stable selection with bounded reads under one local transaction.
/// A crash before commit rolls the full operation back, including enqueues.
Future<void> kalamForEachPage<R, K extends Object>(
  GeneratedDatabase db, {
  required Future<List<R>> Function(K? before, int limit) page,
  required K Function(R) keyOf,
  required Future<void> Function(R) apply,
  int pageSize = 100,
}) {
  if (pageSize < 1) throw ArgumentError.value(pageSize, 'pageSize');
  return db.transaction(() async {
    K? before;
    while (true) {
      final rows = await page(before, pageSize);
      for (final row in rows) {
        await apply(row);
      }
      if (rows.length < pageSize) return;
      final next = keyOf(rows.last);
      if (next == before) throw StateError('Page cursor did not advance');
      before = next;
    }
  });
}

/// A descending Drift query over an immutable, indexed, unique cursor.
/// The caller provides authorization and visibility predicates in [select].
final class KalamDriftQuery<T extends Table, R, K extends Comparable<dynamic>> {
  const KalamDriftQuery(
    this.select, {
    required this.cursor,
    required this.keyOf,
  });
  final SimpleSelectStatement<T, R> Function() select;
  final Expression<K> Function(T table) cursor;
  final K Function(R row) keyOf;

  SimpleSelectStatement<T, R> _ordered() =>
      select()..orderBy([(table) => OrderingTerm.desc(cursor(table))]);

  Future<List<R>> list({K? before, int limit = 30}) {
    if (limit < 1) throw ArgumentError.value(limit, 'limit');
    final q = _ordered()..limit(limit);
    if (before != null) q.where((t) => cursor(t).isSmallerThanValue(before));
    return q.get();
  }

  KalamWindow<R, K> watch({int pageSize = 30}) => KalamWindow(
    keyOf: keyOf,
    pageSize: pageSize,
    page: (before, limit) => list(before: before, limit: limit),
    watchThrough: (boundary) {
      final q = _ordered();
      if (boundary == null) {
        q.limit(pageSize + 1);
      } else {
        q.where((t) => cursor(t).isBiggerOrEqualValue(boundary));
      }
      return q.watch();
    },
  );

  Future<void> applyAll(
    GeneratedDatabase db,
    Future<void> Function(R) apply, {
    int pageSize = 100,
  }) => kalamForEachPage(
    db,
    page: (before, limit) => list(before: before, limit: limit),
    keyOf: keyOf,
    apply: apply,
    pageSize: pageSize,
  );
}
