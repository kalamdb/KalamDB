import 'package:drift/drift.dart';
import 'kalam_drift_repository.dart';
import 'kalam_history.dart';

typedef KalamPosition<K extends Object> = (int, K);

/// Keyset page over (immutable UTC microseconds, primary key). SQL joins stay
/// available via select(). No offset drift on coincident events or removals.
final class KalamTimeline<T extends Table, R, K extends Comparable<dynamic>> {
  const KalamTimeline(
    this.select, {
    required this.time,
    required this.id,
    required this.keyOf,
  });
  final SimpleSelectStatement<T, R> Function() select;
  final Expression<int> Function(T) time;
  final Expression<K> Function(T) id;
  final KalamPosition<K> Function(R) keyOf;

  SimpleSelectStatement<T, R> _query() => select()
    ..orderBy([
      (t) => OrderingTerm.desc(time(t)),
      (t) => OrderingTerm.desc(id(t)),
    ]);

  Future<List<R>> list({KalamPosition<K>? before, int limit = 30}) {
    if (limit < 1) throw ArgumentError.value(limit, 'limit');
    final q = _query()..limit(limit);
    if (before != null) {
      q.where(
        (t) =>
            time(t).isSmallerThanValue(before.$1) |
            (time(t).equals(before.$1) & id(t).isSmallerThanValue(before.$2)),
      );
    }
    return q.get();
  }

  KalamWindow<R, KalamPosition<K>> watch({
    int pageSize = 30,
    KalamHistory<K> Function()? history,
  }) {
    KalamHistory<K>? reader;
    return KalamWindow(
      fetchOlder: history == null
          ? null
          : (limit) async {
              final source = reader ??= history();
              try {
                await source.loadOlder(limit: limit);
              } catch (_) {
                // Keep the boundary on transport failure. Replace a closed session.
                try {
                  source.check();
                } catch (_) {
                  reader = null;
                }
                rethrow;
              }
              return source.hasMore;
            },
      keyOf: keyOf,
      pageSize: pageSize,
      page: (before, limit) => list(before: before, limit: limit),
      watchThrough: (boundary) {
        final q = _query();
        if (boundary == null) {
          q.limit(pageSize + 1);
        } else {
          q.where(
            (t) =>
                time(t).isBiggerThanValue(boundary.$1) |
                (time(t).equals(boundary.$1) &
                    id(t).isBiggerOrEqualValue(boundary.$2)),
          );
        }
        return q.watch();
      },
    );
  }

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
