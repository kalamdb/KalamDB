import 'dart:async';
import 'dart:convert';

import 'package:crypto/crypto.dart';
import 'package:kalam_link/kalam_link.dart';

import '../models/kalam_sync_mode.dart';
import '../store/kalam_sync_store.dart';
import '../sync/kalam_event_consumer.dart';
import '../sync/kalam_sync_coordinator.dart';
import 'kalam_table_binding.dart';
import 'kalam_table_spec.dart';

/// A read-only server result with a separate local cache and resume token.
/// Send mutations through the source table. Membership changes on delivery.
final class KalamProjection<T> {
  KalamProjection._(this._binding, this._sync, this._consumer);

  factory KalamProjection({
    required KalamTableSpec<T> source,
    required KalamPredicate predicate,
    required KalamSyncCoordinator sync,
    required KalamSyncStore store,
    required String accountKey,
  }) {
    final params = <Object?>[];
    final sql = '${source.liveSql} WHERE ${predicate.render(params)}';
    // Hash a typed identity, never expose bound values in the subscription ID.
    final identity = jsonEncode([
      source.subscriptionId,
      sql,
      for (final value in params)
        switch (value) {
          DateTime date => ['timestamp', date.toUtc().toIso8601String()],
          BigInt integer => ['bigint', integer.toString()],
          _ => ['value', value],
        },
    ]);
    final key = 'projection_${sha256.convert(utf8.encode(identity))}';
    final local = KalamTableSpec<T>(
      tableId: key,
      mode: KalamSyncMode.replicaOnly,
      keyColumn: source.keyColumn,
      keyOf: source.keyOf,
      encode: source.encode,
      decode: source.decode,
    );
    final binding = KalamTableBinding<T>(
      spec: local,
      store: store,
      accountKey: accountKey,
    );
    return KalamProjection._(
      binding,
      sync,
      binding.consumer(sql: sql, params: List.unmodifiable(params)),
    );
  }

  final KalamTableBinding<T> _binding;
  final KalamSyncCoordinator _sync;
  final KalamEventConsumer _consumer;

  String get subscriptionId => _consumer.id;

  Future<void> clearCache() =>
      _sync.clearCache(tableId: subscriptionId, subscriptionId: subscriptionId);

  /// Read the last committed result, even without a connection.
  Stream<List<T>> watch() => _binding.watch();

  /// Attach on listen and release on cancellation. Equal predicates share
  /// transport within the same account session.
  Stream<List<T>> watchLive() => _sync.watchShared(_consumer, watch());

  /// Sort and limit only the displayed rows. All matching rows are cached.
  Stream<List<T>> watchPage({
    required Comparator<T> compare,
    required int limit,
    int offset = 0,
  }) {
    if (limit <= 0 || offset < 0) throw ArgumentError('Invalid page bounds');
    return watchLive().map(
      (rows) => (rows.toList()..sort(compare))
          .skip(offset)
          .take(limit)
          .toList(growable: false),
    );
  }
}
