import 'dart:convert';
import 'package:crypto/crypto.dart';
import 'package:kalam_link/kalam_link.dart' show KalamCellValue;

import '../models/kalam_change.dart';
import '../sync/kalam_consume_context.dart';
import '../sync/kalam_event_consumer.dart';
import '../transport/kalam_remote_change.dart';

typedef KalamReceive<T> =
    Future<void> Function(
      T row,
      KalamRemoteChange change,
      KalamConsumeContext context,
    );
typedef KalamRemove =
    Future<void> Function(Map<String, Object?> keys, KalamRemoteChange change);

/// A typed SQL row codec. A scoped source cannot create an unfiltered listener.
final class KalamSource<T> {
  const KalamSource({
    required this.id,
    required this.sql,
    required this.keys,
    required this.dates,
    required this.decode,
  });
  final String id, sql;
  final List<String> keys, dates;
  final T Function(Map<String, Object?> fields) decode;

  T read(KalamRemoteChange change) {
    return _decode(_fields(change));
  }

  T _decode(Map<String, Object?> values) {
    for (final column in dates) {
      if (values[column] != null) {
        values[column] =
            KalamCellValue.from(values[column]).asDate()?.toUtc() ??
            (throw FormatException('Invalid timestamp in $column'));
      }
    }
    return decode(values);
  }

  Map<String, Object?> _fields(KalamRemoteChange change) {
    final values = <String, Object?>{
      if (change.isPartialUpdate ||
          change.kind == KalamChangeKind.delete ||
          change.row['_deleted'] == true)
        ...?change.oldRow,
      ...change.row,
    };
    for (final key in keys) {
      if (values[key] == null || values[key].toString().trim().isEmpty) {
        throw FormatException('Missing $key');
      }
      if (change.isPartialUpdate &&
          change.oldRow?[key] != null &&
          change.oldRow?[key] != values[key]) {
        throw FormatException('Unexpected primary key change: $key');
      }
    }
    return values;
  }

  KalamEventConsumer _consumer({
    required void Function() check,
    required KalamReceive<T> receive,
    KalamRemove? remove,
    String? column,
    Object? value,
    String? epoch,
    Future<void> Function()? replace,
    Future<void> Function()? replaced,
    Future<void> Function(KalamConsumeContext context)? onBatch,
  }) {
    final scoped = column != null;
    final suffix = scoped
        ? sha256
              .convert(utf8.encode(jsonEncode([column, value, epoch])))
              .toString()
        : '';
    Future<void> guard(Future<void> Function() work) async {
      check();
      await work();
      check();
    }

    return KalamEventConsumer(
      id: scoped ? '$id:$suffix' : id,
      sql: scoped ? '$sql WHERE "$column" = \$1' : sql,
      params: scoped ? [value] : null,
      onReplace: replace == null ? null : () => guard(replace),
      onReplaced: replaced == null ? null : () => guard(replaced),
      onBatch: onBatch == null
          ? null
          : (context) => guard(() => onBatch(context)),
      onEvent: (change, context) => guard(() async {
        final fields = _fields(change);
        if (column != null && fields[column] != value) {
          throw StateError('Change outside subscription scope');
        }
        if (change.kind == KalamChangeKind.delete ||
            change.row['_deleted'] == true) {
          await remove?.call(fields, change);
        } else {
          await receive(_decode(fields), change, context);
        }
      }),
    );
  }
}

final class KalamStartupFeed<T> {
  const KalamStartupFeed(this.source);
  final KalamSource<T> source;
  KalamEventConsumer consumer({
    required void Function() check,
    required KalamReceive<T> receive,
    KalamRemove? remove,
    Future<void> Function()? replace,
    Future<void> Function()? replaced,
    Future<void> Function(KalamConsumeContext context)? onBatch,
  }) => source._consumer(
    check: check,
    receive: receive,
    remove: remove,
    replace: replace,
    replaced: replaced,
    onBatch: onBatch,
  );
}

final class KalamScopedFeed<T, K extends Object> {
  KalamScopedFeed(this.source, this.column) {
    if (!RegExp(r'^[a-zA-Z_][a-zA-Z0-9_]*$').hasMatch(column)) {
      throw ArgumentError('Invalid scope column');
    }
  }
  final KalamSource<T> source;
  final String column;

  /// Bind the scope in SQL and isolate replay by the access epoch.
  KalamEventConsumer forScope(
    K value, {
    required String epoch,
    required void Function() check,
    required KalamReceive<T> receive,
    KalamRemove? remove,
    Future<void> Function()? replace,
    Future<void> Function()? replaced,
    Future<void> Function(KalamConsumeContext context)? onBatch,
  }) {
    if (epoch.trim().isEmpty || value.toString().trim().isEmpty) {
      throw ArgumentError('Empty scope or epoch');
    }
    return source._consumer(
      check: check,
      receive: receive,
      remove: remove,
      column: column,
      value: value,
      epoch: epoch,
      replace: replace,
      replaced: replaced,
      onBatch: onBatch,
    );
  }
}
