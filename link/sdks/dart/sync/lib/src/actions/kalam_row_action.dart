import 'dart:convert';
import '../models/kalam_action_status.dart';
import 'package:drift/drift.dart';
import '../kalam.dart';
import '../annotations/kalam_action.dart';
import 'kalam_action_codec.dart';
import 'kalam_action_definition.dart';
import 'kalam_action_runner.dart';

/// An idempotent operation on one row occurrence. Only the immutable reference
/// is serialized. Closures and credentials are supplied by the current session.
final class KalamRowAction<R extends Object, P extends Object> {
  const KalamRowAction({
    required this.resolve,
    required this.keyOf,
    this.local,
    this.undo,
    this.when,
    this.remoteWhen,
    this.confirmed,
  });
  final Future<R?> Function(P) resolve;
  final String Function(R) keyOf;
  final Future<void> Function(R)? local, undo;
  final bool Function(R)? when, remoteWhen, confirmed;

  KalamBoundAction<R, P> bind(
    GeneratedDatabase db,
    KalamActionRunner? Function()? outbox,
    String name,
    KalamActionMode mode,
    int version,
    KalamActionCodec<P> codec,
  ) {
    if ((mode == KalamActionMode.localOnly ||
            mode == KalamActionMode.localThenRemote ||
            remoteWhen != null) &&
        local == null) {
      throw ArgumentError('Row action $name needs a local handler');
    }
    return KalamBoundAction._(db, outbox, this, name, mode, version, codec);
  }
}

/// Generated handles execute the same definition for one or many references.
final class KalamBoundAction<R extends Object, P extends Object> {
  const KalamBoundAction._(
    this._db,
    this._outbox,
    this._action,
    this.key,
    this.mode,
    this._version,
    this._codec,
  );
  final GeneratedDatabase _db;
  final KalamActionRunner? Function()? _outbox;
  final KalamRowAction<R, P> _action;
  final String key;
  final KalamActionMode mode;
  final int _version;
  final KalamActionCodec<P> _codec;

  /// A null status means no durable request for this row reference.
  Stream<KalamActionStatus?> watchStatus(P ref) {
    final runner = _outbox?.call();
    if (runner == null) {
      return Stream.value(null);
    }
    if (!identical(runner.store.database, _db)) {
      throw StateError('Different outbox database');
    }
    return runner.store.watchActionStatus(
      accountKey: runner.accountKey,
      actionKey: key,
      version: _version,
      payloadJson: jsonEncode(_codec.encode(ref)),
    );
  }

  Future<void> call(P ref, {DateTime? notBefore, String? actionId}) =>
      _run([ref], notBefore, actionId);

  Future<void> many(Iterable<P> refs, {DateTime? notBefore}) =>
      _run(refs, notBefore, null);

  Future<void> _run(Iterable<P> refs, DateTime? notBefore, String? actionId) {
    if (mode == KalamActionMode.localOnly &&
        (notBefore != null || actionId != null)) {
      throw ArgumentError(
        'A local-only action has no delivery time or receipt.',
      );
    }
    if (mode == KalamActionMode.remoteOnly) {
      throw StateError('Use a direct remote method');
    }
    return _db.transaction(() async {
      for (final ref in refs) {
        final row = await _action.resolve(ref);
        if (row != null) {
          await apply(row, ref, notBefore: notBefore, actionId: actionId);
        }
      }
    });
  }

  /// For a selection already protected by a Drift transaction.
  Future<void> apply(
    R row,
    P ref, {
    DateTime? notBefore,
    String? actionId,
  }) async {
    if (!(_action.when?.call(row) ?? true)) return;
    if (mode == KalamActionMode.localOnly ||
        !(_action.remoteWhen?.call(row) ?? true)) {
      await _action.local!(row);
      return;
    }
    final runner = _outbox?.call();
    if (runner == null || !identical(runner.store.database, _db)) {
      throw StateError('Row action needs the active database outbox');
    }
    if (runner.registry[key].version != _version) {
      throw StateError('Mismatched row action version for $key.');
    }
    await runner.enqueue(
      actionKey: key,
      actionId: actionId ?? Kalam.id(),
      notBefore: notBefore,
      payload: ref,
      orderingKey: _action.keyOf(row),
    );
  }

  KalamActionDefinition<P> remote(
    Future<void> Function(P) send, {
    required void Function() check,
  }) => remoteWithContext((_, ref) => send(ref), check: check);

  /// Replay with the stable outbox ID and durable step receipts.
  KalamActionDefinition<P> remoteWithContext(
    KalamActionExecutor<P> send, {
    required void Function() check,
  }) {
    Future<void> guarded(P ref, Future<void> Function(R) apply) async {
      check();
      final row = await _action.resolve(ref);
      check();
      if (row == null ||
          (_action.confirmed?.call(row) ?? false) ||
          !(_action.remoteWhen?.call(row) ?? true)) {
        return;
      }
      await apply(row);
      check();
    }

    return KalamActionDefinition<P>(
      key: key,
      version: _version,
      codec: _codec,
      database: _db,
      applyLocal: mode == KalamActionMode.localThenRemote
          ? (ref) => guarded(ref, _action.local!)
          : null,
      execute: (context, ref) => guarded(ref, (_) => send(context, ref)),
      rollback: mode != KalamActionMode.localThenRemote || _action.undo == null
          ? null
          : (ref) => guarded(ref, _action.undo!),
    );
  }
}
