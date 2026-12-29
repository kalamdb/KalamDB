import 'dart:async';
import 'dart:convert';

import '../store/kalam_sync_store.dart';

/// Local columns live beside server rows. No subscription, DML or outbox
/// definition can be derived from this binding. Keys are local to one account.
final class KalamLocalRows<T> {
  KalamLocalRows({
    required KalamSyncStore store,
    required String accountKey,
    required String name,
    required bool persist,
    required Map<String, Object?> Function(T) encode,
    required T Function(Map<String, Object?>) decode,
  }) : _store = store,
       _account = accountKey,
       _table = 'local:$name',
       _encode = encode,
       _decode = decode,
       _memory = persist ? null : <String, T>{};

  final KalamSyncStore _store;
  final String _account;
  final String _table;
  final Map<String, Object?> Function(T) _encode;
  final T Function(Map<String, Object?>) _decode;
  final Map<String, T>? _memory;
  final _changes = StreamController<void>.broadcast();

  bool get persist => _memory == null;

  void _check() {
    if (_changes.isClosed) throw StateError('Local table is disposed.');
  }

  T _read(String json) => _decode(jsonDecode(json) as Map<String, Object?>);

  Future<T?> getById(String key) async {
    _check();
    final memory = _memory;
    if (memory != null) return memory[key];
    final json = await _store.readVisibleRow(
      accountKey: _account,
      tableId: _table,
      rowKey: key,
    );
    _check();
    return json == null ? null : _read(json);
  }

  Future<void> put(String key, T value) async {
    _check();
    final memory = _memory;
    if (memory != null) {
      memory[key] = value;
      _changes.add(null);
      return;
    }
    await _store.upsertCachedRow(
      accountKey: _account,
      tableId: _table,
      rowKey: key,
      valuesJson: jsonEncode(_encode(value)),
    );
  }

  Future<void> delete(String key) async {
    _check();
    final memory = _memory;
    if (memory != null) {
      memory.remove(key);
      _changes.add(null);
      return;
    }
    await _store.deleteCachedRow(
      accountKey: _account,
      tableId: _table,
      rowKey: key,
    );
  }

  Future<void> clear() async {
    _check();
    final memory = _memory;
    if (memory != null) {
      memory.clear();
      _changes.add(null);
      return;
    }
    await _store.deleteCachedRows(accountKey: _account, tableId: _table);
  }

  /// Emits the current value, then changes. A missing key emits null.
  Stream<T?> watchById(String key) {
    _check();
    final memory = _memory;
    return Stream<T?>.multi((listener) {
      _check();
      final persisted = memory == null
          ? _store
                .watchCachedRow(
                  accountKey: _account,
                  tableId: _table,
                  rowKey: key,
                )
                .map<T?>((json) => json == null ? null : _read(json))
                .listen(
                  listener.add,
                  onError: listener.addError,
                  onDone: listener.close,
                )
          : null;
      final subscription = _changes.stream.listen(
        (_) => listener.add(memory![key]),
        onDone: listener.close,
      );
      listener.onCancel = () async {
        await subscription.cancel();
        await persisted?.cancel();
      };
      if (memory != null) listener.add(memory[key]);
    }).distinct();
  }

  /// Called by the owning session. Persisted values remain until deleted.
  void dispose() {
    _memory?.clear();
    unawaited(_changes.close());
  }
}
