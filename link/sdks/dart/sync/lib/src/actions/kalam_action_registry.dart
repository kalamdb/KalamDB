import 'package:drift/drift.dart' show GeneratedDatabase;

import '../models/kalam_action_record.dart';
import 'kalam_action_definition.dart';

/// Immutable lookup of the app's registered action definitions.
final class KalamActionRegistry {
  KalamActionRegistry(Iterable<KalamActionDefinition<Object?>> actions)
    : _actions = _index(actions);

  factory KalamActionRegistry.of(
    Iterable<KalamActionDefinition<dynamic>> actions,
  ) {
    return KalamActionRegistry(actions.cast<KalamActionDefinition<Object?>>());
  }

  final Map<String, KalamActionDefinition<Object?>> _actions;

  /// Reject a handler bound to another connection before any command can run.
  void checkDatabase(GeneratedDatabase database) {
    for (final action in _actions.values) {
      if (action.database != null && !identical(action.database, database)) {
        throw ArgumentError(
          'Action ${action.key} uses another outbox database.',
        );
      }
    }
  }

  late final Set<String> independentKeys = Set.unmodifiable(
    _actions.values
        .where((action) => action.independent)
        .map((action) => action.key),
  );

  /// Null means no ordering constraint. Unkeyed FIFO actions share ''.
  String? orderingGroup(KalamActionRecord row) =>
      independentKeys.contains(row.actionKey) ? null : row.orderingKey ?? '';

  bool contains(String key) => _actions.containsKey(key);

  KalamActionDefinition<Object?> operator [](String key) {
    final action = _actions[key];
    if (action == null) {
      throw StateError('No Kalam action is registered for "$key".');
    }
    return action;
  }

  static Map<String, KalamActionDefinition<Object?>> _index(
    Iterable<KalamActionDefinition<Object?>> actions,
  ) {
    final result = <String, KalamActionDefinition<Object?>>{};
    for (final action in actions) {
      if (result.containsKey(action.key)) {
        throw ArgumentError.value(
          action.key,
          'actions',
          'Duplicate action key',
        );
      }
      result[action.key] = action;
    }
    return Map.unmodifiable(result);
  }
}
