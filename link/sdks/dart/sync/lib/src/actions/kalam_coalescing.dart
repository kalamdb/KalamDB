/// Opt in to revising an action before its first delivery attempt.
///
/// [key] identifies a logical target within the account, operation, version
/// and ordering lane. Keep any wire idempotency ID from the first payload.
/// The returned receipt identifies the surviving action. A proposed new
/// ID consumed by a merge is unused. Do not enqueue it again on reconnect.
final class KalamCoalescing<T> {
  const KalamCoalescing({
    required String this.key,
    required T Function(T queued, T incoming) merge,
  }) : _merge = merge,
       requireExisting = false;

  /// Enroll this ID for explicit revision. Distinct sends never merge.
  const KalamCoalescing.editable()
    : key = null,
      _merge = null,
      requireExisting = false;

  /// Revise the enrolled action by its original ID, or fail atomically
  /// if the worker already claimed it. Never inserts another action.
  const KalamCoalescing.revise(T Function(T queued, T incoming) merge)
    : key = null,
      _merge = merge,
      requireExisting = true;

  final String? key;
  final T Function(T queued, T incoming)? _merge;
  final bool requireExisting;

  Object? combine(Object? queued, Object? incoming) =>
      _merge!(queued as T, incoming as T);
}
