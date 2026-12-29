/// Choose when an operation runs. Only queued modes create durable receipts.
enum KalamActionMode {
  /// Submit the remote handler through the outbox, without a required local step.
  queued,

  /// Run in a Drift transaction. No serialization or network work.
  localOnly,

  /// Run the matching local method in the same transaction as inserting the remote request.
  localThenRemote,

  /// Invoke immediately, returning the handler result or transport failure.
  remoteOnly,
}

/// Marks one typed module operation.
final class KalamAction {
  const KalamAction({
    this.name = '',
    this.version = 1,
    this.mode = KalamActionMode.queued,
    this.independent = false,
  });

  const KalamAction.local({required this.name, this.version = 1})
    : independent = false,
      mode = KalamActionMode.localOnly;
  const KalamAction.localFirst({required this.name, this.version = 1})
    : independent = false,
      mode = KalamActionMode.localThenRemote;
  const KalamAction.remote({required this.name, this.version = 1})
    : independent = false,
      mode = KalamActionMode.remoteOnly;

  final String name;
  final int version;
  final KalamActionMode mode;

  /// This action can run in any order, even concurrently with the same key.
  /// Use only for independent, idempotent operations such as monotonic receipts.
  final bool independent;
}
