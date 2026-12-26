/// Stage reporting a sync failure. Safe to log without SQL, rows or IDs.
enum KalamSyncErrorSource {
  connection,
  subscription,

  /// Applying or acknowledging a received batch.
  delivery,

  /// Flushing the queue itself. Individual rejected actions count separately.
  outbox,
}
