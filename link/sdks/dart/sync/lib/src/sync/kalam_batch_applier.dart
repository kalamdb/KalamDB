import '../store/kalam_sync_store.dart';
import '../transport/kalam_remote_batch.dart';
import 'kalam_consume_context.dart';
import 'kalam_event_consumer.dart';

/// Applies one delivery for both live sessions and bounded background passes.
///
/// The projector must use the same SQLite database as [store]. An interrupted
/// transaction then rolls back rows and cursor together. External side effects
/// belong in the durable outbox, not in the projector.
Future<int> applyKalamBatch({
  required String accountKey,
  required KalamSyncStore store,
  required KalamEventConsumer consumer,
  required KalamConsumeContext context,
  required KalamRemoteBatch batch,
  bool Function(int applied)? shouldAcknowledge,
}) async {
  final result = batch.result;
  if (result != null) {
    final count = await result.stage.apply(result.page, context);
    if (shouldAcknowledge?.call(count) ?? true) await batch.acknowledge();
    return count;
  }
  var changes = batch.changes;
  final checkpoint = batch.checkpoint;
  if (changes.isEmpty) {
    // An initial-snapshot marker is not a replay watermark. Advancing past it
    // can discard changes that the server has not delivered yet.
    if (checkpoint != null) {
      if (!batch.replayComplete || checkpoint.versionDomain == null) {
        throw StateError(
          'An empty sync delivery cannot advance its checkpoint',
        );
      }
      await store.applyAndCheckpoint(
        accountKey: accountKey,
        subscriptionId: consumer.id,
        seq: checkpoint,
        apply: () => null,
      );
    }
    if (shouldAcknowledge?.call(0) ?? true) await batch.acknowledge();
    return 0;
  }
  if (checkpoint == null) {
    throw StateError('Sync batch has changes but no checkpoint');
  }

  // The normal transport is already ordered. Allocate a second list only for
  // a custom transport that actually requires sorting.
  for (var i = 1; i < changes.length; i++) {
    if (changes[i - 1].seq > changes[i].seq) {
      changes = changes.toList(growable: false)
        ..sort((first, second) => first.seq.compareTo(second.seq));
      break;
    }
  }
  if (changes.last.seq != checkpoint) {
    throw StateError('Sync checkpoint must match the last delivered row');
  }

  var applied = 0;
  await store.applyAndCheckpointWithCurrent(
    accountKey: accountKey,
    subscriptionId: consumer.id,
    seq: checkpoint,
    syncToken: batch.syncToken,
    apply: (committed) async {
      var appliedThrough = committed?.seq;
      for (final change in changes) {
        if (appliedThrough != null && change.seq <= appliedThrough) continue;
        await consumer.handle(change, context);
        appliedThrough = change.seq;
        applied++;
      }
      if (applied > 0) await consumer.onBatch?.call(context);
      return null;
    },
  );

  // Cancellation must not acknowledge a closed/replaced subscription. The
  // durable cursor above is sufficient for the next session to resume.
  if (shouldAcknowledge?.call(applied) ?? true) await batch.acknowledge();
  return applied;
}
