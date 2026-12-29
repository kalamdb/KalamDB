import '../models/kalam_checkpoint.dart';
import '../store/kalam_sync_store.dart';
import '../transport/kalam_link_transport.dart';
import '../transport/kalam_remote_batch.dart';
import '../transport/kalam_sync_transport.dart';
import 'kalam_event_consumer.dart';
import 'kalam_result_stage.dart';

/// Projectors with a reset operation can reconcile deletes and permission
/// changes. Event consumers still require the complete history.
Stream<KalamRemoteBatch> openConsumerStream({
  required KalamSyncTransport transport,
  required KalamSyncStore store,
  required String accountKey,
  required KalamEventConsumer consumer,
  required KalamCheckpoint? checkpoint,
  required int? batchSize,
  bool snapshot = false,
  bool bounded = false,
}) {
  if (consumer.onReplace != null && transport is KalamLinkTransport) {
    final stage = KalamResultStage(store, accountKey, consumer, checkpoint);
    Stream<KalamRemoteBatch> result() async* {
      try {
        yield* transport.sync(stage, batchSize: batchSize, bounded: bounded);
      } finally {
        await stage.discard();
      }
    }

    return result();
  }
  return transport.subscribe(
    sql: consumer.sql,
    subscriptionId: consumer.id,
    from: snapshot ? null : checkpoint?.seq,
    batchSize: batchSize,
    params: consumer.params,
  );
}
