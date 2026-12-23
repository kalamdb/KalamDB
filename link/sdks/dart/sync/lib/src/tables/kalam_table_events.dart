import 'package:kalam_link/kalam_link.dart';
import '../kalam.dart';
import '../models/kalam_checkpoint.dart';
import '../transport/kalam_remote_change.dart';
import '../transport/kalam_link_transport.dart';
import 'kalam_table_spec.dart';

/// An independent event reader. Never moves the replica's own checkpoint.
/// Changes contain wire patches so intermediate events are never filled in
/// using a newer local row. The consumer can inspect kind, seq and oldRow.
final class KalamTableEvents<R> {
  const KalamTableEvents(this.session, this.spec);
  final Kalam session;
  final KalamTableSpec<R> spec;

  /// Open a bounded event snapshot to establish replay coverage. A result
  /// sync receipt alone does not establish complete-event history.
  /// Empty tables have no row version to resume from.
  Future<KalamCheckpoint?> checkpoint() async {
    final client = await session.client;
    VersionId? through;
    await for (final delivery in client.liveEventsWithAck(
      spec.liveSql,
      subscriptionId: 'checkpoint_${Kalam.id()}',
      lastRows: 1,
    )) {
      session.checkOpen();
      final batch = KalamLinkTransport.decodeDelivery(delivery);
      through = batch.checkpoint ?? through;
      await batch.acknowledge();
      if (batch.snapshotComplete) {
        if (through == null) return null;
        return KalamCheckpoint(
          accountKey: session.identity.accountKey,
          subscriptionId: spec.subscriptionId,
          seq: through,
          updatedAt: DateTime.now().toUtc(),
        );
      }
    }
    throw StateError('No initial event snapshot');
  }

  Stream<KalamRemoteChange> changesSince(KalamCheckpoint after) =>
      _events(after, follow: false);
  Stream<KalamRemoteChange> watchChanges({KalamCheckpoint? since}) =>
      _events(since, follow: true);

  Stream<KalamRemoteChange> _events(
    KalamCheckpoint? after, {
    required bool follow,
  }) async* {
    session.checkOpen();
    VersionId? from;
    if (after != null) {
      if (after.accountKey != session.identity.accountKey ||
          after.subscriptionId != spec.subscriptionId) {
        throw ArgumentError('Checkpoint belongs to a different subscription');
      }
      final history = after.seq.versionDomain;
      if (history == null || history.isEmpty) {
        throw StateError('Missing replay history identity');
      }
      from = VersionId(after.seq.value, versionDomain: history);
    }
    final stream = session.transport.subscribe(
      sql: spec.liveSql,
      subscriptionId: 'events_${Kalam.id()}',
      from: from,
      batchSize: 500,
    );
    try {
      await for (final batch in stream) {
        session.checkOpen();
        if (after != null &&
            (batch.snapshotComplete || batch.changes.any((e) => e.initial))) {
          throw StateError(
            'Replay unavailable: received a replacement snapshot',
          );
        }
        for (final change in batch.changes) {
          session.checkOpen();
          yield change;
        }
        await batch.acknowledge();
        if (!follow && batch.replayComplete) return;
      }
    } catch (error) {
      if (error.toString().contains('CURSOR_EXPIRED')) {
        throw const KalamSubscriptionException(
          'CURSOR_EXPIRED',
          'Complete change history is no longer retained',
        );
      }
      rethrow;
    }
    if (!follow) {
      throw StateError('Replay ended without a completion marker');
    }
  }
}
