import 'dart:async';

import 'package:kalam_link/kalam_link.dart';

import '../sync/kalam_result_stage.dart';
import 'kalam_remote_change.dart';

/// One server delivery that is acknowledged only after durable local apply.
final class KalamRemoteBatch {
  KalamRemoteBatch({
    required this.changes,
    required this.checkpoint,
    required Future<void> Function() acknowledge,
    this.snapshotComplete = false,
    this.result,
    this.syncToken,
    this.replayComplete = false,
  }) : _acknowledge = acknowledge;

  final List<KalamRemoteChange> changes;
  final VersionId? checkpoint;

  /// Identity of the ready result that owns a subsequent live delivery.
  final String? syncToken;
  final ({SyncEvent page, KalamResultStage stage})? result;

  /// True after the server has delivered the final initial snapshot batch.
  final bool snapshotComplete;

  /// True only for a server-confirmed bounded event-replay end marker.
  final bool replayComplete;
  final Future<void> Function() _acknowledge;
  Future<void>? _acknowledgement;

  /// Advances transport resume progress. Calls are idempotent.
  Future<void> acknowledge() =>
      _acknowledgement ??= Future<void>.sync(_acknowledge);
}
