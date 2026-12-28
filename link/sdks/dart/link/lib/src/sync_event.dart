import 'sync_mode.dart';
import 'sync_checkpoint.dart';

/// Initial pages are ordered upserts. A replace starts from an empty result.
/// A live change has no mode or checkpoint.
final class SyncEvent {
  const SyncEvent({
    required this.rows,
    this.mode,
    this.checkpoint,
    this.changeType,
    this.firstPage = false,
  });

  final List<Map<String, dynamic>> rows;
  final SyncMode? mode;
  final bool firstPage;
  final String? changeType;

  /// Present only on the final ready page, including an empty result.
  final SyncCheckpoint? checkpoint;
}
