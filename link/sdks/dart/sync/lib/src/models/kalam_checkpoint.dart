import 'package:kalam_link/kalam_link.dart';

/// Last server sequence durably committed for one subscription.
final class KalamCheckpoint {
  const KalamCheckpoint({
    required this.accountKey,
    required this.subscriptionId,
    required this.seq,
    this.result,
    required this.updatedAt,
  });

  final String accountKey;
  final String subscriptionId;
  final VersionId seq;

  /// Receipt for the completed SQL result. Live writes advance only [seq].
  final SyncCheckpoint? result;
  final DateTime updatedAt;
}
