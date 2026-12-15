import 'package:kalam_link/kalam_link.dart';

import 'kalam_remote_batch.dart';

enum KalamTransportConnection { disconnected, connected }

/// Small seam that keeps synchronization independent from the socket client.
abstract interface class KalamSyncTransport {
  Stream<KalamTransportConnection> get connectionStates;

  Stream<KalamRemoteBatch> subscribe({
    required String sql,
    required String subscriptionId,
    VersionId? from,
    int? batchSize,
    List<Object?>? params,
  });

  Future<void> ensureConnected();

  Future<void> pause();

  Future<void> resume();

  Future<void> dispose();
}

/// Optional OS hint sink. Native Link owns route comparison and recovery.
abstract interface class KalamNetworkAwareTransport {
  Future<void> notifyNetworkChange(List<String>? interfaces);
}
