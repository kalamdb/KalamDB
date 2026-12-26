import 'package:drift/drift.dart';
import 'package:kalam_link/kalam_link.dart';

import '../models/kalam_account_identity.dart';
import '../store/kalam_sync_store.dart';
import '../transport/kalam_link_transport.dart';
import '../transport/kalam_sync_transport.dart';
import 'kalam_action_definition.dart';
import 'kalam_action_registry.dart';
import 'kalam_action_runner.dart';
import 'kalam_dml_action.dart';
import 'kalam_outbox_policy.dart';

KalamActionRunner createKalamRunner({
  required KalamAccountIdentity identity,
  required GeneratedDatabase database,
  required KalamSyncTransport transport,
  required Iterable<KalamActionDefinition<dynamic>> actionDefinitions,
  required KalamOutboxPolicy outboxPolicy,
  KalamClient? dmlClient,
}) {
  Future<KalamClient> Function()? resolveClient;
  if (dmlClient != null) {
    resolveClient = () async => dmlClient;
  } else if (transport is KalamLinkTransport) {
    resolveClient = transport.ensureClient;
  }
  final definitions = <KalamActionDefinition<dynamic>>[
    if (resolveClient != null) kalamDmlAction(resolveClient),
    ...actionDefinitions,
  ];
  final store = KalamSyncStore(database);
  return KalamActionRunner(
    policy: outboxPolicy,
    accountKey: identity.accountKey,
    store: store,
    registry: KalamActionRegistry.of(definitions),
    resolveClient: resolveClient,
  );
}
