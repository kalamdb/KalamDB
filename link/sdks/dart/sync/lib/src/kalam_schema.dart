import 'package:drift/drift.dart' show GeneratedDatabase;
import 'package:kalam_link/kalam_link.dart';

import 'actions/kalam_action_definition.dart';
import 'actions/kalam_outbox_policy.dart';
import 'flutter/kalam_database_factory.dart';
import 'kalam.dart';
import 'models/kalam_catch_up_result.dart';
import 'sync/kalam_event_consumer.dart';
import 'tables/kalam_table_spec.dart';
import 'transport/kalam_sync_transport.dart';

/// Generated as `kalamSchema` by the Kalam CLI. Install the entire command
/// registry before opening the outbox, including on a cold offline restart.
final class KalamSchema {
  KalamSchema(
    Iterable<KalamActionDefinition<dynamic>> definitions, {
    this.outboxPolicy = const KalamOutboxPolicy(),
  }) : actions = List.unmodifiable(definitions);

  final KalamOutboxPolicy outboxPolicy;

  /// Also pass these to a custom background worker that flushes this outbox.
  final List<KalamActionDefinition<dynamic>> actions;

  /// Compose generated repository commands and independent actions before a
  /// worker opens. Rebuild this schema with the current account on every start.
  KalamSchema withActions(
    Iterable<KalamActionDefinition<dynamic>> extra, {
    KalamOutboxPolicy? outboxPolicy,
  }) => KalamSchema([
    ...actions,
    ...extra,
  ], outboxPolicy: outboxPolicy ?? this.outboxPolicy);

  /// Same session as [Kalam.open], with generated commands plus optional
  /// application workflows. Tables remain opt-in to avoid unbounded downloads.
  Future<Kalam> open({
    required String url,
    required String subject,
    required AuthProvider authProvider,
    String namespace = 'default',
    Iterable<KalamTableSpec<dynamic>> syncTables = const [],
    Iterable<KalamActionDefinition<dynamic>> actionDefinitions = const [],
    KalamDatabaseFactory databaseFactory = const KalamFlutterDatabaseFactory(),
    KalamTransportFactory? transportFactory,
    Duration? keepaliveInterval,
    GeneratedDatabase? database,
    KalamDatabaseConstructor? databaseConstructor,
    KalamExecutorOpener? openExecutor,
  }) => Kalam.open(
    url: url,
    subject: subject,
    authProvider: authProvider,
    namespace: namespace,
    syncTables: syncTables,
    actionDefinitions: [...actions, ...actionDefinitions],
    outboxPolicy: outboxPolicy,
    databaseFactory: databaseFactory,
    transportFactory: transportFactory,
    keepaliveInterval: keepaliveInterval,
    database: database,
    databaseConstructor: databaseConstructor,
    openExecutor: openExecutor,
  );

  /// Run a bounded background pass with the same generated registry.
  /// Only one worker should flush a given account's outbox at a time.
  Future<KalamCatchUpResult> catchUp({
    required String url,
    required String subject,
    required AuthProvider authProvider,
    String namespace = 'default',
    required Iterable<KalamEventConsumer> consumers,
    Iterable<KalamActionDefinition<dynamic>> actionDefinitions = const [],
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    bool flushOutbox = false,
    KalamCatchUpMode mode = KalamCatchUpMode.replay,
    KalamDatabaseFactory databaseFactory = const KalamFlutterDatabaseFactory(),
    Duration? keepaliveInterval,
    KalamSyncTransport? transport,
    KalamTransportFactory? transportFactory,
    GeneratedDatabase? database,
  }) => Kalam.catchUp(
    url: url,
    subject: subject,
    authProvider: authProvider,
    namespace: namespace,
    consumers: consumers,
    actionDefinitions: [...actions, ...actionDefinitions],
    outboxPolicy: outboxPolicy,
    rowLimit: rowLimit,
    timeout: timeout,
    flushOutbox: flushOutbox,
    mode: mode,
    databaseFactory: databaseFactory,
    keepaliveInterval: keepaliveInterval,
    transport: transport,
    transportFactory: transportFactory,
    database: database,
  );
}
