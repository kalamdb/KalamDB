import 'dart:async';

import 'package:drift/drift.dart';
import 'package:kalam_link/kalam_link.dart';

import 'actions/kalam_action_definition.dart';
import 'actions/kalam_outbox_policy.dart';
import 'actions/kalam_action_runner.dart';
import 'actions/kalam_runner_factory.dart';
import 'actions/kalam_coalescing.dart';
import 'flutter/kalam_database_factory.dart';
import 'models/kalam_account_identity.dart';
import 'models/kalam_action_record.dart';
import 'models/kalam_catch_up_mode.dart';
import 'models/kalam_catch_up_result.dart';
import 'models/kalam_id.dart';
import 'models/kalam_optimistic_mutation.dart';
import 'models/kalam_sync_state.dart';
import 'store/kalam_sync_store.dart';
import 'sync/kalam_catch_up.dart';
import 'sync/kalam_event_consumer.dart';
import 'sync/kalam_sync_coordinator.dart';
import 'sync/kalam_sync_subscription.dart';
import 'tables/kalam_table_binding.dart';
import 'tables/kalam_local_rows.dart';
import 'tables/kalam_table_spec.dart';
import 'transport/kalam_link_transport.dart';
import 'transport/kalam_sync_transport.dart';

export 'models/kalam_catch_up_mode.dart';

typedef KalamTransportFactory = Future<KalamSyncTransport> Function();
typedef KalamDatabaseConstructor =
    GeneratedDatabase Function(QueryExecutor executor);
typedef KalamExecutorOpener =
    Future<QueryExecutor> Function(KalamAccountIdentity identity);

/// One account-scoped local-first KalamDB session.
final class Kalam {
  Kalam._({
    required this.identity,
    required this.database,
    required this.transport,
    required this.store,
    required this.actions,
    required this.sync,
    required bool ownsDatabase,
  }) : _ownsDatabase = ownsDatabase;

  final KalamAccountIdentity identity;
  final GeneratedDatabase database;
  final KalamSyncTransport transport;
  final KalamSyncStore store;
  final KalamActionRunner actions;
  KalamActionRunner get outbox => actions;
  final KalamSyncCoordinator sync;
  final bool _ownsDatabase;
  bool _disposed = false;

  /// Reject a retained repository after its owning account has closed.
  void checkOpen() {
    if (_disposed) throw StateError('Kalam is disposed.');
  }

  KalamSyncState get syncState => sync.state;
  Stream<KalamSyncState> get syncStates => sync.states;

  static Future<void> ensureInitialized() => KalamClient.init();

  /// Opens the account's local database without waiting for server data.
  ///
  /// [syncTables] keeps the selected SDK-owned tables current for the session,
  /// including while no UI is listening. Read them with watch() or getById().
  /// Omit it to keep the connection lazy until a listener or write needs it.
  static Future<Kalam> open({
    required String url,
    required String subject,
    AuthProvider authProvider = _anonymousAuth,
    String namespace = 'default',
    Iterable<KalamActionDefinition<dynamic>> actionDefinitions = const [],
    KalamOutboxPolicy outboxPolicy = const KalamOutboxPolicy(),
    Iterable<KalamTableSpec<dynamic>> syncTables = const [],
    KalamDatabaseFactory databaseFactory = const KalamFlutterDatabaseFactory(),
    KalamTransportFactory? transportFactory,
    Duration? keepaliveInterval,
    GeneratedDatabase? database,
    KalamDatabaseConstructor? databaseConstructor,
    KalamExecutorOpener? openExecutor,
  }) async {
    final tables = syncTables.toSet();
    final ids = <String>{};
    final caches = <String>{};
    for (final table in tables) {
      if (!ids.add(table.subscriptionId) || !caches.add(table.tableId)) {
        throw ArgumentError('Conflicting sync table: ${table.tableId}');
      }
    }
    if (transportFactory == null) await ensureInitialized();
    final identity = KalamAccountIdentity(
      serverUrl: url,
      subject: subject,
      namespace: namespace,
    );
    final opened = await resolveKalamDatabase(
      identity: identity,
      database: database,
      databaseConstructor: databaseConstructor,
      databaseFactory: databaseFactory,
      openExecutor: openExecutor,
    );
    Kalam? session;
    KalamSyncTransport? transport;
    try {
      transport = transportFactory != null
          ? await transportFactory()
          : KalamLinkTransport.deferred(
              url: url,
              authProvider: authProvider,
              keepaliveInterval: keepaliveInterval,
            );
      session = Kalam.fromComponents(
        identity: identity,
        database: opened.database,
        transport: transport,
        actionDefinitions: actionDefinitions,
        outboxPolicy: outboxPolicy,
        ownsDatabase: opened.owned,
      );
      for (final table in tables) {
        await session.sync.keepSynced(table.consumerFor(session));
      }
      return session;
    } catch (_) {
      if (session != null) {
        await session.dispose();
      } else {
        try {
          await transport?.dispose();
        } finally {
          if (opened.owned) await opened.database.close();
        }
      }
      rethrow;
    }
  }

  /// Bounded catch-up for headless isolates. A result projection publishes
  /// only on ready. If it exceeds [rowLimit], retry with a larger budget
  /// or use a foreground subscription. Event consumers use [mode].
  static Future<KalamCatchUpResult> catchUp({
    required String url,
    required String subject,
    AuthProvider authProvider = _anonymousAuth,
    String namespace = 'default',
    required Iterable<KalamEventConsumer> consumers,
    Iterable<KalamActionDefinition<dynamic>> actionDefinitions = const [],
    KalamOutboxPolicy outboxPolicy = const KalamOutboxPolicy(),
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    bool flushOutbox = false,
    KalamCatchUpMode mode = KalamCatchUpMode.replay,
    KalamDatabaseFactory databaseFactory = const KalamFlutterDatabaseFactory(),
    Duration? keepaliveInterval,
    KalamSyncTransport? transport,
    KalamTransportFactory? transportFactory,
    GeneratedDatabase? database,
  }) async {
    if (transport != null && transportFactory != null) {
      throw ArgumentError('Pass either a transport or a transport factory.');
    }
    final pendingConsumers = validateCatchUp(consumers, rowLimit, timeout);
    final budget = Stopwatch()..start();
    if (transport == null && transportFactory == null) {
      await ensureInitialized();
    }
    final identity = KalamAccountIdentity(
      serverUrl: url,
      subject: subject,
      namespace: namespace,
    );
    final ownedDatabase = database ?? await databaseFactory.open(identity);
    final ownsDatabase = database == null;
    final ownsTransport = transport == null;
    KalamSyncTransport? activeTransport;
    KalamActionRunner? actions;
    try {
      activeTransport =
          transport ??
          (transportFactory != null
              ? await transportFactory()
              : KalamLinkTransport.deferred(
                  url: url,
                  authProvider: authProvider,
                  keepaliveInterval: keepaliveInterval,
                ));
      actions = createKalamRunner(
        identity: identity,
        database: ownedDatabase,
        transport: activeTransport,
        actionDefinitions: actionDefinitions,
        outboxPolicy: outboxPolicy,
      );
      return await runKalamCatchUp(
        actions: actions,
        transport: activeTransport,
        pendingConsumers: pendingConsumers,
        rowLimit: rowLimit,
        timeout: timeout,
        budget: budget,
        mode: mode,
        flushOutbox: flushOutbox,
      );
    } finally {
      try {
        await actions?.dispose();
      } finally {
        try {
          if (ownsTransport) await activeTransport?.dispose();
        } finally {
          if (ownsDatabase) await ownedDatabase.close();
        }
      }
    }
  }

  /// Low-level constructor for tests and custom transports.
  ///
  /// Generic bidirectional DML is registered when [transport] is a
  /// [KalamLinkTransport], or when [dmlClient] is passed for a wrapper
  /// transport that still talks through `kalam_link`.
  factory Kalam.fromComponents({
    required KalamAccountIdentity identity,
    required GeneratedDatabase database,
    required KalamSyncTransport transport,
    Iterable<KalamActionDefinition<dynamic>> actionDefinitions = const [],
    KalamOutboxPolicy outboxPolicy = const KalamOutboxPolicy(),
    KalamClient? dmlClient,
    bool ownsDatabase = true,
  }) {
    final actions = createKalamRunner(
      identity: identity,
      database: database,
      transport: transport,
      actionDefinitions: actionDefinitions,
      outboxPolicy: outboxPolicy,
      dmlClient: dmlClient,
    );
    final store = actions.store;
    final sync = KalamSyncCoordinator(
      accountKey: identity.accountKey,
      store: store,
      transport: transport,
      actions: actions,
    );
    return Kalam._(
      identity: identity,
      database: database,
      transport: transport,
      store: store,
      actions: actions,
      sync: sync,
      ownsDatabase: ownsDatabase,
    );
  }

  /// The session-owned Link client for direct online calls.
  Future<KalamClient> get client {
    if (_disposed) throw StateError('Kalam is disposed.');
    final link = transport;
    if (link is KalamLinkTransport) return link.ensureClient();
    throw StateError('The custom transport does not expose a Link client.');
  }

  /// Persist a typed request. The returned receipt confirms local storage.
  /// Generated commands are registered by kalamSchema.open. An optional
  /// [optimistic] row commits with the request, without a second server write.
  Future<KalamActionRecord> enqueue<T>(
    KalamActionDefinition<T> action,
    T request, {
    String? actionId,
    String? orderingKey,
    KalamCoalescing<T>? coalescing,
    DateTime? notBefore,
    KalamOptimisticMutation? optimistic,
  }) {
    if (_disposed) throw StateError('Kalam is disposed.');
    if (!actions.registry.contains(action.key) ||
        !identical(actions.registry[action.key], action)) {
      if (action.key.startsWith('kalam.routine.')) {
        throw StateError(
          'Open with kalamSchema.open() to queue ${action.key}.',
        );
      }
      throw ArgumentError('Use the registered definition for ${action.key}.');
    }
    return actions.enqueue(
      actionKey: action.key,
      actionId: actionId ?? Kalam.id(),
      payload: request,
      orderingKey: orderingKey,
      coalescing: coalescing,
      notBefore: notBefore,
      optimistic: optimistic,
    );
  }

  Future<KalamSyncSubscription> subscribe(KalamEventConsumer consumer) {
    return sync.subscribe(consumer);
  }

  final _localTables = <String, KalamLocalRows<dynamic>>{};

  /// Bind application-only columns. Generated accessors reuse the binding
  /// within a session so that transient fields are shared across widgets.
  KalamLocalRows<T> localTable<T>({
    required String name,
    required bool persist,
    required Map<String, Object?> Function(T) encode,
    required T Function(Map<String, Object?>) decode,
  }) {
    if (_disposed) throw StateError('Kalam is disposed.');
    if (!RegExp(r'^[a-zA-Z_][a-zA-Z0-9_.]*$').hasMatch(name)) {
      throw ArgumentError.value(name, 'name');
    }
    final table = _localTables.putIfAbsent(
      name,
      () => KalamLocalRows<T>(
        store: store,
        accountKey: identity.accountKey,
        name: name,
        persist: persist,
        encode: encode,
        decode: decode,
      ),
    );
    if (table is! KalamLocalRows<T> || table.persist != persist) {
      throw StateError('Conflicting local table: $name');
    }
    return table;
  }

  KalamTableBinding<T> table<T>(
    KalamTableSpec<T> spec, {
    KalamRowWatch<T>? watchLocal,
    KalamRowUpsert<T>? upsertLocal,
    KalamRowDelete? deleteLocal,
    Future<void> Function()? clearLocal,
  }) {
    return KalamTableBinding(
      spec: spec,
      accountKey: identity.accountKey,
      store: store,
      coordinator: sync,
      watchLocal: watchLocal,
      upsertLocal: upsertLocal,
      deleteLocal: deleteLocal,
      clearLocal: clearLocal,
    );
  }

  Future<void> pause() => sync.pause();

  Future<void> resume() => sync.resume();

  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    for (final table in _localTables.values) {
      table.dispose();
    }
    _localTables.clear();
    try {
      await sync.dispose();
    } finally {
      try {
        await transport.dispose();
      } finally {
        if (_ownsDatabase) await database.close();
      }
    }
  }

  /// Generates a cryptographically random RFC 4122 version 4 identifier.
  static String id() => newKalamId();
}

Future<Auth> _anonymousAuth() async => const Auth.none();

final class ResolvedKalamDatabase {
  const ResolvedKalamDatabase({required this.database, required this.owned});

  final GeneratedDatabase database;
  final bool owned;
}

/// Opens the one session database, or adopts one the application already opened.
Future<ResolvedKalamDatabase> resolveKalamDatabase({
  required KalamAccountIdentity identity,
  GeneratedDatabase? database,
  KalamDatabaseConstructor? databaseConstructor,
  KalamDatabaseFactory databaseFactory = const KalamFlutterDatabaseFactory(),
  KalamExecutorOpener? openExecutor,
}) async {
  if (database != null && databaseConstructor != null) {
    throw ArgumentError(
      'Pass either an opened database or a database constructor.',
    );
  }
  if (database != null) {
    return ResolvedKalamDatabase(database: database, owned: false);
  }
  if (databaseConstructor != null) {
    final opener = openExecutor ?? _executorOpener(databaseFactory);
    final executor = await opener(identity);
    return ResolvedKalamDatabase(
      database: databaseConstructor(executor),
      owned: true,
    );
  }
  return ResolvedKalamDatabase(
    database: await databaseFactory.open(identity),
    owned: true,
  );
}

KalamExecutorOpener _executorOpener(KalamDatabaseFactory factory) {
  if (factory is KalamFlutterDatabaseFactory) {
    return factory.openExecutor;
  }
  throw ArgumentError(
    'databaseConstructor needs openExecutor or KalamFlutterDatabaseFactory.',
  );
}
