import 'dart:async';
import 'dart:math';

import 'package:drift/drift.dart';
import 'package:kalam_link/kalam_link.dart';

import 'actions/kalam_action_definition.dart';
import 'actions/kalam_outbox_policy.dart';
import 'actions/kalam_action_registry.dart';
import 'actions/kalam_action_runner.dart';
import 'actions/kalam_coalescing.dart';
import 'actions/kalam_dml_action.dart';
import 'flutter/kalam_database_factory.dart';
import 'models/kalam_account_identity.dart';
import 'models/kalam_action_record.dart';
import 'models/kalam_catch_up_result.dart';
import 'models/kalam_id.dart';
import 'models/kalam_optimistic_mutation.dart';
import 'models/kalam_sync_state.dart';
import 'store/kalam_sync_store.dart';
import 'sync/kalam_batch_applier.dart';
import 'sync/kalam_consume_context.dart';
import 'sync/kalam_consumer_stream.dart';
import 'sync/kalam_event_consumer.dart';
import 'sync/kalam_sync_coordinator.dart';
import 'sync/kalam_sync_subscription.dart';
import 'tables/kalam_table_binding.dart';
import 'tables/kalam_local_rows.dart';
import 'tables/kalam_table_spec.dart';
import 'transport/kalam_link_transport.dart';
import 'transport/kalam_remote_batch.dart';
import 'transport/kalam_sync_transport.dart';

typedef KalamTransportFactory = Future<KalamSyncTransport> Function();
typedef KalamDatabaseConstructor =
    GeneratedDatabase Function(QueryExecutor executor);
typedef KalamExecutorOpener =
    Future<QueryExecutor> Function(KalamAccountIdentity identity);

/// Selects how a bounded catch-up gets its initial data.
enum KalamCatchUpMode {
  /// Resume the event stream until a confirmed replay barrier, row limit, or
  /// deadline. A legacy server's snapshot marker is not a replay barrier.
  replay,

  /// Read a current-state snapshot, filtering rows by the local checkpoint.
  /// This cannot reconstruct deleted rows or intermediate updates.
  snapshot,
}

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
    if (rowLimit <= 0) throw ArgumentError.value(rowLimit, 'rowLimit');
    if (timeout <= Duration.zero) throw ArgumentError.value(timeout, 'timeout');
    if (transport != null && transportFactory != null) {
      throw ArgumentError('Pass either a transport or a transport factory.');
    }
    final pendingConsumers = consumers.toList(growable: false);
    if (pendingConsumers.map((consumer) => consumer.id).toSet().length !=
        pendingConsumers.length) {
      throw ArgumentError('Catch-up consumer IDs must be unique.');
    }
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
      final store = KalamSyncStore(ownedDatabase);
      final resolveClient = activeTransport is KalamLinkTransport
          ? activeTransport.ensureClient
          : null;
      actions = KalamActionRunner(
        policy: outboxPolicy,
        accountKey: identity.accountKey,
        store: store,
        registry: KalamActionRegistry.of([
          if (resolveClient != null) kalamDmlAction(resolveClient),
          ...actionDefinitions,
        ]),
        resolveClient: resolveClient,
      );
      var appliedCount = 0;
      var hasMore = false;
      var timedOut = false;
      final appliedByConsumer = <String, int>{};
      final remainingConsumers = <String>[];
      final context = KalamConsumeContext(actions: actions);

      for (var index = 0; index < pendingConsumers.length; index++) {
        final consumer = pendingConsumers[index];
        final elapsed = budget.elapsed;
        final remaining = timeout - elapsed;
        if (remaining <= Duration.zero) {
          timedOut = true;
          hasMore = true;
          remainingConsumers.addAll(
            pendingConsumers.skip(index).map((item) => item.id),
          );
          break;
        }
        // Until every server supports an explicit replay-end barrier, an
        // otherwise healthy idle replay may last until its deadline. Reserve
        // a fair share for each remaining consumer without opening a socket
        // or buffering a stream per consumer.
        final slots = pendingConsumers.length - index;
        final deadline =
            elapsed +
            Duration(microseconds: max(1, remaining.inMicroseconds ~/ slots));
        final result = await _catchUpConsumer(
          accountKey: identity.accountKey,
          store: store,
          transport: activeTransport,
          consumer: consumer,
          context: context,
          rowLimit: rowLimit,
          budget: budget,
          timeout: deadline,
          mode: mode,
        );
        appliedByConsumer[consumer.id] = result.applied;
        appliedCount += result.applied;
        if (result.hasMore) {
          hasMore = true;
          remainingConsumers.add(consumer.id);
        }
        if (result.timedOut) timedOut = true;
      }

      if (flushOutbox && !timedOut) {
        if (budget.elapsed < timeout) {
          await actions.flush(shouldContinue: () => budget.elapsed < timeout);
        }
        // Drain work already started. A deadline never cancels a remote
        // request midway through recording its durable receipt.
        if (budget.elapsed >= timeout) {
          timedOut = true;
          hasMore = true;
        }
      }

      return KalamCatchUpResult(
        appliedCount: appliedCount,
        hasMore: hasMore,
        timedOut: timedOut,
        appliedByConsumer: Map.unmodifiable(appliedByConsumer),
        remainingConsumerIds: List.unmodifiable(remainingConsumers),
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
    final actions = KalamActionRunner(
      policy: outboxPolicy,
      accountKey: identity.accountKey,
      store: store,
      registry: KalamActionRegistry.of(definitions),
      resolveClient: resolveClient,
    );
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

final class _CatchUpConsumerResult {
  const _CatchUpConsumerResult({
    required this.applied,
    required this.hasMore,
    required this.timedOut,
  });

  final int applied;
  final bool hasMore;
  final bool timedOut;
}

Future<_CatchUpConsumerResult> _catchUpConsumer({
  required String accountKey,
  required KalamSyncStore store,
  required KalamSyncTransport transport,
  required KalamEventConsumer consumer,
  required KalamConsumeContext context,
  required int rowLimit,
  required Stopwatch budget,
  required Duration timeout,
  required KalamCatchUpMode mode,
}) async {
  final checkpoint = await store.readCheckpoint(
    accountKey: accountKey,
    subscriptionId: consumer.id,
  );
  final remaining = timeout - budget.elapsed;
  if (remaining <= Duration.zero) {
    return const _CatchUpConsumerResult(
      applied: 0,
      hasMore: true,
      timedOut: true,
    );
  }

  final batchSize = min(consumer.batchSize ?? rowLimit, rowLimit);
  bool isComplete(KalamRemoteBatch batch) => batch.result != null
      ? batch.snapshotComplete
      : switch (mode) {
          KalamCatchUpMode.replay => batch.replayComplete,
          KalamCatchUpMode.snapshot => batch.snapshotComplete,
        };
  if (batchSize <= 0) throw ArgumentError.value(batchSize, 'batchSize');
  var applied = 0;
  var hasMore = false;
  var timedOut = false;
  final done = Completer<void>();
  late final StreamSubscription<KalamRemoteBatch> subscription;
  Completer<void>? inFlight;
  var stopped = false;
  Future<void>? cancellation;

  Future<void> cancel() {
    stopped = true;
    return cancellation ??= subscription.cancel();
  }

  Future<void> stop() async {
    await cancel();
    if (!done.isCompleted) done.complete();
  }

  subscription =
      openConsumerStream(
        transport: transport,
        store: store,
        accountKey: accountKey,
        consumer: consumer,
        checkpoint: checkpoint,
        batchSize: batchSize,
        snapshot: mode == KalamCatchUpMode.snapshot,
      ).listen(
        (batch) async {
          if (stopped) return;
          subscription.pause();
          final work = Completer<void>();
          inFlight = work;
          try {
            final result = batch.result;
            if (result != null &&
                result.stage.received + result.page.rows.length > rowLimit) {
              hasMore = true;
              await stop();
              return;
            }
            applied += await applyKalamBatch(
              accountKey: accountKey,
              store: store,
              consumer: consumer,
              context: context,
              batch: batch,
              // A final committed page needs no ACK on a socket we are about
              // to close. Avoid requesting another page only to discard it.
              shouldAcknowledge: (count) =>
                  !stopped &&
                  budget.elapsed < timeout &&
                  applied + count < rowLimit &&
                  !isComplete(batch),
            );
            if (isComplete(batch)) {
              await stop();
              return;
            }
            if ((result?.stage.received ?? applied) >= rowLimit) {
              hasMore = true;
              await stop();
              return;
            }
          } catch (error, stackTrace) {
            stopped = true;
            if (!done.isCompleted) done.completeError(error, stackTrace);
            return;
          } finally {
            work.complete();
          }
          if (!stopped && !done.isCompleted) subscription.resume();
        },
        onError: (Object error, StackTrace stackTrace) {
          if (!done.isCompleted) done.completeError(error, stackTrace);
        },
        onDone: () {
          if (!done.isCompleted) {
            hasMore = true;
            done.complete();
          }
        },
        cancelOnError: true,
      );

  try {
    await done.future.timeout(remaining);
  } on TimeoutException {
    timedOut = true;
    hasMore = true;
  } finally {
    try {
      await cancel();
    } finally {
      await inFlight?.future;
    }
  }

  return _CatchUpConsumerResult(
    applied: applied,
    hasMore: hasMore,
    timedOut: timedOut,
  );
}
