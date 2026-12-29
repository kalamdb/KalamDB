import 'dart:async';
import 'dart:convert';

import 'package:flutter/foundation.dart';

import 'auth.dart';
import 'bridge_init_io.dart' if (dart.library.js_interop) 'bridge_init_web.dart';
import 'cell_value.dart';
import 'file_ref.dart';
import 'logger.dart';
import 'live_event_delivery.dart';
import 'models.dart';
import 'version_id.dart';
import 'invoke_routine_io.dart'
    if (dart.library.js_interop) 'invoke_routine_stub.dart';
import 'generated/api.dart' as bridge;
import 'generated/models.dart' as gen;
import 'generated/frb_generated.dart';
import 'sql_params.dart';
import 'subscription_stream.dart';
import 'generated/sync_subscription.dart';
import 'sync_checkpoint.dart';
import 'sync_event.dart';
import 'sync_mode.dart';

/// Default [AuthProvider] used when no auth is specified — returns [NoAuth].
Future<Auth> _noAuth() async => const NoAuth();

/// KalamDB client for Dart and Flutter.
///
/// Provides query execution, live subscriptions, and authentication.
///
/// ```dart
/// final client = await KalamClient.connect(
///   url: 'https://db.example.com',
///   authProvider: () async => Auth.basic('alice', 'secret123'),
/// );
///
/// final result = await client.query('SELECT * FROM users LIMIT 10');
/// print(result.rows);
///
/// await client.dispose();
/// ```
class KalamClient {
  static bool _isRustRuntimeInitialized = false;
  static Future<void>? _rustRuntimeInitInFlight;

  final bridge.DartKalamClient _handle;
  final String _baseUrl;
  final ConnectionHandlers? _connectionHandlers;
  final AuthProvider _authProvider;
  Auth _auth;
  var _isDisposed = false;
  Future<void>? _connectionEventPump;
  Future<void>? _refreshAuthInFlight;
  Future<void>? _basicAuthExchangeInFlight;
  int _subscriptionIdCounter = 0;

  KalamClient._(this._handle, this._baseUrl, this._connectionHandlers,
      {required Auth initialAuth, required AuthProvider authProvider})
      : _authProvider = authProvider,
        _auth = initialAuth;

  /// Initialize the Rust runtime.
  ///
  /// This loads the native FFI library and is safe to `await` before
  /// `runApp()`. However, do **not** also `await` [connect] before
  /// `runApp()` — that performs network I/O and will freeze your UI.
  ///
  /// Calling this eagerly at startup is still recommended because it avoids
  /// paying the bridge bootstrap cost during the first client connection.
  /// The method is idempotent, so repeated calls are safe.
  ///
  /// ```dart
  /// void main() async {
  ///   WidgetsFlutterBinding.ensureInitialized();
  ///   await KalamClient.init();   // OK — fast FFI load
  ///   runApp(MyApp());            // render immediately
  ///   // call connect() inside your widget/provider after the first frame
  /// }
  /// ```
  /// Android and iOS load the native bridge. Other platforms fail explicitly.
  static bool get isSupportedPlatform {
    if (kIsWeb) return false;
    return switch (defaultTargetPlatform) {
      TargetPlatform.android || TargetPlatform.iOS => true,
      _ => false,
    };
  }

  /// Loads the native bridge. [timeout] clears a failed attempt so a later
  /// call can try again.
  static Future<void> init({Duration? timeout}) {
    final future = _ensureRustRuntimeInitialized();
    if (timeout == null) return future;
    return future.timeout(timeout, onTimeout: () {
      if (!_isRustRuntimeInitialized) {
        _rustRuntimeInitInFlight = null;
      }
      throw TimeoutException('KalamClient.init timed out', timeout);
    });
  }

  static Future<void> _ensureRustRuntimeInitialized() {
    // Tests may bootstrap the bridge via RustLib.initMock before connect().
    if (_isRustRuntimeInitialized || RustLib.instance.initialized) {
      _isRustRuntimeInitialized = true;
      return Future.value();
    }

    final existing = _rustRuntimeInitInFlight;
    if (existing != null) {
      return existing;
    }

    final future = initializeBridge().then((_) {
      _isRustRuntimeInitialized = true;
    });
    _rustRuntimeInitInFlight = future;

    return future.whenComplete(() {
      if (identical(_rustRuntimeInitInFlight, future)) {
        _rustRuntimeInitInFlight = null;
      }
    });
  }

  /// Connect to a KalamDB server.
  ///
  /// This method establishes a WebSocket connection to the server, which
  /// involves network I/O. **Do not `await` this before `runApp()`** in a
  /// Flutter app — it will block rendering. Instead, call it from
  /// `initState()` or a provider and show a loading indicator until ready.
  ///
  /// ```dart
  /// // In a StatefulWidget:
  /// @override
  /// void initState() {
  ///   super.initState();
  ///   _initClient();
  /// }
  ///
  /// Future<void> _initClient() async {
  ///   final client = await KalamClient.connect(url: '...');
  ///   if (mounted) setState(() => _client = client);
  /// }
  /// ```
  ///
  /// * [url] — server URL, e.g. `"https://db.example.com"`.
  /// * [authProvider] — async callback invoked to obtain credentials before
  ///   each connection attempt. Return [Auth.jwt] for JWT-based auth,
  ///   [Auth.basic] for user/password (the SDK automatically exchanges
  ///   these for a JWT before the WebSocket connection), or [Auth.none] for
  ///   anonymous access. Ideal for refresh-token flows.
  /// * [disableCompression] — set to `true` to disable gzip compression for
  ///   WebSocket messages (useful during development for easier inspection).
  ///   Defaults to `false`.
  /// * [wsLazyConnect] — controls when the WebSocket connection is
  ///   established.  When `true` (the default), the connection is deferred
  ///   until the first `liveEvents()`, `live()`, or `liveTable()` call, avoiding unnecessary connections
  ///   when the client is only used for HTTP queries.  When `false`, the
  ///   connection is established eagerly during `connect()`.  The SDK
  ///   manages the connection lifecycle automatically — there is no need
  ///   to call a separate `connect()` method. When static [Auth.basic]
  ///   credentials are used, the SDK also exchanges them for a JWT
  ///   automatically before the first query or WebSocket connection.
  /// * [timeout] — HTTP request timeout. Defaults to 30 seconds.
  /// * [maxRetries] — retry count for idempotent (SELECT) queries. Defaults to 3.
  /// * [keepaliveInterval] — WebSocket keep-alive ping interval.
  ///   Defaults to 10 seconds. Set to [Duration.zero] to disable.
  /// * [logLevel] — Minimum log level for SDK diagnostic messages.
  ///   Defaults to [Level.warning]. Set to [Level.debug] to see
  ///   connection lifecycle, keepalive pings, auth refreshes, etc.
  /// * [logListener] — Optional callback invoked for every log entry
  ///   at or above [logLevel]. When `null`, logs are printed via
  ///   `print()` (visible in `flutter run`, `adb logcat`, etc.).
  /// * [authProviderMaxAttempts] — max attempts for resolving credentials
  ///   from [authProvider] on transient failures.
  /// * [authProviderInitialBackoff] — backoff before the first retry.
  /// * [authProviderMaxBackoff] — maximum retry backoff.
  static Future<KalamClient> connect({
    required String url,
    AuthProvider authProvider = _noAuth,
    KalamSocketVerifier? verifySocket,
    KalamSocketRejection? onSocketRejected,
    bool disableCompression = false,
    bool wsLazyConnect = true,
    Duration timeout = const Duration(seconds: 30),
    int maxRetries = 3,
    ConnectionHandlers? connectionHandlers,
    Duration? keepaliveInterval,
    Level? logLevel,
    LogListener? logListener,
    int authProviderMaxAttempts = 3,
    Duration authProviderInitialBackoff = const Duration(milliseconds: 250),
    Duration authProviderMaxBackoff = const Duration(seconds: 2),
  }) async {
    // Apply logging configuration if provided.
    if (logLevel != null) {
      KalamLogger.level = logLevel;
    }
    if (logListener != null) {
      KalamLogger.listener = logListener;
    }

    await _ensureRustRuntimeInitialized();

    KalamLogger.info('client', 'Connecting to $url');

    // Resolve initial auth from the provider.
    final effectiveAuth = await resolveAuthWithRetry(
      authProvider,
      maxAttempts: authProviderMaxAttempts,
      initialBackoff: authProviderInitialBackoff,
      maxBackoff: authProviderMaxBackoff,
    );

    KalamLogger.debug(
      'client',
      'Auth resolved: ${effectiveAuth.runtimeType}',
    );

    final handle = await bridge.dartCreateClient(
      baseUrl: url,
      auth: _toBridgeAuth(effectiveAuth),
      timeoutMs: timeout.inMilliseconds,
      maxRetries: maxRetries,
      enableConnectionEvents: connectionHandlers?.hasAny ?? false,
      disableCompression: disableCompression,
      keepaliveIntervalMs: keepaliveInterval?.inMilliseconds,
      wsLazyConnect: wsLazyConnect,
    );
    final client = KalamClient._(
      handle,
      url,
      connectionHandlers,
      initialAuth: effectiveAuth,
      authProvider: authProvider,
    );
    if (authProvider != _noAuth || verifySocket != null) {
      await bridge.dartSetWebsocketAuthProvider(
        client: handle,
        initialAuth: _toBridgeAuth(effectiveAuth),
        provider: () async {
          try {
            return _toBridgeAuth(await authProvider());
          } catch (error) {
            KalamLogger.warn('auth', 'WebSocket credential provider failed');
            return null;
          }
        },
      );
    }
    if (verifySocket != null) {
      try {
        await bridge.dartSetSocketVerifier(
          client: handle,
          reject: (status, allowed) async {
            try {
              return await onSocketRejected?.call(status, allowed) ?? false;
            } catch (_) {
              return false;
            }
          },
          verify: (principal, role, generation) async {
            try {
              return await verifySocket((
                principal: principal,
                role: role,
                generation: generation,
              ));
            } catch (_) {
              return false;
            }
          },
        );
      } catch (_) {
        await client.dispose();
        rethrow;
      }
    }
    client._startConnectionEventPumpIfNeeded();

    // When ws_lazy_connect is enabled (default), defer the WebSocket
    // connection until the first live stream call. The Rust client's
    // Live streams call connect() automatically.
    if (!wsLazyConnect) {
      // Establish a shared WebSocket connection so all subscriptions are
      // multiplexed over a single connection.  The Rust SharedConnection
      // handles auto-reconnection and re-subscription internally.
      KalamLogger.debug('client', 'Calling Rust dartConnect...');
      try {
        await bridge.dartConnect(client: client._handle);
      } catch (_) {
        await client.dispose();
        rethrow;
      }
      KalamLogger.info('client', 'Connected to $url successfully');
    } else {
      KalamLogger.info(
        'client',
        'wsLazyConnect enabled — WebSocket will connect on first live stream',
      );
    }

    return client;
  }

  /// Refresh authentication credentials using the configured [authProvider].
  ///
  /// Call this before re-subscribing after a token expiry, or on a schedule
  /// to keep credentials fresh. Has no effect when no [authProvider] is set.
  ///
  /// ```dart
  /// // Refresh tokens every 55 minutes
  /// Timer.periodic(Duration(minutes: 55), (_) => client.refreshAuth());
  /// ```
  Future<void> refreshAuth({
    int maxAttempts = 3,
    Duration initialBackoff = const Duration(milliseconds: 250),
    Duration maxBackoff = const Duration(seconds: 2),
  }) async {
    if (_isDisposed) return;

    if (_refreshAuthInFlight != null) {
      return _refreshAuthInFlight;
    }

    final refreshTask = () async {
      KalamLogger.debug('auth', 'Refreshing auth credentials...');
      final freshAuth = await resolveAuthWithRetry(
        _authProvider,
        maxAttempts: maxAttempts,
        initialBackoff: initialBackoff,
        maxBackoff: maxBackoff,
      );
      if (_isDisposed) return;
      KalamLogger.info(
          'auth', 'Auth credentials refreshed: ${freshAuth.runtimeType}');
      _auth = freshAuth;
      if (freshAuth is BasicAuth) {
        // Exchange basic credentials for JWT.
        await login(freshAuth.user, freshAuth.password);
      } else {
        await bridge.dartUpdateAuth(
            client: _handle, auth: _toBridgeAuth(freshAuth));
      }
    }();

    _refreshAuthInFlight =
        refreshTask.whenComplete(() => _refreshAuthInFlight = null);
    return _refreshAuthInFlight;
  }

  gen.DartSubscriptionConfig? _buildSubscriptionConfig({
    required String sql,
    required String subscriptionId,
    int? batchSize,
    int? lastRows,
    VersionId? from,
    bool explicitAck = false,
  }) {
    if (batchSize == null &&
        lastRows == null &&
        subscriptionId.isEmpty &&
        from == null &&
        !explicitAck) {
      return null;
    }

    return gen.DartSubscriptionConfig(
      sql: sql,
      batchSize: batchSize,
      lastRows: lastRows,
      id: subscriptionId,
      from: from?.toInt(),
      versionDomain: from?.versionDomain,
      explicitAck: explicitAck,
    );
  }

  static gen.DartLiveRowsConfig? _buildLiveRowsConfig({
    int? limit,
    List<String>? keyColumns,
  }) {
    if (limit == null && (keyColumns == null || keyColumns.isEmpty)) {
      return null;
    }

    return gen.DartLiveRowsConfig(
      limit: limit,
      keyColumns: keyColumns,
    );
  }

  // ---------------------------------------------------------------------------
  // Queries
  // ---------------------------------------------------------------------------

  /// Execute a SQL query.
  ///
  /// ```dart
  /// final res = await client.query(
  ///   r'SELECT * FROM orders WHERE user_id = $1 AND status = $2',
  ///   params: ['user-uuid-123', 'pending'],
  /// );
  /// ```
  Future<QueryResponse> query(
    String sql, {
    List<dynamic>? params,
    String? namespace,
  }) async {
    await _ensureJwtForBasicAuth();
    final paramsJson = params != null ? jsonEncode(params) : null;
    final resp = await bridge.dartExecuteQuery(
      client: _handle,
      sql: sql,
      paramsJson: paramsJson,
      namespace: namespace,
    );
    final result = _fromBridgeQueryResponse(resp);
    // On TOKEN_EXPIRED, refresh via authProvider and retry exactly once.
    if (result.error?.code == 'TOKEN_EXPIRED') {
      KalamLogger.warn(
          'auth', 'TOKEN_EXPIRED — refreshing credentials via authProvider');
      await refreshAuth();
      final retryResp = await bridge.dartExecuteQuery(
        client: _handle,
        sql: sql,
        paramsJson: paramsJson,
        namespace: namespace,
      );
      return _fromBridgeQueryResponse(retryResp);
    }
    return result;
  }

  /// Invoke a generated routine on the existing function HTTP route.
  ///
  /// JSON is the explicit external representation. The call uses this client's
  /// server URL and current auth. It does not build SQL.
  Future<Object?> invokeRoutine({
    required String schema,
    required String name,
    required int epoch,
    String? descriptorRevision,
    String format = 'binary',
    Map<String, Object?>? arguments,
  }) async {
    await _ensureJwtForBasicAuth();
    final auth = _auth;
    return postFunctionEnvelope(
      baseUrl: _baseUrl,
      schema: schema,
      name: name,
      epoch: epoch,
      descriptorRevision: descriptorRevision,
      format: format,
      bearerToken: auth is JwtAuth ? auth.token : null,
      arguments: arguments,
    );
  }

  /// Execute a SQL query with multipart file uploads.
  ///
  /// Use `FILE("placeholder")` in SQL and pass matching [KalamFileUpload] items.
  ///
  /// ```dart
  /// final bytes = await File('avatar.png').readAsBytes();
  /// await client.queryWithFiles(
  ///   r"INSERT INTO app.users (name, avatar) VALUES ($1, FILE('avatar'))",
  ///   files: [
  ///     KalamFileUpload(
  ///       placeholder: 'avatar',
  ///       filename: 'avatar.png',
  ///       data: bytes,
  ///       mime: 'image/png',
  ///     ),
  ///   ],
  ///   params: ['alice'],
  /// );
  /// ```
  Future<QueryResponse> queryWithFiles(
    String sql, {
    required List<KalamFileUpload> files,
    List<dynamic>? params,
    String? namespace,
  }) async {
    await _ensureJwtForBasicAuth();
    final paramsJson = params != null ? jsonEncode(params) : null;
    final bridgeFiles = files.map((file) => file.toBridge()).toList();

    Future<QueryResponse> runOnce() async {
      final resp = await bridge.dartExecuteQueryWithFiles(
        client: _handle,
        sql: sql,
        files: bridgeFiles,
        paramsJson: paramsJson,
        namespace: namespace,
      );
      return _fromBridgeQueryResponse(resp);
    }

    final result = await runOnce();
    if (result.error?.code == 'TOKEN_EXPIRED') {
      KalamLogger.warn(
          'auth', 'TOKEN_EXPIRED — refreshing credentials via authProvider');
      await refreshAuth();
      return runOnce();
    }
    return result;
  }

  /// Download bytes for a [KalamFileRef] returned from a query row.
  Future<KalamFileDownload> downloadFile(
    KalamFileRef fileRef, {
    required String namespace,
    required String table,
    String? targetUserId,
  }) async {
    await _ensureJwtForBasicAuth();
    final download = await bridge.dartDownloadFile(
      client: _handle,
      fileRef: fileRef.toBridge(),
      namespace: namespace,
      table: table,
      targetUserId: targetUserId,
    );
    return KalamFileDownload.fromBridge(download);
  }

  // ---------------------------------------------------------------------------
  // Authentication
  // ---------------------------------------------------------------------------

  /// Optional helper to log in with user and password.
  ///
  /// Most apps do not need to call this manually — when the client was
  /// created with static [Auth.basic] credentials, the SDK automatically
  /// performs this exchange before the first query or WebSocket connection.
  ///
  /// Returns tokens and user info. The client's in-memory auth state is
  /// updated to [Auth.jwt] automatically.
  Future<LoginResponse> login(String user, String password) async {
    final resp = await bridge.dartLogin(
      client: _handle,
      user: user,
      password: password,
    );
    final loginResponse = _fromBridgeLoginResponse(resp);
    final jwt = Auth.jwt(loginResponse.accessToken);
    _auth = jwt;
    await bridge.dartUpdateAuth(client: _handle, auth: _toBridgeAuth(jwt));
    return loginResponse;
  }

  /// Refresh an expiring access token.
  Future<LoginResponse> refreshToken(String refreshToken) async {
    final resp = await bridge.dartRefreshToken(
      client: _handle,
      refreshToken: refreshToken,
    );
    final loginResponse = _fromBridgeLoginResponse(resp);
    final jwt = Auth.jwt(loginResponse.accessToken);
    _auth = jwt;
    await bridge.dartUpdateAuth(client: _handle, auth: _toBridgeAuth(jwt));
    return loginResponse;
  }

  /// Exchange an OIDC ID token (Keycloak, Dex, or any configured issuer)
  /// for KalamDB access and refresh tokens.
  ///
  /// The Flutter app obtains the ID token from the IdP (for example
  /// `flutter_appauth`). This method does not open a browser.
  ///
  /// ```dart
  /// final session = await client.exchangeOidcToken(idToken);
  /// // subsequent query() calls use the KalamDB JWT
  /// ```
  Future<LoginResponse> exchangeOidcToken(String idToken) async {
    final resp = await bridge.dartExchangeOidcToken(
      client: _handle,
      token: idToken,
    );
    final loginResponse = _fromBridgeLoginResponse(resp);
    final jwt = Auth.jwt(loginResponse.accessToken);
    _auth = jwt;
    await bridge.dartUpdateAuth(client: _handle, auth: _toBridgeAuth(jwt));
    return loginResponse;
  }

  // ---------------------------------------------------------------------------
  // Subscriptions
  // ---------------------------------------------------------------------------

  /// Open live changes on a SQL query and receive every protocol event.
  ///
  /// Returns a `Stream<ChangeEvent>` that emits:
  /// - [AckEvent] — subscription confirmed with schema info
  /// - [InitialDataBatch] — initial snapshot rows
  /// - [InsertEvent] / [UpdateEvent] / [DeleteEvent] — live changes
  /// - [SubscriptionError] — server-side error
  ///
  /// Options:
  /// - [batchSize] — hint for server-side batch sizing during the initial load.
  /// - [lastRows] — number of newest rows to rewind before live changes begin.
  /// - [from] — resume from a specific sequence ID (only changes
  ///   after this seq_id are sent). Typically used after reconnection.
  /// - [subscriptionId] — custom subscription ID (auto-generated if omitted).
  ///
  /// The underlying Rust shared connection automatically reconnects and
  /// resumes the subscription when the WebSocket drops. The Dart stream
  /// stays attached to the same Rust subscription handle until it is
  /// cancelled or the subscription ends permanently.
  ///
  /// Cancel the subscription by cancelling the `StreamSubscription`.
  ///
  /// ```dart
  /// final stream = client.liveEvents('SELECT * FROM messages');
  /// await for (final event in stream) {
  ///   switch (event) {
  ///     case InsertEvent():
  ///       print('New row: ${event.row}');
  ///     case DeleteEvent():
  ///       print('Deleted: ${event.row}');
  ///     case _:
  ///       break;
  ///   }
  /// }
  /// ```
  Stream<ChangeEvent> liveEvents(
    String sql, {
    int? batchSize,
    int? lastRows,
    VersionId? from,
    String? subscriptionId,
    List<dynamic>? params,
    void Function(LiveCheckpoint checkpoint)? onCheckpoint,
    void Function(SubscriptionError error)? onError,
  }) {
    final boundSql = bindSqlParams(sql, params);
    final logicalSubscriptionId =
        _ensureSubscriptionId(subscriptionId, prefix: 'events');
    return runBridgeSubscriptionStream<bridge.DartLiveEventsSubscription,
        gen.DartChangeEvent, ChangeEvent>(
      description: 'live events for: $boundSql',
      open: () => bridge.dartLiveEventsSubscribe(
        client: _handle,
        sql: boundSql,
        config: _buildSubscriptionConfig(
          sql: boundSql,
          subscriptionId: logicalSubscriptionId,
          batchSize: batchSize,
          lastRows: lastRows,
          from: from,
        ),
      ),
      next: (sub) => bridge.dartLiveEventsNext(subscription: sub),
      close: (sub) => bridge.dartLiveEventsClose(subscription: sub),
      cancel: () => bridge.dartCancelSubscription(
        client: _handle,
        subscriptionId: logicalSubscriptionId,
      ),
      decode: (_, event) => _fromBridgeChangeEvent(
        event,
        onCheckpoint: onCheckpoint,
        onError: onError,
      ),
      isDisposed: () => _isDisposed,
    );
  }

  /// Open live changes whose reconnect cursor advances only after the caller
  /// acknowledges an event. Use this for durable local synchronization.
  Stream<LiveEventDelivery> liveEventsWithAck(
    String sql, {
    int? batchSize,
    int? lastRows,
    VersionId? from,
    String? subscriptionId,
    List<dynamic>? params,
    void Function(SubscriptionError error)? onError,
  }) {
    final boundSql = bindSqlParams(sql, params);
    final logicalSubscriptionId =
        _ensureSubscriptionId(subscriptionId, prefix: 'events-ack');
    // Acknowledgements establish scope. Later change frames can omit the domain.
    var domain = from?.versionDomain;
    return runBridgeSubscriptionStream<bridge.DartLiveEventsSubscription,
        gen.DartChangeEvent, LiveEventDelivery>(
      description: 'acknowledged live events for: $boundSql',
      open: () => bridge.dartLiveEventsSubscribe(
        client: _handle,
        sql: boundSql,
        config: _buildSubscriptionConfig(
          sql: boundSql,
          subscriptionId: logicalSubscriptionId,
          batchSize: batchSize,
          lastRows: lastRows,
          from: from,
          explicitAck: true,
        ),
      ),
      next: (sub) => bridge.dartLiveEventsNext(subscription: sub),
      close: (sub) => bridge.dartLiveEventsClose(subscription: sub),
      cancel: () => bridge.dartCancelSubscription(
        client: _handle,
        subscriptionId: logicalSubscriptionId,
      ),
      decode: (subscription, event) {
        final changeEvent = _fromBridgeChangeEvent(event, onError: onError);
        if (event case gen.DartChangeEvent_Ack(:final versionDomain)) {
          domain = versionDomain ?? domain;
        }
        var checkpoint = _checkpointFromChangeEvent(changeEvent);
        if (event
            case gen.DartChangeEvent_InitialDataBatch(
              :final versionDomain,
              :final lastSeqId,
              :final hasMore,
              :final status,
              :final subscriptionId
            )) {
          domain = versionDomain ?? domain;
          // A filtered replay may end with no matching rows. Snapshot
          // checkpoints still come from actual delivered rows.
          if (!hasMore &&
              status == 'replay_ready' &&
              lastSeqId != null &&
              domain != null) {
            checkpoint = LiveCheckpoint(
                subscriptionId: subscriptionId,
                lastVersionId: VersionId(lastSeqId));
          }
        }
        final cursor = checkpoint == null || domain == null
            ? checkpoint
            : LiveCheckpoint(
                subscriptionId: checkpoint.subscriptionId,
                lastVersionId: VersionId(checkpoint.lastVersionId.toInt(),
                    versionDomain: domain),
              );
        return LiveEventDelivery(
          event: changeEvent,
          checkpoint: cursor,
          acknowledge: () => cursor == null
              ? Future.value()
              : bridge.dartLiveEventsAck(
                  subscription: subscription,
                  seqId: cursor.lastVersionId.toInt(),
                ),
        );
      },
      waitBeforeNext: (delivery) => delivery.checkpoint == null
          ? Future.value()
          : delivery.whenAcknowledged,
      isDisposed: () => _isDisposed,
    );
  }

  /// Open a SQL query and receive the current materialized row set.
  ///
  /// The row materialization happens inside the shared Rust client layer, so Dart
  /// applications can use a higher-level live query API without reimplementing
  /// insert/update/delete reconciliation.
  ///
  /// The SQL must use the strict live-query shape: `SELECT ... FROM ... WHERE ...`.
  /// Do not include `ORDER BY` or `LIMIT` here.
  ///
  /// The controls are intentionally separate:
  /// - [batchSize] chunks the initial snapshot delivered by the server.
  /// - [lastRows] chooses how much history to rewind before live changes begin.
  /// - [limit] caps the materialized live row set that the SDK keeps after
  ///   startup, including future inserts and updates.
  ///
  /// Keep using Dart-side sorting and grouping after rows arrive. Use [limit]
  /// only when the materialized live state itself should stay bounded.
  Stream<List<T>> live<T>(
    String sql, {
    int? batchSize,
    int? lastRows,
    VersionId? from,
    String? subscriptionId,
    int? limit,
    List<String>? keyColumns,
    T Function(Map<String, KalamCellValue> row)? mapRow,
    void Function(LiveCheckpoint checkpoint)? onCheckpoint,
  }) {
    final logicalSubscriptionId =
        _ensureSubscriptionId(subscriptionId, prefix: 'live');
    return runBridgeSubscriptionStream<bridge.DartLiveRowsSubscription,
        gen.DartLiveRowsEvent, List<T>>(
      description: 'live rows subscription for: $sql',
      open: () => bridge.dartLiveSubscribe(
        client: _handle,
        sql: sql,
        config: _buildSubscriptionConfig(
          sql: sql,
          subscriptionId: logicalSubscriptionId,
          batchSize: batchSize,
          lastRows: lastRows,
          from: from,
        ),
        liveConfig: _buildLiveRowsConfig(
          limit: limit,
          keyColumns: keyColumns,
        ),
      ),
      next: (sub) => bridge.dartLiveNext(subscription: sub),
      close: (sub) => bridge.dartLiveClose(subscription: sub),
      cancel: () => bridge.dartCancelSubscription(
        client: _handle,
        subscriptionId: logicalSubscriptionId,
      ),
      decode: (_, event) => _fromBridgeLiveRowsEvent(
        event,
        mapRow: mapRow,
        onCheckpoint: onCheckpoint,
      ),
      isDisposed: () => _isDisposed,
    );
  }

  /// Open a table and receive the current materialized row set.
  Stream<List<T>> liveTable<T>(
    String tableName, {
    int? batchSize,
    int? lastRows,
    VersionId? from,
    String? subscriptionId,
    int? limit,
    List<String>? keyColumns,
    T Function(Map<String, KalamCellValue> row)? mapRow,
    void Function(LiveCheckpoint checkpoint)? onCheckpoint,
  }) {
    return live<T>(
      'SELECT * FROM $tableName',
      batchSize: batchSize,
      lastRows: lastRows,
      from: from,
      subscriptionId: subscriptionId,
      limit: limit,
      keyColumns: keyColumns,
      mapRow: mapRow,
      onCheckpoint: onCheckpoint,
    );
  }

  /// List all active subscriptions on the shared connection.
  ///
  /// Returns a snapshot of each subscription's metadata including the
  /// subscription ID, SQL query, last received sequence ID, and timestamps.
  ///
  /// ```dart
  /// final subs = await client.getSubscriptions();
  /// for (final sub in subs) {
  ///   print('${sub.id}: ${sub.query} (closed=${sub.closed})');
  /// }
  /// ```
  Future<List<SubscriptionInfo>> getSubscriptions() async {
    final dartInfos = await bridge.dartListSubscriptions(client: _handle);
    return dartInfos
        .map((info) => SubscriptionInfo(
              id: info.id,
              query: info.query,
              lastVersionId: info.lastSeqId == null
                  ? null
                  : VersionId.parse(info.lastSeqId!),
              lastEventTimeMs: info.lastEventTimeMs,
              createdAtMs: info.createdAtMs,
              closed: info.closed,
            ))
        .toList();
  }

  // ---------------------------------------------------------------------------
  // Lifecycle
  // ---------------------------------------------------------------------------

  /// Synchronize a SQL result on the same connection as live subscriptions.
  /// A gap ends this stream. Reopen with the last committed ready checkpoint.
  Stream<SyncEvent> sync(
    String sql, {
    String? subscriptionId,
    SyncCheckpoint? checkpoint,
    int batchSize = 1000,
    List<Object?>? params,
  }) {
    final id = subscriptionId ?? 'sync_${++_subscriptionIdCounter}';
    final boundSql = bindSqlParams(sql, params);
    DartSyncSubscription? active;
    SyncMode? mode;
    var first = true;

    return runBridgeSubscriptionStream<DartSyncSubscription,
        Map<String, dynamic>, SyncEvent>(
      description: 'sync $id',
      isDisposed: () => _isDisposed,
      open: () async {
        await _ensureJwtForBasicAuth();
        return active = await bridge.dartSyncSubscribe(
          client: _handle,
          id: id,
          sql: boundSql,
          batchSize: batchSize,
          checkpoint:
              checkpoint == null ? null : jsonEncode(checkpoint.toJson()),
        );
      },
      next: (handle) async {
        while (true) {
          final raw = await bridge.dartSyncNext(subscription: handle);
          if (raw == null) return null;
          final event = jsonDecode(raw) as Map<String, dynamic>;
          if (event['type'] != 'subscription_ack') return event;
          mode = SyncMode.values.byName(event['sync_mode'] as String);
        }
      },
      decode: (_, event) {
        final change = event['change_type'] as String?;
        final rows = event[change == 'delete' ? 'old_values' : 'rows'] as List;
        final receipt = event['checkpoint'] as Map<String, dynamic>?;
        final page = SyncEvent(
          rows: rows.cast<Map<String, dynamic>>(),
          mode: change == null ? mode : null,
          firstPage: first,
          changeType: change,
          checkpoint: receipt == null ? null : SyncCheckpoint.fromJson(receipt),
        );
        first = false;
        return page;
      },
      cancel: () async {
        final handle = active;
        if (handle != null) await bridge.dartSyncClose(subscription: handle);
      },
      close: (handle) => bridge.dartSyncClose(subscription: handle),
    );
  }

  /// Release resources. The client should not be used after this call.
  Future<void> dispose() async {
    KalamLogger.info('client', 'Disposing KalamClient...');
    _isDisposed = true;
    // Disconnect the shared WebSocket (unsubscribes all subscriptions).
    await bridge.dartDisconnect(client: _handle);
    // Signal the Rust event pump to unblock so the Dart pull-loop exits
    // instead of hanging forever when the event queue is empty.
    bridge.dartSignalDispose(client: _handle);
    await _connectionEventPump;
    KalamLogger.debug('client', 'KalamClient disposed');
  }

  /// Whether the shared WebSocket and its resumed subscriptions are ready.
  Future<bool> get isConnected async => bridge.dartIsConnected(client: _handle);

  /// Forward active OS interface names to native Link. The first online
  /// report sets a baseline. Use [] for offline and null for observer loss.
  /// Returns whether Link published a transition, before recovery completes.
  Future<bool> notifyNetworkChange(List<String>? interfaces) =>
      bridge.dartNotifyNetworkChange(client: _handle, interfaces: interfaces);

  /// Disconnect the shared WebSocket connection.
  ///
  /// This ends active subscriptions. Open new subscriptions after
  /// [reconnectWebSocket] when reconnecting after an intentional disconnect.
  Future<void> disconnectWebSocket() => bridge.dartDisconnect(client: _handle);

  /// Re-establish the shared WebSocket connection after a manual
  /// [disconnectWebSocket] or if the automatic reconnection was exhausted.
  Future<void> reconnectWebSocket() => bridge.dartConnect(client: _handle);

  String _ensureSubscriptionId(String? subscriptionId,
      {required String prefix}) {
    if (subscriptionId != null && subscriptionId.isNotEmpty) {
      return subscriptionId;
    }
    _subscriptionIdCounter += 1;
    return '$prefix-${DateTime.now().microsecondsSinceEpoch}-$_subscriptionIdCounter';
  }

  // ---------------------------------------------------------------------------
  // Internal converters
  // ---------------------------------------------------------------------------

  static gen.DartAuthProvider _toBridgeAuth(Auth auth) {
    return switch (auth) {
      BasicAuth(:final user, :final password) =>
        gen.DartAuthProvider.basicAuth(user: user, password: password),
      JwtAuth(:final token) => gen.DartAuthProvider.jwtToken(token: token),
      NoAuth() => const gen.DartAuthProvider.none(),
    };
  }

  static QueryResponse _fromBridgeQueryResponse(gen.DartQueryResponse resp) {
    return QueryResponse(
      success: resp.success,
      results: resp.results
          .map((r) => QueryResult(
                columns: r.columns
                    .map((c) => SchemaField(
                          name: c.name,
                          dataType: c.dataType,
                          index: c.index,
                          flags: c.flags,
                        ))
                    .toList(),
                namedRowsJson: r.namedRowsJson,
                rowCount: r.rowCount,
                message: r.message,
              ))
          .toList(),
      tookMs: resp.tookMs,
      error: resp.error != null
          ? ErrorDetail(
              code: resp.error!.code,
              message: resp.error!.message,
              details: resp.error!.details,
            )
          : null,
    );
  }

  static LoginResponse _fromBridgeLoginResponse(gen.DartLoginResponse resp) {
    return LoginResponse(
      accessToken: resp.accessToken,
      refreshToken: resp.refreshToken,
      expiresAt: resp.expiresAt,
      refreshExpiresAt: resp.refreshExpiresAt,
      adminUiAccess: resp.adminUiAccess,
      user: LoginUserInfo(
        id: resp.user.id,
        role: _fromBridgeRole(resp.user.role),
        email: resp.user.email,
        createdAt: resp.user.createdAt,
        updatedAt: resp.user.updatedAt,
      ),
    );
  }

  static Role _fromBridgeRole(gen.DartRole role) {
    return switch (role) {
      gen.DartRole.anonymous => Role.anonymous,
      gen.DartRole.user => Role.user,
      gen.DartRole.service => Role.service,
      gen.DartRole.dba => Role.dba,
      gen.DartRole.system => Role.system,
    };
  }

  static ChangeEvent _fromBridgeChangeEvent(
    gen.DartChangeEvent event, {
    void Function(LiveCheckpoint checkpoint)? onCheckpoint,
    void Function(SubscriptionError error)? onError,
  }) {
    final changeEvent = switch (event) {
      gen.DartChangeEvent_Ack(
        :final subscriptionId,
        :final totalRows,
        :final schema,
        :final batchNum,
        :final hasMore,
        :final status
      ) =>
        AckEvent(
          subscriptionId: subscriptionId,
          totalRows: totalRows,
          schema: schema
              .map((s) => SchemaField(
                    name: s.name,
                    dataType: s.dataType,
                    index: s.index,
                    flags: s.flags,
                  ))
              .toList(),
          batchNum: batchNum,
          hasMore: hasMore,
          status: status,
        ),
      gen.DartChangeEvent_InitialDataBatch(
        :final subscriptionId,
        :final rowsJson,
        :final batchNum,
        :final hasMore,
        :final status
      ) =>
        InitialDataBatch(
          subscriptionId: subscriptionId,
          rowsJson: rowsJson,
          batchNum: batchNum,
          hasMore: hasMore,
          status: status,
        ),
      gen.DartChangeEvent_Insert(:final subscriptionId, :final rowsJson) =>
        InsertEvent(subscriptionId: subscriptionId, rowsJson: rowsJson),
      gen.DartChangeEvent_Update(
        :final subscriptionId,
        :final rowsJson,
        :final oldRowsJson
      ) =>
        UpdateEvent(
            subscriptionId: subscriptionId,
            rowsJson: rowsJson,
            oldRowsJson: oldRowsJson),
      gen.DartChangeEvent_Delete(:final subscriptionId, :final oldRowsJson) =>
        DeleteEvent(subscriptionId: subscriptionId, oldRowsJson: oldRowsJson),
      gen.DartChangeEvent_Error(
        :final subscriptionId,
        :final code,
        :final message
      ) =>
        SubscriptionError(
            subscriptionId: subscriptionId, code: code, message: message),
    };

    if (changeEvent case SubscriptionError error) {
      onError?.call(error);
    }
    if (onCheckpoint != null) {
      final checkpoint = _checkpointFromChangeEvent(changeEvent);
      if (checkpoint != null) onCheckpoint(checkpoint);
    }
    return changeEvent;
  }

  static List<T> _fromBridgeLiveRowsEvent<T>(
    gen.DartLiveRowsEvent event, {
    T Function(Map<String, KalamCellValue> row)? mapRow,
    void Function(LiveCheckpoint checkpoint)? onCheckpoint,
  }) {
    return switch (event) {
      gen.DartLiveRowsEvent_Rows(
        :final subscriptionId,
        :final rowsJson,
        :final lastSeqId,
      ) =>
        () {
          if (lastSeqId != null) {
            onCheckpoint?.call(
              LiveCheckpoint(
                subscriptionId: subscriptionId,
                lastVersionId: VersionId.parse(lastSeqId.toString()),
              ),
            );
          }

          return _mapLiveRows(
            _decodeTypedRows(rowsJson),
            mapRow,
          );
        }(),
      gen.DartLiveRowsEvent_Error(
        :final subscriptionId,
        :final code,
        :final message,
      ) =>
        throw SubscriptionError(
          subscriptionId: subscriptionId,
          code: code,
          message: message,
        ),
    };
  }

  static LiveCheckpoint? _checkpointFromChangeEvent(ChangeEvent event) {
    return switch (event) {
      InitialDataBatch(:final subscriptionId, :final rows) =>
        _checkpointFromRows(subscriptionId, rows),
      InsertEvent(:final subscriptionId, :final rows) => _checkpointFromRows(
          subscriptionId,
          rows,
        ),
      UpdateEvent update =>
        _checkpointFromRows(update.subscriptionId, update.rows) ??
            _checkpointFromRows(update.subscriptionId, update.oldRows),
      DeleteEvent(:final subscriptionId, :final oldRows) => _checkpointFromRows(
          subscriptionId,
          oldRows,
        ),
      AckEvent() || SubscriptionError() => null,
    };
  }

  // Reuse the event's lazily decoded rows. Checkpoint extraction and the
  // consumer must not independently decode the same JSON batch.
  static LiveCheckpoint? _checkpointFromRows(
    String subscriptionId,
    List<Map<String, KalamCellValue>> rows,
  ) {
    VersionId? maxVersionId;
    for (final row in rows) {
      final seqId = row['_version']?.asVersionId();
      if (seqId != null &&
          (maxVersionId == null || seqId.compareTo(maxVersionId) > 0)) {
        maxVersionId = seqId;
      }
    }

    if (maxVersionId == null) {
      return null;
    }
    return LiveCheckpoint(
      subscriptionId: subscriptionId,
      lastVersionId: maxVersionId,
    );
  }

  static List<Map<String, KalamCellValue>> _decodeTypedRows(
    List<String> rowsJson,
  ) {
    return rowsJson
        .map((json) => Map<String, dynamic>.from(jsonDecode(json) as Map))
        .map((row) =>
            row.map((key, value) => MapEntry(key, KalamCellValue.from(value))))
        .toList(growable: false);
  }

  static List<T> _mapLiveRows<T>(
    List<Map<String, KalamCellValue>> rows,
    T Function(Map<String, KalamCellValue> row)? mapRow,
  ) {
    final mapper = mapRow;
    if (mapper == null) {
      return rows.cast<T>();
    }
    return rows.map(mapper).toList(growable: false);
  }

  /// Resolve credentials from [provider] with bounded retries for transient
  /// errors such as network timeouts. Useful for flaky mobile networks where
  /// one failed auth lookup should not abort the whole connection attempt.
  static Future<Auth> resolveAuthWithRetry(
    AuthProvider provider, {
    int maxAttempts = 3,
    Duration initialBackoff = const Duration(milliseconds: 250),
    Duration maxBackoff = const Duration(seconds: 2),
    Future<void> Function(Duration delay)? sleep,
  }) async {
    if (maxAttempts < 1) {
      throw RangeError.range(maxAttempts, 1, null, 'maxAttempts');
    }
    if (initialBackoff.isNegative) {
      throw ArgumentError.value(
        initialBackoff,
        'initialBackoff',
        'must be >= 0',
      );
    }
    if (maxBackoff.isNegative) {
      throw ArgumentError.value(maxBackoff, 'maxBackoff', 'must be >= 0');
    }

    final wait = sleep ?? Future<void>.delayed;
    var delay = initialBackoff;

    for (var attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        return await provider();
      } catch (error, stackTrace) {
        final hasMore = attempt < maxAttempts;
        final retryable = isLikelyTransientAuthProviderError(error);
        if (!hasMore || !retryable) {
          Error.throwWithStackTrace(error, stackTrace);
        }
        if (delay > Duration.zero) {
          await wait(delay);
        }
        final doubledMs = delay.inMilliseconds * 2;
        final cappedMs = doubledMs > maxBackoff.inMilliseconds
            ? maxBackoff.inMilliseconds
            : doubledMs;
        delay = Duration(milliseconds: cappedMs);
      }
    }

    throw StateError('Unreachable: auth provider retry loop exited');
  }

  /// Best-effort classifier for transient auth-provider failures.
  ///
  /// We avoid platform-specific exception types so this works on mobile, web,
  /// and desktop targets.
  static bool isLikelyTransientAuthProviderError(Object error) {
    if (error is TimeoutException) return true;
    final message = error.toString().toLowerCase();
    const transientMarkers = <String>[
      'timeout',
      'timed out',
      'network',
      'socket',
      'connection',
      'unreachable',
      'temporar',
      '429',
      '502',
      '503',
      '504',
    ];
    return transientMarkers.any(message.contains);
  }

  Future<void> _ensureJwtForBasicAuth() async {
    if (_isDisposed) return;

    final auth = _auth;
    if (auth is! BasicAuth) return;

    if (_basicAuthExchangeInFlight != null) {
      return _basicAuthExchangeInFlight;
    }

    KalamLogger.debug(
      'auth',
      'Auto-login: exchanging basic credentials for JWT...',
    );

    final exchangeTask = () async {
      await login(auth.user, auth.password);
      KalamLogger.info('auth', 'Auto-login successful, switched to JWT auth');
    }();

    _basicAuthExchangeInFlight =
        exchangeTask.whenComplete(() => _basicAuthExchangeInFlight = null);
    return _basicAuthExchangeInFlight;
  }

  void _startConnectionEventPumpIfNeeded() {
    final handlers = _connectionHandlers;
    if (handlers == null || !handlers.hasAny || _connectionEventPump != null) {
      return;
    }

    KalamLogger.debug('events', 'Starting connection event pump');

    _connectionEventPump = () async {
      try {
        while (!_isDisposed) {
          final event = await bridge.dartNextConnectionEvent(client: _handle);
          if (_isDisposed || event == null) {
            break;
          }
          final converted = _fromBridgeConnectionEvent(event);
          KalamLogger.verbose(
            'events',
            _describeConnectionEvent(converted),
          );
          handlers.dispatch(converted);
        }
      } catch (error) {
        KalamLogger.error('events', 'Connection event pump error: $error');
        if (!_isDisposed) {
          handlers.onError?.call(
            ConnectionErrorInfo(
              message: error.toString(),
              recoverable: false,
            ),
          );
        }
      }
    }();
  }

  static ConnectionEvent _fromBridgeConnectionEvent(
    gen.DartConnectionEvent event,
  ) {
    return switch (event) {
      gen.DartConnectionEvent_Connect() => const ConnectEvent(),
      gen.DartConnectionEvent_Disconnect(:final reason) => DisconnectEvent(
          reason: DisconnectReason(
            message: reason.message,
            code: reason.code,
          ),
        ),
      gen.DartConnectionEvent_Error(:final error) => ConnectionErrorEvent(
          error: ConnectionErrorInfo(
            message: error.message,
            recoverable: error.recoverable,
          ),
        ),
      gen.DartConnectionEvent_Receive(:final message) =>
        ReceiveEvent(message: message),
      gen.DartConnectionEvent_Send(:final message) =>
        SendEvent(message: message),
    };
  }

  static String _describeConnectionEvent(ConnectionEvent event) {
    return switch (event) {
      ConnectEvent() => 'Connection opened and authenticated',
      DisconnectEvent(:final reason) => reason.code == null
          ? 'Connection closed: ${reason.message}'
          : 'Connection closed: ${reason.message} (code=${reason.code})',
      ConnectionErrorEvent(:final error) =>
        'Connection error (recoverable=${error.recoverable}): ${error.message}',
      ReceiveEvent(:final message) =>
        'Receive: ${_summarizeWireMessage(message)}',
      SendEvent(:final message) => 'Send: ${_summarizeWireMessage(message)}',
    };
  }

  static String _summarizeWireMessage(String message) {
    final trimmed = message.trim();
    if (trimmed.isEmpty) {
      return 'empty payload';
    }

    if (trimmed == '[ping]') {
      return 'keepalive ping';
    }

    try {
      final decoded = jsonDecode(trimmed);
      if (decoded is Map<String, dynamic>) {
        final type = decoded['type'];
        final subId = decoded['subscription_id'] ?? decoded['subscriptionId'];
        final status = decoded['status'];
        final code = decoded['code'];

        final parts = <String>[];
        if (type != null) parts.add('type=$type');
        if (subId != null) parts.add('sub=$subId');
        if (status != null) parts.add('status=$status');
        if (code != null) parts.add('code=$code');

        if (parts.isNotEmpty) {
          return '${parts.join(', ')} | raw=${_truncateForLog(trimmed, 180)}';
        }
      }
    } catch (_) {}

    return _truncateForLog(trimmed, 180);
  }

  static String _truncateForLog(String value, int maxChars) {
    if (value.length <= maxChars) {
      return value;
    }
    return '${value.substring(0, maxChars)}…';
  }
}
