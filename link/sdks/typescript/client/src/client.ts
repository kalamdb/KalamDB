/**
 * KalamDBClient — TypeScript wrapper around the WASM bindings
 *
 * Most network I/O (queries, subscriptions, authentication)
 * goes through the compiled Rust/WASM `KalamClient`. File uploads use direct
 * fetch() + FormData for better browser compatibility.
 */

import init, {
  decodeRoutineResult,
  encodeRoutineRequest,
  KalamClient as WasmClient,
} from '../wasm/kalam_client.js';

import { syncResult, type SyncEvent, type SyncOptions } from './sync.js';
import type { AuthCredentials, AuthProvider } from './auth.js';
import { buildAuthHeader } from './auth.js';
import {
  routineArgumentsJson,
  routineErrorFromPayload,
  routineInvokeHeaders,
  routineRequestBody,
} from './routine_codec.js';
import { resolveAuthProviderWithRetry } from './helpers/auth_provider_retry.js';
import {
  defaultRowKey,
  lastVersionIdFromSubscriptionEvent,
  type NormalizedSubscriptionEvent,
  normalizeLiveEventsOptions,
  normalizeLiveOptions,
  normalizeLiveRowsWasmEvent,
  normalizeSubscriptionEvent,
  readSubscriptionInfos,
  rememberLearnedVersionDomain,
  removeMaterializedRows,
  trackSubscriptionMetadata,
  upsertLimited,
  versionDomainFromSubscriptionEvent,
  withLearnedVersionDomain,
} from './helpers/subscription_helpers.js';

import type {
  ClientOptions,
  ConnectionError,
  LiveCallback,
  LiveCheckpoint,
  LiveEventsCallback,
  LiveEventsOptions,
  LiveOptions,
  LogEntry,
  LogListener,
  LoginResponse,
  OnConnectCallback,
  OnDisconnectCallback,
  VersionDomain,
  OnErrorCallback,
  OnReceiveCallback,
  OnSendCallback,
  QueryResponse,
  SubscriptionErrorEvent,
  Unsubscribe,
  UploadProgress,
  UserId,
  ServerMessage,
  SubscriptionInfo,
} from './types.js';

import { LogLevel } from './types.js';
import { VersionId } from './version_id.js';
import { LiveQueryController } from './live/controller.js';
import type { LiveQueryControllerOptions } from './live/controller.js';
import type { LiveQueryDescriptor } from './live/descriptor.js';

import { wrapRowMap } from './cell_value.js';
import type { RowData } from './cell_value.js';

import {
  FileRefContext,
  KalamRow,
  wrapRows,
} from './file_ref.js';

// Re-export so consumers of client.ts don't need a separate file_ref import.
export { KalamRow, wrapRows };
export type { FileRefContext };

type DynamicImport = (specifier: string) => Promise<Record<string, unknown>>;

type NodeProcessShim = {
  versions?: {
    node?: string;
  };
};

type NodeWindowShim = {
  location?: {
    protocol: string;
    hostname: string;
    port: string;
    href: string;
  };
  fetch?: typeof fetch;
};

type NodeFsPromisesShim = {
  readFile(path: string): Promise<BufferSource>;
};

type NodeUrlShim = {
  fileURLToPath(url: URL): string;
};

type WasmAuthProviderResult = { jwt: { token: string } };

const dynamicImport = new Function(
  'specifier',
  'return import(specifier)',
) as DynamicImport;

function normalizeNamespace(namespace?: string): string | undefined {
  const trimmed = namespace?.trim();
  return trimmed ? trimmed : undefined;
}

function getNodeProcess(): NodeProcessShim | undefined {
  const runtime = globalThis as typeof globalThis & {
    process?: NodeProcessShim;
  };
  return runtime.process;
}

function isNodeRuntime(): boolean {
  return Boolean(getNodeProcess()?.versions?.node);
}

function formatErrorMessage(error: unknown): string {
  if (error instanceof Error) {
    const details: string[] = [];
    const errorWithCode = error as Error & { code?: unknown; cause?: unknown };
    if (typeof errorWithCode.code === 'string' || typeof errorWithCode.code === 'number') {
      details.push(`code=${String(errorWithCode.code)}`);
    }
    if (errorWithCode.cause !== undefined) {
      details.push(`cause=${formatErrorMessage(errorWithCode.cause)}`);
    }
    return details.length > 0
      ? `${error.message} (${details.join(', ')})`
      : error.message;
  }
  if (typeof error === 'string') {
    return error;
  }
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

function connectionHint(message: string, recoverable: boolean, authUser?: string): string {
  const normalized = message.toLowerCase();
  if (
    normalized.includes('invalid url')
    || normalized.includes('relative url')
    || normalized.includes('base url')
    || normalized.includes('url parse')
  ) {
    return 'Check the configured KalamDB URL. Use an absolute http:// or https:// base URL that the client can reach.';
  }
  if (
    normalized.includes('401')
    || normalized.includes('403')
    || normalized.includes('unauthorized')
    || normalized.includes('authentication')
    || normalized.includes('token')
    || normalized.includes('invalid credentials')
  ) {
    return authUser
      ? 'Verify the configured auth user and password or JWT token. Basic auth must login() successfully before opening realtime connections.'
      : 'Verify the configured JWT token or auth provider before retrying the connection.';
  }
  return recoverable
    ? 'Verify KalamDB is running and reachable at the configured URL from this client, then retry.'
    : 'Review the connection configuration and authentication settings for this client.';
}

const REPORTED_CONNECTION_ERROR = Symbol.for('kalamdb.connectionErrorReported');

const BUNDLED_BROWSER_WASM_URL = new URL('../wasm/kalam_client_bg.wasm', import.meta.url).href;

/* ================================================================== */
/*  KalamDBClient                                                     */
/* ================================================================== */

/**
 * KalamDB Client — type-safe interface to KalamDB
 *
 * Features:
 * - SQL query execution (via WASM)
 * - Real-time WebSocket subscriptions
 * - Multiple auth methods (Basic, JWT)
 * - Cross-platform (Node.js & Browser)
 * - Subscription tracking & management
 *
 * @example
 * ```typescript
 * import { createClient, Auth } from '@kalamdb/client';
 *
 * const client = createClient({
 *   url: 'http://localhost:2900',
 *   authProvider: async () => Auth.basic('alice', 'password123'),
 * });
 *
 * const users = await client.query('SELECT * FROM users WHERE active = true');
 * console.log(users.results[0].rows);
 *
 * const unsubscribe = await client.liveEvents('SELECT * FROM messages', (event) => {
 *   if (event.type === 'change') console.log('New:', event.rows);
 * });
 *
 * await unsubscribe();
 * await client.disconnect();
 * ```
 */

export { KalamRoutineError } from './routine_codec.js';

export class KalamDBClient {
  private wasmClient: WasmClient | null = null;
  private initialized = false;
  private initializing: Promise<void> | null = null;
  private connecting: Promise<void> | null = null;
  private url: string;
  /** Current auth state — resolved lazily from authProvider during initialization. */
  private auth: AuthCredentials | null = null;
  private _authProvider: AuthProvider;
  private authProviderMaxAttempts: number;
  private authProviderInitialBackoffMs: number;
  private authProviderMaxBackoffMs: number;
  private disableCompression: boolean;
  private wasmUrl?: string | BufferSource;
  private wsLazyConnect: boolean;
  private pingIntervalMs: number;
  private namespace?: string;
  private autoReconnectEnabled = true;
  /** Serialize direct WASM calls because the underlying bindings are not re-entrant. */
  private wasmCallQueue: Promise<unknown> = Promise.resolve();
  private readonly reportedErrors = new WeakSet<object>();

  /** Current minimum log level. */
  private _logLevel: LogLevel;
  /** Optional log listener for redirecting SDK logs. */
  private _logListener?: LogListener;

  /** Local metadata only; WASM remains the source of truth for live subscription state. */
  private subscriptionMetadata = new Map<string, { tableName: string; createdAtMs: number }>();
  /**
   * SHARED-table resume domains keyed by SQL.
   * Survives `login()` / `replaceWasmClient()` which recreate the WASM client.
   */
  private learnedVersionDomains = new Map<string, VersionDomain>();

  /** Connection lifecycle event handlers */
  private _onConnect?: OnConnectCallback;
  private _onDisconnect?: OnDisconnectCallback;
  private _onConnectionError?: OnErrorCallback;
  private _onError?: OnErrorCallback;
  private _onReceive?: OnReceiveCallback;
  private _onSend?: OnSendCallback;

  /**
   * Create a new KalamDB client
   *
   * @param options - Client options with URL and authProvider
   * @throws Error if url or authProvider is missing
   *
   * @example
   * ```typescript
  * import { KalamDBClient, Auth } from '@kalamdb/client';
   *
   * const client = new KalamDBClient({
   *   url: 'http://localhost:2900',
   *   authProvider: async () => Auth.basic('admin', 'secret'),
   * });
   * ```
   */
  constructor(options: ClientOptions) {
    if (!options.url) throw new Error('KalamDBClient: url is required');
    if (!options.authProvider) {
      throw new Error('KalamDBClient: authProvider is required');
    }

    this.url = options.url;
    this._authProvider = options.authProvider;
    this.authProviderMaxAttempts = options.authProviderMaxAttempts ?? 3;
    this.authProviderInitialBackoffMs = options.authProviderInitialBackoffMs ?? 250;
    this.authProviderMaxBackoffMs = options.authProviderMaxBackoffMs ?? 2000;
    this.disableCompression = options.disableCompression ?? false;
    this.wasmUrl = options.wasmUrl;
    this.wsLazyConnect = options.wsLazyConnect ?? true;
    this.pingIntervalMs = options.pingIntervalMs ?? 5_000;
    this.namespace = normalizeNamespace(options.namespace);
    this._logLevel = options.logLevel ?? LogLevel.Warn;
    this._logListener = options.logListener;
    this._onConnect = options.onConnect;
    this._onDisconnect = options.onDisconnect;
    this._onConnectionError = options.onConnectionError;
    this._onError = options.onError;
    this._onReceive = options.onReceive;
    this._onSend = options.onSend;
  }

  private serializeWasmCall<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.wasmCallQueue.then(fn, fn);
    this.wasmCallQueue = result.catch(() => {});
    return result;
  }

  /* ---------------------------------------------------------------- */
  /*  Logging                                                         */
  /* ---------------------------------------------------------------- */

  /**
   * Set the minimum log level at runtime.
   *
   * @example
   * ```typescript
   * client.setLogLevel(LogLevel.Debug);
   * ```
   */
  setLogLevel(level: LogLevel): void {
    this._logLevel = level;
  }

  /**
   * Set a log listener to redirect SDK logs.
   *
   * @example
   * ```typescript
   * client.setLogListener((entry) => myLogger.log(entry.message));
   * ```
   */
  setLogListener(listener: LogListener | undefined): void {
    this._logListener = listener;
  }

  /** @internal Emit a log entry if at or above the configured level. */
  private log(level: LogLevel, tag: string, message: string): void {
    if (level < this._logLevel) return;
    const entry: LogEntry = {
      level,
      tag,
      message,
      timestamp: new Date().toISOString(),
    };
    if (this._logListener) {
      this._logListener(entry);
      return;
    }
    const prefix = `[@kalamdb/client] [${LogLevel[level]?.toUpperCase() ?? level}] [${tag}]`;
    switch (level) {
      case LogLevel.Error:
        console.error(prefix, message);
        break;
      case LogLevel.Warn:
        console.warn(prefix, message);
        break;
      case LogLevel.Debug:
      case LogLevel.Verbose:
        // console.debug may be swallowed in some environments
        console.log(prefix, message);
        break;
      default:
        console.log(prefix, message);
    }
  }

  /* ---------------------------------------------------------------- */
  /*  Auth helpers                                                    */
  /* ---------------------------------------------------------------- */

  /** Get the current authentication type, or null before authProvider resolves. */
  getAuthType(): 'basic' | 'jwt' | null {
    return this.auth?.type ?? null;
  }

  /* ---------------------------------------------------------------- */
  /*  Lifecycle                                                       */
  /* ---------------------------------------------------------------- */

  /**
   * Initialize WASM module and create client instance.
   * Called automatically before the first operation that requires it.
   */
  async initialize(): Promise<void> {
    await this.ensureInitialized();

    // Eager connect: when wsLazyConnect is false, connect immediately.
    if (!this.wsLazyConnect) {
      this.log(LogLevel.Debug, 'init', 'wsLazyConnect=false — connecting eagerly...');
      await this.connectInternal();
    }
  }

  private async ensureInitialized(): Promise<void> {
    if (this.initialized) return;
    if (this.initializing) return this.initializing;

    this.initializing = (async () => {
      if (!this.wasmUrl && !isNodeRuntime()) {
        this.wasmUrl = BUNDLED_BROWSER_WASM_URL;
      }

      await this.ensureNodeRuntimeCompat();
      this.log(LogLevel.Debug, 'init', 'Starting WASM initialization...');

      if (this.wasmUrl) {
        const kind = typeof this.wasmUrl === 'string' ? 'URL' : 'buffer';
        this.log(LogLevel.Debug, 'init', `Loading WASM from explicit ${kind}`);
        await init({ module_or_path: this.wasmUrl });
      } else {
        this.log(LogLevel.Debug, 'init', 'Loading WASM from default path');
        await init();
      }

      // Resolve initial credentials from the authProvider.
      this.log(LogLevel.Debug, 'init', 'Resolving initial credentials from authProvider...');
      const initialCreds = await resolveAuthProviderWithRetry(this._authProvider, {
        maxAttempts: this.authProviderMaxAttempts,
        initialBackoffMs: this.authProviderInitialBackoffMs,
        maxBackoffMs: this.authProviderMaxBackoffMs,
      });
      this.auth = initialCreds;
      this.log(LogLevel.Debug, 'init', `Initial credentials resolved: type=${initialCreds.type}`);

      switch (initialCreds.type) {
        case 'basic':
          // Keep basic credentials in TypeScript and exchange them for JWT
          // before the first authenticated operation.
          this.wasmClient = WasmClient.anonymous(this.url);
          this.log(LogLevel.Debug, 'init', 'Created JWT-less WASM placeholder for basic auth bootstrap');
          break;
        case 'jwt':
          this.wasmClient = WasmClient.withJwt(this.url, initialCreds.token);
          this.log(LogLevel.Debug, 'init', 'Created WASM client with JWT auth');
          break;
      }

      // Wire authProvider for WebSocket (re-)connections.
      this.log(LogLevel.Debug, 'init', 'Wiring async auth provider');
      this.attachWasmClientState();

      this.initialized = true;
      this.log(LogLevel.Info, 'init', 'WASM initialization complete');
    })();

    try {
      await this.initializing;
    } catch (error) {
      this.reportConnectionFailure(error, 'Failed to initialize WASM client', false);
      this.log(LogLevel.Error, 'init', `WASM initialization failed: ${error}`);
      throw new Error(`Failed to initialize WASM client: ${error}`);
    } finally {
      this.initializing = null;
    }
  }

  /**
   * Connect to KalamDB server via WebSocket.
   *
   * This is managed internally — you do not need to call it.
   * When `wsLazyConnect` is `true` (default), the SDK connects
  * automatically on the first `live()`, `liveTable()`, or `liveEvents()` call.
   * When `wsLazyConnect` is `false`, the SDK connects during
   * `initialize()`.
   *
   * When using Basic auth, `login()` is called automatically to exchange
   * credentials for a JWT before opening the WebSocket.
   *
   * @internal
   */
  private async connectInternal(): Promise<void> {
    // Deduplicate concurrent connectInternal() calls — only one handshake at a time.
    if (this.connecting) return this.connecting;

    this.connecting = (async () => {
      try {
        this.log(LogLevel.Info, 'connection', `Connecting to ${this.url}...`);
        await this.ensureInitialized();

        // Auto-login: exchange Basic credentials for JWT before WebSocket connect.
        if (this.auth?.type === 'basic') {
          this.log(LogLevel.Debug, 'auth', 'Auto-login: exchanging basic creds for JWT...');
          await this.login();
          this.log(LogLevel.Debug, 'auth', 'Auto-login successful');
        }

        const wasmClient = this.wasmClient;
        if (!wasmClient) throw new Error('WASM client not initialized');
        wasmClient.setAutoReconnect(this.autoReconnectEnabled);

        // Always forward the effective ping interval so the TS and WASM
        // defaults cannot silently drift apart.
        this.log(LogLevel.Debug, 'connection', `Setting ping interval to ${this.pingIntervalMs}ms`);
        wasmClient.setPingInterval?.(this.pingIntervalMs);

        await this.serializeWasmCall(() => wasmClient.connect());
        this.log(LogLevel.Info, 'connection', `Connected to ${this.url} successfully`);
      } catch (error) {
        this.reportConnectionFailure(error, 'Failed to connect to KalamDB', this.isRecoverableConnectionError(error));
        throw error;
      } finally {
        this.connecting = null;
      }
    })();

    return this.connecting;
  }

  /**
   * Ensure the WebSocket connection is established.
   *
   * Safe to call multiple times — deduplicates concurrent connect attempts.
   * @internal
   */
  private async ensureConnected(): Promise<void> {
    if (!this.isConnected()) {
      await this.connectInternal();
    }
  }

  /**
   * Explicitly establish or restore the shared WebSocket connection.
   *
   * This preserves any stored subscription state in the underlying WASM
   * client, so reconnecting an existing instance can resume live queries.
   */
  async connect(): Promise<void> {
    await this.connectInternal();
  }

  /** Disconnect and clean up all subscriptions */
  async disconnect(): Promise<void> {
    this.log(LogLevel.Info, 'connection', 'Disconnecting...');
    this.clearSubscriptionMetadata();
    const wasmClient = this.wasmClient;
    if (!wasmClient) {
      return;
    }

    try {
      await wasmClient.disconnect();
      await new Promise((resolve) => setTimeout(resolve, 0));
    } finally {
      this.log(LogLevel.Debug, 'connection', 'Disconnected and subscriptions cleared');
    }
  }

  /**
   * Permanently tear down the current WASM client instance and release resources.
   *
   * Unlike `disconnect()`, this also frees the underlying WASM object and clears
   * local client state so long-lived Node.js processes and test runners do not
   * retain dormant sockets or callbacks after a suite completes.
   *
   * The client may be initialized again later if needed.
   */
  async shutdown(): Promise<void> {
    this.log(LogLevel.Info, 'connection', 'Shutting down client...');

    const wasmClient = this.wasmClient;
    this.wasmClient = null;
    this.initialized = false;
    this.connecting = null;
    this.clearSubscriptionMetadata();
    this.learnedVersionDomains.clear();

    if (!wasmClient) {
      return;
    }

    try {
      await wasmClient.disconnect();
      await new Promise((resolve) => setTimeout(resolve, 0));
    } finally {
      if (typeof wasmClient.free === 'function') {
        wasmClient.free();
      }
      this.log(LogLevel.Debug, 'connection', 'Client shutdown complete');
    }
  }

  /**
   * Async dispose — enables `await using client = createClient(...)`.
   *
   * Automatically disconnects and cleans up all subscriptions when the
   * variable goes out of scope. Requires Node 20+ or a modern browser
   * with Explicit Resource Management support.
   *
   * @example
   * ```typescript
   * async function demo() {
   *   await using client = createClient({ url, auth });
   *   // ... use client ...
   * } // client.disconnect() called automatically here
   * ```
   */
  async [Symbol.asyncDispose](): Promise<void> {
    await this.shutdown();
  }

  /**
   * Sync dispose — enables `using client = createClient(...)`.
   *
   * Fires disconnect as fire-and-forget (best-effort) since `using`
   * does not await. Prefer `await using` for reliable cleanup.
   */
  [Symbol.dispose](): void {
    void this.shutdown();
  }

  /** Whether the WebSocket connection is active */
  isConnected(): boolean {
    return this.wasmClient?.isConnected() ?? false;
  }

  /* ---------------------------------------------------------------- */
  /*  Connection Event Handlers                                       */
  /* ---------------------------------------------------------------- */

  /**
   * Register a handler called when the WebSocket connection is established.
   *
   * Can also be set via `ClientOptions.onConnect` at construction time.
   *
   * @example
   * ```typescript
   * client.onConnect(() => console.log('Connected!'));
   * ```
   */
  onConnect(callback: OnConnectCallback): void {
    this._onConnect = callback;
    if (this.wasmClient) {
      this.wasmClient.onConnect(callback);
    }
  }

  /**
   * Register a handler called when the WebSocket connection is closed.
   *
   * Can also be set via `ClientOptions.onDisconnect` at construction time.
   *
   * @example
   * ```typescript
   * client.onDisconnect((reason) => console.log('Disconnected:', reason.message));
   * ```
   */
  onDisconnect(callback: OnDisconnectCallback): void {
    this._onDisconnect = callback;
    if (this.wasmClient) {
      this.wasmClient.onDisconnect(callback as unknown as Function);
    }
  }

  /**
   * Register a handler called when a connection error occurs.
   *
   * Can also be set via `ClientOptions.onError` at construction time.
   *
   * @example
   * ```typescript
   * client.onError((err) => console.error('Error:', err.message));
   * ```
   */
  onError(callback: OnErrorCallback): void {
    this._onError = callback;
    if (this.wasmClient) {
      this.wasmClient.onError(this.createConnectionErrorHandler() as unknown as Function);
    }
  }

  /**
   * Register a handler called when a connection or connect-time auth error occurs.
   */
  onConnectionError(callback: OnErrorCallback): void {
    this._onConnectionError = callback;
    if (this.wasmClient) {
      this.wasmClient.onError(this.createConnectionErrorHandler() as unknown as Function);
    }
  }

  /**
   * Register a debug handler called for every raw message received from the server.
   *
   * Can also be set via `ClientOptions.onReceive` at construction time.
   *
   * @example
   * ```typescript
   * client.onReceive((msg) => console.log('[RECV]', msg));
   * ```
   */
  onReceive(callback: OnReceiveCallback): void {
    this._onReceive = callback;
    if (this.wasmClient) {
      this.wasmClient.onReceive(callback as unknown as Function);
    }
  }

  /**
   * Register a debug handler called for every raw message sent to the server.
   *
   * Can also be set via `ClientOptions.onSend` at construction time.
   *
   * @example
   * ```typescript
   * client.onSend((msg) => console.log('[SEND]', msg));
   * ```
   */
  onSend(callback: OnSendCallback): void {
    this._onSend = callback;
    if (this.wasmClient) {
      this.wasmClient.onSend(callback as unknown as Function);
    }
  }

  /** @internal Wire stored event handler callbacks to the WASM client */
  private applyEventHandlers(): void {
    if (!this.wasmClient) return;
    this.log(LogLevel.Debug, 'events', 'Wiring connection event handlers to WASM client');
    if (this._onConnect) this.wasmClient.onConnect(this._onConnect);
    if (this._onDisconnect) this.wasmClient.onDisconnect(this._onDisconnect as unknown as Function);
    this.wasmClient.onError(this.createConnectionErrorHandler() as unknown as Function);
    if (this._onReceive) this.wasmClient.onReceive(this._onReceive as unknown as Function);
    if (this._onSend) this.wasmClient.onSend(this._onSend as unknown as Function);
  }

  /* ---------------------------------------------------------------- */
  /*  Reconnection                                                    */
  /* ---------------------------------------------------------------- */

  /** Enable/disable automatic reconnection */
  setAutoReconnect(enabled: boolean): void {
    this.autoReconnectEnabled = enabled;
    this.requireInit();
    this.wasmClient!.setAutoReconnect(enabled);
  }

  /** Set reconnection delay (initial + max for exponential back-off) */
  setReconnectDelay(initialDelayMs: number, maxDelayMs: number): void {
    this.requireInit();
    this.wasmClient!.setReconnectDelay(BigInt(initialDelayMs), BigInt(maxDelayMs));
  }

  /** Set max reconnection attempts (0 = infinite) */
  setMaxReconnectAttempts(maxAttempts: number): void {
    this.requireInit();
    this.wasmClient!.setMaxReconnectAttempts(maxAttempts);
  }

  /** Current reconnection attempt count (resets after success) */
  getReconnectAttempts(): number {
    this.requireInit();
    return this.wasmClient!.getReconnectAttempts();
  }

  /** Whether a reconnection is currently in progress */
  isReconnecting(): boolean {
    this.requireInit();
    return this.wasmClient!.isReconnecting();
  }

  /** Last received row version for a subscription */
  getLastVersionId(subscriptionId: string): import('./version_id.js').VersionId | undefined {
    this.requireInit();
    const raw = this.wasmClient!.getLastVersionId(subscriptionId);
    if (raw === null || raw === undefined) return undefined;
    try {
      return VersionId.from(raw);
    } catch {
      return undefined;
    }
  }

  /* ---------------------------------------------------------------- */
  /*  Queries                                                         */
  /* ---------------------------------------------------------------- */

  /**
   * Execute a SQL query with optional parameters.
   *
   * @example
   * ```typescript
   * const result = await client.query('SELECT * FROM users WHERE id = $1', [42]);
   * ```
   */
  async query(sql: string, params?: unknown[]): Promise<QueryResponse> {
    await this.initialize();
    await this.ensureJwtForBasicAuth();
    const wasmClient = this.wasmClient;
    if (!wasmClient) throw new Error('WASM client not initialized');

    const resultStr = await this.serializeWasmCall(() => (
      params?.length
        ? wasmClient.queryWithParams(sql, JSON.stringify(params))
        : wasmClient.query(sql)
    ));

    return JSON.parse(resultStr) as QueryResponse;
  }

  /**
   * Invoke a generated routine through the function HTTP route.
   *
   * JSON is the explicit external representation. The descriptor names the
   * routine; this method does not build SQL.
   */
  async invokeRoutine<I, O>(
    descriptor: {
      readonly epoch: number;
      readonly schema: string;
      readonly name: string;
      readonly revision?: string;
      readonly params?: readonly { readonly name: string; readonly slot: number; readonly json?: boolean }[];
    },
    input: I,
    options?: {
      readonly signal?: AbortSignal;
      readonly timeoutMs?: number;
      readonly idempotencyKey?: string;
      readonly format?: 'binary' | 'json';
    },
  ): Promise<O> {
    await this.initialize();
    await this.ensureJwtForBasicAuth();
    const binary = options?.format !== 'json';
    const headers = routineInvokeHeaders({
      epoch: descriptor.epoch,
      revision: descriptor.revision,
      idempotencyKey: options?.idempotencyKey,
      binary,
    });
    const authHeader = buildAuthHeader(this.auth);
    if (authHeader) headers.Authorization = authHeader;

    const controller = new AbortController();
    if (options?.signal) {
      if (options.signal.aborted) controller.abort();
      else options.signal.addEventListener('abort', () => controller.abort(), { once: true });
    }
    const timer = options?.timeoutMs === undefined
      ? undefined
      : setTimeout(() => controller.abort(), options.timeoutMs);

    try {
      const response = await fetch(
        `${this.url}/v1/functions/${encodeURIComponent(descriptor.schema)}/${encodeURIComponent(descriptor.name)}`,
        {
          method: 'POST',
          headers,
          body: binary
            ? routineRequestBody(encodeRoutineRequest(
              routineArgumentsJson(input),
              JSON.stringify(descriptor.params ?? []),
            ))
            : JSON.stringify({
              epoch: descriptor.epoch,
              arguments: input ?? null,
            }),
          signal: controller.signal,
        },
      );
      if (!response.ok) {
        const text = await response.text();
        let payload: unknown = null;
        if (text.length > 0) {
          try {
            payload = JSON.parse(text) as unknown;
          } catch {
            payload = { message: text };
          }
        }
        throw routineErrorFromPayload(response.status, payload);
      }
      if (binary) {
        return decodeRoutineResult(new Uint8Array(await response.arrayBuffer())) as O;
      }
      const text = await response.text();
      return (text.length === 0 ? null : JSON.parse(text)) as O;
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private static escapeSqlStringLiteral(value: string): string {
    return value.replace(/'/g, "''");
  }

  private static stripTrailingSemicolonsAndWhitespace(sql: string): string {
    let end = sql.length;
    while (end > 0) {
      const ch = sql.charCodeAt(end - 1);
      // space, tab, LF, CR, semicolon
      if (ch === 0x20 || ch === 0x09 || ch === 0x0a || ch === 0x0d || ch === 0x3b) {
        end -= 1;
        continue;
      }
      break;
    }
    return sql.slice(0, end);
  }

  private static wrapExecuteAsUser(sql: string, user: string): string {
    const inner = KalamDBClient.stripTrailingSemicolonsAndWhitespace(sql.trim());
    if (!inner) {
      throw new Error('executeAsUser requires a non-empty SQL statement');
    }
    const escapedUser = KalamDBClient.escapeSqlStringLiteral(user.trim());
    if (!escapedUser) {
      throw new Error('executeAsUser requires a non-empty user');
    }
    return `EXECUTE AS USER '${escapedUser}' (${inner})`;
  }

  /**
  * Execute a single SQL statement with an AS USER wrapper.
  *
  * KalamDB authorizes cross-user targets with its EXECUTE AS USER role matrix.
  * Regular users can only target themselves. The wrapper is valid for USER
  * and STREAM tables; SHARED tables use their table policy directly.
   *
   * Wraps the SQL using:
   * `EXECUTE AS USER 'user' ( <single statement> )`
   */
  async executeAsUser(
    sql: string,
    user: UserId | string,
    params?: unknown[],
  ): Promise<QueryResponse> {
    const wrappedSql = KalamDBClient.wrapExecuteAsUser(sql, String(user));
    return this.query(wrappedSql, params);
  }

  /**
   * Execute a SQL query with file uploads (FILE datatype).
   *
   * Uses `fetch()` + multipart/form-data for reliable file upload handling.
   * Auth header is added automatically from WASM client's auth state.
   *
   * @example
   * ```typescript
   * await client.queryWithFiles(
   *   'INSERT INTO users (name, avatar) VALUES ($1, FILE("avatar"))',
   *   { avatar: fileBlob },
   *   ['Alice'],
   * );
   * ```
   */
  async queryWithFiles(
    sql: string,
    files: Record<string, File | Blob>,
    params?: unknown[],
    onProgress?: (progress: UploadProgress) => void,
  ): Promise<QueryResponse> {
    await this.initialize();
    await this.ensureJwtForBasicAuth();

    const formData = new FormData();
    formData.append('sql', sql);

    if (params?.length) {
      formData.append('params', JSON.stringify(params));
    }

    if (this.namespace) {
      formData.append('namespace_id', this.namespace);
    }

    for (const [name, file] of Object.entries(files)) {
      const filename = file instanceof File ? file.name : name;
      formData.append(`file:${name}`, file, filename);
    }

    const headers: Record<string, string> = {};
    const authHeader = buildAuthHeader(this.auth);
    if (authHeader) headers['Authorization'] = authHeader;

    if (onProgress && typeof XMLHttpRequest !== 'undefined') {
      const entries = Object.entries(files);
      const sizes = entries.map(([, file]) => file.size || 0);
      const totalBytes = sizes.reduce((sum, size) => sum + size, 0);

      return await new Promise<QueryResponse>((resolve, reject) => {
        const xhr = new XMLHttpRequest();
        xhr.open('POST', `${this.url}/v1/api/sql`);
        if (authHeader) {
          xhr.setRequestHeader('Authorization', authHeader);
        }
        xhr.upload.onprogress = (event) => {
          if (!event.lengthComputable || totalBytes === 0) return;
          const loaded = Math.min(event.loaded, totalBytes);
          let cumulative = 0;
          let fileIndex = 0;
          while (fileIndex < sizes.length && loaded > cumulative + sizes[fileIndex]) {
            cumulative += sizes[fileIndex];
            fileIndex += 1;
          }
          const currentSize = sizes[fileIndex] || 1;
          const currentLoaded = Math.min(Math.max(loaded - cumulative, 0), currentSize);
          const percent = Math.min(100, Math.round((currentLoaded / currentSize) * 100));
          const [fileName] = entries[fileIndex] || ['unknown'];
          onProgress({
            file_index: fileIndex + 1,
            total_files: entries.length,
            file_name: fileName,
            bytes_sent: currentLoaded,
            total_bytes: currentSize,
            percent,
          });
        };
        xhr.onload = () => {
          try {
            const result = JSON.parse(xhr.responseText) as QueryResponse;
            if (xhr.status < 200 || xhr.status >= 300 || result.status !== 'success') {
              reject(new Error(result.error?.message || `Upload failed: ${xhr.status}`));
              return;
            }
            resolve(result);
          } catch (error) {
            reject(error instanceof Error ? error : new Error('Upload failed'));
          }
        };
        xhr.onerror = () => reject(new Error('Upload failed'));
        xhr.send(formData);
      });
    }

    const response = await fetch(`${this.url}/v1/api/sql`, {
      method: 'POST',
      headers,
      body: formData,
    });

    const result = (await response.json()) as QueryResponse;

    // Auto-refresh on TOKEN_EXPIRED: re-login and refresh auth for next requests.
    // Multipart uploads can't be replayed so we don't retry, but we refresh auth
    // so subsequent requests succeed.
    if (result.status === 'error' && result.error?.code === 'TOKEN_EXPIRED') {
      this.log(LogLevel.Warn, 'auth', 'TOKEN_EXPIRED on file upload — refreshing credentials');
      await this.reauthenticateFromAuthProvider();
    }

    if (!response.ok && result.status !== 'success') {
      throw new Error(result.error?.message || `Upload failed: ${response.status}`);
    }

    return result;
  }

  /* ---------------------------------------------------------------- */
  /*  Convenience Helpers                                             */
  /* ---------------------------------------------------------------- */

  /**
   * Insert data into a table.
   *
   * @example
   * ```typescript
   * await client.insert('todos', { title: 'Buy groceries', completed: false });
   * ```
   */
  async insert(tableName: string, data: Record<string, unknown>): Promise<QueryResponse> {
    await this.initialize();
    await this.ensureJwtForBasicAuth();
    const wasmClient = this.wasmClient;
    if (!wasmClient) throw new Error('WASM client not initialized');
    const resultStr = await this.serializeWasmCall(
      () => wasmClient.insert(tableName, JSON.stringify(data)),
    );
    return JSON.parse(resultStr) as QueryResponse;
  }

  /**
   * Delete a row by ID.
   *
   * @example
   * ```typescript
   * await client.delete('todos', '123456789');
   * ```
   */
  async delete(tableName: string, rowId: string | number): Promise<void> {
    await this.initialize();
    await this.ensureJwtForBasicAuth();
    const wasmClient = this.wasmClient;
    if (!wasmClient) throw new Error('WASM client not initialized');
    await this.serializeWasmCall(() => wasmClient.delete(tableName, String(rowId)));
  }

  /**
   * Update a row by ID.
   *
   * @example
   * ```typescript
   * await client.update('chat.messages', '123', { status: 'delivered' });
   * ```
   */
  async update(
    tableName: string,
    rowId: string | number,
    data: Record<string, unknown>,
  ): Promise<QueryResponse> {
    const entries = Object.entries(data);
    if (entries.length === 0) {
      throw new Error('update() requires at least one column value');
    }

    const assignments = entries.map(([column], index) => (
      `${KalamDBClient.quoteSqlIdentifier(column)} = $${index + 1}`
    ));
    const params = entries.map(([, value]) => value);
    params.push(rowId);

    const idParam = entries.length + 1;
    const sql = `UPDATE ${KalamDBClient.quoteQualifiedIdentifier(tableName)} SET ${assignments.join(', ')} WHERE "id" = $${idParam}`;
    return this.query(sql, params);
  }

  private static quoteSqlIdentifier(identifier: string): string {
    const trimmed = identifier.trim();
    if (!trimmed) {
      throw new Error('SQL identifier cannot be empty');
    }
    return `"${trimmed.replace(/"/g, '""')}"`;
  }

  private static quoteQualifiedIdentifier(identifierPath: string): string {
    const parts = identifierPath.split('.');
    if (parts.some((part) => part.trim().length === 0)) {
      throw new Error('SQL identifier path cannot contain empty segments');
    }
    return parts.map((part) => KalamDBClient.quoteSqlIdentifier(part)).join('.');
  }

  /**
   * Extract `named_rows` from a query response and wrap each cell as `KalamCellValue`.
   *
   * The Rust WASM layer pre-computes `named_rows` (schema → map) so SDKs
   * don't need to perform the transformation themselves.
   * @internal
   */
  private static namedRows(response: QueryResponse): RowData[] {
    const result = response.results?.[0];
    const raw = result?.named_rows;
    if (!raw || !Array.isArray(raw)) return [];
    return raw.map(row => wrapRowMap(row as Record<string, unknown>));
  }

  /**
   * Query and return the first row as a `RowData`, or `null`.
   *
   * Every cell value is wrapped as a `KalamCellValue` with type-safe
   * accessors (`.asString()`, `.asInt()`, `.asFile()`, etc.).
   *
   * @example
   * ```typescript
   * const row = await client.queryOne('SELECT * FROM users WHERE id = $1', [42]);
   * if (row) {
   *   console.log(row['name'].asString(), row['email'].asString());
   * }
   * ```
   */
  async queryOne(
    sql: string,
    params?: unknown[],
  ): Promise<RowData | null> {
    const response = await this.query(sql, params);
    const rows = KalamDBClient.namedRows(response);
    return rows[0] ?? null;
  }

  /**
   * Query and return all rows as `RowData[]`.
   *
   * Every cell value is wrapped as a `KalamCellValue` with type-safe
   * accessors (`.asString()`, `.asInt()`, `.asFile()`, etc.).
   *
   * @example
   * ```typescript
   * const rows = await client.queryAll('SELECT * FROM users');
   * for (const row of rows) {
   *   console.log(row['name'].asString());
   *   console.log(row['age'].asInt());
   *   const url = row['avatar'].asFileUrl('http://localhost:2900', 'default', 'users');
   * }
   * ```
   */
  async queryAll(
    sql: string,
    params?: unknown[],
  ): Promise<RowData[]> {
    const response = await this.query(sql, params);
    return KalamDBClient.namedRows(response);
  }

  /**
   * Parse a "namespace.table" or "table" string into a `FileRefContext`.
   * Unqualified names fall back to the configured client namespace or `"default"`.
   * @internal
   */
  private tableContext(qualifiedName: string): FileRefContext {
    const dot = qualifiedName.indexOf('.');
    if (dot !== -1) {
      return {
        baseUrl: this.url,
        namespace: qualifiedName.slice(0, dot),
        table: qualifiedName.slice(dot + 1),
      };
    }
    return {
      baseUrl: this.url,
      namespace: this.namespace ?? 'default',
      table: qualifiedName,
    };
  }

  /**
   * Wrap a single raw row object as a `KalamRow<T>` with FILE column access.
   *
   * Supply the table as a `"namespace.table"` string (or plain `"table"` for the
   * `"default"` namespace). The resulting row's `.file(column)` returns a
   * `BoundFileRef` whose `downloadUrl()` / `relativeUrl()` need no extra args.
   *
   * @param row       - Raw row object (e.g., result of `queryOne`)
   * @param tableName - Qualified table name, e.g. `"default.users"` or `"users"`
   *
   * @example
   * ```typescript
   * const raw = await client.queryOne<User>('SELECT * FROM default.users WHERE id = $1', [42]);
   * if (raw) {
   *   const row = client.wrapRow<User>(raw, 'default.users');
   *   const avatar = row.file('avatar');
   *   if (avatar) console.log(avatar.downloadUrl());
   * }
   * ```
   */
  wrapRow<T extends Record<string, unknown> = Record<string, unknown>>(
    row: T,
    tableName: string,
  ): KalamRow<T> {
    return new KalamRow<T>(row, this.tableContext(tableName));
  }

  /**
   * Execute a SQL query and return rows wrapped as `KalamRow<T>`.
   *
   * Each row exposes `.data` for raw column values and `.file(column)` for
   * FILE columns — returning a `BoundFileRef` with no-arg `downloadUrl()`.
   *
   * @param sql       - SQL query string
   * @param tableName - Qualified table name for file URL context, e.g. `"default.users"`
   * @param params    - Optional query parameters
   *
   * @example
   * ```typescript
   * interface User { id: string; name: string; avatar: string }
   *
   * const rows = await client.queryRows<User>(
   *   'SELECT * FROM default.users WHERE active = true',
   *   'default.users',
   * );
   *
   * rows.forEach(row => {
   *   console.log(row.data.name);
   *   const avatar = row.file('avatar');
   *   if (avatar) {
   *     img.src = avatar.downloadUrl();
   *     console.log(avatar.isImage(), avatar.formatSize());
   *   }
   * });
   * ```
   */
  async queryRows<T extends Record<string, unknown> = Record<string, unknown>>(
    sql: string,
    tableName: string,
    params?: unknown[],
  ): Promise<KalamRow<T>[]> {
    const ctx = this.tableContext(tableName);
    const response = await this.query(sql, params);
    const rows = KalamDBClient.namedRows(response) as unknown as T[];
    return wrapRows<T>(rows, ctx);
  }

  /* ---------------------------------------------------------------- */
  /*  Authentication                                                  */
  /* ---------------------------------------------------------------- */

  /**
   * Login with Basic Auth credentials and switch to JWT.
   *
   * Uses WASM binding to POST to `/v1/api/auth/login`, obtain a JWT token,
   * and automatically update the client to use JWT auth. Should be called
   * before subscribing to WebSocket queries.
   *
   * @returns The full LoginResponse (access_token, refresh_token, user info, etc.)
   */
  async login(): Promise<LoginResponse> {
    try {
      await this.ensureInitialized();
      let auth = this.auth;
      if (!auth || auth.type !== 'basic') {
        auth = await resolveAuthProviderWithRetry(this._authProvider, {
          maxAttempts: this.authProviderMaxAttempts,
          initialBackoffMs: this.authProviderInitialBackoffMs,
          maxBackoffMs: this.authProviderMaxBackoffMs,
        });
        this.auth = auth;
      }

      if (!auth || auth.type !== 'basic') {
        throw new Error('login() requires Basic auth credentials. Use authProvider returning Auth.basic(user, password)');
      }
      const response = await this.performDirectBasicLogin(auth.user, auth.password);

      await this.replaceWasmClient(WasmClient.withJwt(this.url, response.access_token));

      // Update TypeScript client's auth state to match
      this.auth = { type: 'jwt', token: response.access_token };
      this.log(LogLevel.Info, 'auth', 'Login successful, switched to JWT auth');

      return response;
    } catch (error) {
      this.reportConnectionFailure(error, 'Authentication failed', false);
      throw error;
    }
  }

  /**
   * Refresh the access token using a refresh token.
   *
   * Sends the refresh token to the server to obtain a new access token.
   * The client's auth state is automatically updated.
   *
   * @param refreshToken - The refresh token obtained from a previous login
   * @returns The full LoginResponse with new tokens
   */
  async refreshToken(refreshToken: string): Promise<LoginResponse> {
    try {
      this.log(LogLevel.Debug, 'auth', 'Refreshing access token...');
      await this.ensureInitialized();
      const wasmClient = this.wasmClient;
      if (!wasmClient) throw new Error('WASM client not initialized');

      const response = (await this.serializeWasmCall(
        () => wasmClient.refresh_access_token(refreshToken),
      )) as LoginResponse;

      // Update TypeScript client's auth state with new access token
      this.auth = { type: 'jwt', token: response.access_token };
      this.log(LogLevel.Info, 'auth', 'Access token refreshed successfully');

      return response;
    } catch (error) {
      this.reportConnectionFailure(error, 'Token refresh failed', false);
      throw error;
    }
  }

  /* ---------------------------------------------------------------- */
  /*  Live Streams                                                    */
  /* ---------------------------------------------------------------- */

  /** Stage pages by primary key and persist the checkpoint on the ready page. */
  async *sync(sql: string, options: SyncOptions = {}): AsyncGenerator<SyncEvent> {
    if (options.signal?.aborted) return;
    await this.ensureConnected();
    if (!this.wasmClient) throw Error('WASM client not initialized');
    yield* syncResult(this.wasmClient, sql, options);
  }

  /**
  * Open a SQL query and receive every low-level live event.
   */
  async liveEvents(
    sql: string,
    callback: LiveEventsCallback,
    options: LiveEventsOptions = {},
  ): Promise<Unsubscribe> {
    this.log(LogLevel.Debug, 'subscription', `Opening live events: ${sql.substring(0, 120)}`);
    const resolvedOptions = withLearnedVersionDomain(options, sql, this.learnedVersionDomains) ?? options;
    rememberLearnedVersionDomain(this.learnedVersionDomains, sql, resolvedOptions.versionDomain);
    const optionsJson = this.stringifyOptions(normalizeLiveEventsOptions(resolvedOptions));
    const subscriptionId = await this.startTrackedSubscription(
      sql,
      (wasmClient) => wasmClient.liveEvents(
        sql,
        optionsJson,
        this.createLiveEventsCallback(sql, callback, resolvedOptions.onError, resolvedOptions.onCheckpoint) as unknown as Function,
      ),
    );

    return async () => {
      await this.unsubscribe(subscriptionId);
    };
  }

  /** Request the next initial-data batch for an active subscription. */
  async requestNextBatch(subscriptionId: string): Promise<void> {
    await this.ensureConnected();
    const wasmClient = this.wasmClient;
    if (!wasmClient) {
      throw new Error('WASM client not initialized');
    }

    await this.serializeWasmCall(() => Promise.resolve(
      (wasmClient as unknown as { requestNextBatch: (id: string) => void }).requestNextBatch(subscriptionId),
    ));
  }

  /**
  * Open a SQL query and receive the SDK-maintained current row set.
   *
   * The SDK applies `initial_data_batch`, `insert`, `update`, and `delete`
   * events internally so application code only handles the latest row array.
   */
  async live<T = RowData>(
    sql: string,
    callback: LiveCallback<T>,
    options: LiveOptions<T> = {},
  ): Promise<Unsubscribe> {
    if (typeof options.getKey === 'function') {
      return this.liveFallback(sql, callback, options);
    }

    const mapRow = options.mapRow ?? ((row: RowData) => row as unknown as T);
    const resolvedOptions = withLearnedVersionDomain(options, sql, this.learnedVersionDomains) ?? options;
    rememberLearnedVersionDomain(this.learnedVersionDomains, sql, resolvedOptions.versionDomain);
    const normalizedOptions = normalizeLiveOptions(resolvedOptions);
    const optionsJson = this.stringifyOptions(normalizedOptions);
    const subscriptionId = await this.startTrackedSubscription(
      sql,
      (wasmClient) => wasmClient.live(
        sql,
        optionsJson,
        this.createLiveRowsCallback(sql, callback, mapRow, resolvedOptions.onError, resolvedOptions.onCheckpoint) as unknown as Function,
      ),
    );

    return async () => {
      await this.unsubscribe(subscriptionId);
    };
  }

  private async liveFallback<T = RowData>(
    sql: string,
    callback: LiveCallback<T>,
    options: LiveOptions<T> = {},
  ): Promise<Unsubscribe> {
    const mapRow = options.mapRow ?? ((row: RowData) => row as unknown as T);
    const getKey = typeof options.getKey === 'function'
      ? options.getKey
      : ((row: T) => defaultRowKey(row));
    let rows: T[] = [];

    return this.liveEvents(
      sql,
      (event) => {
        const normalizedEvent = event as NormalizedSubscriptionEvent;

        if (normalizedEvent.type === 'subscription_ack') {
          if (normalizedEvent.total_rows === 0 || normalizedEvent.batch_control.status === 'ready') {
            callback([...rows]);
            this.emitLiveCheckpoint(
              options.onCheckpoint,
              normalizedEvent.subscription_id,
              undefined,
              this.learnedVersionDomains.get(sql),
            );
          }
          return;
        }

        if (normalizedEvent.type === 'error') {
          options.onError?.(normalizedEvent as SubscriptionErrorEvent);
          return;
        }

        if (normalizedEvent.type === 'initial_data_batch') {
          rows = upsertLimited(rows, (normalizedEvent.rows ?? []).map(mapRow), getKey, options.limit);
          callback([...rows]);
          this.emitLiveCheckpoint(
            options.onCheckpoint,
            normalizedEvent.subscription_id,
            undefined,
            this.learnedVersionDomains.get(sql),
          );
          return;
        }

        if (normalizedEvent.type !== 'change') {
          return;
        }

        if (normalizedEvent.change_type === 'delete') {
          rows = removeMaterializedRows(rows, (normalizedEvent.old_values ?? []).map(mapRow), getKey);
          callback([...rows]);
          this.emitLiveCheckpoint(
            options.onCheckpoint,
            normalizedEvent.subscription_id,
            undefined,
            this.learnedVersionDomains.get(sql),
          );
          return;
        }

        rows = upsertLimited(rows, (normalizedEvent.rows ?? []).map(mapRow), getKey, options.limit);
        callback([...rows]);
        this.emitLiveCheckpoint(
          options.onCheckpoint,
          normalizedEvent.subscription_id,
          undefined,
          this.learnedVersionDomains.get(sql),
        );
      },
      this.liveEventsOptionsFromLiveOptions(options),
    );
  }

  /**
  * Open a table and receive the SDK-maintained current row set.
   */
  async liveTable<T = RowData>(
    tableName: string,
    callback: LiveCallback<T>,
    options: LiveOptions<T> = {},
  ): Promise<Unsubscribe> {
    return this.live(`SELECT * FROM ${tableName}`, callback, options);
  }

  createLiveQueryController<T = RowData>(
    descriptor: LiveQueryDescriptor<T>,
    options: LiveQueryControllerOptions<T> = {},
  ): LiveQueryController<T> {
    return new LiveQueryController<T>(this, descriptor, options);
  }

  /** Unsubscribe by subscription ID */
  async unsubscribe(subscriptionId: string): Promise<void> {
    this.log(LogLevel.Debug, 'subscription', `Unsubscribing: id=${subscriptionId}`);
    const wasmClient = this.wasmClient;
    if (!wasmClient) throw new Error('WASM client not initialized');
    this.forgetSubscriptionMetadata(subscriptionId);
    try {
      await wasmClient.unsubscribe(subscriptionId);
      this.log(LogLevel.Info, 'subscription', `Unsubscribed: id=${subscriptionId}`);
    } catch (error) {
      this.log(LogLevel.Warn, 'subscription', `Unsubscribe failed for ${subscriptionId}: ${error}`);
      throw error;
    }
  }

  /** Number of active subscriptions */
  getSubscriptionCount(): number {
    return this.getSubscriptions().filter((subscription) => !subscription.closed).length;
  }

  /** Info about active subscriptions, using Rust/WASM state as the source of truth. */
  getSubscriptions(): SubscriptionInfo[] {
    if (!this.wasmClient) {
      return readSubscriptionInfos(undefined, this.subscriptionMetadata, this.learnedVersionDomains);
    }

    return readSubscriptionInfos(
      this.wasmClient.getSubscriptions(),
      this.subscriptionMetadata,
      this.learnedVersionDomains,
    );
  }

  /** Whether there is an active subscription for the given table/SQL */
  isSubscribedTo(tableName: string): boolean {
    return this.getSubscriptions().some((subscription) => (
      !subscription.closed && subscription.tableName === tableName
    ));
  }

  /** Unsubscribe from all active subscriptions */
  async unsubscribeAll(): Promise<void> {
    const ids = Array.from(new Set(
      this.getSubscriptions()
        .filter((subscription) => !subscription.closed)
        .map((subscription) => subscription.id),
    ));
    for (const id of ids) {
      await this.unsubscribe(id);
    }
  }

  /* ---------------------------------------------------------------- */
  /*  Private helpers                                                 */
  /* ---------------------------------------------------------------- */

  private async startTrackedSubscription(
    tableName: string,
    register: (wasmClient: WasmClient) => Promise<string>,
  ): Promise<string> {
    await this.ensureConnected();
    const wasmClient = this.wasmClient;
    if (!wasmClient) {
      throw new Error('WASM client not initialized');
    }

    const subscriptionId = await this.serializeWasmCall(() => register(wasmClient));
    this.trackSubscriptionMetadata(subscriptionId, tableName);
    // Harvest SHARED resume domains from WASM while this socket still knows them.
    this.getSubscriptions();
    this.log(LogLevel.Info, 'subscription', `Subscribed: id=${subscriptionId}`);
    return subscriptionId;
  }

  private createLiveEventsCallback(
    sql: string,
    callback: LiveEventsCallback,
    onError?: (event: SubscriptionErrorEvent) => void,
    onCheckpoint?: (checkpoint: LiveCheckpoint) => void,
  ): (eventJson: string) => void {
    return this.createJsonCallback(
      'subscription',
      (eventJson) => normalizeSubscriptionEvent(JSON.parse(eventJson) as ServerMessage),
      (event) => {
        this.log(LogLevel.Verbose, 'subscription', `Event: type=${event.type}`);
        const versionDomain = versionDomainFromSubscriptionEvent(event);
        rememberLearnedVersionDomain(this.learnedVersionDomains, sql, versionDomain);
        if (event.type === 'error') {
          onError?.(event as SubscriptionErrorEvent);
        }
        callback(event);
        if ('subscription_id' in event) {
          this.emitLiveCheckpoint(
            onCheckpoint,
            event.subscription_id,
            lastVersionIdFromSubscriptionEvent(event),
            versionDomain ?? this.learnedVersionDomains.get(sql),
          );
        }
      },
    );
  }

  private createLiveRowsCallback<T>(
    sql: string,
    callback: LiveCallback<T>,
    mapRow: (row: RowData) => T,
    onError?: (event: SubscriptionErrorEvent) => void,
    onCheckpoint?: (checkpoint: LiveCheckpoint) => void,
  ): (eventJson: string) => void {
    return this.createJsonCallback(
      'subscription',
      (eventJson) => normalizeLiveRowsWasmEvent(JSON.parse(eventJson) as {
        type: 'rows' | 'error';
        subscription_id: string;
        rows?: unknown;
        code?: string;
        message?: string;
        last_seq_id?: string | number | VersionId | null;
      }),
      (event) => {
        if (event.type === 'error') {
          onError?.({
            type: 'error',
            subscription_id: event.subscription_id,
            code: event.code ?? 'unknown',
            message: event.message ?? 'Live query failed',
          });
          return;
        }

        callback((event.rows ?? []).map(mapRow));
        this.emitLiveCheckpoint(
          onCheckpoint,
          event.subscription_id,
          event.last_seq_id,
          this.learnedVersionDomains.get(sql),
        );
      },
    );
  }

  private emitLiveCheckpoint(
    onCheckpoint: ((checkpoint: LiveCheckpoint) => void) | undefined,
    subscriptionId: string,
    lastVersionId?: VersionId,
    versionDomain?: VersionDomain,
  ): void {
    if (!onCheckpoint) {
      return;
    }

    const checkpoint = lastVersionId ?? this.getLastVersionId(subscriptionId);
    if (!checkpoint) {
      return;
    }

    onCheckpoint({
      subscriptionId,
      lastVersionId: checkpoint,
      ...(versionDomain !== undefined ? { versionDomain } : {}),
    });
  }

  private liveEventsOptionsFromLiveOptions<T>(options: LiveOptions<T>): LiveEventsOptions {
    return {
      ...(options.batchSize !== undefined ? { batchSize: options.batchSize } : {}),
      ...(options.lastRows !== undefined ? { lastRows: options.lastRows } : {}),
      ...(options.versionDomain !== undefined ? { versionDomain: options.versionDomain } : {}),
      ...(options.from !== undefined ? { from: options.from } : {}),
      ...(options.autoFetchBatches !== undefined ? { autoFetchBatches: options.autoFetchBatches } : {}),
    };
  }

  private createJsonCallback<T>(
    tag: string,
    parse: (payload: string) => T,
    handle: (value: T) => void,
  ): (payload: string) => void {
    return (payload: string) => {
      try {
        handle(parse(payload));
      } catch (error) {
        this.log(LogLevel.Error, tag, `Failed to parse callback payload: ${error}`);
      }
    };
  }

  private stringifyOptions<T>(options: T | undefined): string | undefined {
    return options === undefined ? undefined : JSON.stringify(options);
  }

  private createConnectionErrorHandler(): OnErrorCallback {
    return (error: ConnectionError) => {
      this.emitConnectionError(error);
    };
  }

  private emitConnectionError(error: ConnectionError): void {
    if (this.isErrorAlreadyReported(error)) {
      return;
    }
    this.markErrorReported(error);

    if (this._onConnectionError) {
      try {
        this._onConnectionError(error);
      } catch (handlerError) {
        this.log(LogLevel.Error, 'connection', `onConnectionError handler failed: ${formatErrorMessage(handlerError)}`);
      }
    }

    if (this._onError) {
      try {
        this._onError(error);
      } catch (handlerError) {
        this.log(LogLevel.Error, 'connection', `onError handler failed: ${formatErrorMessage(handlerError)}`);
      }
    }

    if (this._onConnectionError || this._onError) {
      return;
    }

    const severity = error.recoverable ? 'recoverable' : 'fatal';
    this.log(LogLevel.Error, 'connection', `${severity} connection error: ${error.message}`);
  }

  private reportConnectionFailure(error: unknown, context: string, recoverable: boolean): void {
    const detail = formatErrorMessage(error);
    const authUser = this.auth?.type === 'basic' ? this.auth.user : undefined;
    const hint = connectionHint(`${context}: ${detail}`, recoverable, authUser);
    this.emitConnectionError({
      message: `${context}${authUser ? ` for user "${authUser}"` : ''} at ${this.url}: ${detail}. Hint: ${hint}`,
      recoverable,
      url: this.url,
      authUser,
      hint,
    });
  }

  private isRecoverableConnectionError(error: unknown): boolean {
    const message = formatErrorMessage(error).toLowerCase();
    return !(
      message.includes('401')
      || message.includes('403')
      || message.includes('unauthorized')
      || message.includes('authentication')
      || message.includes('token')
      || message.includes('login failed')
      || message.includes('invalid credentials')
      || message.includes('invalid url')
      || message.includes('relative url')
      || message.includes('configuration error')
      || message.includes('base url')
    );
  }

  private markErrorReported(error: unknown): void {
    if (error && typeof error === 'object') {
      Object.defineProperty(error, REPORTED_CONNECTION_ERROR, {
        value: true,
        configurable: true,
      });
      this.reportedErrors.add(error);
    }
  }

  private isErrorAlreadyReported(error: unknown): boolean {
    return Boolean(
      error
      && typeof error === 'object'
      && (
        this.reportedErrors.has(error)
        || Boolean((error as Record<PropertyKey, unknown>)[REPORTED_CONNECTION_ERROR])
      ),
    );
  }

  private trackSubscriptionMetadata(subscriptionId: string, tableName: string): void {
    trackSubscriptionMetadata(this.subscriptionMetadata, subscriptionId, tableName);
  }

  private forgetSubscriptionMetadata(subscriptionId: string): void {
    this.subscriptionMetadata.delete(subscriptionId);
  }

  private clearSubscriptionMetadata(): void {
    this.subscriptionMetadata.clear();
  }

  private requireInit(): void {
    if (!this.wasmClient) {
      throw new Error('WASM client not initialized. Call initialize() first.');
    }
  }

  private async performDirectBasicLogin(user: string, password: string): Promise<LoginResponse> {
    const response = await fetch(`${this.url}/v1/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ user, password }),
    });

    if (!response.ok) {
      const body = await response.text().catch(() => '');
      throw new Error(body || `Login failed: HTTP ${response.status}`);
    }

    return (await response.json()) as LoginResponse;
  }

  private async resolveWasmAuthProvider(): Promise<WasmAuthProviderResult> {
    this.log(LogLevel.Debug, 'auth', 'Auth provider invoked for credentials...');
    const creds = await resolveAuthProviderWithRetry(this._authProvider, {
      maxAttempts: this.authProviderMaxAttempts,
      initialBackoffMs: this.authProviderInitialBackoffMs,
      maxBackoffMs: this.authProviderMaxBackoffMs,
    });
    this.log(LogLevel.Debug, 'auth', `Auth provider resolved: type=${creds.type}`);

    if (creds.type === 'jwt') {
      this.auth = creds;
      return { jwt: { token: creds.token } };
    }

    if (creds.type === 'basic') {
      this.log(LogLevel.Debug, 'auth', 'Auth provider returned basic — performing direct HTTP login for JWT...');
      const loginResp = await this.performDirectBasicLogin(creds.user, creds.password);
      this.auth = { type: 'jwt', token: loginResp.access_token };
      this.log(LogLevel.Debug, 'auth', 'Login successful via authProvider bridge (direct fetch)');
      return { jwt: { token: loginResp.access_token } };
    }

    throw new Error('authProvider returned an unknown credential type');
  }

  private attachWasmClientState(): void {
    this.requireInit();
    const wasmClient = this.wasmClient as WasmClient & {
      setDefaultNamespace?: (namespace?: string) => void;
    };
    wasmClient.setAuthProvider(async () => this.resolveWasmAuthProvider());
    wasmClient.setDefaultNamespace?.(this.namespace);

    if (this.disableCompression) {
      wasmClient.setDisableCompression(true);
    }

    wasmClient.setAutoReconnect(this.autoReconnectEnabled);
    wasmClient.setWsLazyConnect(this.wsLazyConnect);
    this.applyEventHandlers();
  }

  private async replaceWasmClient(nextClient: WasmClient): Promise<void> {
    const previousClient = this.wasmClient;
    this.wasmClient = nextClient;
    this.attachWasmClientState();

    if (!previousClient || previousClient === nextClient) {
      return;
    }

    try {
      await previousClient.disconnect();
      await new Promise((resolve) => setTimeout(resolve, 0));
    } catch (error) {
      this.log(LogLevel.Warn, 'connection', `Failed to clean up replaced WASM client: ${error}`);
    } finally {
      if (typeof previousClient.free === 'function') {
        try {
          previousClient.free();
        } catch (error) {
          this.log(LogLevel.Warn, 'connection', `Failed to free replaced WASM client: ${error}`);
        }
      }
    }
  }

  private async ensureJwtForBasicAuth(): Promise<void> {
    if (this.auth?.type === 'basic') {
      await this.login();
    }
  }

  /**
   * Re-resolve credentials from the authProvider and update internal auth state.
   * Used to recover from TOKEN_EXPIRED in code paths that bypass the WASM client
   * (e.g. queryWithFiles which uses fetch() directly).
   */
  private async reauthenticateFromAuthProvider(): Promise<void> {
    try {
      const result = await this.resolveWasmAuthProvider();
      this.auth = { type: 'jwt', token: result.jwt.token };
      if (this.wasmClient) {
        await this.replaceWasmClient(WasmClient.withJwt(this.url, result.jwt.token));
      }
    } catch (error) {
      this.log(LogLevel.Warn, 'auth', `Failed to reauthenticate: ${error}`);
    }
  }

  private async ensureNodeRuntimeCompat(): Promise<void> {
    if (!isNodeRuntime()) {
      return;
    }

    const runtime = globalThis as unknown as {
      WebSocket?: typeof WebSocket;
      window?: NodeWindowShim;
    };

    if (typeof runtime.WebSocket === 'undefined') {
      try {
        const wsModuleName = 'ws';
        const wsModule = (await dynamicImport(wsModuleName)) as {
          WebSocket?: typeof WebSocket;
          default?: typeof WebSocket;
        };
        const wsCtor = wsModule.WebSocket ?? wsModule.default;
        if (!wsCtor || typeof wsCtor !== 'function') {
          throw new Error('ws module did not export a WebSocket constructor');
        }
        runtime.WebSocket = wsCtor;
      } catch (error) {
        throw new Error(
          `Node.js runtime is missing WebSocket support. Install "ws" or assign globalThis.WebSocket before creating the client. Cause: ${error}`,
        );
      }
    }

    if (typeof globalThis.fetch !== 'function') {
      throw new Error('Node.js runtime is missing fetch() support. Node.js 18+ is required.');
    }

    if (!this.wasmUrl) {
      try {
        const [{ readFile }, { fileURLToPath }] = await Promise.all([
          dynamicImport('node:fs/promises') as Promise<NodeFsPromisesShim>,
          dynamicImport('node:url') as Promise<NodeUrlShim>,
        ]);
        const wasmFileUrl = new URL('../wasm/kalam_client_bg.wasm', import.meta.url);
        this.wasmUrl = await readFile(fileURLToPath(wasmFileUrl));
      } catch (error) {
        throw new Error(
          `Node.js runtime could not load bundled WASM file. Build the SDK and ensure dist/wasm/kalam_client_bg.wasm exists. Cause: ${error}`,
        );
      }
    }

    const parsedUrl = new URL(this.url);
    const location = {
      protocol: parsedUrl.protocol,
      hostname: parsedUrl.hostname,
      port: parsedUrl.port,
      href: parsedUrl.href,
    };

    if (!runtime.window) {
      runtime.window = { location, fetch: globalThis.fetch.bind(globalThis) };
      return;
    }

    runtime.window.location = location;
    if (!runtime.window.fetch) {
      runtime.window.fetch = globalThis.fetch.bind(globalThis);
    }
  }
}

/* ================================================================== */
/*  Factory                                                           */
/* ================================================================== */

/**
 * Create a KalamDB client with the given configuration.
 *
 * @example
 * ```typescript
 * import { createClient, Auth } from '@kalamdb/client';
 *
 * const client = createClient({
 *   url: 'http://localhost:2900',
 *   authProvider: async () => Auth.basic('admin', 'admin'),
 * });
 * ```
 */
export function createClient(options: ClientOptions): KalamDBClient {
  return new KalamDBClient(options);
}
