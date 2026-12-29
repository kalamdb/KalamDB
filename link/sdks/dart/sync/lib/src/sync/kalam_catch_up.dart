import 'dart:async';
import 'dart:math';

import 'package:kalam_link/kalam_link.dart';

import '../actions/kalam_action_runner.dart';
import '../kalam_batch.dart';
import '../models/kalam_catch_up_mode.dart';
import '../models/kalam_catch_up_result.dart';
import '../store/kalam_sync_store.dart';
import '../transport/kalam_link_transport.dart';
import '../transport/kalam_remote_batch.dart';
import '../transport/kalam_sync_transport.dart';
import 'kalam_batch_applier.dart';
import 'kalam_consume_context.dart';
import 'kalam_consumer_stream.dart';
import 'kalam_event_consumer.dart';

List<KalamEventConsumer> validateCatchUp(
  Iterable<KalamEventConsumer> consumers,
  int rowLimit,
  Duration timeout,
) {
  if (rowLimit <= 0) throw ArgumentError.value(rowLimit, 'rowLimit');
  if (timeout <= Duration.zero) throw ArgumentError.value(timeout, 'timeout');
  final pendingConsumers = consumers.toList(growable: false);
  if (pendingConsumers.map((consumer) => consumer.id).toSet().length !=
      pendingConsumers.length) {
    throw ArgumentError('Catch-up consumer IDs must be unique.');
  }
  return pendingConsumers;
}

/// Both headless and live pulls reserve their IDs synchronously and drain
/// the last transaction before returning ownership to the caller.
final class KalamBatchRunner implements KalamBatch {
  KalamBatchRunner(this.transport, this.actions, {this.inUse});
  final KalamSyncTransport transport;
  @override
  final KalamActionRunner actions;
  final bool Function(String)? inUse;

  Completer<void>? _active;
  final _ids = <String>{};
  bool _closed = false;
  bool _cancelled = false;
  final _interrupts = <void Function()>{};

  bool contains(String id) => _ids.contains(id);
  bool get busy => _active != null;

  @override
  Future<KalamClient> get client {
    if (_closed) throw StateError('Batch is closed.');
    final link = transport;
    if (link is KalamLinkTransport) return link.ensureClient();
    throw StateError('The custom transport does not expose a Link client.');
  }

  @override
  Future<KalamCatchUpResult> pull({
    required Iterable<KalamEventConsumer> consumers,
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    KalamCatchUpMode mode = KalamCatchUpMode.replay,
  }) => _run(consumers, rowLimit, timeout, mode, 1, false);

  @override
  Future<KalamCatchUpResult> syncOnce({
    required Iterable<KalamEventConsumer> consumers,
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    KalamCatchUpMode mode = KalamCatchUpMode.automatic,
    int concurrency = 8,
  }) => _run(
    consumers,
    rowLimit,
    timeout,
    mode,
    RangeError.checkValueInInterval(concurrency, 1, 16, 'concurrency'),
    true,
  );

  Future<KalamCatchUpResult> _run(
    Iterable<KalamEventConsumer> consumers,
    int rowLimit,
    Duration timeout,
    KalamCatchUpMode mode,
    int concurrency,
    bool finishResults,
  ) async {
    if (_closed || busy) throw StateError('Batch unavailable.');
    final pending = validateCatchUp(consumers, rowLimit, timeout);
    for (final consumer in pending) {
      if (inUse?.call(consumer.id) == true) {
        throw StateError('Consumer "${consumer.id}" is already in use.');
      }
    }
    _ids.addAll(pending.map((c) => c.id));
    _cancelled = false;
    final done = _active = Completer<void>();
    try {
      return await runKalamCatchUp(
        actions: actions,
        transport: transport,
        pendingConsumers: pending,
        rowLimit: rowLimit,
        timeout: timeout,
        budget: Stopwatch()..start(),
        mode: mode,
        runner: this,
        concurrency: concurrency,
        finishResults: finishResults,
      );
    } finally {
      _ids.clear();
      _active = null;
      done.complete();
    }
  }

  Future<void> cancel() {
    _cancelled = true;
    _interruptAll();
    return _active?.future ?? Future.value();
  }

  void _interruptAll() {
    for (final interrupt in _interrupts.toList()) {
      interrupt();
    }
  }

  Future<void> close() {
    _closed = true;
    return cancel();
  }
}

/// Run on borrowed resources. The owner keeps them alive through cancellation
/// and the last checkpoint transaction.
Future<KalamCatchUpResult> runKalamCatchUp({
  required KalamActionRunner actions,
  required KalamSyncTransport transport,
  required List<KalamEventConsumer> pendingConsumers,
  required int rowLimit,
  required Duration timeout,
  required Stopwatch budget,
  required KalamCatchUpMode mode,
  bool flushOutbox = false,
  int concurrency = 1,
  bool finishResults = false,
  KalamBatchRunner? runner,
}) async {
  var appliedCount = 0;
  var hasMore = false;
  var timedOut = false;
  final appliedByConsumer = <String, int>{};
  final remainingConsumers = <String>[];
  final context = KalamConsumeContext(actions: actions);

  for (var index = 0; index < pendingConsumers.length; index += concurrency) {
    final elapsed = budget.elapsed;
    final remaining = timeout - elapsed;
    if (remaining <= Duration.zero || runner?._cancelled == true) {
      timedOut = timedOut || remaining <= Duration.zero;
      hasMore = true;
      remainingConsumers.addAll(
        pendingConsumers.skip(index).map((item) => item.id),
      );
      break;
    }
    // Limit both open routes and outstanding page buffers. A legacy replay
    // without an end marker cannot consume the budget for later waves.
    final slots =
        (pendingConsumers.length - index + concurrency - 1) ~/ concurrency;
    final deadline =
        elapsed +
        Duration(microseconds: max(1, remaining.inMicroseconds ~/ slots));
    final wave = pendingConsumers.sublist(
      index,
      min(index + concurrency, pendingConsumers.length),
    );
    // Start all network reads immediately. Project in declaration order so
    // a fast child page cannot commit before the parent snapshot clears it.
    Future<void>? previous;
    final results = await Future.wait(
      wave.map((consumer) async {
        final beforeApply = previous;
        final complete = Completer<void>();
        previous = complete.future;
        try {
          final result = await _catchUpConsumer(
            accountKey: actions.accountKey,
            store: actions.store,
            transport: transport,
            consumer: consumer,
            context: context,
            rowLimit: rowLimit,
            budget: budget,
            timeout: deadline,
            runner: runner,
            mode: mode,
            finishResults: finishResults,
            beforeApply: beforeApply,
          );
          if (finishResults && result.hasMore && runner != null) {
            // A missing final barrier cannot release later projections.
            runner._cancelled = true;
            runner._interruptAll();
          }
          return result;
        } catch (_) {
          // Wake idle peers now, but wait for every started commit and stream
          // cancellation before the owner can dispose the shared transport.
          if (runner != null) {
            runner._cancelled = true;
            runner._interruptAll();
          }
          rethrow;
        } finally {
          complete.complete();
        }
      }),
    );
    for (var i = 0; i < results.length; i++) {
      final result = results[i];
      final id = wave[i].id;
      appliedByConsumer[id] = result.applied;
      appliedCount += result.applied;
      if (result.hasMore) {
        hasMore = true;
        remainingConsumers.add(id);
      }
      if (result.timedOut) timedOut = true;
    }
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
}

Future<({int applied, bool hasMore, bool timedOut})> _catchUpConsumer({
  required String accountKey,
  required KalamSyncStore store,
  required KalamSyncTransport transport,
  required KalamEventConsumer consumer,
  required KalamConsumeContext context,
  required int rowLimit,
  required Stopwatch budget,
  required Duration timeout,
  required KalamCatchUpMode mode,
  required KalamBatchRunner? runner,
  required bool finishResults,
  required Future<void>? beforeApply,
}) async {
  final checkpoint = await store.readCheckpoint(
    accountKey: accountKey,
    subscriptionId: consumer.id,
  );
  final remaining = timeout - budget.elapsed;
  if (remaining <= Duration.zero || runner?._cancelled == true) {
    return (applied: 0, hasMore: true, timedOut: remaining <= Duration.zero);
  }

  final snapshot =
      mode == KalamCatchUpMode.snapshot ||
      (mode == KalamCatchUpMode.automatic && checkpoint == null);
  final batchSize = min(consumer.batchSize ?? rowLimit, rowLimit);
  bool isComplete(KalamRemoteBatch batch) => batch.result != null || snapshot
      ? batch.snapshotComplete
      : batch.replayComplete;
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
        snapshot: snapshot,
        bounded: true,
      ).listen(
        (batch) async {
          if (stopped) return;
          subscription.pause();
          final work = Completer<void>();
          inFlight = work;
          try {
            if (beforeApply != null) await beforeApply;
            if (stopped ||
                runner?._cancelled == true ||
                budget.elapsed >= timeout) {
              hasMore = true;
              timedOut = budget.elapsed >= timeout;
              await stop();
              return;
            }
            final result = batch.result;
            final pagedResult = finishResults && result != null;
            if (!pagedResult &&
                result != null &&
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
                  (pagedResult || applied + count < rowLimit) &&
                  !isComplete(batch),
            );
            if (isComplete(batch)) {
              await stop();
              return;
            }
            if (!pagedResult &&
                (result?.stage.received ?? applied) >= rowLimit) {
              hasMore = true;
              await stop();
              return;
            }
          } catch (error, stackTrace) {
            stopped = true;
            if (!done.isCompleted) done.completeError(error, stackTrace);
            return;
          } finally {
            inFlight = null;
            work.complete();
            if (stopped && !done.isCompleted) done.complete();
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

  // Wake an idle listen immediately on pause. The finally block still
  // waits for cancellation and any already-running projector.
  void interrupt() {
    if (done.isCompleted) return;
    stopped = true;
    hasMore = true;
    if (inFlight == null) done.complete();
  }

  runner?._interrupts.add(interrupt);
  try {
    await done.future.timeout(remaining);
  } on TimeoutException {
    timedOut = true;
    hasMore = true;
  } finally {
    runner?._interrupts.remove(interrupt);
    try {
      await cancel();
    } finally {
      await inFlight?.future;
    }
  }

  return (applied: applied, hasMore: hasMore, timedOut: timedOut);
}
