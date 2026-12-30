import 'dart:async';

import 'logger.dart';

typedef BridgeSubscriptionOpen<THandle> = Future<THandle> Function();
typedef BridgeSubscriptionNext<THandle, TBridgeEvent> = Future<TBridgeEvent?>
    Function(THandle handle);
typedef BridgeSubscriptionClose<THandle> = Future<void> Function(
  THandle handle,
);
typedef BridgeSubscriptionCancel = Future<void> Function();
typedef BridgeSubscriptionDecode<THandle, TBridgeEvent, TEvent> = TEvent
    Function(
  THandle handle,
  TBridgeEvent event,
);
typedef BridgeSubscriptionWait<TEvent> = Future<void>? Function(TEvent event);

bool _isSubscriptionCancellation(Object error) {
  final text = error.toString().toLowerCase();
  return text.contains('operation cancelled') ||
      text.contains('operation canceled');
}

/// Runs a Rust-backed pull subscription behind a Dart [Stream].
///
/// Rust owns reconnect and replay filtering; this helper only manages the
/// Dart-side stream lifecycle so all subscription APIs behave consistently.
Stream<TEvent> runBridgeSubscriptionStream<THandle, TBridgeEvent, TEvent>({
  required String description,
  required BridgeSubscriptionOpen<THandle> open,
  required BridgeSubscriptionNext<THandle, TBridgeEvent> next,
  required BridgeSubscriptionClose<THandle> close,
  required BridgeSubscriptionCancel cancel,
  required BridgeSubscriptionDecode<THandle, TBridgeEvent, TEvent> decode,
  BridgeSubscriptionWait<TEvent>? waitBeforeNext,
  required bool Function() isDisposed,
  Duration cancelWaitTimeout = const Duration(seconds: 2),
}) {
  late StreamController<TEvent> controller;
  var closed = false;
  var closingFromPump = false;
  Future<void>? pump;
  Completer<void>? resumed;
  Completer<void>? cancelCurrentWait;

  Future<void> waitOrCancel(Future<void> work) async {
    if (closed) return;
    // A subscription-wide cancellation Future would retain a losing
    // Future.any listener after every successful ACK/pause. A fresh gate
    // leaves only the current wait reachable for long-lived subscriptions.
    final cancellation = Completer<void>();
    cancelCurrentWait = cancellation;
    try {
      await Future.any([work, cancellation.future]);
    } finally {
      if (identical(cancelCurrentWait, cancellation)) cancelCurrentWait = null;
    }
  }

  Future<void> waitUntilResumed() async {
    while (controller.isPaused && !closed && !isDisposed()) {
      final signal = resumed ??= Completer<void>();
      await waitOrCancel(signal.future);
    }
  }

  Future<void> runLoop() async {
    THandle? handle;
    try {
      handle = await open();
      final openedHandle = handle as THandle;

      while (!closed && !isDisposed()) {
        await waitUntilResumed();
        if (closed || isDisposed()) break;
        final event = await next(openedHandle);
        if (event == null || closed) {
          break;
        }
        // A pause can happen during the native read. Keep at most that one
        // in-flight event here instead of filling StreamController's buffer.
        if (controller.isPaused) await waitUntilResumed();
        if (closed || isDisposed()) break;
        final decoded = decode(openedHandle, event);
        controller.add(decoded);
        // Control events with no checkpoint have no progress to commit.
        final progress = waitBeforeNext?.call(decoded);
        if (progress != null) await waitOrCancel(progress);
      }
    } catch (error, stackTrace) {
      if (!closed && !isDisposed()) {
        // Replacing or unsubscribing a live query cancels the in-flight
        // subscribe. That is lifecycle bookkeeping, not a failed stream.
        if (_isSubscriptionCancellation(error)) {
          KalamLogger.debug('subscription', '$description cancelled: $error');
        } else {
          KalamLogger.error('subscription', '$description error: $error');
        }
        controller.addError(error, stackTrace);
      }
    } finally {
      if (handle != null) {
        try {
          await close(handle);
        } catch (_) {}
      }
    }
  }

  controller = StreamController<TEvent>(
    onListen: () {
      pump = () async {
        KalamLogger.debug('subscription', 'Running $description');
        await runLoop();
        if (!closed && !isDisposed()) {
          closingFromPump = true;
          try {
            await controller.close();
          } finally {
            closingFromPump = false;
          }
        }
      }();
      unawaited(pump);
    },
    onPause: () {
      resumed ??= Completer<void>();
    },
    onResume: () {
      final signal = resumed;
      resumed = null;
      if (signal != null && !signal.isCompleted) signal.complete();
    },
    onCancel: () async {
      closed = true;
      final cancellation = cancelCurrentWait;
      cancelCurrentWait = null;
      if (cancellation != null && !cancellation.isCompleted) {
        cancellation.complete();
      }
      if (closingFromPump) {
        return;
      }
      try {
        await cancel();
      } catch (_) {}

      final currentPump = pump;
      if (currentPump == null) {
        return;
      }

      try {
        await currentPump.timeout(cancelWaitTimeout);
      } on TimeoutException {
        KalamLogger.warn(
          'subscription',
          'Timed out waiting for $description to close after cancellation',
        );
      } catch (_) {}
    },
  );

  return controller.stream;
}
