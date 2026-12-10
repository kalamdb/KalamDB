import 'dart:async';
import 'dart:collection';

import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_link/src/subscription_stream.dart';

void main() {
  group('runBridgeSubscriptionStream', () {
    test(
      'a paused listener stops pulling and resumes without losing events',
      () async {
        final source = Queue<int>.from(List.generate(100, (index) => index));
        final firstReceived = Completer<void>();
        final completed = Completer<void>();
        final received = <int>[];
        var nextCalls = 0;
        final stream = runBridgeSubscriptionStream<Object, int, int>(
          description: 'paused-stream',
          open: () async => Object(),
          next: (_) async {
            nextCalls++;
            return source.isEmpty ? null : source.removeFirst();
          },
          close: (_) async {},
          cancel: () async {},
          decode: (_, value) => value,
          isDisposed: () => false,
        );
        late StreamSubscription<int> subscription;
        subscription = stream.listen((value) {
          received.add(value);
          if (value == 0) {
            subscription.pause();
            firstReceived.complete();
          }
        }, onDone: completed.complete);

        await firstReceived.future;
        await Future<void>.delayed(Duration.zero);
        expect(received, [0]);
        expect(
          nextCalls,
          lessThanOrEqualTo(2),
          reason: 'only one in-flight native read may cross the pause',
        );

        subscription.resume();
        await completed.future.timeout(const Duration(seconds: 2));
        expect(received, List.generate(100, (index) => index));
      },
    );

    test(
      'cancel while paused releases the pump and closes the native handle',
      () async {
        var nextCalls = 0;
        var closeCalls = 0;
        final opened = Completer<void>();
        final stream = runBridgeSubscriptionStream<Object, int, int>(
          description: 'cancel-paused-stream',
          open: () async {
            opened.complete();
            return Object();
          },
          next: (_) async => ++nextCalls,
          close: (_) async => closeCalls++,
          cancel: () async {},
          decode: (_, value) => value,
          isDisposed: () => false,
        );
        final subscription = stream.listen((_) {});
        subscription.pause();
        await opened.future;
        await Future<void>.delayed(Duration.zero);
        expect(nextCalls, 0);
        await subscription.cancel().timeout(const Duration(seconds: 2));
        expect(closeCalls, 1);
      },
    );

    test(
      'cancellation releases the current ACK wait after earlier progress',
      () async {
        final waiting = Completer<void>();
        final finalAck = Completer<void>();
        var nextCalls = 0;
        var closeCalls = 0;
        final stream = runBridgeSubscriptionStream<Object, int, int>(
          description: 'cancel-ack-stream',
          open: () async => Object(),
          next: (_) async => ++nextCalls,
          close: (_) async => closeCalls++,
          cancel: () async {},
          decode: (_, value) => value,
          waitBeforeNext: (value) {
            if (value != 50) return Future.value();
            waiting.complete();
            return finalAck.future;
          },
          isDisposed: () => false,
        );
        final received = <int>[];
        final subscription = stream.listen(received.add);
        await waiting.future.timeout(const Duration(seconds: 2));
        await subscription.cancel().timeout(const Duration(seconds: 2));
        expect(nextCalls, 50);
        expect(closeCalls, 1);

        finalAck.complete();
        await Future<void>.delayed(Duration.zero);
        expect(
          nextCalls,
          50,
          reason: 'a late ACK cannot restart a closed pump',
        );
        expect(
          received,
          orderedEquals(List.generate(50, (index) => index + 1)),
        );
      },
    );

    test('delivers decoded events and closes the handle when exhausted',
        () async {
      final source = Queue<String>.from(['alpha', 'beta']);
      final received = <String>[];
      var openCalls = 0;
      var closeCalls = 0;
      final stream = runBridgeSubscriptionStream<Object, String, String>(
        description: 'unit-stream',
        open: () async {
          openCalls += 1;
          return Object();
        },
        next: (_) async => source.isEmpty ? null : source.removeFirst(),
        close: (_) async {
          closeCalls += 1;
        },
        cancel: () async {},
        decode: (_, value) => value.toUpperCase(),
        isDisposed: () => false,
      );

      await for (final event in stream) {
        received.add(event);
      }

      expect(received, ['ALPHA', 'BETA']);
      expect(openCalls, 1);
      expect(closeCalls, 1);
    });

    test('cancel waits for the loop to unblock and close the handle', () async {
      final nextStarted = Completer<void>();
      final releaseNext = Completer<String?>();
      var cancelCalls = 0;
      var closeCalls = 0;

      final stream = runBridgeSubscriptionStream<Object, String, String>(
        description: 'cancel-stream',
        open: () async => Object(),
        next: (_) {
          nextStarted.complete();
          return releaseNext.future;
        },
        close: (_) async {
          closeCalls += 1;
        },
        cancel: () async {
          cancelCalls += 1;
          if (!releaseNext.isCompleted) {
            releaseNext.complete(null);
          }
        },
        decode: (_, value) => value,
        isDisposed: () => false,
      );

      final subscription = stream.listen((_) {});
      await nextStarted.future.timeout(const Duration(seconds: 2));

      await subscription.cancel().timeout(const Duration(seconds: 2));

      expect(cancelCalls, 1);
      expect(closeCalls, 1);
    });

    test('waits for consumer progress before pulling the next event', () async {
      final source = Queue<String>.from(['alpha', 'beta']);
      final firstReceived = Completer<void>();
      final releaseProgress = Completer<void>();
      final received = <String>[];
      final stream = runBridgeSubscriptionStream<Object, String, String>(
        description: 'backpressured-stream',
        open: () async => Object(),
        next: (_) async => source.isEmpty ? null : source.removeFirst(),
        close: (_) async {},
        cancel: () async {},
        decode: (_, value) => value,
        waitBeforeNext: (value) =>
            value == 'alpha' ? releaseProgress.future : Future.value(),
        isDisposed: () => false,
      );

      final completed = stream.listen((value) {
        received.add(value);
        if (value == 'alpha') firstReceived.complete();
      }).asFuture<void>();
      await firstReceived.future;
      await Future<void>.delayed(Duration.zero);

      expect(received, ['alpha']);
      expect(source, ['beta']);

      releaseProgress.complete();
      await completed;
      expect(received, ['alpha', 'beta']);
    });
  });
}
