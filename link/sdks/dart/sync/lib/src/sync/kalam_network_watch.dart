import 'dart:async';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:flutter/foundation.dart';

/// A route hint, never evidence that a server is reachable.
final class KalamNetworkWatch {
  KalamNetworkWatch(this.onChange, {this.events});

  final Future<void> Function(List<String>?) onChange;
  final Stream<List<ConnectivityResult>>? events;
  StreamSubscription<List<ConnectivityResult>>? _subscription;
  int _epoch = 0;
  bool _observed = false;
  Future<void> _delivery = Future.value();

  void start() {
    if (_subscription != null) return;
    if (events == null &&
        (kIsWeb ||
            (defaultTargetPlatform != TargetPlatform.android &&
                defaultTargetPlatform != TargetPlatform.iOS))) {
      return;
    }
    final epoch = ++_epoch;
    _observed = false;
    final source = events ?? Connectivity().onConnectivityChanged;
    _subscription = source.listen(
      (value) {
        if (epoch == _epoch) _forward(epoch, value);
      },
      // The socket heartbeat remains the fallback on platforms without hints.
      onError: (Object _) => _forward(epoch, null),
      onDone: () => _forward(epoch, null),
    );
    // Another plugin listener may already own the broadcast stream. In that
    // case there is no initial event for us. Never overwrite a newer event.
    if (events == null) unawaited(_seed(epoch));
  }

  Future<void> _seed(int epoch) async {
    try {
      final current = await Connectivity().checkConnectivity();
      if (epoch == _epoch && !_observed) _forward(epoch, current);
    } catch (_) {
      if (epoch == _epoch && !_observed) _forward(epoch, null);
    }
  }

  // Preserve platform event order across async FFI calls. The bridge returns
  // after publishing the hint, without waiting for a new socket.
  void _forward(int epoch, List<ConnectivityResult>? paths) {
    if (epoch != _epoch) return;
    _observed = true;
    final names = paths
        ?.where((path) => path != ConnectivityResult.none)
        .map((path) => path.name)
        .toList(growable: false);
    _delivery = _delivery.then((_) async {
      if (epoch != _epoch) return;
      try {
        await onChange(names);
      } catch (error) {
        debugPrint('Kalam Link network hint failed: $error');
      }
    });
  }

  Future<void> stop() async {
    _epoch++;
    final subscription = _subscription;
    _subscription = null;
    await subscription?.cancel();
  }
}
