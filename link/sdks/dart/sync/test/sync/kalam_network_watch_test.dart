import 'package:flutter/foundation.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/src/sync/kalam_network_watch.dart';

void main() {
  test('vm tests do not open the connectivity plugin', () async {
    // FLUTTER_TEST forces defaultTargetPlatform to Android on every host.
    expect(defaultTargetPlatform, TargetPlatform.android);
    final watch = KalamNetworkWatch((_) async {});
    watch.start();
    await watch.stop();
  });
}
