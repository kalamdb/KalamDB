import 'dart:convert';
import 'dart:io';

import 'package:flutter/foundation.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_link/kalam_link.dart';

import '../../sync_bridge.dart';

// Run with link/tests/join/verify.mjs.
void main() {
  final env = Platform.environment;
  test(
    'live INNER JOIN survives a server restart and cancels a pending read',
    () async {
      debugDefaultTargetPlatformOverride = TargetPlatform.macOS;
      addTearDown(() => debugDefaultTargetPlatformOverride = null);
      await initializeTestBridge();
      final client = await KalamClient.connect(
        url: env['KALAM_JOIN_URL']!,
        authProvider: () async => Auth.jwt(env['KALAM_JOIN_TOKEN']!),
      );
      addTearDown(client.dispose);
      File marker(String name) => File('${env['KALAM_JOIN_SCRATCH']}/$name');
      var step = 0;
      final stream = client
          .live<Map<String, KalamCellValue>>(
            env['KALAM_JOIN_SQL']!,
            batchSize: 1,
          )
          .listen((rows) {
            final snapshot =
                rows
                    .map(
                      (r) => [r['body']!.asString()!, r['label']!.asString()!],
                    )
                    .toList()
                  ..sort((a, b) => a.first.compareTo(b.first));
            final file = marker('dart-$step.tmp');
            file.writeAsStringSync(jsonEncode(snapshot));
            file.renameSync(marker('dart-$step').path);
            step++;
          });
      while (!marker('cancel').existsSync()) {
        await Future<void>.delayed(const Duration(milliseconds: 20));
      }
      await stream.cancel().timeout(const Duration(seconds: 3));
      marker('dart-closed').createSync();
      while (!marker('done').existsSync()) {
        await Future<void>.delayed(const Duration(milliseconds: 20));
      }
    },
    skip: env['KALAM_JOIN_URL'] == null,
    timeout: const Timeout(Duration(seconds: 70)),
  );
}
