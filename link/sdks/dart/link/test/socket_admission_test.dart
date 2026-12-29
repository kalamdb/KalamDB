import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_link/kalam_link.dart';
import 'package:kalam_link/src/generated/frb_generated.dart';

void main() {
  final library = Platform.environment['KALAM_LINK_TEST_LIBRARY'];
  test(
    'automatic reconnect verifies the new socket before restoring any route',
    () async {
      await RustLib.init(externalLibrary: ExternalLibrary.open(library!));
      const timeout = Duration(seconds: 10);
      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      final subscriptions = <int>[];
      final sockets = <WebSocket>[];
      final first = Completer<void>();
      final checking = Completer<void>();
      final continueRestore = Completer<bool>();
      final resumed = Completer<void>();
      final denials = <(int, bool)>[];
      var upgrades = 0;
      addTearDown(() async {
        for (final socket in sockets) {
          await socket.close();
        }
        await server.close(force: true);
      });
      server.listen((req) async {
        if (!WebSocketTransformer.isUpgradeRequest(req)) {
          req.response.statusCode = HttpStatus.notFound;
          return req.response.close();
        }
        expect(req.headers.value('x-kalam-binding'), '1');
        if (++upgrades == 2) {
          req.response.statusCode = HttpStatus.unauthorized;
          return req.response.close();
        }
        req.response.headers.add('x-kalam-partition-generation', 'lease-a');
        final socket = await WebSocketTransformer.upgrade(req);
        sockets.add(socket);
        final number = sockets.length;
        socket.add(
          jsonEncode({
            'type': 'auth_success',
            'user': 'fixture',
            'role': 'user',
            'protocol': {'serialization': 'json', 'compression': 'none'},
          }),
        );
        socket.listen((message) {
          if (message is! String) return;
          final data = jsonDecode(message);
          if (data['type'] != 'subscribe') return;
          subscriptions.add(number);
          socket.add(
            jsonEncode({
              'type': 'subscription_ack',
              'subscription_id': data['subscription']['id'],
              'total_rows': 0,
              'schema': [],
              'batch_control': {
                'status': 'ready',
                'batch_num': 0,
                'has_more': false,
              },
            }),
          );
          (number == 1 ? first : resumed).complete();
        });
      });
      var verified = 0;
      final client = await KalamClient.connect(
        url: 'http://127.0.0.1:${server.port}',
        authProvider: () async => Auth.jwt('fixture-${denials.length}'),
        verifySocket: (identity) async {
          expect(identity, (
            principal: 'fixture',
            role: 'user',
            generation: 'lease-a',
          ));
          if (++verified == 1) return true;
          checking.complete();
          return continueRestore.future;
        },
        onSocketRejected: (code, allowed) async {
          denials.add((code, allowed));
          return allowed;
        },
        wsLazyConnect: false,
      ).timeout(timeout);
      addTearDown(client.dispose);
      final stream = client
          .liveEventsWithAck('SELECT id FROM fixture')
          .listen((_) {});
      addTearDown(stream.cancel);
      await first.future.timeout(timeout);
      await sockets.first.close(WebSocketStatus.goingAway, 'fixture');
      await checking.future.timeout(timeout);
      expect(await client.isConnected, isFalse);
      expect(subscriptions, [1]);
      continueRestore.complete(true);
      await resumed.future.timeout(timeout);
      expect(subscriptions, [1, 2]);
      expect(verified, 2);
      expect(upgrades, 3);
      expect(denials, [(401, true)]);
    },
    skip: library == null
        ? 'Set KALAM_LINK_TEST_LIBRARY to a built FFI library'
        : false,
  );
}
