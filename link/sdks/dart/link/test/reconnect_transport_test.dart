import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:flutter_rust_bridge/flutter_rust_bridge_for_generated.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_link/kalam_link.dart';
import 'package:kalam_link/src/generated/frb_generated.dart';

const _deadline = Duration(seconds: 5);

void _ack(WebSocket socket, String id) {
  socket.add(jsonEncode({
    'type': 'subscription_ack',
    'subscription_id': id,
    'total_rows': 0,
    'schema': [],
    'batch_control': {'status': 'ready', 'batch_num': 0, 'has_more': false},
  }));
}

void _insert(WebSocket socket, String id, List<int> versions) {
  socket.add(jsonEncode({
    'type': 'change',
    'change_type': 'insert',
    'subscription_id': id,
    'rows': versions
        .map((version) => {'id': version.toString(), '_version': version})
        .toList(),
  }));
}

void main() {
  // Exercise the distributed bridge by default on macOS. Stale native
  // packages must fail the generated binding check before release.
  final libraryPath = Platform.environment['KALAM_LINK_TEST_LIBRARY'] ??
      (Platform.isMacOS
          ? File('macos/Libs/libkalam_link_dart.dylib').absolute.path
          : null);

  test('native bridge reauthenticates and resumes from the acknowledged cursor',
      () async {
    await RustLib.init(externalLibrary: ExternalLibrary.open(libraryPath!));
    final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    final sockets = <WebSocket>[];
    final tokens = <String?>[];
    final requests = List.generate(3, (_) => Completer<Map<String, dynamic>>());
    var requestCount = 0;

    server.listen((request) async {
      if (!WebSocketTransformer.isUpgradeRequest(request)) {
        expect(request.uri.path, '/v1/api/capabilities');
        request.response.statusCode = HttpStatus.notFound;
        await request.response.close();
        return;
      }
      tokens.add(request.headers.value(HttpHeaders.authorizationHeader));
      final socket = await WebSocketTransformer.upgrade(request);
      sockets.add(socket);
      socket.add(jsonEncode({
        'type': 'auth_success',
        'user': 'fixture',
        'role': 'user',
        'protocol': {'serialization': 'json', 'compression': 'none'},
      }));
      socket.listen((message) {
        if (message is! String) return;
        final frame = jsonDecode(message) as Map<String, dynamic>;
        if (frame['type'] != 'subscribe') return;
        final subscription = frame['subscription'] as Map<String, dynamic>;
        if (requestCount < requests.length) {
          requests[requestCount++].complete(subscription);
        }
      });
    });
    addTearDown(() async {
      for (final socket in sockets) {
        await socket.close();
      }
      await server.close(force: true);
    });

    var authCalls = 0;
    final client = await KalamClient.connect(
      url: 'http://127.0.0.1:${server.port}',
      authProvider: () async => Auth.jwt('fixture-token-${++authCalls}'),
      wsLazyConnect: false,
    ).timeout(_deadline);
    addTearDown(client.dispose);
    final events =
        StreamIterator(client.liveEventsWithAck('SELECT id FROM fixture'));
    addTearDown(events.cancel);

    final readAck = events.moveNext();
    final first = await requests[0].future.timeout(_deadline);
    final id = first['id'] as String;
    _ack(sockets.first, id);
    expect(await readAck.timeout(_deadline), isTrue);
    expect(events.current.event, isA<AckEvent>());

    _insert(sockets.first, id, [42]);
    expect(await events.moveNext().timeout(_deadline), isTrue);
    expect(events.current.event, isA<InsertEvent>());
    await events.current.acknowledge();

    _insert(sockets.first, id, [43]);
    expect(await events.moveNext().timeout(_deadline), isTrue);
    expect(events.current.event, isA<InsertEvent>());

    await sockets.first.close(WebSocketStatus.goingAway, 'server restart');
    final second = await requests[1].future.timeout(_deadline);
    expect(second['id'], id);
    expect(second['options']['from'], '42');
    // Capability discovery also consults the provider. Verify that the
    // second handshake used a newly minted credential.
    expect(tokens, hasLength(2));
    expect(tokens.first, 'Bearer fixture-token-1');
    expect(tokens.last, matches(r'^Bearer fixture-token-[0-9]+$'));
    expect(tokens.last, isNot(tokens.first));
    expect(await client.isConnected, isFalse);

    final ready = client.reconnectWebSocket();
    _ack(sockets.last, id);
    await ready.timeout(_deadline);
    expect(sockets, hasLength(2));
    expect(await client.isConnected, isTrue);

    // The outstanding delivery blocks the Dart stream, but recovery can finish
    // before the consumer acknowledges it.
    await events.current.acknowledge();
    expect(await events.moveNext().timeout(_deadline), isTrue);
    expect(events.current.event, isA<AckEvent>());

    _insert(sockets.last, id, [42, 43, 44]);
    expect(await events.moveNext().timeout(_deadline), isTrue);
    final replayed = events.current.event as InsertEvent;
    expect(replayed.rows.map((row) => row['id']?.asString()), ['44']);
    await events.current.acknowledge();

    sockets.last.add(jsonEncode({
      'type': 'error',
      'subscription_id': id,
      'code': 'CURSOR_EXPIRED',
      'message': 'complete-event history expired; resynchronize',
    }));
    expect(await events.moveNext().timeout(_deadline), isTrue);
    final expired = events.current.event as SubscriptionError;
    expect(expired.code, 'CURSOR_EXPIRED');
    expect(expired.subscriptionId, id);
    expect(requestCount, 2);
    await events.cancel();

    // Expired history requires explicit application reconciliation.
    // The old subscription retains its acknowledged cursor. Use a new
    // identity for the explicitly requested snapshot.
    const freshId = 'fixture-repaired';
    final fresh = StreamIterator(client
        .liveEventsWithAck('SELECT id FROM fixture', subscriptionId: freshId));
    addTearDown(fresh.cancel);
    final freshAck = fresh.moveNext();
    final snapshot = await requests[2].future.timeout(_deadline);
    expect(snapshot['id'], freshId);
    expect(snapshot['options']?['from'], isNull);
    _ack(sockets.last, freshId);
    expect(await freshAck.timeout(_deadline), isTrue);
    expect(fresh.current.event, isA<AckEvent>());
    _insert(sockets.last, freshId, [7]);
    expect(await fresh.moveNext().timeout(_deadline), isTrue);
    expect((fresh.current.event as InsertEvent).row['id']?.asString(), '7');
  },
      skip: libraryPath == null
          ? 'Set KALAM_LINK_TEST_LIBRARY to a built FFI library'
          : false);
}
