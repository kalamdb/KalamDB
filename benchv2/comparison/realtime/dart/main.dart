// Native Flutter release driver. The runner provisions a loopback TLS origin.
import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:kalam_link/kalam_link.dart';

void check(bool ok, String message) {
  if (!ok) throw StateError(message);
}

Future<void> main() async {
  try {
    await run().timeout(const Duration(seconds: 60));
    exit(0);
  } catch (error, stack) {
    stderr.writeln('Dart realtime failed: $error\n$stack');
    exit(1);
  }
}

Future<void> run() async {
  final env = Platform.environment;
  final base = 'https://127.0.0.1:${int.parse(env['BENCH_TLS_PORT']!)}';
  final interval = int.parse(env['REALTIME_INTERVAL_MS'] ?? '50');
  const subscribers = 16, history = 20, messages = 100;
  const expected = subscribers * messages;
  check(interval >= 0 && interval <= 250, 'interval must be 0..250 ms');
  SecurityContext.defaultContext.setTrustedCertificates(env['SSL_CERT_FILE']!);
  final http = HttpClient();
  Future<Map> request(String path, [Map? body]) async {
    final req = await http.openUrl(
      body == null ? 'GET' : 'POST',
      Uri.parse('$base$path'),
    );
    if (body != null) {
      req.headers.contentType = ContentType.json;
      req.write(jsonEncode(body));
    }
    final res = await req.close();
    final data = await utf8.decoder.bind(res).join();
    check(
      res.statusCode >= 200 && res.statusCode < 300,
      '$path HTTP ${res.statusCode}',
    );
    return jsonDecode(data) as Map;
  }

  await KalamClient.init();
  final random = Random.secure();
  final secret = base64Url.encode(
    List.generate(24, (_) => random.nextInt(256)),
  );
  final credentials = {'user': 'bench', 'password': secret};
  await request('/v1/api/auth/setup', {
    ...credentials,
    'root_password': secret,
  });
  final token =
      (await request('/v1/api/auth/login', credentials))['access_token']
          as String;
  Future<KalamClient> open({bool live = false}) => KalamClient.connect(
    url: base,
    authProvider: () async => Auth.jwt(token),
    wsLazyConnect: !live,
    maxRetries: 0,
  );
  final writer = await open();
  Future<void> sql(String statement, [List<Object>? params]) async {
    final result = await writer.query(statement, params: params);
    check(result.success, 'SQL rejected: ${result.error?.code}');
  }

  await sql('CREATE SCHEMA IF NOT EXISTS bench');
  await sql(
    'CREATE TABLE bench.message (id INT PRIMARY KEY, owner TEXT, room TEXT, data TEXT)',
  );
  Future<void> insert(int i) => sql(
    r'INSERT INTO bench.message (id, owner, room, data) VALUES ($1, $2, $3, $4)',
    [i, 'user1', 'room0', 'a message $i'],
  );
  for (var i = 0; i < history; i++) {
    await insert(i);
  }

  final clock = Stopwatch()..start();
  int now() => clock.elapsedMicroseconds;
  final started = <int, int>{}, first = <int, int>{}, last = <int, int>{};
  final connects = <int>[], histories = <int>[], afterConnect = <int>[];
  final acks = <int>[], delivered = <int>[], cached = <int>[];
  final caches = List.generate(
    subscribers,
    (_) => <int, Map<String, KalamCellValue>>{},
  );
  final clients = <KalamClient>[];
  final streams = <StreamIterator<LiveEventDelivery>>[];
  // Optional diagnostic. Do not let snapshots on the first sockets compete
  // with the remaining handshakes. History then includes time at the barrier.
  final connectBarrier = env['BENCH_CONNECT_BARRIER'] == '1'
      ? Completer<void>()
      : null;
  final complete = Completer<void>();
  final failures = Completer<Never>();
  Future<T> guard<T>(Future<T> work) => Future.any([work, failures.future]);
  var frames = 0, lastCache = 0, lastDelivery = 0;
  void validate(int id, Map<String, KalamCellValue> row) {
    check(
      row['id']?.asInt() == id &&
          row['owner']?.asString() == 'user1' &&
          row['room']?.asString() == 'room0' &&
          row['data']?.asString() == 'a message $id',
      'wrong row $id',
    );
  }

  Future<void> observe(int index, Completer<void> ready) async {
    final seen = caches[index];
    final start = now();
    final client = await open(live: true);
    final connected = now();
    clients.add(client);
    connects.add(connected - start);
    if (connectBarrier != null) {
      if (connects.length == subscribers) connectBarrier.complete();
      await connectBarrier.future;
    }
    final stream = StreamIterator(
      client.liveEventsWithAck(
        'SELECT id, owner, room, data FROM bench.message',
        subscriptionId: 'bench',
        batchSize: 100,
      ),
    );
    streams.add(stream);
    while (await stream.moveNext()) {
      final delivery = stream.current;
      final event = delivery.event;
      if (event is InitialDataBatch) {
        check(!ready.isCompleted, 'unexpected repeated snapshot');
        for (final row in event.rows) {
          final id = row['id']!.asInt()!;
          validate(id, row);
          check(
            id >= 0 && id < history && !seen.containsKey(id),
            'bad seed $id',
          );
          seen[id] = row;
        }
        if (!event.hasMore) {
          check(seen.length == history, 'incomplete history');
          final end = now();
          histories.add(end - start);
          afterConnect.add(end - connected);
          ready.complete();
        }
      } else if (event is InsertEvent) {
        frames++;
        for (final row in event.rows) {
          final received = now();
          final id = row['id']!.asInt()!;
          final sent = started[id];
          check(
            ready.isCompleted && sent != null && !seen.containsKey(id),
            'unexpected insert $id',
          );
          validate(id, row);
          seen[id] = row;
          lastCache = now();
          lastDelivery = received;
          first.putIfAbsent(id, () => received);
          last[id] = received;
          delivered.add(received - sent!);
          cached.add(lastCache - sent);
          if (cached.length == expected) complete.complete();
        }
      } else if (event is! AckEvent) {
        throw StateError('unexpected ${event.runtimeType}');
      }
      await delivery.acknowledge();
    }
    if (!complete.isCompleted) throw StateError('early stream end');
  }

  await guard(
    Future.wait(
      List.generate(subscribers, (index) {
        final ready = Completer<void>();
        unawaited(
          observe(index, ready).catchError((Object e, StackTrace stack) {
            if (!failures.isCompleted) failures.completeError(e, stack);
          }),
        );
        return ready.future;
      }),
    ),
  );
  final writes = <Future<void>>[];
  for (var id = history; id < history + messages; id++) {
    if (interval > 0 && id != history)
      await Future<void>.delayed(Duration(milliseconds: interval));
    final sent = started[id] = now();
    writes.add(insert(id).then((_) => acks.add(now() - sent)));
  }
  await guard(Future.wait(writes));
  await guard(complete.future.timeout(const Duration(seconds: 15)));
  await guard(Future<void>.delayed(const Duration(milliseconds: 250)));
  for (final seen in caches) {
    check(seen.length == history + messages, 'incomplete cache');
    for (var i = 0; i < history + messages; i++) {
      validate(i, seen[i]!);
    }
  }
  final stats = await request('/_bench');
  check(
    stats['websockets'] == subscribers &&
        stats['sql'] == 2 + history + messages,
    'wrong socket or request count: $stats',
  );
  check(
    stats['http'] == env['BENCH_EXPECT_HTTP'],
    'unexpected HTTP version: $stats',
  );
  if (stats['http'] == '2')
    check(stats['sql_connections'] == 1, 'writer did not multiplex');
  final probes = env['BENCH_EXPECT_PROBES'];
  if (probes != null) {
    check(
      stats['capabilities'] == int.parse(probes),
      'unexpected replay discovery count: $stats',
    );
  }
  final start = started.values.first;
  Map<String, num> sample(List<int> values) {
    values.sort();
    return {
      'count': values.length,
      'p50_ms': values[values.length ~/ 2] / 1000,
      'p95_ms': values[values.length * 95 ~/ 100] / 1000,
    };
  }

  stdout.writeln(
    jsonEncode({
      'workload': 'realtime-v2',
      'system': 'kalamdb-dart',
      'subscribers': subscribers,
      'history': history,
      'messages': messages,
      'interval_ms': interval,
      if (connectBarrier != null) 'connect_barrier': true,
      'delivery_timeout_ms': 15000,
      'drain_ms': 250,
    }),
  );
  stdout.writeln(
    jsonEncode({
      'connection_latency': sample(connects),
      'history_latency': sample(histories),
      'after_connect_latency': sample(afterConnect),
      'write_ack_latency': sample(acks),
      'delivery_latency': sample(delivered),
      'cache_latency': sample(cached),
      'write_start_span_ms': (started.values.last - start) / 1000,
      'first_delivery_ms': (first.values.first - start) / 1000,
      'fanout_span': sample([
        for (final id in started.keys) last[id]! - first[id]!,
      ]),
      'change_frames': frames,
      'writer_transport': stats['http'] == '2' ? 'http2' : 'http1',
      'transport': stats,
      'expected': expected,
      'received': delivered.length,
      'cached': cached.length,
      'cached_rows': caches.fold<int>(0, (n, m) => n + m.length),
      'missed': expected - cached.length,
      'duplicates': 0,
      'delivery_ms': (lastDelivery - start) / 1000,
      'cache_ms': (lastCache - start) / 1000,
      'deliveries_per_second': expected * 1000000 / (lastDelivery - start),
      'cached_per_second': expected * 1000000 / (lastCache - start),
    }),
  );
  await Future.wait(streams.map((s) => s.cancel()));
  await Future.wait(clients.map((c) => c.dispose()));
  await writer.dispose();
  http.close(force: true);
  stdout.writeln('verified=true');
  await stdout.flush();
}
