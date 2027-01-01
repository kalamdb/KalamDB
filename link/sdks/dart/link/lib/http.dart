/// Negotiating HTTP transport for native Dart API clients.
library;

import 'dart:io';
import 'dart:typed_data';

import 'package:dio/dio.dart';
import 'package:dio/io.dart';
import 'package:dio_http2_adapter/dio_http2_adapter.dart';

/// One connection pool per client. HTTPS negotiates h2 before sending a body.
/// Plain HTTP stays compatible with local servers that do not understand h2c.
final class KalamHttpAdapter extends Http2Adapter {
  KalamHttpAdapter({Duration idleTimeout = const Duration(seconds: 30)})
    : super(
        ConnectionManager(
          idleTimeout: idleTimeout,
          supportedProtocols: const ['h2', 'http/1.1'],
        ),
        fallbackAdapter: IOHttpClientAdapter(
          createHttpClient: () => HttpClient()..idleTimeout = idleTimeout,
        ),
      ) {
    // Only an ALPN refusal can switch transports. Never replay a POST after
    // an application error, cancellation, certificate failure or lost response.
    onNotSupported = (options, body, cancel, _) {
      final now = _clock.elapsed;
      _http1Until.removeWhere((_, expires) => expires <= now);
      if (_http1Until.length < 64) {
        _http1Until[options.uri.origin] = now + idleTimeout;
      }
      return fallbackAdapter.fetch(options, body, cancel);
    };
  }

  final _clock = Stopwatch()..start();
  final _http1Until = <String, Duration>{};

  @override
  Future<ResponseBody> fetch(
    RequestOptions options,
    Stream<Uint8List>? requestStream,
    Future<void>? cancelFuture,
  ) {
    final uri = options.uri;
    if (uri.scheme != 'https' ||
        (_http1Until[uri.origin] ?? Duration.zero) > _clock.elapsed) {
      return fallbackAdapter.fetch(options, requestStream, cancelFuture);
    }
    return super.fetch(options, requestStream, cancelFuture);
  }

  @override
  void close({bool force = false}) {
    _http1Until.clear();
    super.close(force: force);
    fallbackAdapter.close(force: force);
  }
}
