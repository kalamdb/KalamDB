import 'package:kalam_link/kalam_link.dart';

import 'kalam_action_codec.dart';
import 'kalam_action_context.dart';
import '../models/kalam_retry_policy.dart';

typedef KalamActionExecutor<T> =
    Future<void> Function(KalamActionContext context, T payload);

/// A typed, versioned durable action registered once by the application.
final class KalamActionDefinition<T> {
  const KalamActionDefinition({
    required this.key,
    required this.codec,
    required this.execute,
    this.version = 1,
    this.retryPolicy = const KalamRetryPolicy(),
  }) : assert(version > 0);

  /// Queue a generated server command that needs no immediate return value.
  /// Requests must round-trip through JSON and be safe to repeat after a lost
  /// reply. The key and version identify the durable handler across restarts.
  factory KalamActionDefinition.function({
    required String key,
    required Map<String, Object?> Function(T request) encode,
    required T Function(Map<String, Object?> json) decode,
    required Future<void> Function(KalamClient client, T request) invoke,
    int version = 1,
    KalamRetryPolicy retryPolicy = const KalamRetryPolicy(),
  }) {
    return KalamActionDefinition<T>(
      key: key,
      version: version,
      retryPolicy: retryPolicy,
      codec: KalamActionCodec(encode: encode, decode: decode),
      execute: (context, request) async {
        try {
          await invoke(await context.requireClient(), request);
        } on KalamRoutineException catch (error) {
          final status = error.statusCode;
          if (status >= 400 &&
              status < 500 &&
              !const {401, 408, 425, 429}.contains(status)) {
            throw KalamPermanentActionException(
              error.message,
              code: error.code,
            );
          }
          rethrow;
        }
      },
    );
  }

  final String key;
  final int version;
  final KalamActionCodec<T> codec;
  final KalamRetryPolicy retryPolicy;
  final KalamActionExecutor<T> execute;

  Map<String, Object?> encodePayload(Object? payload) {
    return codec.encode(payload as T);
  }

  Future<void> executePayload(
    KalamActionContext context,
    Map<String, Object?> json,
  ) {
    return execute(context, codec.decode(json));
  }
}
