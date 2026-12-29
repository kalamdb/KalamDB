/// An application's classification of an otherwise untyped executor error.
/// [message] is persisted on device. Use a safe label without request data.
final class KalamActionFailure {
  const KalamActionFailure({
    required this.message,
    required this.retryable,
    this.code,
  });

  /// By default, stop on client errors except authentication, timeout,
  /// too-early and rate-limit responses. Override [retryable] when the
  /// endpoint has a more specific contract, such as a temporary conflict.
  factory KalamActionFailure.http(int status, {bool? retryable}) =>
      KalamActionFailure(
        message: 'HTTP $status',
        code: '$status',
        retryable: retryable ?? !isPermanentHttpStatus(status),
      );

  static bool isPermanentHttpStatus(int status) =>
      status >= 400 &&
      status < 500 &&
      !const {401, 408, 425, 429}.contains(status);

  final String message;
  final String? code;

  /// Retry within the action's configured attempt limit and backoff.
  final bool retryable;
}
