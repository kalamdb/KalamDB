import '../models/kalam_action_record.dart';

/// Optional delivery rules shared by foreground sessions and background passes.
final class KalamOutboxPolicy {
  const KalamOutboxPolicy({
    this.sequential = false,
    this.retryOnReconnect = false,
    this.recoverFailed,
  });

  /// Serialize ordered writes across keys. A delayed ordered head holds later
  /// writes, while a permanent failure blocks only dependent work on its key.
  /// Independent actions remain eligible without holding up ordered writes.
  final bool sequential;

  /// Wake scheduled retries at startup and on a new connection. Explicit
  /// notBefore dates on queued work are always preserved.
  final bool retryOnReconnect;

  /// Opt in only known replay-safe failures from a previous delivery window.
  /// Called on startup and reconnect, never for every flush or failed attempt.
  final bool Function(KalamActionRecord action)? recoverFailed;
}
