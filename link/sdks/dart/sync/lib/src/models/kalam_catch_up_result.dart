/// Outcome of a bounded, isolate-safe catch-up pass.
final class KalamCatchUpResult {
  const KalamCatchUpResult({
    required this.appliedCount,
    required this.hasMore,
    required this.timedOut,
    this.appliedByConsumer = const {},
    this.remainingConsumerIds = const [],
  });

  final int appliedCount;
  final bool hasMore;
  final bool timedOut;
  final Map<String, int> appliedByConsumer;

  /// Consumers whose catch-up was interrupted, reached a limit, or did not
  /// receive a definitive completion marker. Schedule another pass for these
  /// IDs; never interpret a quiet stream as successful synchronization.
  final List<String> remainingConsumerIds;
}
