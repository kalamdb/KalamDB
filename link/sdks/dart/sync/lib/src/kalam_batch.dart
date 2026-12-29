import 'package:kalam_link/kalam_link.dart';

import 'actions/kalam_action_runner.dart';
import 'models/kalam_catch_up_mode.dart';
import 'models/kalam_catch_up_result.dart';
import 'sync/kalam_event_consumer.dart';

/// A scoped background worker. Use KalamSchema.withBatch to own its lifetime.
/// Only explicit flushes run the outbox. No live connection observers are added.
abstract interface class KalamBatch {
  KalamActionRunner get actions;
  Future<KalamClient> get client;

  /// Pipeline independent reads on this batch's transport, in bounded waves.
  /// Event feeds stop at [rowLimit]. Atomic result projections use it as
  /// a page size, staging pages in SQLite until the final receipt or deadline.
  /// Await one wave of dependent projections before starting the next one.
  Future<KalamCatchUpResult> syncOnce({
    required Iterable<KalamEventConsumer> consumers,
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    KalamCatchUpMode mode = KalamCatchUpMode.automatic,
    int concurrency = 8,
  });

  Future<KalamCatchUpResult> pull({
    required Iterable<KalamEventConsumer> consumers,
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    KalamCatchUpMode mode = KalamCatchUpMode.replay,
  });
}
