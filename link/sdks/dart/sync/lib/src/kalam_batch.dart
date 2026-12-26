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

  Future<KalamCatchUpResult> pull({
    required Iterable<KalamEventConsumer> consumers,
    int rowLimit = 100,
    Duration timeout = const Duration(seconds: 30),
    KalamCatchUpMode mode = KalamCatchUpMode.replay,
  });
}
