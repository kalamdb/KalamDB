// Yours to edit. Schema generation never replaces an existing local function.
import 'package:kalam_sync/kalam_sync.dart';

import '../../generated/kalam.dart';

/// Return one local change. The SDK persists it with the backend request.
/// Keep this builder pure and use local.<table>.insert(row) or .delete(key).
KalamOptimisticMutation applyLocal(
  KalamLocalContext local,
  SignalRequest input,
) {
  throw UnimplementedError('Implement signal locally or use db.queue.');
}
