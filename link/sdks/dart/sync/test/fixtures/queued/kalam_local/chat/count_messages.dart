// Yours to edit. Schema generation never replaces an existing local function.
import 'package:kalam_sync/kalam_sync.dart';

import '../../kalam.dart';

/// Return one local change. The SDK persists it with the backend request.
/// Keep this builder pure and use local.<table>.insert(row) or .delete(key).
KalamOptimisticMutation applyLocal(
  KalamLocalContext local,
) {
  throw UnimplementedError('Implement countMessages locally or use db.queue.');
}
