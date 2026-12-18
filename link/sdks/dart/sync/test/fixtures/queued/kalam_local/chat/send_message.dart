// Yours to edit. Schema generation never replaces an existing local function.
import 'package:kalam_sync/kalam_sync.dart';

import '../../kalam.dart';

/// Return one local change. The SDK persists it with the backend request.
/// Keep this builder pure and use local.<table>.insert(row) or .delete(key).
KalamOptimisticMutation applyLocal(
  KalamLocalContext local,
  SendMessageRequest input,
) {
  if (input.content.trim().isEmpty) {
    throw ArgumentError('A message cannot be empty');
  }
  // Describe the pending bubble. The generated caller queues the API request.
  return local.messages.insert(
    Messages(id: input.messageId, body: input.content),
  );
}
