import 'package:kalam_sync/kalam_sync.dart';
import '../../generated/kalam.dart';

KalamOptimisticMutation applyLocal(
  KalamLocalContext local,
  SendMessageRequest input,
) {
  return local.messages.insert(
    Messages(
      id: input.messageId,
      sender: input.author,
      recipient: input.author == 'maya' ? 'sam' : 'maya',
      body: input.content,
      sentMs: input.createdMs,
    ),
  );
}
