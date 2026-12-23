import 'package:kalam_sync/kalam_sync.dart';

import 'chat_models.dart';

part 'conversation_actions.g.dart';

@KalamLocalTable(name: 'chat.drafts')
final class ConversationDraft {
  const ConversationDraft({required this.text, this.forwarded});
  final String text;
  final ChatMessage? forwarded;
}

@KalamLocalTable(name: 'chat.activity', persist: false)
final class ConversationActivity {
  const ConversationActivity({required this.loading});
  final bool loading;
}

@KalamActionModule(namespace: 'chat')
final class ConversationActions {
  const ConversationActions(this.save);

  final Future<void> Function(Conversation, String idempotencyKey) save;

  // Conversation is an existing model from a different library.
  @KalamActionPayload()
  KalamActionCodec<Conversation> get conversationCodec => KalamActionCodec(
    encode: (row) => row.toJson(),
    decode: Conversation.fromJson,
  );

  @KalamAction(name: 'saveConversation')
  Future<void> saveConversation(KalamActionContext context, Conversation row) =>
      save(row, context.idempotencyKey);
}
