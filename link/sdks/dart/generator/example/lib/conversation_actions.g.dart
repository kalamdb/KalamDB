// GENERATED CODE - DO NOT MODIFY BY HAND

part of 'conversation_actions.dart';

// **************************************************************************
// KalamActionGenerator
// **************************************************************************

List<KalamActionDefinition<dynamic>> conversationActionsDefinitions(
  ConversationActions module,
) => [
  KalamActionDefinition<Conversation>(
    key: ConversationActionsKeys.saveConversation,
    version: 1,
    codec: module.conversationCodec,

    execute: module.saveConversation,
  ),
];

abstract final class ConversationActionsKeys {
  static const saveConversation = "chat.saveConversation";
  static const allKeys = <String>[saveConversation];
}

final class ConversationActionsEvents {
  const ConversationActionsEvents(
    this._context, {
    required this.consumerId,
    required this.rowKey,
    required this.version,
  });

  final KalamConsumeContext _context;
  final String consumerId;
  final String rowKey;
  final VersionId version;

  Future<KalamActionRecord> saveConversation(
    Conversation payload, {
    String? orderingKey,
    DateTime? notBefore,
  }) => _context.enqueueForEvent(
    actionKey: ConversationActionsKeys.saveConversation,
    consumerId: consumerId,
    rowKey: rowKey,
    version: version,
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
  );
}

final class ConversationActionsQueue {
  const ConversationActionsQueue(this._runner);
  ConversationActionsQueue.forDatabase(Kalam db) : this(db.outbox);
  final KalamActionRunner _runner;

  Future<KalamActionRecord> saveConversation(
    Conversation payload, {
    String? actionId,
    String? orderingKey,
    DateTime? notBefore,
    KalamOptimisticMutation? optimistic,
    Future<void> Function()? applyOptimistic,
  }) => _runner.enqueue(
    actionKey: ConversationActionsKeys.saveConversation,
    actionId: actionId ?? Kalam.id(),
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
    optimistic: optimistic,
    applyOptimistic: applyOptimistic,
  );
}

// **************************************************************************
// KalamLocalTableGenerator
// **************************************************************************

ConversationDraft _$ConversationDraftFromJson(Map<String, Object?> json) =>
    ConversationDraft(
      text: json['text'] as String,
      forwarded: json['forwarded'] == null
          ? null
          : ChatMessage.fromJson(
              Map<String, dynamic>.from(json['forwarded'] as Map),
            ),
    );

Map<String, Object?> _$ConversationDraftToJson(ConversationDraft value) => {
  'text': value.text,
  'forwarded': value.forwarded?.toJson(),
};

KalamLocalRows<ConversationDraft> conversationDraftTable(Kalam db) =>
    db.localTable<ConversationDraft>(
      name: 'chat.drafts',
      persist: true,
      encode: _$ConversationDraftToJson,
      decode: _$ConversationDraftFromJson,
    );

ConversationActivity _$ConversationActivityFromJson(
  Map<String, Object?> json,
) => ConversationActivity(loading: json['loading'] as bool);

Map<String, Object?> _$ConversationActivityToJson(ConversationActivity value) =>
    {'loading': value.loading};

KalamLocalRows<ConversationActivity> conversationActivityTable(Kalam db) =>
    db.localTable<ConversationActivity>(
      name: 'chat.activity',
      persist: false,
      encode: _$ConversationActivityToJson,
      decode: _$ConversationActivityFromJson,
    );
