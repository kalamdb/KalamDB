// GENERATED CODE - DO NOT MODIFY BY HAND

part of 'chat_actions.dart';

// **************************************************************************
// KalamActionPayloadGenerator
// **************************************************************************

SendMessageArgs _$SendMessageArgsFromJson(Map<String, Object?> json) =>
    SendMessageArgs(
      messageId: json['messageId'] as String,
      conversationId: json['conversationId'] as String,
      text: json['text'] as String,
      createdAt: DateTime.parse(json['createdAt'] as String),
      author: json['author'] as String,
    );

Map<String, Object?> _$SendMessageArgsToJson(SendMessageArgs value) => {
  'messageId': value.messageId,
  'conversationId': value.conversationId,
  'text': value.text,
  'createdAt': value.createdAt.toUtc().toIso8601String(),
  'author': value.author,
};

MarkMessageReadArgs _$MarkMessageReadArgsFromJson(Map<String, Object?> json) =>
    MarkMessageReadArgs(
      messageId: json['messageId'] as String,
      conversationId: json['conversationId'] as String,
      readAt: DateTime.parse(json['readAt'] as String),
    );

Map<String, Object?> _$MarkMessageReadArgsToJson(MarkMessageReadArgs value) => {
  'messageId': value.messageId,
  'conversationId': value.conversationId,
  'readAt': value.readAt.toUtc().toIso8601String(),
};

// **************************************************************************
// KalamActionGenerator
// **************************************************************************

List<KalamActionDefinition<dynamic>> chatActionsDefinitions(
  ChatActions module,
) => [
  KalamActionDefinition<SendMessageArgs>(
    key: ChatActionsKeys.sendMessage,
    version: 1,
    codec: KalamActionCodec(
      encode: _$SendMessageArgsToJson,
      decode: _$SendMessageArgsFromJson,
    ),

    execute: module.sendMessage,
  ),
  KalamActionDefinition<MarkMessageReadArgs>(
    key: ChatActionsKeys.markMsgRead,
    version: 1,
    codec: KalamActionCodec(
      encode: _$MarkMessageReadArgsToJson,
      decode: _$MarkMessageReadArgsFromJson,
    ),

    execute: module.markMsgRead,
  ),
];

abstract final class ChatActionsKeys {
  static const sendMessage = "chat.sendMessage";
  static const markMsgRead = "chat.markMsgRead";
  static const allKeys = <String>[sendMessage, markMsgRead];
}

final class ChatActionsEvents {
  const ChatActionsEvents(
    this._context, {
    required this.consumerId,
    required this.rowKey,
    required this.version,
  });

  final KalamConsumeContext _context;
  final String consumerId;
  final String rowKey;
  final VersionId version;

  Future<KalamActionRecord> sendMessage(
    SendMessageArgs payload, {
    String? orderingKey,
    DateTime? notBefore,
  }) => _context.enqueueForEvent(
    actionKey: ChatActionsKeys.sendMessage,
    consumerId: consumerId,
    rowKey: rowKey,
    version: version,
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
  );

  Future<KalamActionRecord> markMsgRead(
    MarkMessageReadArgs payload, {
    String? orderingKey,
    DateTime? notBefore,
  }) => _context.enqueueForEvent(
    actionKey: ChatActionsKeys.markMsgRead,
    consumerId: consumerId,
    rowKey: rowKey,
    version: version,
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
  );
}

final class ChatActionsQueue {
  const ChatActionsQueue(this._runner);
  ChatActionsQueue.forDatabase(Kalam db) : this(db.outbox);
  final KalamActionRunner _runner;

  Future<KalamActionRecord> sendMessage(
    SendMessageArgs payload, {
    String? actionId,
    String? orderingKey,
    DateTime? notBefore,
    KalamOptimisticMutation? optimistic,
    Future<void> Function()? applyOptimistic,
  }) => _runner.enqueue(
    actionKey: ChatActionsKeys.sendMessage,
    actionId: actionId ?? Kalam.id(),
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
    optimistic: optimistic,
    applyOptimistic: applyOptimistic,
  );

  Future<KalamActionRecord> markMsgRead(
    MarkMessageReadArgs payload, {
    String? actionId,
    String? orderingKey,
    DateTime? notBefore,
    KalamOptimisticMutation? optimistic,
    Future<void> Function()? applyOptimistic,
  }) => _runner.enqueue(
    actionKey: ChatActionsKeys.markMsgRead,
    actionId: actionId ?? Kalam.id(),
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
    optimistic: optimistic,
    applyOptimistic: applyOptimistic,
  );
}
