import 'dart:async';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:drift/native.dart';
import 'package:kalam_sync/drift.dart' show KalamSyncDatabase;
import 'package:kalam_sync/kalam_sync.dart';
import 'package:kalam_sync_generator_example/conversation_actions.dart';
import 'package:kalam_sync_generator_example/chat_models.dart';

class _Offline implements KalamSyncTransport {
  @override
  Stream<KalamTransportConnection> get connectionStates => const Stream.empty();
  @override
  Future<void> ensureConnected() async {}
  @override
  Future<void> dispose() async {}
  @override
  dynamic noSuchMethod(Invocation i) => super.noSuchMethod(i);
}

void main() {
  test(
    'a flush drains newly unblocked keys during concurrent completions',
    () async {
      final db = KalamSyncDatabase(NativeDatabase.memory());
      addTearDown(db.close);
      final completed = <String>[];
      final runner = KalamActionRunner(
        accountKey: 'owner',
        store: KalamSyncStore(db),
        registry: KalamActionRegistry.of([
          KalamActionDefinition<String>(
            key: 'edit',
            codec: KalamActionCodec(
              encode: (id) => {'id': id},
              decode: (json) => json['id'] as String,
            ),
            execute: (context, value) async {
              if (value.startsWith('account')) {
                await context.step<bool>(
                  'publish',
                  run: (_) async => true,
                  encode: (v) => v,
                  decode: (v) => v as bool,
                );
              }
              completed.add(value);
            },
          ),
        ]),
      );
      addTearDown(runner.dispose);
      for (final id in ['account.1', 'account.2', 'chat.1', 'notification.1']) {
        await runner.enqueue(
          actionKey: 'edit',
          actionId: id,
          payload: id,
          orderingKey: id.split('.').first,
        );
      }
      expect(await runner.flush(), 4);
      expect(await runner.watchPending().first, isEmpty);
      expect(completed.where((id) => id.startsWith('account')), [
        'account.1',
        'account.2',
      ]);
    },
  );

  test(
    'generated model, local columns, session and account lifecycle',
    () async {
      final dir = Directory.systemTemp.createTempSync();
      addTearDown(() => dir.deleteSync(recursive: true));
      final file = File('${dir.path}/rows.db');
      final sent = <String>[];
      Kalam session(String user) => Kalam.fromComponents(
        identity: KalamAccountIdentity(serverUrl: 'local', subject: user),
        database: KalamSyncDatabase(NativeDatabase(file)),
        transport: _Offline(),
        actionDefinitions: conversationActionsDefinitions(
          ConversationActions((row, key) async {
            sent.add('${row.id}/${row.title}/$key');
          }),
        ),
      );
      final a = session('a');
      final draft = conversationDraftTable(a);
      final activity = conversationActivityTable(a);
      final stream = StreamIterator(draft.watchById('chat'));
      expect(await stream.moveNext(), isTrue);
      expect(stream.current, isNull);
      final local = ConversationDraft(
        text: 'device only',
        forwarded: ChatMessage(
          id: 'nested',
          conversationId: 'chat',
          role: ChatMessageRole.user,
          author: 'a',
          text: 'local draft',
          status: ChatDeliveryStatus.pending,
          createdAt: DateTime.utc(2026),
        ),
      );
      await draft.put('chat', local);
      expect(await stream.moveNext(), isTrue);
      expect(stream.current?.text, local.text);
      await activity.put('chat', const ConversationActivity(loading: true));
      expect(
        (await conversationActivityTable(a).getById('chat'))?.loading,
        true,
      );
      expect(await a.outbox.watchPending().first, isEmpty);
      final queue = ConversationActionsQueue.forDatabase(a);
      final row = Conversation(
        id: 'chat',
        title: 'public',
        createdAt: DateTime.utc(2026),
        updatedAt: DateTime.utc(2026),
      );
      await expectLater(
        queue.saveConversation(
          row,
          actionId: 'broken',
          applyOptimistic: () async {
            await draft.delete('chat');
            throw StateError('rollback');
          },
        ),
        throwsStateError,
      );
      expect((await draft.getById('chat'))?.text, local.text);
      final receipt = await queue.saveConversation(
        row,
        actionId: 'stable',
        orderingKey: 'chat',
      );
      expect(receipt.payloadJson, isNot(contains('device only')));
      expect((await a.outbox.watchPending().first).length, 1);
      expect(sent, isEmpty);
      await a.dispose();
      expect(await stream.moveNext(), isFalse);
      await expectLater(draft.getById('chat'), throwsStateError);
      final b = session('b');
      expect(await conversationDraftTable(b).getById('chat'), isNull);
      expect(await b.outbox.flush(), 0);
      await b.dispose();
      final restored = session('a');
      expect(await conversationActivityTable(restored).getById('chat'), isNull);
      expect(
        (await conversationDraftTable(restored).getById('chat'))?.text,
        local.text,
      );
      expect(
        (await conversationDraftTable(restored).getById('chat'))?.forwarded?.id,
        'nested',
      );
      expect(await restored.outbox.flush(), 1);
      expect(sent, ['chat/public/stable']);
      await conversationDraftTable(restored).clear();
      expect(await conversationDraftTable(restored).getById('chat'), isNull);
      await restored.dispose();
    },
  );
}
