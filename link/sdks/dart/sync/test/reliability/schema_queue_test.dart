import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' hide isNotNull, isNull;
import 'package:kalam_sync/kalam_sync.dart';
import 'package:kalam_sync_generator_example/chat_actions.dart';
import 'package:kalam_sync_generator_example/chat_http_api.dart';

import '../fixtures/queued/kalam.dart';
import 'support.dart';

void main() {
  // A second binding lets us exercise duplicate cache and subscription IDs
  // without requiring another remote table in the messaging tutorial.
  final drafts = KalamTableSpec<Messages>(
    tableId: 'chat.drafts',
    keyColumn: 'id',
    keyOf: (message) => message.id,
    encode: (message) => message.toJson(),
    decode: Messages.fromJson,
    mode: KalamTables.messages.mode,
  );
  late ReliabilityTransport transport;
  setUp(() => transport = ReliabilityTransport());

  Future<Kalam> open({
    List<KalamTableSpec<dynamic>> tables = const [],
    KalamSchema? schema,
    Iterable<KalamActionDefinition<dynamic>> actions = const [],
  }) async {
    final db = await (schema ?? kalamSchema).open(
      url: 'http://localhost:2900',
      subject: 'user',
      namespace: 'chat',
      authProvider: () async => Auth.none(),
      syncTables: tables,
      actionDefinitions: actions,
      transportFactory: () async => transport,
      databaseConstructor: KalamSyncDatabase.new,
      openExecutor: (_) async => NativeDatabase.memory(),
    );
    addTearDown(db.dispose);
    return db;
  }

  test(
    'generated SQL and custom Dart queues share one account outbox',
    () async {
      final api = ChatHttpApi(baseUrl: Uri.parse('http://localhost:2900'));
      addTearDown(api.close);
      final db = await open(actions: chatActionsDefinitions(ChatActions(api)));
      await db.pause();
      final send = await db.queue.chat.sendMessage(
        const SendMessageRequest(messageId: 'm1', content: 'Hi'),
      );
      final read = await ChatActionsQueue.forDatabase(db).markMsgRead(
        MarkMessageReadArgs(
          messageId: 'm1',
          conversationId: 'chat1',
          readAt: DateTime.utc(2026),
        ),
      );
      expect(read.accountKey, send.accountKey);
      expect(
        (await db.outbox.watchPending().first).map((a) => a.actionKey),
        unorderedEquals([
          'kalam.routine.chat.send_message',
          'chat.markMsgRead',
        ]),
      );
    },
  );

  test('pause cancels the startup retry for an offline outbox', () async {
    transport.onEnsureConnected = () async =>
        throw const SocketException('Offline');
    final db = await open();
    await db.queue.chat.countMessages();
    await db.syncStates
        .firstWhere((state) => state.phase == KalamSyncPhase.error)
        .timeout(const Duration(seconds: 2));
    await db.pause();
    await Future<void>.delayed(const Duration(milliseconds: 350));
    expect(transport.ensureConnectedCount, 1);
    expect(await db.outbox.watchPending().first, hasLength(1));
  });

  test(
    'SQLite reopens offline with the generated request and its bubble',
    () async {
      final dir = await Directory.systemTemp.createTemp('offline-chat-');
      addTearDown(() => dir.delete(recursive: true));
      Future<Kalam> reopen(String user) => kalamSchema.open(
        url: 'http://localhost:2900',
        subject: user,
        namespace: 'chat',
        authProvider: () async => Auth.none(),
        syncTables: [KalamTables.messages],
        databaseConstructor: KalamSyncDatabase.new,
        openExecutor: (identity) async =>
            NativeDatabase(File('${dir.path}/${identity.subject}.sqlite')),
        transportFactory: () async => ReliabilityTransport(),
      );
      final db = await reopen('alice');
      final request = await db.local.chat.sendMessage(
        const SendMessageRequest(messageId: 'm1', content: 'Hi'),
      );
      await db.dispose();
      final other = await reopen('bob');
      expect(await other.table(KalamTables.messages).watch().first, isEmpty);
      expect(await other.outbox.watchPending().first, isEmpty);
      await other.dispose();
      final restored = await reopen('alice');
      addTearDown(restored.dispose);
      final messages = restored.table(KalamTables.messages);
      expect((await messages.getById('m1'))?.body, 'Hi');
      expect(
        (await messages.watchWithSyncState().first).single.sync.isPending,
        isTrue,
      );
      expect(
        (await restored.outbox.watchPending().first).single.id,
        request.id,
      );
      await transport.dispose();
    },
  );

  test(
    'local handler stores one row and one request for concurrent duplicates',
    () async {
      final db = await open();
      await db.pause();
      const input = SendMessageRequest(messageId: 'm1', content: 'Hi');
      final receipts = await Future.wait([
        for (var i = 0; i < 3; i++)
          db.local.chat.sendMessage(
            input,
            actionId: 'm1',
            orderingKey: 'thread',
          ),
      ]);
      expect(receipts.map((r) => r.id).toSet(), {'m1'});
      final sent = (await db.outbox.watchPending().first).single;
      expect(sent.orderingKey, 'thread');
      expect(sent.actionKey, 'kalam.routine.chat.send_message');
      expect(jsonDecode(sent.payloadJson), input.toJson());
      expect(sent.rowKey, 'm1');
      await expectLater(
        db.local.chat.sendMessage(
          const SendMessageRequest(messageId: 'm1', content: 'Other'),
          actionId: 'm1',
          orderingKey: 'thread',
        ),
        throwsStateError,
      );
      final saved =
          (await db.table(KalamTables.messages).watchWithSyncState().first)
              .single;
      expect(saved.value.body, 'Hi');
      expect(saved.sync.isPending, isTrue);
    },
  );

  test('a rejected or unimplemented local function saves nothing', () async {
    final db = await open();
    await expectLater(
      db.local.chat.sendMessage(
        const SendMessageRequest(messageId: 'm1', content: '  '),
      ),
      throwsArgumentError,
    );
    await expectLater(db.local.chat.countMessages(), throwsUnimplementedError);
    expect(await db.outbox.watchPending().first, isEmpty);
    expect(await db.table(KalamTables.messages).watch().first, isEmpty);
    expect(transport.ensureConnectedCount, 0);
    // Queue-only methods remain usable without any local implementation.
    await db.queue.chat.countMessages();
    expect((await db.outbox.watchPending().first).single.rowKey, isNull);
  });

  test('local call without its registry leaves no orphaned message', () async {
    final db = await open(schema: KalamSchema([]));
    await expectLater(
      db.local.chat.sendMessage(
        const SendMessageRequest(messageId: 'm1', content: 'Hi'),
      ),
      throwsStateError,
    );
    expect(await db.outbox.watchPending().first, isEmpty);
    expect(await db.table(KalamTables.messages).watch().first, isEmpty);
  });

  test('syncTables shares subscriptions until the session closes', () async {
    final db = await open(tables: [drafts, drafts, KalamTables.messages]);
    expect(transport.calls.map((c) => c.sql), [
      drafts.liveSql,
      KalamTables.messages.liveSql,
    ]);
    final table = db.table(drafts);
    expect(await table.watchLive().first, isEmpty);
    expect(transport.calls, hasLength(2));
    expect(transport.streams[drafts.subscriptionId]!.hasListener, isTrue);
    await expectLater(table.clearCache(), throwsStateError);
    await db.pause();
    expect(transport.streams[drafts.subscriptionId]!.hasListener, isFalse);
    await db.resume();
    expect(transport.calls, hasLength(4));
    await db.dispose();
    expect(transport.streams.values.every((s) => !s.hasListener), isTrue);
  });

  test(
    'conflicting subscription or cache fails before opening the transport',
    () async {
      for (final invalid in [
        drafts.copyWith(subscriptionId: 'other'),
        KalamTables.messages.copyWith(subscriptionId: drafts.subscriptionId),
      ]) {
        await expectLater(open(tables: [drafts, invalid]), throwsArgumentError);
      }
      expect(transport.calls, isEmpty);
      await transport.dispose();
    },
  );

  test(
    'one send saves a single pending message and one typed request',
    () async {
      final db = await open();
      final table = db.table(KalamTables.messages);
      expect(await table.watch().first, isEmpty);
      expect(transport.calls, isEmpty);
      const row = Messages(id: 'm1', body: 'Hi');
      Future<KalamActionRecord> send(String text) => db.queue.chat.sendMessage(
        SendMessageRequest(messageId: row.id, content: text),
        optimistic: table.optimisticInsert(row),
        actionId: row.id,
        orderingKey: 'chat',
      );
      final receipt = await send(row.body);
      expect(receipt.rowKey, row.id);
      expect(receipt.rowTableId, KalamTables.messages.tableId);
      expect(receipt.orderingKey, 'chat');
      expect(receipt.actionKey, 'kalam.routine.chat.send_message');
      expect(jsonDecode(receipt.payloadJson), {
        'message_id': 'm1',
        'content': 'Hi',
      });
      expect((await send(row.body)).id, row.id);
      await expectLater(send('changed'), throwsStateError);
      expect(await db.outbox.watchPending().first, hasLength(1));
      final saved = (await table.watchWithSyncState().first).single;
      expect(saved.sync.isPending, isTrue);
      expect(saved.value.body, row.body);
    },
  );

  test(
    'failed local write rolls the message, row state and request back',
    () async {
      final db = await open();
      final table = db.table(KalamTables.messages);
      final local = table.optimisticInsert(
        const Messages(id: 'm1', body: 'Hi'),
      );
      await expectLater(
        db.queue.chat.sendMessage(
          const SendMessageRequest(messageId: 'm1', content: 'Hi'),
          optimistic: KalamOptimisticMutation(
            row: local.row,
            apply: () async {
              await local.apply();
              throw StateError('Simulated local failure');
            },
          ),
        ),
        throwsStateError,
      );
      expect(await db.outbox.watchPending().first, isEmpty);
      expect(await table.watchWithSyncState().first, isEmpty);
      expect(await table.getById('m1'), isNull);
    },
  );

  test('queue without a matching schema fails before persisting', () async {
    final db = await open(schema: KalamSchema([]));
    expect(
      () => db.queue.chat.countMessages(),
      throwsA(
        isA<StateError>().having(
          (e) => e.message,
          'hint',
          contains('kalamSchema.open'),
        ),
      ),
    );
    expect(await db.outbox.watchPending().first, isEmpty);
  });

  test('incompatible saved routine is surfaced without dispatch', () async {
    final db = await open();
    await db.store.enqueue(
      KalamActionDraft(
        id: 'legacy',
        accountKey: db.identity.accountKey,
        actionKey: 'kalam.routine.chat.count_messages',
        version: 0,
        payloadJson: '{}',
      ),
    );
    await db.actions.flush();
    expect(
      (await db.outbox.watchFailed().first).single.lastError,
      contains('version 0'),
    );
  });

  test(
    'a cold outbox without subscriptions retries transient connection errors',
    () async {
      final retried = Completer<void>();
      transport.onEnsureConnected = () async {
        if (transport.ensureConnectedCount == 1) {
          throw const SocketException('Offline');
        }
        retried.complete();
      };
      final db = await open();
      final receipt = await db.queue.chat.countMessages();
      expect(receipt.payloadJson, '{}');
      await retried.future.timeout(const Duration(seconds: 3));
      expect(transport.ensureConnectedCount, 2);
      expect(transport.calls, isEmpty);
    },
  );
}
