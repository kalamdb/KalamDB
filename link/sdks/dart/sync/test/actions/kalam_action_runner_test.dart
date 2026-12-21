import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:drift/native.dart';
import 'package:kalam_sync/drift.dart' hide isNotNull, isNull;
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/kalam_sync.dart';

final class SendMessage {
  const SendMessage(this.text);

  final String text;
}

void main() {
  late KalamSyncDatabase database;
  late KalamSyncStore store;
  final now = DateTime.utc(2026, 8, 16, 12);

  setUp(() {
    database = KalamSyncDatabase(NativeDatabase.memory());
    store = KalamSyncStore(database, clock: () => now);
  });

  tearDown(() => database.close());

  test(
    'independent receipts cannot hold ordered sends, including after upgrade',
    () async {
      var clock = now;
      var online = false;
      final sent = <String>[];
      final runner = KalamActionRunner(
        store: store,
        accountKey: 'alice',
        clock: () => clock,
        registry: KalamActionRegistry([
          for (final key in ['send', 'read'])
            KalamActionDefinition<String>(
              key: key,
              independent: key == 'read',
              codec: KalamActionCodec(
                encode: (v) => {'value': v},
                decode: (j) => j['value']! as String,
              ),
              retryPolicy: const KalamRetryPolicy(maxAttempts: 1),
              execute: (context, value) async {
                if (value == 'offline' && !online) {
                  throw const KalamTransientActionException('network');
                }
                if (value == 'rejected') {
                  throw const KalamPermanentActionException('rejected');
                }
                sent.add(value);
              },
            ),
        ]),
      );
      addTearDown(runner.dispose);
      for (final row in [
        ('send', 'first'),
        ('read', 'rejected'),
        ('read', 'offline'),
        ('send', 'second'),
        ('send', 'third'),
      ]) {
        await runner.enqueue(
          actionKey: row.$1,
          actionId: row.$2,
          payload: row.$2,
          orderingKey: 'chat',
        );
      }
      await store.failAction('rejected', 'rejected', clock);
      await runner.flush();
      expect(sent, ['first', 'second', 'third']);
      expect((await runner.watchFailed().first).single.id, 'rejected');
      expect(
        (await runner.watchPending().first).single.status,
        KalamActionStatus.retryScheduled,
      );
      online = true;
      clock = clock.add(const Duration(seconds: 2));
      await runner.flush();
      expect(sent.last, 'offline');
      expect(await runner.watchPending().first, isEmpty);
      expect((await store.readAction('rejected'))!.orderingKey, 'chat');
    },
  );

  KalamActionDefinition<SendMessage> definition({
    required Future<void> Function(
      KalamActionContext context,
      SendMessage payload,
    )
    execute,
    KalamRetryPolicy retryPolicy = const KalamRetryPolicy(),
  }) {
    return KalamActionDefinition(
      key: 'messages.send',
      codec: KalamActionCodec(
        encode: (payload) => {'text': payload.text},
        decode: (json) => SendMessage(json['text']! as String),
      ),
      retryPolicy: retryPolicy,
      execute: execute,
    );
  }

  test(
    'pending revisions survive a database reopen and keep FIFO and account boundaries',
    () async {
      final directory = await Directory.systemTemp.createTemp();
      addTearDown(() => directory.delete(recursive: true));
      final file = File('${directory.path}/queue.sqlite');
      final sent = <String>[];
      KalamActionRunner open(String account) => KalamActionRunner(
        accountKey: account,
        store: store,
        registry: KalamActionRegistry([
          definition(
            execute: (c, v) async {
              sent.add('${c.actionId}:${v.text}');
            },
          ),
        ]),
      );
      await database.close();
      void reopen() {
        database = KalamSyncDatabase(NativeDatabase(file));
        store = KalamSyncStore(database);
      }

      reopen();
      final first = open('a');
      Future<KalamActionRecord> save(
        KalamActionRunner r,
        String id,
        String value, {
        String lane = '1',
        bool fail = false,
      }) => r.enqueue(
        actionId: id,
        actionKey: 'messages.send',
        orderingKey: lane,
        payload: SendMessage(value),
        coalescing: KalamCoalescing<SendMessage>(
          key: 'draft',
          merge: (old, next) => SendMessage(old.text + next.text),
        ),
        applyOptimistic: () async {
          if (fail) throw StateError('rollback');
        },
      );
      await save(first, 'x', '1');
      await save(first, 'y', '2', lane: '2');
      await first.dispose();
      await database.close();
      reopen();
      final second = open('a');
      final other = open('b');
      addTearDown(second.dispose);
      addTearDown(other.dispose);
      expect((await save(other, 'z', '4')).id, 'z');
      await expectLater(
        save(second, 'failed', '!', fail: true),
        throwsStateError,
      );
      expect((await save(second, 'new', '3')).id, 'x');
      expect((await second.watchPending().first).map((r) => r.id), ['x', 'y']);
      second.connectionRestored();
      await second.flush();
      await other.flush();
      expect(sent, ['x:13', 'y:2', 'z:4']);
    },
  );

  test(
    'cancel rolls back with local changes and never revives a discarded send',
    () async {
      final runner = KalamActionRunner(
        store: store,
        accountKey: 'a',
        registry: KalamActionRegistry([
          definition(
            execute: (_, _) async {
              fail('cancelled action executed');
            },
          ),
        ]),
      );
      addTearDown(runner.dispose);
      Future<KalamActionRecord> send() => runner.enqueue(
        actionKey: 'messages.send',
        actionId: 'draft',
        orderingKey: 'chat',
        payload: const SendMessage('private'),
        coalescing: const KalamCoalescing<SendMessage>.editable(),
      );
      await send();
      Future<bool> cancel(String lane, {bool rollback = false}) =>
          runner.cancelPending(
            actionKey: 'messages.send',
            actionId: 'draft',
            orderingKey: lane,
            applyLocal: () async {
              if (rollback) throw StateError('local failure');
            },
          );
      expect(await cancel('other'), isFalse);
      await expectLater(cancel('chat', rollback: true), throwsStateError);
      expect((await runner.watchPending().first).single.id, 'draft');
      expect(await cancel('chat'), isTrue);
      expect(await cancel('chat'), isFalse);
      expect(
        (await store.readAction('draft'))!.payloadJson,
        isNot(contains('private')),
      );
      await expectLater(send(), throwsStateError);
      expect(await runner.flush(), 0);
    },
  );

  test('a claim seals the idempotency key even after a manual retry', () async {
    final entered = Completer<void>();
    final finish = Completer<void>();
    final runner = KalamActionRunner(
      store: store,
      accountKey: 'a',
      registry: KalamActionRegistry([
        definition(
          execute: (c, v) async {
            entered.complete();
            await finish.future;
            throw const KalamPermanentActionException('denied');
          },
        ),
      ]),
    );
    addTearDown(runner.dispose);
    Future<KalamActionRecord> save(
      String id,
      String value, {
      bool revise = false,
    }) => runner.enqueue(
      actionId: id,
      actionKey: 'messages.send',
      payload: SendMessage(value),
      coalescing: revise
          ? KalamCoalescing<SendMessage>.revise((old, next) => next)
          : const KalamCoalescing<SendMessage>.editable(),
    );
    await save('x', 'one');
    await save('x', 'two', revise: true);
    final flush = runner.flush();
    await entered.future;
    try {
      expect(
        await runner.cancelPending(actionKey: 'messages.send', actionId: 'x'),
        isFalse,
      );
      await expectLater(save('x', 'three', revise: true), throwsStateError);
    } finally {
      finish.complete();
    }
    await flush;
    expect(await runner.retry('x'), isTrue);
    await expectLater(save('x', 'four', revise: true), throwsStateError);
    expect((await save('y', 'five')).id, 'y');
    expect(jsonDecode((await store.readAction('x'))!.payloadJson), {
      'text': 'two',
    });
  });

  test('dispose drains started work and leaves the backlog queued', () async {
    final started = Completer<void>();
    final release = Completer<void>();
    var count = 0;
    final runner = KalamActionRunner(
      store: store,
      accountKey: 'account',
      registry: KalamActionRegistry([
        definition(
          execute: (_, _) async {
            count++;
            if (count == 8) started.complete();
            await release.future;
          },
        ),
      ]),
    );
    for (var i = 0; i < 20; i++) {
      await runner.enqueue(
        actionKey: 'messages.send',
        actionId: 'action-$i',
        orderingKey: 'chat-$i',
        payload: const SendMessage('hello'),
      );
    }
    final flushing = runner.flush();
    await started.future;
    var disposed = false;
    final disposing = runner.dispose().then((_) => disposed = true);
    await Future<void>.delayed(Duration.zero);
    expect(disposed, isFalse);
    expect(count, 8);
    release.complete();
    await disposing;
    await flushing;
    expect(count, 8);
    expect(await runner.flush(), 0);
    final rows = await database.select(database.kalamActions).get();
    expect(rows.where((a) => a.status == 'queued').length, 12);
  });

  test(
    'encodes typed payloads and keeps the action id as idempotency key',
    () async {
      late KalamActionContext receivedContext;
      late SendMessage receivedPayload;
      final runner = KalamActionRunner(
        store: store,
        accountKey: 'server/user-a',
        registry: KalamActionRegistry([
          definition(
            execute: (context, payload) async {
              receivedContext = context;
              receivedPayload = payload;
            },
          ),
        ]),
        clock: () => now,
      );

      final queued = await runner.enqueue(
        actionKey: 'messages.send',
        actionId: 'action-1',
        payload: const SendMessage('hello'),
      );
      await runner.flush();

      expect(jsonDecode(queued.payloadJson), {'text': 'hello'});
      expect(receivedPayload.text, 'hello');
      expect(receivedContext.idempotencyKey, 'action-1');
      expect(
        (await store.readAction('action-1'))?.status,
        KalamActionStatus.succeeded,
      );
    },
  );

  test('rejects duplicate action keys at registration', () {
    final first = definition(execute: (_, _) async {});

    expect(() => KalamActionRegistry([first, first]), throwsArgumentError);
  });

  test('flushes queued actions in FIFO order', () async {
    final calls = <String>[];
    final runner = KalamActionRunner(
      store: store,
      accountKey: 'server/user-a',
      registry: KalamActionRegistry([
        definition(execute: (_, payload) async => calls.add(payload.text)),
      ]),
      clock: () => now,
    );

    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'z-first',
      orderingKey: 'conversation-1',
      payload: const SendMessage('first'),
    );
    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'a-second',
      orderingKey: 'conversation-1',
      payload: const SendMessage('second'),
    );

    expect(await runner.flush(), 2);
    expect(calls, ['first', 'second']);
  });

  test('schedules exponential retry and eventually succeeds', () async {
    var attempts = 0;
    var current = now;
    final runner = KalamActionRunner(
      store: store,
      accountKey: 'server/user-a',
      registry: KalamActionRegistry([
        definition(
          retryPolicy: const KalamRetryPolicy(
            maxAttempts: 3,
            initialDelay: Duration(seconds: 2),
          ),
          execute: (_, _) async {
            attempts++;
            if (attempts == 1) throw StateError('offline');
          },
        ),
      ]),
      clock: () => current,
    );
    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'action-1',
      payload: const SendMessage('hello'),
    );

    await runner.flush();
    var action = await store.readAction('action-1');
    expect(action?.status, KalamActionStatus.retryScheduled);
    expect(action?.attemptCount, 1);
    expect(action?.nextAttemptAt, now.add(const Duration(seconds: 2)));

    expect(await runner.flush(), 0);
    current = now.add(const Duration(seconds: 2));
    expect(await runner.flush(), 1);
    action = await store.readAction('action-1');
    expect(action?.status, KalamActionStatus.succeeded);
  });

  test('permanent errors are not retried', () async {
    final runner = KalamActionRunner(
      store: store,
      accountKey: 'server/user-a',
      registry: KalamActionRegistry([
        definition(
          execute: (_, _) async {
            throw const KalamPermanentActionException('invalid recipient');
          },
        ),
      ]),
      clock: () => now,
    );
    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'action-1',
      payload: const SendMessage('hello'),
    );

    await runner.flush();

    final action = await store.readAction('action-1');
    expect(action?.status, KalamActionStatus.failed);
    expect(action?.lastError, contains('invalid recipient'));
  });

  test('recovers a running action after restart', () async {
    await store.enqueue(
      const KalamActionDraft(
        id: 'action-1',
        accountKey: 'server/user-a',
        actionKey: 'messages.send',
        payloadJson: '{"text":"hello"}',
      ),
    );
    await store.claimNextAction(now);

    var calls = 0;
    final restarted = KalamActionRunner(
      store: store,
      accountKey: 'server/user-a',
      registry: KalamActionRegistry([
        definition(execute: (_, _) async => calls++),
      ]),
      clock: () => now,
    );

    expect(await restarted.flush(), 1);
    expect(calls, 1);
    expect(
      (await store.readAction('action-1'))?.status,
      KalamActionStatus.succeeded,
    );
  });

  test('completed named steps are reused when an action retries', () async {
    var actionAttempts = 0;
    var stepCalls = 0;
    var current = now;
    final runner = KalamActionRunner(
      store: store,
      accountKey: 'server/user-a',
      registry: KalamActionRegistry([
        definition(
          retryPolicy: const KalamRetryPolicy(
            maxAttempts: 2,
            initialDelay: Duration(seconds: 1),
          ),
          execute: (context, _) async {
            actionAttempts++;
            final value = await context.step<int>(
              'upload',
              run: (stepIdempotencyKey) async {
                expect(stepIdempotencyKey, 'action-1/upload');
                stepCalls++;
                return 42;
              },
              encode: (value) => value,
              decode: (value) => value as int,
            );
            expect(value, 42);
            if (actionAttempts == 1) throw StateError('send failed');
          },
        ),
      ]),
      clock: () => current,
    );
    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'action-1',
      payload: const SendMessage('hello'),
    );

    await runner.flush();
    current = now.add(const Duration(seconds: 1));
    await runner.flush();

    expect(actionAttempts, 2);
    expect(stepCalls, 1);
  });

  test('server echo wins when the action response is lost', () async {
    late KalamActionRunner runner;
    runner = KalamActionRunner(
      store: store,
      accountKey: 'server/user-a',
      registry: KalamActionRegistry([
        definition(
          execute: (context, _) async {
            await store.markRowSynced(
              confirmedActionId: context.actionId,
              accountKey: 'server/user-a',
              tableId: 'app.messages',
              rowKey: 'message-1',
              seq: const VersionId(15),
            );
            throw StateError('response lost after commit');
          },
        ),
      ]),
      clock: () => now,
    );
    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'action-1',
      payload: const SendMessage('hello'),
      optimisticRow: const KalamOptimisticRow(
        tableId: 'app.messages',
        rowKey: 'message-1',
        phase: KalamRowSyncPhase.pending,
      ),
    );

    await runner.flush();

    expect(
      (await store.readAction('action-1'))?.status,
      KalamActionStatus.succeeded,
    );
  });

  test('unrelated ordering keys flush concurrently', () async {
    final firstStarted = Completer<void>();
    final releaseFirst = Completer<void>();
    final secondStarted = Completer<void>();
    final runner = KalamActionRunner(
      store: store,
      accountKey: 'server/user-a',
      registry: KalamActionRegistry([
        definition(
          execute: (_, payload) async {
            if (payload.text == 'first') {
              firstStarted.complete();
              await releaseFirst.future;
            } else {
              secondStarted.complete();
            }
          },
        ),
      ]),
      clock: () => now,
    );

    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'a',
      orderingKey: 'conversation-1',
      payload: const SendMessage('first'),
    );
    await runner.enqueue(
      actionKey: 'messages.send',
      actionId: 'b',
      orderingKey: 'conversation-2',
      payload: const SendMessage('second'),
    );

    final flushing = runner.flush();
    await firstStarted.future;
    await secondStarted.future;
    releaseFirst.complete();
    expect(await flushing, 2);
  });
}
