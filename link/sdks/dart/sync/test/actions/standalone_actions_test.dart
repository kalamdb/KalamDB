import 'dart:async';
import 'dart:io';

import 'package:drift/native.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:kalam_sync/drift.dart' show KalamSyncDatabase;
import 'package:kalam_sync/kalam_sync.dart';
import 'package:kalam_sync_generator_example/account_actions.dart';

class Api implements AccountApi {
  final calls = <String>[];
  bool loseReply = false;
  @override
  Future<void> updateProfile(ProfileEdit edit, String idempotencyKey) async {
    calls.add('profile:$idempotencyKey');
  }

  @override
  Future<void> report(Report request, String idempotencyKey) async {
    calls.add('report:$idempotencyKey');
    if (loseReply) throw TimeoutException('lost reply');
  }
}

class Transport implements KalamSyncTransport {
  final states = StreamController<KalamTransportConnection>.broadcast();
  @override
  Stream<KalamTransportConnection> get connectionStates => states.stream;
  @override
  Future<void> ensureConnected() async {}
  @override
  Future<void> pause() async {}
  @override
  Future<void> resume() async {}
  @override
  Future<void> dispose() => states.close();
  @override
  dynamic noSuchMethod(Invocation invocation) => super.noSuchMethod(invocation);
}

void main() {
  const report = Report(subject: 'item', reason: 'spam');
  const edit = ProfileEdit(displayName: 'A');
  late DateTime now;
  late Api api;
  late Directory temp;
  late KalamSyncDatabase db;
  late KalamActionRunner runner;
  late AccountActionsQueue queue;
  KalamSchema schema() => KalamSchema(
    const [],
  ).withActions(accountActionsDefinitions(AccountActions(api)));

  void open([String account = 'alice']) {
    db = KalamSyncDatabase(NativeDatabase(File('${temp.path}/commands.db')));
    runner = KalamActionRunner(
      store: KalamSyncStore(db, clock: () => now),
      clock: () => now,
      accountKey: account,
      registry: KalamActionRegistry.of(schema().actions),
    );
    queue = AccountActionsQueue(runner);
  }

  Future<void> close() async {
    await runner.dispose();
    await db.close();
  }

  setUp(() async {
    now = DateTime.utc(2026, 1, 1);
    api = Api();
    temp = await Directory.systemTemp.createTemp('standalone-actions');
    open();
  });
  tearDown(() async {
    await close();
    await temp.delete(recursive: true);
  });

  test(
    'schedule persists, preserves FIFO and does not charge an attempt',
    () async {
      final requested = now.add(const Duration(seconds: 10, microseconds: 1));
      var local = 0;
      Future<void> apply() async {
        local++;
      }

      final receipt = await queue.report(
        report,
        actionId: 'r1',
        orderingKey: 'r',
        notBefore: requested.toLocal(),
        applyOptimistic: apply,
      );
      expect(receipt.status, KalamActionStatus.queued);
      expect(receipt.nextAttemptAt, now.add(const Duration(seconds: 11)));
      expect(receipt.attemptCount, 0);
      final duplicate = await queue.report(
        report,
        actionId: 'r1',
        orderingKey: 'r',
        applyOptimistic: apply,
      );
      expect(duplicate.nextAttemptAt, receipt.nextAttemptAt);
      expect(local, 1);
      await expectLater(
        queue.report(
          const Report(subject: 'other', reason: 'different'),
          actionId: 'r1',
          orderingKey: 'r',
        ),
        throwsStateError,
      );
      await queue.report(report, actionId: 'r2', orderingKey: 'r');
      await queue.updateProfile(
        edit,
        actionId: 'p',
        orderingKey: 'profile',
        notBefore: now.subtract(const Duration(days: 1)),
      );
      expect(await runner.flush(), 1);
      expect(api.calls, ['profile:p']);
      await close();
      open('bob');
      now = requested;
      expect(await runner.flush(), 0);
      expect(await runner.watchPending().first, isEmpty);
      await close();
      api = Api();
      open();
      expect(await runner.flush(), 0);
      expect((await runner.store.readAction('r1'))!.attemptCount, 0);
      now = receipt.nextAttemptAt!;
      expect(await runner.flush(), 2);
      expect(api.calls, ['report:r1', 'report:r2']);
      expect(await runner.watchPending().first, isEmpty);
    },
  );

  test(
    'lost reply retries a stable id and never repeats the local step',
    () async {
      api.loseReply = true;
      var local = 0;
      final receipt = await queue.report(
        report,
        applyOptimistic: () async {
          local++;
        },
      );
      await runner.flush();
      final retry = (await runner.watchPending().first).single;
      expect(retry.status, KalamActionStatus.retryScheduled);
      expect(retry.attemptCount, 1);
      expect(await runner.flush(), 0);
      await close();
      open();
      now = retry.nextAttemptAt!;
      api.loseReply = false;
      await runner.flush();
      expect(api.calls, ['report:${receipt.id}', 'report:${receipt.id}']);
      expect(local, 1);
      expect(await runner.watchPending().first, isEmpty);
    },
  );

  test('colliding handlers and failed local work never deliver', () async {
    final defs = schema().actions;
    expect(
      () => KalamActionRegistry.of([...defs, ...defs]),
      throwsArgumentError,
    );
    await expectLater(
      queue.report(
        report,
        actionId: 'abort',
        notBefore: now.add(const Duration(hours: 1)),
        applyOptimistic: () async {
          throw StateError('rollback');
        },
      ),
      throwsStateError,
    );
    expect(await runner.store.readAction('abort'), isNull);
    expect(api.calls, isEmpty);
    await runner.dispose();
    expect(() => queue.updateProfile(edit), throwsStateError);
  });

  test(
    'connection restoration automatically sends one merged action after restart',
    () async {
      final edits = <String>[];
      final action = KalamActionDefinition<String>(
        key: 'profile',
        codec: KalamActionCodec(
          encode: (v) => {'name': v},
          decode: (json) => json['name'] as String,
        ),
        execute: (context, value) async {
          edits.add('${context.idempotencyKey}:$value');
        },
      );
      Future<Kalam> start(Transport transport) async => Kalam.fromComponents(
        identity: const KalamAccountIdentity(
          serverUrl: 'local',
          subject: 'bob',
        ),
        database: db,
        ownsDatabase: false,
        transport: transport,
        actionDefinitions: [action],
      );
      Future<void> save(Kalam session, String name) async {
        final receipt = await session.enqueue(
          action,
          name,
          actionId: name,
          coalescing: KalamCoalescing(key: 'name', merge: (old, next) => next),
        );
        expect(receipt.id, 'first');
      }

      final initial = await start(Transport());
      try {
        await save(initial, 'first');
        await save(initial, 'second');
      } finally {
        await initial.dispose();
      }
      await close();
      open();
      final transport = Transport();
      final session = await start(transport);
      try {
        await save(session, 'third');
        expect(edits, isEmpty);
        transport.states.add(KalamTransportConnection.connected);
        await session.outbox
            .watchPending()
            .firstWhere((rows) => rows.isEmpty)
            .timeout(const Duration(seconds: 6));
        expect(edits, ['first:third']);
        expect(await session.outbox.watchFailed().first, isEmpty);
      } finally {
        await session.dispose();
      }
    },
  );

  test(
    'command-only foreground session wakes on reconnect and after pause without a subscription',
    () async {
      final transport = Transport();
      final session = Kalam.fromComponents(
        identity: const KalamAccountIdentity(
          serverUrl: 'local',
          subject: 'bob',
        ),
        database: db,
        ownsDatabase: false,
        transport: transport,
        actionDefinitions: schema().actions,
      );
      try {
        final commands = AccountActionsQueue.forDatabase(session);
        await commands.updateProfile(edit, actionId: 'online');
        expect(api.calls, isEmpty);
        Future<void> drained() async {
          await session.outbox
              .watchPending()
              .firstWhere((pending) => pending.isEmpty)
              .timeout(const Duration(seconds: 6));
        }

        transport.states.add(KalamTransportConnection.connected);
        await drained();
        expect(api.calls, ['profile:online']);
        await session.sync.pause();
        final due = DateTime.now().toUtc().add(
          const Duration(milliseconds: 650),
        );
        final receipt = await commands.report(
          report,
          actionId: 'timer',
          notBefore: due,
        );
        expect(receipt.nextAttemptAt!.isBefore(due), isFalse);
        await session.sync.resume();
        await drained();
        expect(DateTime.now().toUtc().isBefore(due), isFalse);
        expect(api.calls, ['profile:online', 'report:timer']);
      } finally {
        await session.dispose();
      }
    },
  );
}
