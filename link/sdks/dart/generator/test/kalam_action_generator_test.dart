import 'package:build/build.dart';
import 'package:build_test/build_test.dart';
import 'package:kalam_sync_generator/kalam_sync_generator.dart';
import 'package:test/test.dart';

void main() {
  test('row commands bind the session API and a custom codec once', () async {
    final reader = await _reader();
    await testBuilder(
      kalamActionBuilder(BuilderOptions.empty),
      const {
        'kalam_sync_generator|lib/inbox.dart': '''
import 'package:kalam_sync/kalam_sync.dart';
part 'inbox.g.dart';
class Api {}
class Inbox {
  @KalamActionPayload()
  KalamActionCodec<List<String>> get codec => throw UnimplementedError();
  @KalamAction(name:'inbox.copy')
  KalamRowCommand<Notice,List<String>,Api> get _copy => throw UnimplementedError();
  @KalamAction(mode:KalamActionMode.localOnly)
  KalamRowAction<Notice,List<String>> get _hide => throw UnimplementedError();
}
''',
      },
      outputs: {
        'kalam_sync_generator|lib/inbox.kalam_actions.g.part': decodedMatches(
          allOf([
            contains('actionDefinitions('),
            contains('this.codec'),
            contains('_copy.definition('),
            contains('KalamBoundAction<Notice, List<String>>'),
            isNot(contains('_hide.definition(')),
            isNot(contains('InvalidType')),
          ]),
        ),
      },
      readerWriter: reader,
      rootPackage: 'kalam_sync_generator',
      flattenOutput: true,
    );
  });

  for (final (declaration, reason) in [
    (
      '''@KalamAction(name:'inbox.copy') KalamRowCommand<Row,Ref,Api> get _second => throw 0;''',
      'Duplicate row action',
    ),
    (
      '''@KalamAction() KalamRowCommand<Row,Ref,String> get _second => throw 0;''',
      'one API type',
    ),
    (
      '''@KalamAction(mode:KalamActionMode.localOnly) KalamRowCommand<Row,Ref,Api> get _second => throw 0;''',
      'Use KalamRowAction for localOnly',
    ),
    (
      '''@KalamAction(mode:KalamActionMode.remoteOnly) KalamRowCommand<Row,Ref,Api> get _second => throw 0;''',
      'direct method',
    ),
    (
      '''@KalamAction(version:0) KalamRowCommand<Row,Ref,Api> get _second => throw 0;''',
      'Invalid row action',
    ),
  ]) {
    test('rejects $reason', () async {
      final logs = <String>[];
      await testBuilder(
        kalamActionBuilder(BuilderOptions.empty),
        {
          'kalam_sync_generator|lib/bad.dart':
              '''
import 'package:kalam_sync/kalam_sync.dart';
part 'bad.g.dart';
class Api {}
class Row {}
class Ref {}
class Inbox {
  @KalamAction(name:'inbox.copy')
  KalamRowCommand<Row,Ref,Api> get _copy => throw 0;
  $declaration
}
''',
        },
        outputs: const {},
        onLog: (record) => logs.add(record.message),
        readerWriter: await _reader(),
        rootPackage: 'kalam_sync_generator',
        flattenOutput: true,
      );
      expect(logs.join('\n'), contains(reason));
    });
  }

  test(
    'standalone methods infer namespace and name for all action modes',
    () async {
      final reader = await _reader();
      await testBuilder(
        kalamActionBuilder(BuilderOptions.empty),
        const {
          'kalam_sync_generator|lib/issue.dart': '''
import 'package:kalam_sync/kalam_sync.dart';
part 'issue.g.dart';
class Issue {
  @KalamAction(mode:KalamActionMode.localOnly)
  Future<int> count()async=>1;
  @KalamAction(mode:KalamActionMode.remoteOnly)
  Future<int> fetch()async=>2;
  Future<void> editLocal()async{}
  @KalamAction(mode:KalamActionMode.localThenRemote)
  Future<void> edit(KalamActionContext c)async{}
  @KalamAction()
  Future<void> retry(KalamActionContext c)async{}
}
''',
        },
        outputs: {
          'kalam_sync_generator|lib/issue.kalam_actions.g.part': decodedMatches(
            allOf([
              contains('Issue.edit'),
              contains('Issue.retry'),
              contains('module.editLocal()'),
              contains('_module.fetch()'),
              contains('_runner.runLocal('),
            ]),
          ),
        },
        readerWriter: reader,
        rootPackage: 'kalam_sync_generator',
        flattenOutput: true,
      );
    },
  );
  test(
    'generates payload codec, stable definitions, and queue methods',
    () async {
      final reader = await _reader();
      await testBuilder(
        kalamActionBuilder(BuilderOptions.empty),
        const {
          'kalam_sync_generator|lib/messages.dart': '''
library messages;
import 'package:kalam_sync/kalam_sync.dart';
part 'messages.g.dart';

@KalamActionPayload()
class SendMessageArgs {
  const SendMessageArgs({
    required this.messageId,
    required this.text,
    required this.createdAt,
  });
  final String messageId;
  final String text;
  final DateTime createdAt;
}

@KalamActionModule(namespace: 'messages')
class MessageActions {
  @KalamAction(name: 'send', version: 2, independent: true)
  Future<void> send(
    KalamActionContext context,
    SendMessageArgs payload,
  ) async {}
}
''',
        },
        outputs: {
          'kalam_sync_generator|lib/messages.kalam_actions.g.part':
              decodedMatches(
                allOf([
                  contains('SendMessageArgs _\$SendMessageArgsFromJson'),
                  contains('static const send = "messages.send"'),
                  contains('key: MessageActionsKeys.send'),
                  contains('version: 2'),
                  contains('independent: true'),
                  contains('final class MessageActionsQueue'),
                  contains('Future<KalamActionRecord> send('),
                  contains('actionId: actionId ?? Kalam.id()'),
                  contains('KalamCoalescing<SendMessageArgs>? coalescing'),
                  contains('coalescing: coalescing'),
                  contains('Queue.forDatabase(Kalam db) : this(db.outbox)'),
                ]),
              ),
        },
        readerWriter: reader,
        rootPackage: 'kalam_sync_generator',
        flattenOutput: true,
      );
    },
  );

  test('rejects payload fields that cannot be durably encoded', () async {
    final logs = <String>[];
    final reader = await _reader();
    await testBuilder(
      kalamActionBuilder(BuilderOptions.empty),
      const {
        'kalam_sync_generator|lib/invalid.dart': '''
library invalid;
import 'package:kalam_sync/src/annotations/kalam_action_payload.dart';
part 'invalid.g.dart';

@KalamActionPayload()
class InvalidPayload {
  const InvalidPayload({required this.callback});
  final void Function() callback;
}
''',
      },
      outputs: const {},
      onLog: (record) => logs.add(record.message),
      readerWriter: reader,
      rootPackage: 'kalam_sync_generator',
      flattenOutput: true,
    );
    expect(logs.join('\n'), contains('Unsupported durable payload field'));
  });

  test('rejects duplicate durable action keys', () async {
    final logs = <String>[];
    final reader = await _reader();
    await testBuilder(
      kalamActionBuilder(BuilderOptions.empty),
      const {
        'kalam_sync_generator|lib/duplicate.dart': '''
library duplicate;
import 'package:kalam_sync/src/actions/kalam_action_context.dart';
import 'package:kalam_sync/src/annotations/kalam_action.dart';
import 'package:kalam_sync/src/annotations/kalam_action_module.dart';
import 'package:kalam_sync/src/annotations/kalam_action_payload.dart';
part 'duplicate.g.dart';

@KalamActionPayload()
class Args {
  const Args({required this.id});
  final String id;
}

@KalamActionModule(namespace: 'messages')
class DuplicateActions {
  @KalamAction(name: 'send')
  Future<void> first(KalamActionContext context, Args payload) async {}

  @KalamAction(name: 'send')
  Future<void> second(KalamActionContext context, Args payload) async {}
}
''',
      },
      outputs: const {},
      onLog: (record) => logs.add(record.message),
      readerWriter: reader,
      rootPackage: 'kalam_sync_generator',
      flattenOutput: true,
    );
    expect(logs.join('\n'), contains('Duplicate action key'));
  });

  test(
    'generates independent queues for multiple table action modules',
    () async {
      final reader = await _reader();
      await testBuilder(
        kalamActionBuilder(BuilderOptions.empty),
        const {
          'kalam_sync_generator|lib/chat_actions.dart': '''
library chat_actions;
import 'package:kalam_sync/kalam_sync.dart';
part 'chat_actions.g.dart';

@KalamActionPayload()
class MessageArgs {
  const MessageArgs({required this.id});
  final String id;
}

@KalamActionPayload()
class ConversationArgs {
  const ConversationArgs({required this.id});
  final String id;
}

@KalamActionModule(namespace: 'messages')
class MessageActions {
  @KalamAction(name: 'create')
  Future<void> create(KalamActionContext context, MessageArgs payload) async {}

  @KalamAction(name: 'delete')
  Future<void> delete(KalamActionContext context, MessageArgs payload) async {}
}

@KalamActionModule(namespace: 'conversations')
class ConversationActions {
  @KalamAction(name: 'archive')
  Future<void> archive(
    KalamActionContext context,
    ConversationArgs payload,
  ) async {}
}
''',
        },
        outputs: {
          'kalam_sync_generator|lib/chat_actions.kalam_actions.g.part':
              decodedMatches(
                allOf([
                  contains('static const create = "messages.create"'),
                  contains('key: MessageActionsKeys.create'),
                  contains('static const delete = "messages.delete"'),
                  contains('key: MessageActionsKeys.delete'),
                  contains('static const archive = "conversations.archive"'),
                  contains('key: ConversationActionsKeys.archive'),
                  contains('final class MessageActionsQueue'),
                  contains('final class ConversationActionsQueue'),
                ]),
              ),
        },
        readerWriter: reader,
        rootPackage: 'kalam_sync_generator',
        flattenOutput: true,
      );
    },
  );
}

Future<TestReaderWriter> _reader() async {
  final reader = TestReaderWriter(
    rootPackage: 'kalam_sync_generator',
    flattenOutput: true,
  );
  await reader.testing.loadIsolateSources();
  return reader;
}
