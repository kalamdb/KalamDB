import 'dart:io';

import 'package:kalam_sync_generator/src/drift_schema.dart';
import 'package:kalam_sync_generator/src/drift_writer.dart';
import 'package:test/test.dart';
import 'package:kalam_sync_generator/src/table_policy.dart';

void main() {
  const model = '''
enum Kind { note }
final class Notes {
  final String id;
  final Kind kind;
  final String? title;
  String get kalamRowKey => id;
  factory Notes.fromJson(Map<String, Object?> json) => throw UnimplementedError();
}
''';

  test('projected fields must be literal, unique, known and typed', () {
    final dir = Directory.systemTemp.createTempSync();
    addTearDown(() => dir.deleteSync(recursive: true));
    final file = File('${dir.path}/projection.dart');
    TablePolicy read(String args) {
      file.writeAsStringSync('@KalamDriftProjection($args) class Articles {}');
      return TablePolicy(file, 'Articles', {
        'id': 'String',
        'created': 'DateTime',
      });
    }

    final valid = read(
      'fields:{#id:#local,#created:#date},converters:{#id:IdCodec()},defaults:[#created]',
    );
    expect(valid.projected, {'id': 'local', 'created': 'date'});
    expect(valid.converters, {'id': 'IdCodec()'});
    expect(valid.defaults, {'created'});
    for (final args in [
      'fields:{}',
      'fields:{#id:#same,#created:#same}',
      'fields:{#bad:#id}',
      'fields:{#id:#id},defaults:[#created]',
      'fields:{#id:#id},converters:{#id:factory(1)}',
      'fields:{...mapping}',
      'fields:computed',
    ]) {
      expect(() => read(args), throwsFormatException, reason: args);
    }
  });
  test(
    'annotated tables reject unknown columns, ambiguous modes and invalid flags',
    () {
      final tmp = Directory.systemTemp.createTempSync();
      addTearDown(() => tmp.deleteSync(recursive: true));
      final file = File('${tmp.path}/table.dart');
      TablePolicy policy(String args) {
        file.writeAsStringSync('@KalamTable($args) class Articles {}');
        return TablePolicy(file, 'Articles', {
          'id': 'String',
          'done': 'bool',
          'date': 'DateTime',
        });
      }

      final replica = policy(
        'mode:KalamTableMode.replica, instance:#date, history:#date, days:7, optimisticFlags:[#done]',
      );
      expect(replica.repository, 'replica:date');
      expect(replica.history, 'date');
      expect(replica.flags, ['done']);
      expect(policy('mode:KalamTableMode.synced,writable:[#done]').editable, [
        'done',
      ]);
      for (final arg in [
        'history:#done',
        'history:#date,days:0',
        'instance:#bad',
        'optimisticFlags:[#date]',
        'writable:[#bad]',
      ]) {
        expect(
          () => policy('mode:KalamTableMode.replica,$arg'),
          throwsFormatException,
        );
      }
      expect(
        () => policy('mode:KalamTableMode.local, history:#date'),
        throwsFormatException,
      );
    },
  );
  test(
    'regenerates only owned files and preserves load hooks, actions and database',
    () {
      final root = Directory.systemTemp.createTempSync();
      addTearDown(() => root.deleteSync(recursive: true));
      final database = File('${root.path}/database.dart');
      final tables = Directory('${root.path}/tables');
      File source(String name) => File('${tables.path}/$name.dart');
      void generate(String code) {
        final writer = DriftWriter(
          File('${root.path}/kalam.dart'),
          '${database.path}:AppDatabase',
          tables,
        );
        final schema = DriftSchema(code, []);
        writer.table(schema, 'Notes', 'LocalNotes', 'NotesRow', false);
        writer.action(schema, 'chat.save:Notes:localThenRemote');
        writer.bootstrap();
      }

      generate(model);
      expect(
        source('notes.base').readAsStringSync(),
        contains('value.kind.wire'),
      );
      expect(
        source('chat_save_actions').readAsStringSync(),
        contains('saveLocal'),
      );
      final owned = [source('notes'), source('chat_save_actions'), database];
      for (final f in owned) {
        f.writeAsStringSync('// app customization', mode: FileMode.append);
      }
      generate(
        model.replaceFirst('final String? title;', 'final int revision;'),
      );
      for (final f in owned) {
        expect(f.readAsStringSync(), endsWith('// app customization'));
      }
      final regenerated = source('notes.base').readAsStringSync();
      expect(regenerated, contains('revision = integer()'));
      expect(regenerated, isNot(contains('title')));
      source('notes.base').writeAsStringSync('// handwritten');
      expect(() => generate(model), throwsFormatException);
    },
  );
  test('local, replica and editable APIs have disjoint capabilities', () {
    final tmp = Directory.systemTemp.createTempSync();
    addTearDown(() => tmp.deleteSync(recursive: true));
    String generate(String mode, {List<String>? editable}) {
      final out = Directory('${tmp.path}/$mode');
      DriftWriter(
        File('${tmp.path}/kalam.dart'),
        '${tmp.path}/db.dart:Db',
        out,
      ).table(
        DriftSchema(model, []),
        'Notes',
        'LocalNotes',
        'NotesRow',
        false,
        repositoryMode: mode,
        editable: editable,
      );
      return File('${out.path}/notes.repository.base.dart').readAsStringSync();
    }

    final local = generate('local');
    expect(local, contains('Future<void> put('));
    expect(local, isNot(contains('consumer(')));
    final replica = generate('replica');
    expect(replica, contains('KalamSyncMode.replicaOnly'));
    expect(replica, isNot(contains('KalamActionRecord')));
    final synced = generate('synced', editable: ['title']);
    expect(synced, contains('Value<String?> title'));
    expect(synced, isNot(contains('Value<remote.Kind> kind')));
    expect(synced, isNot(contains('> upsert(')));
    expect(synced, isNot(contains('> delete(')));
    expect(() => generate('synced', editable: ['id']), throwsFormatException);
    expect(
      () => generate('synced', editable: ['unknown']),
      throwsFormatException,
    );
    expect(
      () => generate('replica', editable: ['title']),
      throwsFormatException,
    );
    expect(() => generate('replica:missing'), throwsFormatException);
  });
  test(
    'external table stays editable and is imported by both generated bindings',
    () {
      final root = Directory.systemTemp.createTempSync();
      addTearDown(() => root.deleteSync(recursive: true));
      final output = Directory('${root.path}/_generated');
      final table = File('${root.path}/notes/table.dart');
      void generate() {
        final writer = DriftWriter(
          File('${output.path}/kalam.dart'),
          '${root.path}/database.dart:AppDatabase',
          output,
          scaffoldRepositories: false,
        );
        writer.table(
          DriftSchema(model, []),
          'Notes',
          'LocalNotes',
          'NotesRow',
          false,
          repositoryMode: 'replica',
          tableSource: table,
        );
        writer.bootstrap();
      }

      expect(generate, throwsFormatException);
      table.parent.createSync();
      const custom = 'class LocalNotes { static void load() {} }';
      table.writeAsStringSync(custom);
      generate();
      generate();
      expect(table.readAsStringSync(), custom);
      expect(File('${output.path}/notes.dart').existsSync(), false);
      for (final file in [
        'notes.repository.base.dart',
        'kalam_drift_tables.dart',
      ]) {
        expect(
          File('${output.path}/$file').readAsStringSync(),
          contains("import '../notes/table.dart';"),
        );
      }
    },
  );
}
