import 'dart:io';

import 'package:args/args.dart';
import 'package:kalam_sync_generator/src/drift_schema.dart';
import 'package:kalam_sync_generator/src/drift_writer.dart';

Future<void> main(List<String> args) async {
  final parser = ArgParser()
    ..addFlag('help', abbr: 'h', negatable: false)
    ..addMultiOption(
      'feed',
      help: 'Model for startup or Model:field for a required on-demand scope.',
    )
    ..addMultiOption(
      'schema',
      splitCommas: false,
      help:
          'SQL file or directory. Repeat for multiple sources. Omit for existing CLI models.',
    )
    ..addFlag(
      'repository-stubs',
      defaultsTo: true,
      help: 'Create an editable repository subclass when absent.',
    )
    ..addOption('namespace', defaultsTo: 'app')
    ..addOption('cli', defaultsTo: 'kalam')
    ..addOption('models', defaultsTo: 'lib/generated/kalam.dart')
    ..addOption('database', defaultsTo: 'lib/db/database.dart:AppDatabase')
    ..addOption('out', defaultsTo: 'lib/db/tables')
    ..addMultiOption(
      'table-source',
      splitCommas: false,
      help:
          'Model:path/to/table.dart uses an existing editable table outside --out.',
    )
    ..addMultiOption(
      'table',
      help: 'Model[:DriftTable:DataClass]. Defaults to all single-key models.',
    )
    ..addMultiOption(
      'key',
      splitCommas: false,
      help: 'Model:field1,field2 for composite keys.',
    )
    ..addMultiOption(
      'editable',
      splitCommas: false,
      help:
          'Model:field1,field2 restrict synced writes to updates of these fields.',
    )
    ..addMultiOption(
      'repository',
      help:
          'Model:replica|local|synced[:instanceField]. One CLI key per repository.',
    )
    ..addMultiOption(
      'drafts',
      help: 'Allow incomplete local rows for this model.',
    )
    ..addMultiOption(
      'action',
      help:
          'namespace.method:Model:localOnly|localThenRemote|remoteOnly|queued',
    );
  try {
    final options = parser.parse(args);
    if (options.flag('help')) {
      stdout.writeln(parser.usage);
      return;
    }
    if (!(options['database'] as String).contains(':')) {
      throw const FormatException(
        'Use --database path/to/database.dart:DatabaseClass',
      );
    }
    final models = File(options['models'] as String);
    final sources = options.multiOption('schema');
    if (sources.isNotEmpty)
      await generateModels(
        sources,
        models,
        options['cli'] as String,
        options['namespace'] as String,
      );
    final schema = DriftSchema(
      models.readAsStringSync(),
      options.multiOption('key'),
    );
    final writer = DriftWriter(
      models,
      options['database'] as String,
      Directory(options['out'] as String),
      scaffoldRepositories: options.flag('repository-stubs'),
    );
    final editable = <String, List<String>>{};
    for (final item in options.multiOption('editable')) {
      final parts = item.split(':');
      if (parts.length != 2 || editable.containsKey(parts.first))
        throw FormatException('Invalid --editable $item');
      editable[parts.first] = parts.last.split(',');
    }
    final repositories = <String, String>{};
    for (final declaration in options.multiOption('repository')) {
      final parts = declaration.split(':');
      if (parts.length < 2 || repositories.containsKey(parts.first))
        throw FormatException('Invalid repository $declaration');
      repositories[parts.first] = parts.skip(1).join(':');
    }
    final sourcesByModel = <String, File>{};
    for (final value in options.multiOption('table-source')) {
      final separator = value.indexOf(':');
      if (separator <= 0 ||
          !value.endsWith('.dart') ||
          sourcesByModel.containsKey(value.substring(0, separator))) {
        throw FormatException('Invalid --table-source $value');
      }
      sourcesByModel[value.substring(0, separator)] = File(
        value.substring(separator + 1),
      );
    }
    final tables = options.multiOption('table');
    for (final spec in tables.isEmpty ? schema.keys.keys : tables) {
      final parts = spec.split(':');
      if (parts.length != 1 && parts.length != 3)
        throw FormatException('Expected Model[:DriftTable:DataClass]');
      final model = parts.first;
      writer.table(
        schema,
        model,
        parts.length == 3 ? parts[1] : 'Local$model',
        parts.length == 3 ? parts[2] : '${model}Row',
        options.multiOption('drafts').contains(model),
        repositoryMode: repositories.remove(model),
        editable: editable.remove(model),
        tableSource: sourcesByModel.remove(model),
      );
    }
    if (repositories.isNotEmpty)
      throw FormatException('No selected keyed table for ${repositories.keys}');
    if (editable.isNotEmpty)
      throw FormatException('No table selected for ${editable.keys}');
    if (sourcesByModel.isNotEmpty) {
      throw FormatException('No table selected for ${sourcesByModel.keys}');
    }
    writer.writeFeeds(
      schema,
      options.multiOption('feed'),
      options['namespace'] as String,
    );
    writer.bootstrap();
    for (final spec in options.multiOption('action')) {
      writer.action(schema, spec);
    }
  } on FormatException catch (e) {
    stderr.writeln(e.message);
    exitCode = 64;
  }
}
