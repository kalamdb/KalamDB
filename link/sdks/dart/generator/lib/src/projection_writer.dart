part of 'drift_writer.dart';

extension ProjectionWriter on DriftWriter {
  void writeFeeds(DriftSchema schema, List<String> feeds, String namespace) {
    if (feeds.isEmpty) return;
    final output = StringBuffer();
    final seen = <String>{};
    for (final feed in feeds) {
      final parts = feed.split(':');
      final model = _identifier(parts.first);
      final fields = schema.models[model];
      final keys = schema.keys[model];
      if (fields == null ||
          keys == null ||
          keys.isEmpty ||
          keys.any((k) => !fields.containsKey(k)) ||
          !seen.add(model) ||
          parts.length > 2)
        throw FormatException('Invalid keyed feed $feed');
      final member = _lower(model);
      final scope = parts.length == 2 ? parts.last : null;
      final type = fields[scope];
      if (scope != null && type != 'String' && type != 'int')
        throw FormatException('Expected a required String or int scope: $feed');
      final dates = [
        for (final entry in fields.entries)
          if (entry.value.startsWith('DateTime')) _snake(entry.key),
      ];
      final table = _snake(model);
      final spec = 'remote.KalamTables.$member';
      final composite = keys.length > 1;
      if (composite) _identifier(namespace);
      final id = composite ? "'$namespace.$table'" : '$spec.subscriptionId';
      final sql = composite
          ? "'SELECT * FROM \"$namespace\".\"$table\"'"
          : '$spec.liveSql';
      final codec =
          "KalamSource<remote.$model>(id:$id,sql:$sql,keys:const ${_quoted(keys.map(_snake))},dates:const ${_quoted(dates)},decode:remote.$model.fromJson)";
      output.writeln(
        scope == null
            ? 'static final $member=KalamStartupFeed($codec);'
            : "static final $member=KalamScopedFeed<remote.$model,$type>($codec,'${_snake(scope)}');",
      );
    }
    _write('kalam_feeds.dart', '''
import 'package:kalam_sync/kalam_sync.dart';
import '${_import(models)}' as remote;
abstract final class KalamFeeds {
  $output
}
''');
  }

  String _quoted(Iterable<String> names) =>
      "[${names.map((n) => "'$n'").join(',')}]";

  void projection(
    DriftSchema schema,
    String model,
    String table,
    String row,
    TablePolicy policy,
  ) {
    final file = _snake(model);
    final fields = schema.models[model]!;
    final keys = schema.keys[model]!;
    if (!policy.projected.keys.toSet().containsAll(keys))
      throw FormatException('Include the primary key for $model');
    final columns = StringBuffer();
    for (final entry in policy.projected.entries) {
      final type = fields[entry.key]!;
      final kind = switch (type.replaceAll('?', '')) {
        'String' => 'text',
        'DateTime' => 'dateTime',
        'int' => 'integer',
        'double' => 'real',
        'bool' => 'boolean',
        _ => throw FormatException('Unsupported projection type $type'),
      };
      final converter = policy.converters[entry.key];
      final fallback = policy.defaults.contains(entry.key);
      if (fallback && (kind != 'dateTime' || type.endsWith('?')))
        throw const FormatException(
          'Only required timestamps can default to now',
        );
      columns.writeln(
        "late final ${entry.value}=$kind()${converter == null ? '' : '.map(const $converter)'}${type.endsWith('?') ? '.nullable()' : ''}${fallback ? '.withDefault(currentDateAndTime)' : ''}();",
      );
    }
    _write('$file.base.dart', '''
import 'package:drift/drift.dart';
${policy.converters.isEmpty ? '' : "import '${_tableImports[file]}' show ${policy.converters.values.map((s) => s.split('(').first).toSet().join(',')};"}
abstract class ${model}Base extends Table{
 $columns
 @override
 Set<Column> get primaryKey=>{${keys.map((k) => policy.projected[k]!).join(',')}};
}
''');
    final drift = '\$${table}Table';
    final accessor = _lower(table);
    _write('$file.repository.base.dart', '''
import 'package:drift/drift.dart';
import '${_import(database)}' show $db,$row,$drift;
abstract class ${table}RepositoryBase{
  ${table}RepositoryBase(this.db);
  final $db db;
  $drift get table=>db.$accessor;
  SimpleSelectStatement<$drift,$row> query()=>db.select(table);
}
''');
  }
}
