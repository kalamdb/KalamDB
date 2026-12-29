part of 'drift_writer.dart';

extension RepositoryWriter on DriftWriter {
  /// Only explicitly selected repositories participate in automatic sync.
  void writeRepositoryGroup() {
    if (!scaffoldRepositories || repositories.isEmpty) return;
    final imports = StringBuffer();
    final fields = StringBuffer();
    final attach = StringBuffer();
    for (final entry in repositories.entries) {
      final file = entry.key;
      final mode = entry.value;
      final repository = '${tables[file]}Repository';
      final field = _lower(tables[file]!);
      imports.writeln("import '$file.repository.dart';");
      fields.writeln(
        "late final $field=$repository(_database${mode == 'synced' ? ',_session' : ''});",
      );
      if (mode != 'local')
        attach.writeln(
          "await $field.connect(${mode == 'replica' ? '_session' : ''});",
        );
    }
    final network = attach.isNotEmpty;
    _write('kalam_repositories.dart', '''
${network ? "import 'package:kalam_sync/kalam_sync.dart';" : ''}
import '${_import(database)}' show $db;
$imports
final class KalamRepositories {
  KalamRepositories._(this._database${network ? ', this._session' : ''});
  final $db _database;
  ${network ? 'final Kalam _session;' : ''}
  $fields
  static Future<KalamRepositories> open(${network ? 'Kalam session' : '$db database'}) async {
    ${network ? 'session.checkOpen(); final database=session.database as $db;' : ''}
    final repositories=KalamRepositories._(database${network ? ', session' : ''});
    await repositories._connect();
    return repositories;
  }
  Future<void> _connect() async {
    $attach
  }
}
''');
  }

  void repository(
    DriftSchema schema,
    String model,
    String table,
    String row,
    String policy,
    List<String>? editable,
    TablePolicy options,
  ) {
    final parts = policy.split(':');
    final mode = parts.first;
    final local = mode == 'local', synced = mode == 'synced';
    final instance = parts.length == 2 ? parts.last : null;
    final fields = schema.models[model]!;
    final keys = schema.keys[model]!;
    if (!const {'local', 'synced', 'replica'}.contains(mode) ||
        keys.length != 1 ||
        parts.length > 2 ||
        instance != null &&
            (local ||
                !fields.containsKey(instance) ||
                fields[instance]!.endsWith('?'))) {
      throw FormatException(
        'Expected keyed Model:local|replica|synced[:instanceField] for $model',
      );
    }
    final key = keys.single;
    final type = fields[key]!;
    if (type != 'String' && type != 'int')
      throw FormatException('Unsupported repository key $type');
    final keyArg = type == 'int' ? 'int.parse(key)' : 'key';
    final file = _snake(model);
    repositories[file] = mode;
    final accessor = _lower(table);
    final companion = '${table}Companion';
    final remote = 'remote.$model';
    final repo = '${table}Repository';
    final dates = fields.entries
        .where((e) => e.value.startsWith('DateTime'))
        .map((e) => "'${_snake(e.key)}'")
        .join(',');
    final version = 'version.toBigInt()';
    final allowed =
        editable ??
        fields.keys.where((f) => f != key && f != instance).toList();
    if (allowed.toSet().length != allowed.length ||
        allowed.any(
          (f) => !fields.containsKey(f) || f == key || f == instance,
        )) {
      throw FormatException('Invalid writable fields for $model');
    }
    String dartType(String field) {
      final name = fields[field]!;
      return schema.enums.contains(name.replaceAll('?', ''))
          ? 'remote.$name'
          : name;
    }

    final rowArg = allowed.contains('rowKey') ? '_key' : 'rowKey';
    final actionArg = allowed.contains('actionId')
        ? 'kalamActionId'
        : 'actionId';
    if (allowed.contains(actionArg))
      throw FormatException('Conflicting action ID in $model');
    final arguments = allowed
        .map((f) => 'Value<${dartType(f)}> $f=const Value.absent(),')
        .join();
    final values = fields.keys
        .map(
          (f) =>
              '$f:${allowed.contains(f) ? "$f.present?$f.value:" : ""}previous.$f,',
        )
        .join();
    final full = editable == null
        ? '''
  Future<KalamActionRecord> insert($remote row,{String? actionId})=>_mutate(row.$key,row,()=>_binding.insert(row,actionId:actionId));
  Future<KalamActionRecord> upsert($remote row,{String? actionId})=>_mutate(row.$key,row,()=>_binding.upsert(row,actionId:actionId));
  Future<KalamActionRecord> delete($type id,{String? actionId})=>_mutate(id,null,()=>_binding.delete(id.toString(),actionId:actionId));
  Future<KalamActionRecord> _mutate($type key,$remote? next,Future<KalamActionRecord> Function() write)=>db.transaction(() async {
    final previous=(await getById(key))?.remoteRow;
    _validate(previous,next);
    return write();
  });
'''
        : '';
    final mutations = local
        ? '''
  Future<void> put($remote value) => ${model}Base.write(db, ${model}Base.mapRemote(value));
  Future<int> delete($type id) => (db.delete(db.$accessor)..where((t)=>t.$key.equals(id))).go();
'''
        : synced
        ? '''
  final Kalam session;
  late final _binding=KalamTableBinding<$remote>(
    spec:spec, accountKey:session.outbox.accountKey,store:session.store,
    watchLocal:()=>watchRows().map((rows)=>[for(final row in rows) row.remoteRow]),
    upsertLocal:(value)=>${model}Base.write(db, ${model}Base.mapRemote(value)),
    deleteLocal:(key) async {await (db.delete(db.$accessor)..where((t)=>t.$key.equals($keyArg))).go();},
  );
  Stream<List<KalamSyncedRow<$remote>>> watchWithSyncState()=>_binding.watchWithSyncState();
  /// Override for row-specific UI policy. The server still enforces permissions.
  bool canWrite($remote? before,$remote? after)=>true;
  void _validate($remote? before,$remote? after){
    session.checkOpen();
    if(!session.outbox.registry.contains(kalamDmlActionKey)) {throw StateError('A DML transport is required');}
    if(!canWrite(before,after)){throw StateError('Write rejected by repository policy');}
  }
  $full
  Future<KalamActionRecord> update($type $rowArg,{$arguments String? $actionArg})=>db.transaction(() async {
    final current=await getById($rowArg);
    if(current==null) {throw StateError('No such row');}
    final previous=current.remoteRow;
    final next=$remote($values);
    _validate(previous,next);
    return _binding.patch(previous,next,actionId:$actionArg);
  });
'''
        : '';
    final timed = options.history;
    final drift = '\$${table}Table';
    final filter = options.dismissible
        ? '..where((t)=>t.dismissed.equals(false))'
        : '';
    final lookup = instance == null
        ? ''
        : '''
  Future<$row?> resolveInstance($type id,${fields[instance]} instance) async {
    final row=await getById(id);
    return row!=null && ${fields[instance] == 'DateTime' ? 'row.$instance.isAtSameMomentAs(instance)' : 'row.$instance==instance'} ? row:null;
  }
''';
    final range = timed == null
        ? ''
        : """
  late final DateTime recentSince=DateTime.now().toUtc().subtract(const Duration(days:${options.days}));
  KalamEventConsumer recentConsumer({void Function()? check,Future<void> Function()? changed})=>
    consumer(since:recentSince,check:check,changed:changed);

  KalamHistory<$type> history(Kalam session,{void Function()? check,KalamPosition<$type>? before}){
    final feed=consumer(check:check);
    return KalamHistory<$type>.forSession(session:session,database:db,before:before,check:check??(){},
      table:spec.tableId,time:'${_snake(timed)}',key:spec.keyColumn,since:recentSince,
      keyOf:(value)=>${type == 'String' ? 'value as String' : 'int.parse(value.toString())'},
      apply:(event)async{await feed.apply!(event);},
      reconcile:(before,last,keys)async{
        // The server page owns only the interval it actually returned.
        final q=db.delete(table)..where((t)=>t.kalamTime.isSmallerThanValue(recentSince.microsecondsSinceEpoch));
        if(before!=null){ q.where((t)=>t.kalamTime.isSmallerThanValue(before.\$1)|
          (t.kalamTime.equals(before.\$1)&t.$key.isSmallerThanValue(before.\$2)));}
        if(last!=null){ q.where((t)=>t.kalamTime.isBiggerThanValue(last.\$1)|
          (t.kalamTime.equals(last.\$1)&t.$key.isBiggerOrEqualValue(last.\$2)));}
        if(keys.isNotEmpty)q.where((t)=>t.$key.isNotIn(keys));
        await q.go();
      });
  }
""";
    final timeline = timed == null
        ? ''
        : '''
  KalamTimeline<$drift,$row,$type> timeline({Expression<bool> Function($drift)? where})=>KalamTimeline(
    ()=>query(where:where),time:(t)=>t.kalamTime,id:(t)=>t.$key,keyOf:(row)=>(row.kalamTime,row.$key));
''';
    final visible = options.dismissible
        ? '''
  Future<void> dismiss($row row)async{
    await (db.update(db.$accessor)..where((t)=>t.$key.equals(row.$key) & t.kalamVersion.equals(row.kalamVersion!)))
      .write(const $companion(dismissed:Value(true)));
  }
'''
        : '';
    final flags = options.flags.map((name) {
      final suffix = name[0].toUpperCase() + name.substring(1);
      return '''
  KalamRowAction<$row,P> set$suffix<P extends Object>({
    required Future<$row?> Function(P) resolve, bool Function($row)? remoteWhen,
  })=>action(resolve:resolve,
    when:(row)=>!row.$name${options.dismissible ? ' && !row.dismissed' : ''},
    remoteWhen:remoteWhen,confirmed:(row)=>row.confirmed$suffix,
    local:(row)=>setLocal$suffix(row,true),undo:(row)=>setLocal$suffix(row,false));
  Future<void> setLocal$suffix($row row,bool value)async{
    await (db.update(db.$accessor)..where((t)=>t.$key.equals(row.$key) & t.kalamVersion.equals(row.kalamVersion!)))
      .write($companion(local$suffix:Value(value)));
  }
''';
    }).join();
    final immutable = [
      ...fields.keys.map(_snake),
      'kalam_version',
      'kalam_present',
      if (timed != null) 'kalam_time',
      if (options.dismissible) 'dismissed',
      for (final flag in options.flags) ...[
        'confirmed_${_snake(flag)}',
        'local_${_snake(flag)}',
      ],
    ].map((name) => "'$name'").join(',');
    final load = options.hasLoad
        ? '''
    await $table.load(db,row,version);
    await (db.update(db.$accessor)..where((t)=>t.$key.equals(row.$key))).write(
      $companion(kalamPresent:const Value(true),kalamVersion:Value($version)));
'''
        : '''
    final fields=${model}Base.mapRemote(row).copyWith(kalamPresent:const Value(true),kalamVersion:Value($version));
    ${options.transform == null ? 'await ${model}Base.write(db,fields);' : """
    final local=$table.${options.transform}(row).toColumns(false);
    if(local.keys.any(const <String>{$immutable}.contains)){throw StateError('A receive hook can only supply local fields');}
    final insert=RawValuesInsertable<$row>({...fields.toColumns(false),...local});
    await db.into(db.$accessor).insert(insert,onConflict:DoUpdate((_)=>insert));
    """}
''';
    final feed = local
        ? ''
        : '''
  static final spec=remote.KalamTables.${_lower(model)}.copyWith(mode:KalamSyncMode.${synced ? "bidirectional" : "replicaOnly"});
  KalamTableEvents<$remote> events(Kalam session){
    if(!identical(db,session.store.database)){throw ArgumentError('Use the session database');}
    return KalamTableEvents(session,spec);
  }
  Future<List<$row>> changedSince(VersionId after,{int limit=100}) {
    if(limit<1)throw ArgumentError.value(limit,'limit');
    return (query(where:(t)=>t.kalamVersion.isBiggerThanValue(after.toBigInt()))
      ..orderBy([(t)=>OrderingTerm.asc(t.kalamVersion)])..limit(limit)).get();
  }
  Future<void> insertRemote($remote row,VersionId version) => db.transaction(()=>_apply(row,version));
  Future<void> _apply($remote row,VersionId version) async {
    final previous=await getById(row.$key);
    if(previous!=null && previous.kalamVersion!=null && previous.kalamVersion! >= $version) {
      if(!previous.kalamPresent) {
        await (db.update(db.$accessor)..where((t)=>t.$key.equals(row.$key))).write(const $companion(kalamPresent:Value(true)));
      }
      return;
    }
    ${instance == null ? '' : '''
    if(previous!=null && ${fields[instance] == 'DateTime' ? '!previous.$instance.isAtSameMomentAs(row.$instance)' : 'previous.$instance != row.$instance'}) {
      await (db.delete(db.$accessor)..where((t)=>t.$key.equals(row.$key))).go();
    }'''}
    $load
    ${synced ? '''await session.store.markRowSynced(accountKey:session.outbox.accountKey,tableId:spec.tableId,rowKey:spec.keyOf(row),seq:version);''' : ''}
  }

  KalamEventConsumer consumer({${timed == null ? '' : 'DateTime? since,'}void Function()? check, Future<void> Function()? changed})=>kalamDriftFeed<$remote>(
    spec:spec,check:check,changed:changed,dates:const [$dates],
    ${timed == null ? '' : """sql:since==null?null:'\${spec.liveSql} WHERE "${_snake(timed)}" >= \\\$1',params:since==null?null:[since.toUtc().toIso8601String()],"""}
    lookup:(key) async => (await getById($keyArg))?.remoteRow,
    put:_apply,
    remove:(key,version) async {
      await (db.delete(db.$accessor)..where((t)=>t.$key.equals($keyArg) &
        (t.kalamVersion.isNull() | t.kalamVersion.isSmallerThanValue($version)))).go();
      ${synced ? '''await session.store.removeRowState(accountKey:session.outbox.accountKey,tableId:spec.tableId,rowKey:key,seq:version);''' : ''}
    },
    begin:() async {
      final reset=db.update(db.$accessor);
      ${timed == null ? '' : 'if(since!=null){reset.where((t)=>t.kalamTime.isBiggerOrEqualValue(since.microsecondsSinceEpoch));}'}
      await reset.write(const $companion(kalamPresent:Value(false)));
      ${synced ? '''await session.store.clearSyncedStates(accountKey:session.outbox.accountKey,tableId:spec.tableId);''' : ''}
    },
    finish:() async {
      await (db.delete(db.$accessor)..where((t)=>t.kalamPresent.equals(false))).go();
    },
  );
  Future<void> connect(${synced ? '' : 'Kalam session'}) async {
    if(!identical(db,session.store.database)) {throw ArgumentError('Use the session database');}
    await session.sync.keepSynced(${timed == null ? 'consumer' : 'recentConsumer'}());
    ${synced ? '' : '_connectedOutbox = session.outbox;'}
  }
''';

    _write('$file.repository.base.dart', '''
import 'package:drift/drift.dart';
${synced && fields.values.any((t) => t.startsWith('Uint8List')) ? "import 'dart:typed_data';" : ""}
${local ? '' : "import 'package:kalam_sync/kalam_sync.dart';"}
import '${_import(models)}' as remote;
import '${_import(database)}' show $db,$row,$drift${local ? '' : ', $companion'};
${options.hasLoad || options.transform != null ? "import '${_tableImports[file]}';" : ''}
import '$file.base.dart';

abstract class ${repo}Base {
  ${repo}Base(this.db${synced
        ? ',this.session'
        : local
        ? ''
        : ',{KalamActionRunner? Function()? outbox}'}) ${synced
        ? """{if(!identical(db,session.store.database)) {throw ArgumentError('Use the session database');}}"""
        : local
        ? ';'
        : ': _outbox=outbox;'}
  final $db db;
  ${synced
        ? 'KalamActionRunner Function() get outbox => () => session.outbox;'
        : local
        ? ''
        : '''
  final KalamActionRunner? Function()? _outbox;
  KalamActionRunner? _connectedOutbox;
  KalamActionRunner? Function() get outbox => _outbox ?? () => _connectedOutbox;
'''}
  Future<$row?> getById($type id)=>(db.select(db.$accessor)..where((t)=>t.$key.equals(id))).getSingleOrNull();
  Stream<$row?> watchById($type id)=>(db.select(db.$accessor)..where((t)=>t.$key.equals(id))).watchSingleOrNull();
  $drift get table=>db.$accessor;
  SimpleSelectStatement<$drift,$row> query({Expression<bool> Function($drift)? where}){
    final q=db.select(table)$filter;
    if(where!=null)q.where(where);
    return q;
  }
  Selectable<int> count({Expression<bool> Function($drift)? where}){
    final total=table.$key.count();
    final q=db.selectOnly(table)..addColumns([total]);
    ${options.dismissible ? 'q.where(table.dismissed.equals(false));' : ''}
    if(where!=null)q.where(where(table));
    return q.map((r)=>r.read(total)!);
  }
  Stream<List<$row>> watchRows()=>query().watch();
  $range
  $timeline
  ${local ? '' : '''
  KalamRowAction<$row,P> action<P extends Object>({
    required Future<$row?> Function(P) resolve,
    Future<void> Function($row)? local,
    Future<void> Function($row)? undo,
    bool Function($row)? when,
    bool Function($row)? remoteWhen,
    bool Function($row)? confirmed,
  }) => KalamRowAction(resolve:resolve,keyOf:(row)=> '${_snake(model)}:\${row.$key}',
    local:local,undo:undo,when:when,remoteWhen:remoteWhen,confirmed:confirmed);
  '''}
  $flags
  $visible
  $lookup
  $feed
  $mutations
}
''');
    if (!scaffoldRepositories) return;
    _write('$file.repository.dart', '''
import '$file.repository.base.dart';

class $repo extends ${repo}Base{
  $repo(super.db${synced
        ? ',super.session'
        : local
        ? ''
        : ',{super.outbox}'});
}
''', editable: true);
  }
}
