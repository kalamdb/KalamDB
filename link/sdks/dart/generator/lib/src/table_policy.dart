import 'dart:io';
import 'package:analyzer/dart/analysis/utilities.dart';
import 'package:analyzer/dart/ast/ast.dart';

/// Read literal policy declarations before the Drift classes exist.
/// Unsupported input is an error, especially for write restrictions.
class TablePolicy {
  final projected = <String, String>{}, converters = <String, String>{};
  final defaults = <String>{};
  String? repository, history, transform;
  List<String>? editable;
  List<String> flags = [];
  int days = 7;
  bool dismissible = false;
  bool hasLoad = false;

  TablePolicy(File source, String table, Map<String, String> fields) {
    if (!source.existsSync()) return;
    final classes = parseString(
      content: source.readAsStringSync(),
    ).unit.declarations.whereType<ClassDeclaration>();
    final node = classes
        .where((c) => c.namePart.typeName.lexeme == table)
        .firstOrNull;
    if (node == null) return;
    for (final method in node.body.members.whereType<MethodDeclaration>()) {
      if (method.name.lexeme == 'load' && method.isStatic) hasLoad = true;
      if (method.metadata.any((m) => m.name.toSource() == 'KalamOnReceive')) {
        if (transform != null || !method.isStatic)
          throw const FormatException('Use one static @KalamOnReceive method');
        transform = method.name.lexeme;
      }
    }
    final annotations = node.metadata.where(
      (a) => a.name.toSource() == 'KalamTable',
    );
    final projection = node.metadata.where(
      (a) => a.name.toSource() == 'KalamDriftProjection',
    );
    if (projection.isNotEmpty) {
      if (annotations.isNotEmpty)
        throw const FormatException('Choose one table policy');

      if (projection.length != 1 ||
          projection.single.arguments == null ||
          transform != null) {
        throw const FormatException(
          'Expected one projected table without remote transforms',
        );
      }
      final names = <String>{};
      String field(Expression value) {
        if (value is! SymbolLiteral ||
            !fields.containsKey(value.toSource().substring(1))) {
          throw FormatException('Unknown projection column: $value');
        }
        return value.toSource().substring(1);
      }

      for (final arg in projection.single.arguments!.arguments) {
        if (arg is! NamedArgument || !names.add(arg.name.lexeme)) {
          throw FormatException(
            'Expected a single named projection argument: $arg',
          );
        }
        final name = arg.name.lexeme;
        final value = arg.argumentExpression;
        if (name == 'defaults' && value is ListLiteral) {
          for (final item in value.elements) {
            if (item is! SymbolLiteral || !defaults.add(field(item))) {
              throw FormatException('Invalid projection default: $item');
            }
          }
          continue;
        }
        if (value is! SetOrMapLiteral ||
            !{'fields', 'converters'}.contains(name)) {
          throw FormatException('Expected a literal map: $arg');
        }
        for (final entry in value.elements) {
          if (entry is! MapLiteralEntry)
            throw FormatException('Invalid projection: $entry');
          final key = field(entry.key);
          final target = entry.value.toSource();
          if (name == 'fields' &&
              RegExp(r'^#[a-zA-Z_]\w*$').hasMatch(target) &&
              !projected.containsKey(key)) {
            projected[key] = target.substring(1);
          } else if (name == 'converters' &&
              RegExp(r'^\w+\(\)$').hasMatch(target) &&
              !converters.containsKey(key)) {
            converters[key] = target;
          } else {
            throw FormatException('Invalid projection: $entry');
          }
        }
      }
      if (projected.isEmpty ||
          projected.values.toSet().length != projected.length ||
          !projected.keys.toSet().containsAll([
            ...defaults,
            ...converters.keys,
          ]))
        throw const FormatException('Invalid projected fields');
      return;
    }
    if (annotations.isEmpty) return;
    final args = <String, String>{};
    for (final arg in annotations.single.arguments!.arguments) {
      final pair = arg.toSource().split(':');
      if (pair.length != 2 || args.containsKey(pair.first.trim()))
        throw FormatException('Invalid KalamTable argument: $arg');
      args[pair.first.trim()] = pair.last.trim();
    }
    String field(String s) {
      if (!s.startsWith('#') || !fields.containsKey(s.substring(1)))
        throw FormatException('Expected a schema field, found $s');
      return s.substring(1);
    }

    List<String> list(String key) {
      final value = args.remove(key)!;
      if (!value.startsWith('[') || !value.endsWith(']'))
        throw FormatException('Use a literal symbol list for $key');
      final names = value
          .substring(1, value.length - 1)
          .split(',')
          .map((s) => s.trim())
          .where((s) => s.isNotEmpty)
          .map(field)
          .toList();
      if (names.isEmpty || names.toSet().length != names.length)
        throw FormatException('Expected distinct fields in $key');
      return names;
    }

    final mode = args.remove('mode');
    if (mode == null || !mode.startsWith('KalamTableMode.'))
      throw const FormatException('Specify KalamTableMode');
    repository = mode.split('.').last;
    if (args.containsKey('instance'))
      repository = '$repository:${field(args.remove("instance")!)}';
    if (args.containsKey('writable')) editable = list('writable');
    if (args.containsKey('history')) {
      history = field(args.remove('history')!);
      days = int.parse(args.remove('days') ?? '7');
      if (fields[history] != 'DateTime' || days < 1 || days > 36500)
        throw const FormatException(
          'History needs a non-null DateTime and positive days',
        );
    }
    if (args.containsKey('optimisticFlags')) {
      flags = list('optimisticFlags');
      if (flags.any((name) => fields[name] != 'bool'))
        throw const FormatException('Use non-null boolean flags');
    }
    dismissible = bool.parse(args.remove('dismissible') ?? 'false');
    if (args.isNotEmpty ||
        (history != null || flags.isNotEmpty || dismissible) &&
            mode != 'KalamTableMode.replica') {
      throw FormatException(
        'Invalid or incompatible replica options for $table: ${args.keys}',
      );
    }
    if (hasLoad)
      throw const FormatException(
        'Use @KalamOnReceive instead of load with @KalamTable',
      );
  }
}
