import 'package:analyzer/dart/ast/ast.dart';
import 'package:analyzer/dart/element/nullability_suffix.dart';
import 'package:analyzer/dart/element/type.dart';
import 'package:build/build.dart';
import 'package:kalam_sync/src/annotations/kalam_action.dart';
import 'package:source_gen/source_gen.dart';

import 'kalam_action_generator.dart';

/// Bind one repository to the active API once, including on a cold restart.
final class KalamRowActionGenerator extends Generator {
  const KalamRowActionGenerator();
  static const _annotation = TypeChecker.typeNamed(
    KalamAction,
    inPackage: 'kalam_sync',
  );
  static const _row = TypeChecker.typeNamedLiterally(
    'KalamRowAction',
    inPackage: 'kalam_sync',
  );
  static const _command = TypeChecker.typeNamedLiterally(
    'KalamRowCommand',
    inPackage: 'kalam_sync',
  );

  @override
  Future<String> generate(LibraryReader library, BuildStep buildStep) async {
    final output = StringBuffer();
    for (final type in library.classes) {
      final members = StringBuffer();
      final definitions = StringBuffer();
      final keys = <String>{};
      DartType? api;
      String? apiName;
      late final codecs = KalamActionGenerator.payloadCodecs(
        type,
        receiver: 'this.',
      );
      for (final getter in type.getters) {
        final annotation = _annotation.firstAnnotationOf(getter);
        if (annotation == null) continue;
        Never invalid(String reason) =>
            throw InvalidGenerationSourceError(reason, element: getter);
        final result = getter.returnType;
        final command = _command.isExactlyType(result);
        if (getter.isStatic ||
            result is! InterfaceType ||
            (!command && !_row.isExactlyType(result)) ||
            !getter.name!.startsWith('_') ||
            result.nullabilitySuffix == NullabilitySuffix.question ||
            result.typeArguments.any(
              (t) =>
                  t is DynamicType ||
                  t.nullabilitySuffix == NullabilitySuffix.question,
            )) {
          invalid(
            'Annotate a private, typed KalamRowCommand<Row,Payload,Api> or KalamRowAction<Row,Payload> getter.',
          );
        }
        final action = ConstantReader(annotation);
        final mode =
            KalamActionMode.values[action
                .read('mode')
                .objectValue
                .getField('index')!
                .toIntValue()!];
        final member = getter.name!.substring(1);
        final declared = action.read('name').stringValue;
        final name = declared.isEmpty ? member : declared;
        final key = name.contains('.') ? name : '${type.name}.$name';
        final version = action.read('version').intValue;
        if (mode == KalamActionMode.remoteOnly)
          invalid('Use a direct method for remoteOnly.');
        if (command && mode == KalamActionMode.localOnly)
          invalid(
            'Use KalamRowAction for localOnly. A command needs remote delivery.',
          );
        if (!keys.add(key)) invalid('Duplicate row action key "$key".');
        if (version < 1 ||
            !RegExp(r'^[a-zA-Z_][a-zA-Z0-9_.]*$').hasMatch(key) ||
            !RegExp(r'^[a-zA-Z][a-zA-Z0-9_]*$').hasMatch(member) ||
            member == 'actionDefinitions' ||
            type.getGetter(member) != null ||
            type.getMethod(member) != null) {
          invalid(
            'Invalid row action name, version or conflicting member "$member".',
          );
        }
        // Drift may generate the row during this very build. Preserve the
        // developer's type spelling, including import prefixes and aliases.
        final node = await buildStep.resolver.astNodeFor(getter.firstFragment);
        final declaredType = node is MethodDeclaration ? node.returnType : null;
        final args = declaredType is NamedType
            ? declaredType.typeArguments?.arguments
            : null;
        String argument(int i) => args?.length == result.typeArguments.length
            ? args![i].toSource()
            : result.typeArguments[i].getDisplayString();
        final row = argument(0);
        final model = result.typeArguments[1];
        final payload = argument(1);
        final custom = codecs[model];
        if (custom == null &&
            !RegExp(r'^[a-zA-Z_][a-zA-Z0-9_]*$').hasMatch(payload)) {
          invalid(
            'Provide an @KalamActionPayload() codec getter for $payload.',
          );
        }
        final codec =
            custom ??
            'KalamActionCodec(encode:_\$${payload}ToJson,decode:_\$${payload}FromJson)';
        final bind = '_bind${member[0].toUpperCase()}${member.substring(1)}';
        members.writeln('''
  static const ${member}Key='$key';
  KalamBoundAction<$row,$payload> get $member => $bind(${getter.name}${command ? '.row' : ''});
  KalamBoundAction<$row,$payload> $bind(KalamRowAction<$row,$payload> operation) =>
    operation.bind(db,${mode == KalamActionMode.localOnly ? 'null' : 'outbox'},${member}Key,
      KalamActionMode.${mode.name},$version,$codec);
''');
        if (command) {
          final client = result.typeArguments.last;
          if (api != null && api != client)
            invalid('Use one API type for all commands in a repository.');
          api = client;
          apiName = argument(2);
          definitions.writeln(
            '${getter.name}.definition(api, $bind, check: check),',
          );
        }
      }
      if (api != null) {
        members.writeln('''
  List<KalamActionDefinition<dynamic>> actionDefinitions($apiName api, {required void Function() check}) => [
    $definitions
  ];
''');
      }
      if (members.isNotEmpty) {
        output.writeln(
          'extension ${type.name}Actions on ${type.name}{$members}',
        );
      }
    }
    return output.toString();
  }
}
