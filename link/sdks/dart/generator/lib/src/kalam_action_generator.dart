import 'dart:convert';

import 'package:analyzer/dart/element/element.dart';
import 'package:analyzer/dart/element/nullability_suffix.dart';
import 'package:analyzer/dart/element/type.dart';
import 'package:build/build.dart';
import 'package:kalam_sync/src/annotations/kalam_action.dart';
import 'package:kalam_sync/src/annotations/kalam_action_module.dart';
import 'package:kalam_sync/src/annotations/kalam_action_payload.dart';
import 'package:source_gen/source_gen.dart';

final class KalamActionGenerator extends Generator {
  const KalamActionGenerator();

  static final _actionChecker = TypeChecker.typeNamed(
    KalamAction,
    inPackage: 'kalam_sync',
  );

  String _literal(String value) => jsonEncode(value).replaceAll(r'$', r'\$');

  static const _contextChecker = TypeChecker.typeNamedLiterally(
    'KalamActionContext',
    inPackage: 'kalam_sync',
  );

  static const _payloadChecker = TypeChecker.typeNamed(
    KalamActionPayload,
    inPackage: 'kalam_sync',
  );
  static const _codecChecker = TypeChecker.typeNamedLiterally(
    'KalamActionCodec',
    inPackage: 'kalam_sync',
  );

  // A module can supply a serializer for an imported model without modifying
  // generated client sources or persisting the HTTP client itself.
  static Map<DartType, String> payloadCodecs(
    ClassElement module, {
    String receiver = "module.",
  }) {
    final codecs = <DartType, String>{};
    for (final getter in module.getters) {
      if (!_payloadChecker.hasAnnotationOfExact(getter)) continue;
      final type = getter.returnType;
      if (getter.isStatic ||
          type is! InterfaceType ||
          !_codecChecker.isExactlyType(type) ||
          type.typeArguments.length != 1 ||
          type.nullabilitySuffix == NullabilitySuffix.question ||
          type.typeArguments.single is DynamicType) {
        throw InvalidGenerationSourceError(
          '@KalamActionPayload() needs an instance getter returning KalamActionCodec<Model>.',
          element: getter,
        );
      }
      final model = type.typeArguments.single;
      if (codecs.containsKey(model)) {
        throw InvalidGenerationSourceError(
          'Duplicate payload codec for ${model.getDisplayString()}.',
          element: getter,
        );
      }
      codecs[model] = '$receiver${getter.name}';
    }
    return codecs;
  }

  static const _moduleChecker = TypeChecker.typeNamed(
    KalamActionModule,
    inPackage: 'kalam_sync',
  );
  @override
  String generate(LibraryReader library, BuildStep buildStep) {
    final code = StringBuffer();
    for (final element in library.classes) {
      final annotation = _moduleChecker.firstAnnotationOf(element);
      if (annotation == null &&
          !element.methods.any((m) => _actionChecker.hasAnnotationOfExact(m)))
        continue;
      final namespace = annotation == null
          ? element.name!
          : ConstantReader(annotation).read('namespace').stringValue;
      code.writeln(_generate(element, namespace));
    }
    return code.toString();
  }

  String _generate(ClassElement element, String namespace) {
    final codecs = payloadCodecs(element);
    final methods = <_ActionMethod>[];
    final direct = <String>[];
    var hasLocal = false;
    final keys = <String>{};
    final names = <String>{};
    for (final method in element.methods) {
      final value = _actionChecker.firstAnnotationOf(method);
      if (value == null) continue;
      final action = ConstantReader(value);
      final declared = action.read('name').stringValue;
      final name = declared.isEmpty ? method.name! : declared;
      final version = action.read('version').intValue;
      final independent = action.peek('independent')?.boolValue ?? false;
      final key = '$namespace.$name';
      if (version < 1 || namespace.isEmpty || name.isEmpty) {
        throw InvalidGenerationSourceError(
          'An action needs a positive version and a nonempty key.',
          element: method,
        );
      }
      if (!keys.add(key)) {
        throw InvalidGenerationSourceError(
          'Duplicate action key "$key".',
          element: method,
        );
      }
      // Dotted wire names can preserve a previous namespace on migration.
      final member = name.contains('.') ? method.name! : name;
      if (const {
            'allKeys',
            'consumerId',
            'rowKey',
            'version',
            'forDatabase',
            '_context',
            '_runner',
          }.contains(member) ||
          !names.add(member) ||
          !RegExp(r'^[a-zA-Z_][a-zA-Z0-9_]*$').hasMatch(member)) {
        throw InvalidGenerationSourceError(
          'Invalid or duplicate queue method "$member".',
          element: method,
        );
      }
      final parameters = method.formalParameters;
      final index =
          value.getField('mode')?.getField('index')?.toIntValue() ?? 0;
      final mode = KalamActionMode.values[index];
      final immediate =
          mode == KalamActionMode.remoteOnly ||
          mode == KalamActionMode.localOnly;
      if (method.isStatic ||
          !method.returnType.isDartAsyncFuture ||
          parameters.any((parameter) => !parameter.isRequiredPositional)) {
        throw InvalidGenerationSourceError(
          'Use an instance method returning Future with required positional arguments.',
          element: method,
        );
      }
      if (immediate) {
        final params = parameters
            .map((p) => '${p.type.getDisplayString()} ${p.name}')
            .join(', ');
        final args = parameters.map((p) => p.name).join(', ');
        final call = '_module.${method.name}($args)';
        final local = mode == KalamActionMode.localOnly;
        hasLocal = hasLocal || local;
        final body = local ? '_runner.runLocal(() => $call)' : call;
        direct.add(
          '${method.returnType.getDisplayString()} $member($params) => $body;',
        );
        continue;
      }
      if (method.isStatic ||
          parameters.isEmpty ||
          parameters.length > 2 ||
          parameters.any((parameter) => !parameter.isRequiredPositional) ||
          !_contextChecker.isExactlyType(parameters.first.type)) {
        throw InvalidGenerationSourceError(
          '${method.name} must accept KalamActionContext and at most one payload.',
          element: method,
        );
      }
      String? apply;
      if (mode == KalamActionMode.localThenRemote) {
        final local = element.getMethod('${method.name}Local');
        if (local == null ||
            local.isStatic ||
            local.returnType.getDisplayString() != 'Future<void>' ||
            local.formalParameters.length != parameters.length - 1 ||
            local.formalParameters.any(
              (p) => !p.isRequiredPositional || p.type != parameters.last.type,
            )) {
          throw InvalidGenerationSourceError(
            'Define Future<void> ${method.name}Local with the matching payload.',
            element: method,
          );
        }
        apply = parameters.length == 1
            ? '(_) => module.${local.name}()'
            : 'module.${local.name}';
      }
      if (parameters.length == 1) {
        methods.add(
          _ActionMethod(
            method.name!,
            member,
            key,
            version,
            independent,
            null,
            'KalamActionCodec<Object?>(encode: (_) => const {}, decode: (_) => null)',
            apply,
          ),
        );
        continue;
      }
      final payload = parameters[1].type;
      final payloadType = payload.getDisplayString();
      final codec = codecs[payload];
      if (codec == null &&
          !RegExp(r'^[a-zA-Z_$][a-zA-Z0-9_$]*$').hasMatch(payloadType)) {
        throw InvalidGenerationSourceError(
          'Provide an @KalamActionPayload() codec getter for $payloadType.',
          element: method,
        );
      }
      methods.add(
        _ActionMethod(
          method.name!,
          member,
          key,
          version,
          independent,
          payloadType,
          codec ??
              'KalamActionCodec(encode: _\$${payloadType}ToJson, decode: _\$${payloadType}FromJson,)',
          apply,
        ),
      );
    }

    final moduleName = element.name!;
    final definitionsName =
        '${moduleName[0].toLowerCase()}${moduleName.substring(1)}Definitions';
    final definitions = methods
        .map(
          (method) =>
              '''
KalamActionDefinition<${method.payloadType ?? 'Object?'}>(
  key: ${moduleName}Keys.${method.actionName},
  version: ${method.version},
  ${method.independent ? 'independent: true,' : ''}codec: ${method.codec},
  ${method.apply == null ? '' : 'applyLocal: ${method.apply},'}
  execute: ${method.payloadType == null ? '(context, _) => module.' + method.methodName + '(context)' : 'module.' + method.methodName},
),''',
        )
        .join('\n');
    final queueMethods = methods
        .map(
          (method) =>
              '''
Future<KalamActionRecord> ${method.actionName}(
  ${method.parameter}{
  String? actionId,
  String? orderingKey,
  ${method.apply == null && method.payloadType != null ? 'KalamCoalescing<${method.payloadType}>? coalescing,' : ''}
  DateTime? notBefore,
  ${method.apply == null ? 'KalamOptimisticMutation? optimistic, Future<void> Function()? applyOptimistic,' : ''}
}) => _runner.enqueue(
  actionKey: ${moduleName}Keys.${method.actionName},
  actionId: actionId ?? Kalam.id(),
  payload: ${method.argument},
  orderingKey: orderingKey,
  ${method.apply == null && method.payloadType != null ? 'coalescing: coalescing,' : ''}
  notBefore: notBefore,
  ${method.apply == null ? 'optimistic: optimistic, applyOptimistic: applyOptimistic,' : ''}
);''',
        )
        .join('\n\n');

    final actionKeys = methods
        .map(
          (method) =>
              'static const ${method.actionName} = ${_literal(method.key)};',
        )
        .join('\n');
    final eventMethods = methods
        .map(
          (method) =>
              '''
Future<KalamActionRecord> ${method.actionName}(
  ${method.parameter}{String? orderingKey, DateTime? notBefore}
) => _context.enqueueForEvent(
  actionKey: ${moduleName}Keys.${method.actionName},
  consumerId: consumerId,
  rowKey: rowKey,
  version: version,
  payload: ${method.argument},
  orderingKey: orderingKey,
  notBefore: notBefore,
);''',
        )
        .join('\n\n');

    final bound = direct.isNotEmpty;
    final runner = hasLocal || methods.isNotEmpty;
    final args = [
      if (runner) 'this._runner',
      if (bound) 'this._module',
    ].join(', ');
    final eventClass = methods.isEmpty
        ? ''
        : '''
final class ${moduleName}Events {
  const ${moduleName}Events(this._context, {
    required this.consumerId, required this.rowKey, required this.version,
  });

  final KalamConsumeContext _context;
  final String consumerId;
  final String rowKey;
  final VersionId version;

$eventMethods
}

''';
    return '''
List<KalamActionDefinition<dynamic>> $definitionsName($moduleName module) => [
$definitions
];

abstract final class ${moduleName}Keys {
$actionKeys
  static const allKeys = <String>[${methods.map((m) => m.actionName).join(', ')}];
}

$eventClass

final class ${moduleName}Queue {
  const ${moduleName}Queue($args);
  ${runner ? '${moduleName}Queue.forDatabase(Kalam db${bound ? ", $moduleName module" : ""}) : this(db.outbox${bound ? ", module" : ""});' : ''}
  ${runner ? 'final KalamActionRunner _runner;' : ''}
  ${bound ? 'final $moduleName _module;' : ''}

  ${direct.join('\n')}
$queueMethods
}
'''
        .trim();
  }
}

final class _ActionMethod {
  const _ActionMethod(
    this.methodName,
    this.actionName,
    this.key,
    this.version,
    this.independent,
    this.payloadType,
    this.codec,
    this.apply,
  );

  final String methodName;
  final String actionName;
  final String key;
  final int version;
  final bool independent;
  final String? payloadType;
  String get parameter => payloadType == null ? '' : '$payloadType payload, ';
  String get argument => payloadType == null ? 'null' : 'payload';
  final String codec;
  final String? apply;
}
