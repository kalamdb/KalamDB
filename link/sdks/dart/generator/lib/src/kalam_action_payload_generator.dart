import 'package:analyzer/dart/element/element.dart';
import 'package:analyzer/dart/element/type.dart';
import 'package:build/build.dart';
import 'package:kalam_sync/src/annotations/kalam_action_payload.dart';
import 'package:source_gen/source_gen.dart';

final class KalamActionPayloadGenerator
    extends GeneratorForAnnotation<KalamActionPayload> {
  const KalamActionPayloadGenerator();

  @override
  String generateForAnnotatedElement(
    Element element,
    ConstantReader annotation,
    BuildStep buildStep,
  ) {
    if (element is! ClassElement) {
      throw InvalidGenerationSourceError(
        '@KalamActionPayload can only annotate a class.',
        element: element,
      );
    }
    final fields = element.fields
        .where((field) => !field.isStatic && field.isOriginDeclaration)
        .toList();
    final constructor = element.unnamedConstructor;
    if (constructor == null ||
        constructor.formalParameters.any((parameter) => !parameter.isNamed)) {
      throw InvalidGenerationSourceError(
        '${element.name} needs an unnamed constructor with named parameters.',
        element: element,
      );
    }
    final name = element.name!;
    final fromFields = fields
        .map(
          (field) =>
              '${field.name}: ${_decode(field.type, "json['${field.name}']", element)},',
        )
        .join('\n');
    final toFields = fields
        .map(
          (field) =>
              "'${field.name}': ${_encode(field.type, 'value.${field.name}')},",
        )
        .join('\n');
    return '''
$name _\$${name}FromJson(Map<String, Object?> json) => $name(
$fromFields
);

Map<String, Object?> _\$${name}ToJson($name value) => {
$toFields
};
'''
        .trim();
  }

  String _decode(DartType type, String source, Element element) {
    final display = type.getDisplayString();
    final nullable = display.endsWith('?');
    final base = nullable ? display.substring(0, display.length - 1) : display;
    late String expression;
    if (base == 'String' || base == 'bool') {
      expression = '$source as $base';
    } else if (base == 'int') {
      expression = '($source as num).toInt()';
    } else if (base == 'double') {
      expression = '($source as num).toDouble()';
    } else if (base == 'DateTime') {
      expression = 'DateTime.parse($source as String)';
    } else if (base == 'List<String>') {
      expression = '($source as List).cast<String>()';
    } else if (base == 'Map<String, Object?>') {
      expression = 'Map<String, Object?>.from($source as Map)';
    } else if (_stringId(type)) {
      expression = '$base.fromJson($source as String)';
    } else if (_jsonModel(type)) {
      expression = '$base.fromJson(Map<String, dynamic>.from($source as Map))';
    } else {
      throw InvalidGenerationSourceError(
        'Unsupported durable payload field type "$display". Use a model with toJson/fromJson or a module codec getter.',
        element: element,
      );
    }
    return nullable ? '$source == null ? null : $expression' : expression;
  }

  // Use a public JSON contract for nested models. Never reflect over the
  // implementation fields of an imported or generated model.
  bool _stringId(DartType type) {
    if (type is! InterfaceType) return false;
    final from = type.element.getNamedConstructor('fromJson');
    if (from == null ||
        from.formalParameters.length != 1 ||
        !from.formalParameters.single.isPositional ||
        !from.formalParameters.single.type.isDartCoreString) {
      return false;
    }
    return [type, ...type.element.allSupertypes].any((parent) {
      final to = parent.element.getMethod('toJson');
      return to != null &&
          !to.isStatic &&
          to.formalParameters.isEmpty &&
          to.returnType.isDartCoreString;
    });
  }

  bool _jsonModel(DartType type) {
    if (type is! InterfaceType) return false;
    final from = type.element.getNamedConstructor('fromJson');
    final to = type.element.getMethod('toJson');
    return from != null &&
        from.formalParameters.length == 1 &&
        from.formalParameters.single.isPositional &&
        from.formalParameters.single.type.isDartCoreMap &&
        to != null &&
        !to.isStatic &&
        to.formalParameters.isEmpty &&
        to.returnType.isDartCoreMap;
  }

  String _encode(DartType type, String source) {
    final display = type.getDisplayString();
    if (display == 'DateTime') return '$source.toUtc().toIso8601String()';
    if (display == 'DateTime?') return '$source?.toUtc().toIso8601String()';
    if (_jsonModel(type) || _stringId(type)) {
      return display.endsWith('?') ? '$source?.toJson()' : '$source.toJson()';
    }
    return source;
  }
}
