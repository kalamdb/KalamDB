import 'package:analyzer/dart/element/element.dart';
import 'package:build/build.dart';
import 'package:source_gen/source_gen.dart';

import 'kalam_action_payload_generator.dart';

/// Match by name so applications on earlier sync runtimes can still generate
/// actions without importing the optional local-table annotation.
final class KalamLocalTableGenerator extends GeneratorForAnnotation<Object> {
  const KalamLocalTableGenerator();

  @override
  TypeChecker get typeChecker => const TypeChecker.typeNamedLiterally(
    'KalamLocalTable',
    inPackage: 'kalam_sync',
  );

  @override
  String generateForAnnotatedElement(
    Element element,
    ConstantReader annotation,
    BuildStep buildStep,
  ) {
    final name = annotation.read('name').stringValue;
    if (element is! ClassElement ||
        !RegExp(r'^[a-zA-Z_][a-zA-Z0-9_.]*$').hasMatch(name)) {
      throw InvalidGenerationSourceError(
        '@KalamLocalTable needs a row class and a stable table name.',
        element: element,
      );
    }
    final model = element.name!;
    final accessor = '${model[0].toLowerCase()}${model.substring(1)}Table';
    final codec = const KalamActionPayloadGenerator()
        .generateForAnnotatedElement(element, annotation, buildStep);
    return '''
$codec

KalamLocalRows<$model> $accessor(Kalam db) => db.localTable<$model>(
  name: '$name',
  persist: ${annotation.read('persist').boolValue},
  encode: _\$${model}ToJson,
  decode: _\$${model}FromJson,
);''';
  }
}
