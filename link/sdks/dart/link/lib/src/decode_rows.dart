import 'dart:convert';

import 'cell_value.dart';

/// Decode once and build only the public, typed row maps. The JSON
/// decoder already returns a string-keyed map for each object.
List<Map<String, KalamCellValue>> decodeTypedRows(List<String> rowsJson) {
  return List.generate(rowsJson.length, (index) {
    final raw = jsonDecode(rowsJson[index]) as Map<String, dynamic>;
    final row = <String, KalamCellValue>{};
    raw.forEach((key, value) {
      row[key] = KalamCellValue.from(value);
    });
    return row;
  }, growable: false);
}
