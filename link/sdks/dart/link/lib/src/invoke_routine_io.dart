import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dio/dio.dart';

import '../http.dart';
import 'generated/api.dart';
import 'invoke_routine_error.dart';

export 'invoke_routine_error.dart';

final _functionHttpClient = Dio()..httpClientAdapter = KalamHttpAdapter();

/// Headers for a function invocation. A non-empty [descriptorRevision] is sent
/// as `x-kalam-descriptor-revision`.
Map<String, String> routineInvokeHeaders({
  required int epoch,
  String? descriptorRevision,
  required bool binary,
}) {
  final headers = <String, String>{
    'content-type': binary ? 'application/x-kalam-domain' : 'application/json',
    'accept': binary ? 'application/x-kalam-domain' : 'application/json',
    'x-kalam-epoch': '$epoch',
  };
  if (descriptorRevision != null && descriptorRevision.isNotEmpty) {
    headers['x-kalam-descriptor-revision'] = descriptorRevision;
  }
  return headers;
}

/// POST a function invocation. Binary is the default.
///
/// Frame bytes are produced by the shared Rust domain codec through
/// `dartEncodeRoutineRequest` / `dartDecodeRoutineResult`.
Future<Object?> postFunctionEnvelope({
  required String baseUrl,
  required String schema,
  required String name,
  required int epoch,
  required String? bearerToken,
  String? descriptorRevision,
  String format = 'binary',
  Map<String, Object?>? arguments,
}) async {
  final binary = format == 'binary';
  final uri = Uri.parse(
    '$baseUrl/v1/functions/${Uri.encodeComponent(schema)}/${Uri.encodeComponent(name)}',
  );
  final headers = routineInvokeHeaders(
    epoch: epoch,
    descriptorRevision: descriptorRevision,
    binary: binary,
  );
  if (bearerToken != null) {
    headers[HttpHeaders.authorizationHeader] = 'Bearer $bearerToken';
  }
  final body = binary
      ? dartEncodeRoutineRequest(
          argumentsJson: arguments == null
              ? 'null'
              : jsonEncode(_hostJson(arguments)),
          paramsJson: '[]',
        )
      : utf8.encode(jsonEncode({'epoch': epoch, 'arguments': arguments}));
  final response = await _functionHttpClient.postUri<Uint8List>(
    uri,
    data: body,
    options: Options(
      headers: headers,
      responseType: ResponseType.bytes,
      followRedirects: false,
      validateStatus: (_) => true,
    ),
  );
  final bytes = response.data ?? Uint8List(0);
  final status = response.statusCode!;
  if (status < 200 || status >= 300) {
    throw routineExceptionFromPayload(status, _tryJson(bytes));
  }
  final contentType = response.headers
      .value(HttpHeaders.contentTypeHeader)
      ?.split(';')
      .first
      .trim()
      .toLowerCase();
  if (contentType == 'application/x-kalam-domain' ||
      contentType == 'application/octet-stream') {
    return jsonDecode(dartDecodeRoutineResult(frame: bytes));
  }
  return bytes.isEmpty ? null : jsonDecode(utf8.decode(bytes));
}

Object? _hostJson(Object? value) {
  if (value is Uint8List) {
    return {'\$kbytes': base64Encode(value)};
  }
  if (value is Map) {
    return value.map((key, item) => MapEntry(key.toString(), _hostJson(item)));
  }
  if (value is List) {
    return value.map(_hostJson).toList();
  }
  return value;
}

Object? _tryJson(Uint8List bytes) {
  if (bytes.isEmpty) return null;
  try {
    return jsonDecode(utf8.decode(bytes));
  } on FormatException {
    return null;
  }
}
