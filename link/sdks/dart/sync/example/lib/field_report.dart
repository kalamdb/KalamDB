import 'package:kalam_sync/kalam_sync.dart';

/// Register this definition in Kalam.open(actionDefinitions: ...).
/// Keep the immutable photo in app storage across process restarts.
KalamActionDefinition<Map<String, Object?>> fieldReport({
  required Future<String> Function(String path, String key) upload,
  required Future<String> Function(String visitId, String photoId, String key)
  submit,
  required Future<void> Function(String visitId, String receipt) markSent,
}) {
  return KalamActionDefinition(
    key: 'visits.submit',
    codec: KalamActionCodec(encode: (value) => value, decode: (json) => json),
    execute: (context, payload) async {
      final visitId = payload['visitId'];
      final path = payload['photoPath'];
      if (visitId is! String || path is! String || path.isEmpty) {
        throw const KalamPermanentActionException('Invalid visit payload');
      }
      final photoId = await context.step<String>(
        'upload',
        run: (key) => upload(path, key),
        encode: (value) => value,
        decode: (value) => value as String,
      );
      final receipt = await context.step<String>(
        'submit',
        run: (key) => submit(visitId, photoId, key),
        encode: (value) => value,
        decode: (value) => value as String,
      );
      // A local failure must propagate so a retry reuses both remote receipts.
      await markSent(visitId, receipt);
    },
  );
}

Future<KalamActionRecord> queueReport(
  Kalam db, {
  required String visitId,
  required String photoPath,
  required String requestId,
  required Future<void> Function() markPending,
}) {
  return db.outbox.enqueue(
    actionKey: 'visits.submit',
    actionId: requestId,
    orderingKey: 'visit/$visitId',
    payload: {'visitId': visitId, 'photoPath': photoPath},
    applyOptimistic: markPending,
  );
}
