// GENERATED CODE - DO NOT MODIFY BY HAND

part of 'account_actions.dart';

// **************************************************************************
// KalamActionPayloadGenerator
// **************************************************************************

ProfileEdit _$ProfileEditFromJson(Map<String, Object?> json) =>
    ProfileEdit(displayName: json['displayName'] as String);

Map<String, Object?> _$ProfileEditToJson(ProfileEdit value) => {
  'displayName': value.displayName,
};

Report _$ReportFromJson(Map<String, Object?> json) => Report(
  subject: json['subject'] as String,
  reason: json['reason'] as String,
);

Map<String, Object?> _$ReportToJson(Report value) => {
  'subject': value.subject,
  'reason': value.reason,
};

// **************************************************************************
// KalamActionGenerator
// **************************************************************************

List<KalamActionDefinition<dynamic>> accountActionsDefinitions(
  AccountActions module,
) => [
  KalamActionDefinition<ProfileEdit>(
    key: AccountActionsKeys.updateProfile,
    version: 1,
    codec: KalamActionCodec(
      encode: _$ProfileEditToJson,
      decode: _$ProfileEditFromJson,
    ),

    execute: module.updateProfile,
  ),
  KalamActionDefinition<Report>(
    key: AccountActionsKeys.report,
    version: 1,
    codec: KalamActionCodec(encode: _$ReportToJson, decode: _$ReportFromJson),

    execute: module.report,
  ),
];

abstract final class AccountActionsKeys {
  static const updateProfile = "AccountActions.updateProfile";
  static const report = "AccountActions.report";
  static const allKeys = <String>[updateProfile, report];
}

final class AccountActionsEvents {
  const AccountActionsEvents(
    this._context, {
    required this.consumerId,
    required this.rowKey,
    required this.version,
  });

  final KalamConsumeContext _context;
  final String consumerId;
  final String rowKey;
  final VersionId version;

  Future<KalamActionRecord> updateProfile(
    ProfileEdit payload, {
    String? orderingKey,
    DateTime? notBefore,
  }) => _context.enqueueForEvent(
    actionKey: AccountActionsKeys.updateProfile,
    consumerId: consumerId,
    rowKey: rowKey,
    version: version,
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
  );

  Future<KalamActionRecord> report(
    Report payload, {
    String? orderingKey,
    DateTime? notBefore,
  }) => _context.enqueueForEvent(
    actionKey: AccountActionsKeys.report,
    consumerId: consumerId,
    rowKey: rowKey,
    version: version,
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
  );
}

final class AccountActionsQueue {
  const AccountActionsQueue(this._runner);
  AccountActionsQueue.forDatabase(Kalam db) : this(db.outbox);
  final KalamActionRunner _runner;

  Future<KalamActionRecord> updateProfile(
    ProfileEdit payload, {
    String? actionId,
    String? orderingKey,
    DateTime? notBefore,
    KalamOptimisticMutation? optimistic,
    Future<void> Function()? applyOptimistic,
  }) => _runner.enqueue(
    actionKey: AccountActionsKeys.updateProfile,
    actionId: actionId ?? Kalam.id(),
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
    optimistic: optimistic,
    applyOptimistic: applyOptimistic,
  );

  Future<KalamActionRecord> report(
    Report payload, {
    String? actionId,
    String? orderingKey,
    DateTime? notBefore,
    KalamOptimisticMutation? optimistic,
    Future<void> Function()? applyOptimistic,
  }) => _runner.enqueue(
    actionKey: AccountActionsKeys.report,
    actionId: actionId ?? Kalam.id(),
    payload: payload,
    orderingKey: orderingKey,
    notBefore: notBefore,
    optimistic: optimistic,
    applyOptimistic: applyOptimistic,
  );
}
