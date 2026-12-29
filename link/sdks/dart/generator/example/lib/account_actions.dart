import 'package:kalam_sync/kalam_sync.dart';

part 'account_actions.g.dart';

/// Neither operation needs an application table or a subscription.
abstract interface class AccountApi {
  Future<void> updateProfile(ProfileEdit edit, String idempotencyKey);
  Future<void> report(Report request, String idempotencyKey);
}

@KalamActionPayload()
final class ProfileEdit {
  const ProfileEdit({required this.displayName});
  final String displayName;
}

@KalamActionPayload()
final class Report {
  const Report({required this.subject, required this.reason});
  final String subject;
  final String reason;
}

final class AccountActions {
  const AccountActions(this.api);
  final AccountApi api;

  @KalamAction()
  Future<void> updateProfile(KalamActionContext context, ProfileEdit edit) =>
      api.updateProfile(edit, context.idempotencyKey);

  @KalamAction()
  Future<void> report(KalamActionContext context, Report request) =>
      api.report(request, context.idempotencyKey);
}
