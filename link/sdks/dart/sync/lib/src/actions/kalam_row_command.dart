import 'kalam_action_context.dart';
import 'kalam_row_action.dart';
import 'kalam_action_definition.dart';

/// A single declaration for a row operation and its typed remote handler.
/// The generator supplies the active API at registration. Only P is stored.
final class KalamRowCommand<
  R extends Object,
  P extends Object,
  A extends Object
> {
  const KalamRowCommand({required this.row, required this.remote});

  final KalamRowAction<R, P> row;
  final Future<void> Function(A api, KalamActionContext context, P payload)
  remote;

  /// Used by the generated repository registration.
  KalamActionDefinition<P> definition(
    A api,
    KalamBoundAction<R, P> Function(KalamRowAction<R, P>) bind, {
    required void Function() check,
  }) => bind(row).remoteWithContext(
    (context, payload) => remote(api, context, payload),
    check: check,
  );
}
