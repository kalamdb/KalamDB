/// Generate a typed, device-only table keyed by the application's row ID.
///
/// Keep [name] stable across releases. Use nullable fields for additive
/// changes to persisted values. Session-only rows disappear on disposal.
final class KalamLocalTable {
  const KalamLocalTable({required this.name, this.persist = true});

  final String name;
  final bool persist;
}
