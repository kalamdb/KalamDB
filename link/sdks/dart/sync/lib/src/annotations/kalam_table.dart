/// Storage and write policy for an editable Drift subclass.
enum KalamTableMode { local, replica, synced }

/// The schema supplies the primary key. [instance] identifies a new occurrence
/// when a server can reuse that key. [history] names an immutable UTC timestamp.
final class KalamTable {
  const KalamTable({
    required this.mode,
    this.instance,
    this.writable,
    this.history,
    this.days = 7,
    this.optimisticFlags = const [],
    this.dismissible = false,
  });
  final KalamTableMode mode;
  final Symbol? instance;
  final List<Symbol>? writable;
  final Symbol? history;
  final int days;

  /// Monotone booleans (read, starred, etc.) set locally before confirmation.
  final List<Symbol> optimisticFlags;
  final bool dismissible;
}

/// Static function returning a companion with local-only fields.
final class KalamOnReceive {
  const KalamOnReceive();
}

/// An application view combining several remote row shapes in one table.
/// Project a subset of schema columns and declare computed fields locally.
final class KalamDriftProjection {
  const KalamDriftProjection({
    required this.fields,
    this.converters = const {},
    this.defaults = const [],
  });
  final Map<Symbol, Symbol> fields;
  final Map<Symbol, Object> converters;
  final List<Symbol> defaults;
}
