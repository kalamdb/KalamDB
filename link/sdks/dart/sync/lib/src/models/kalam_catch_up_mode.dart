/// Selects how a bounded catch-up gets its initial data.
enum KalamCatchUpMode {
  /// Resume the event stream until a confirmed replay barrier, row limit, or
  /// deadline. A legacy server's snapshot marker is not a replay barrier.
  replay,

  /// Read a current-state snapshot, filtering rows by the local checkpoint.
  /// This cannot reconstruct deleted rows or intermediate updates.
  snapshot,

  /// A new event feed ends at its snapshot. A saved cursor always requires
  /// the replay barrier, even when another feed in this pass is new.
  automatic,
}
