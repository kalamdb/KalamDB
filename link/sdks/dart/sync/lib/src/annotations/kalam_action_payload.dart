/// Generates a durable JSON codec for a small immutable action payload.
///
/// On an instance getter in a @KalamActionModule, reuse the returned
/// `KalamActionCodec<Model>` for every action taking that existing model.
final class KalamActionPayload {
  const KalamActionPayload();
}
