/// Result of attempting the one-time root and DBA setup transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InitialSetupOutcome {
    Configured,
    AlreadyConfigured,
    UserAlreadyExists,
}
