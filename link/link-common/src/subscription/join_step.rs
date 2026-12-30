use crate::VersionId;

/// Next transport action after processing one ordered source frame.
pub enum JoinStep {
    Waiting,
    NextPage(String, VersionId),
    Recover,
    Ready,
}
