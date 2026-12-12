use crate::TaskStatus;
use std::fmt;

/// Match variants, not display text, to decide how to recover from a rejected change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    InvalidTaskId,
    InvalidCommandId,
    EmptyGoal,
    UnchangedGoal,
    NotFound,
    /// Read the latest task and reconsider the change before submitting a new intent.
    StaleRevision {
        current: u64,
    },
    /// The requested step is not allowed from the enclosed state.
    InvalidTransition(TaskStatus),
    /// Completed and cancelled tasks cannot be edited or implicitly reopened.
    Closed(TaskStatus),
    /// The command ID already identifies a different committed change.
    CommandConflict,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTaskId => f.write_str("invalid task ID"),
            Self::InvalidCommandId => f.write_str("invalid command ID"),
            Self::EmptyGoal => f.write_str("goal must not be blank"),
            Self::UnchangedGoal => f.write_str("goal has not changed"),
            Self::NotFound => f.write_str("task not found"),
            Self::StaleRevision { current } => {
                write!(f, "stale task revision; current revision is {current}")
            }
            Self::InvalidTransition(status) => write!(f, "transition not allowed from {status:?}"),
            Self::Closed(status) => write!(f, "task is already {status:?}"),
            Self::CommandConflict => f.write_str("command ID already used for different input"),
        }
    }
}

impl std::error::Error for Error {}
