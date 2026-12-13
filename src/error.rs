use crate::TaskStatus;
use std::fmt;

/// Match variants, not display text, to decide how to recover from a rejected change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    InvalidTaskId,
    InvalidActorId,
    InvalidCursor,
    InvalidPageSize,
    /// The storage operation failed before commit.
    Storage,
    /// The commit could not be confirmed. Reconcile using the same command ID.
    OutcomeUnknown,
    /// The file or stored data does not match the supported format.
    InvalidStore,
    InvalidCommandId,
    EmptyGoal,
    UnchangedGoal,
    /// Missing and inaccessible tasks are indistinguishable.
    NotFound,
    UnknownActor,
    /// Agent-mediated changes require an existing task with access for both parties.
    AgentCreationDenied,
    ReadOnly,
    Unassigned,
    UnchangedAssignment,
    OutdatedInput,
    InvalidReference,
    AlreadyLinked,
    NotLinked,
    Cycle,
    Blocked,
    ActiveRun,
    NotOwner,
    InvalidExecution,
    ExternalIdConflict,
    EvidenceRequired,
    /// Missing, mismatched, consumed, revoked, or expired permission.
    PermissionDenied,
    ReviewRequired,
    ReconciliationRequired,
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
            Self::InvalidActorId => f.write_str("invalid actor ID"),
            Self::InvalidCursor => f.write_str("cursor does not match this scope"),
            Self::InvalidPageSize => f.write_str("page size must be between 1 and 100"),
            Self::Storage => f.write_str("storage operation failed"),
            Self::OutcomeUnknown => f.write_str("commit not confirmed; check the original request"),
            Self::InvalidStore => f.write_str("invalid or unsupported workspace data"),
            Self::InvalidCommandId => f.write_str("invalid command ID"),
            Self::EmptyGoal => f.write_str("goal must not be blank"),
            Self::UnchangedGoal => f.write_str("goal has not changed"),
            Self::NotFound => f.write_str("task not found"),
            Self::UnknownActor => f.write_str("unknown workspace participant"),
            Self::AgentCreationDenied => f.write_str("agent sessions require an existing task"),
            Self::ReadOnly => f.write_str("task is read-only"),
            Self::Unassigned => f.write_str("an assignee is required for this input"),
            Self::UnchangedAssignment => f.write_str("assignment has not changed"),
            Self::OutdatedInput => f.write_str("input no longer applies to this task"),
            Self::InvalidReference => f.write_str("reference source and key must not be blank"),
            Self::AlreadyLinked => f.write_str("link already exists"),
            Self::NotLinked => f.write_str("link not found"),
            Self::Cycle => f.write_str("relation would create a cycle"),
            Self::Blocked => f.write_str("unfinished requirements prevent completion"),
            Self::ActiveRun => f.write_str("resolve the active attempt first"),
            Self::NotOwner => f.write_str("not authorized for this execution"),
            Self::InvalidExecution => f.write_str("invalid execution input or transition"),
            Self::ExternalIdConflict => f.write_str("external execution is already bound"),
            Self::EvidenceRequired => f.write_str("matching current evidence is required"),
            Self::PermissionDenied => f.write_str("operation not permitted"),
            Self::ReviewRequired => f.write_str("review the current proposal and contract"),
            Self::ReconciliationRequired => {
                f.write_str("check the existing effect before retrying")
            }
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
