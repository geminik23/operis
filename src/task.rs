use crate::{ActorId, Error, TaskId};
use std::time::SystemTime;

/// An observed task revision, also the minimal receipt for a committed change.
/// A receipt does not imply the task is still at this revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskVersion {
    pub id: TaskId,
    pub revision: u64,
}

/// The state of the work itself, independent of any executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TaskStatus {
    Open,
    InProgress,
    InReview,
    Completed,
    Cancelled,
}

/// Current work as observed through [`crate::Operis::get`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Task {
    pub version: TaskVersion,
    pub goal: String,
    pub status: TaskStatus,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
}

/// The kind of change confirmed by one history entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Change {
    Created,
    GoalUpdated,
    Started,
    ReviewRequested,
    Completed,
    Cancelled,
}

/// A committed fact, ordered by revision rather than wall clock time.
/// Goal text is only retained on the current task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct HistoryEntry {
    pub revision: u64,
    pub actor: ActorId,
    pub at: SystemTime,
    pub change: Change,
}

/// One manual operation. For retries submit the same command with the original ID.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Command<'a> {
    Create(&'a str),
    UpdateGoal(TaskVersion, &'a str),
    Start(TaskVersion),
    RequestReview(TaskVersion),
    Complete(TaskVersion),
    Cancel(TaskVersion),
}

impl Command<'_> {
    pub(crate) fn goal(&self) -> Option<&str> {
        match self {
            Self::Create(goal) | Self::UpdateGoal(_, goal) => Some(goal.trim()),
            _ => None,
        }
    }

    pub(crate) fn target(&self) -> Option<TaskVersion> {
        match *self {
            Self::Create(_) => None,
            Self::UpdateGoal(v, _)
            | Self::Start(v)
            | Self::RequestReview(v)
            | Self::Complete(v)
            | Self::Cancel(v) => Some(v),
        }
    }

    pub(crate) fn change(&self) -> Change {
        match self {
            Self::Create(_) => Change::Created,
            Self::UpdateGoal(..) => Change::GoalUpdated,
            Self::Start(_) => Change::Started,
            Self::RequestReview(_) => Change::ReviewRequested,
            Self::Complete(_) => Change::Completed,
            Self::Cancel(_) => Change::Cancelled,
        }
    }
}

impl Task {
    pub(crate) fn apply(
        &mut self,
        expected: u64,
        command: Command<'_>,
        now: SystemTime,
    ) -> Result<(), Error> {
        use TaskStatus::*;
        if self.version.revision != expected {
            return Err(Error::StaleRevision {
                current: self.version.revision,
            });
        }
        if matches!(self.status, Completed | Cancelled) {
            return Err(Error::Closed(self.status));
        }
        self.status = match command {
            Command::UpdateGoal(_, goal) => {
                let goal = goal.trim();
                if self.goal == goal {
                    return Err(Error::UnchangedGoal);
                }
                self.goal = goal.to_owned();
                // Review of the previous goal does not transfer to a new goal.
                if self.status == InReview {
                    Open
                } else {
                    self.status
                }
            }
            Command::Start(_) if matches!(self.status, Open | InReview) => InProgress,
            Command::RequestReview(_) if self.status == InProgress => InReview,
            Command::Complete(_) => Completed,
            Command::Cancel(_) => Cancelled,
            _ => return Err(Error::InvalidTransition(self.status)),
        };
        self.version.revision += 1;
        self.updated_at = now;
        Ok(())
    }
}
