use crate::{
    ActorId, Error, Execution, ExternalRef, Policy, Relation, RelationKind, RequestId, RunId,
    TaskId,
};
use std::time::SystemTime;

/// An observed task revision, also the minimal receipt for a committed change.
/// A receipt does not imply the task is still at this revision.
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskVersion {
    pub id: TaskId,
    pub revision: u64,
}

/// The state of the work itself, independent of any executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub enum TaskStatus {
    Open,
    InProgress,
    InReview,
    Completed,
    Cancelled,
}

/// Declare whether the assigned account is an input, not merely a reviewer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum Input {
    Goal,
    Assignee,
}

/// Captures the task definition and optionally the current assignment for later comparison.
/// This is not a credential, proof of completion, or permission to act.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Basis {
    pub(crate) definition: TaskVersion,
    pub(crate) assignment: Option<u64>,
}

/// Current work as observed through [`crate::Operis::get`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub struct Task {
    pub version: TaskVersion,
    pub goal: String,
    pub status: TaskStatus,
    pub created_by: ActorId,
    pub assignee: Option<ActorId>,
    pub references: Vec<ExternalRef>,
    /// When set, completion requires explicit acceptance of matching current evidence.
    #[cfg_attr(feature = "sqlite", serde(default))]
    pub required_evidence: Option<String>,
    pub created_at: SystemTime,
    pub updated_at: SystemTime,
    // Reuse edit revisions as markers, so reverting a change cannot revive an old input.
    pub(crate) definition_at: u64,
    pub(crate) assigned_at: u64,
}

/// A history entry never carries a linked task ID or an external reference payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub enum Change {
    Created,
    GoalUpdated,
    Started,
    ReviewRequested,
    Completed,
    Cancelled,
    Assigned(Option<ActorId>),
    Linked(RelationKind),
    Unlinked(RelationKind),
    ReferenceAttached,
    ReferenceDetached,
    MaterialChanged,
    EvidencePolicyChanged,
    ExecutionRequested,
    Claimed(RequestId),
    ClaimedLocal(RequestId),
    Connected(RunId),
    Reported(RunId),
    RequestCancelled(RequestId),
    Accepted(RunId),
    PermissionGranted,
    PermissionRevoked,
    DelegatedChange,
    Disclosure,
    Proposed,
    Approved,
    EffectReserved,
    EffectConfirmed,
    EffectNotStarted,
    #[cfg(feature = "schedule")]
    ScheduleAdded,
    #[cfg(feature = "schedule")]
    ScheduleReplaced(crate::schedule::ScheduleId),
    #[cfg(feature = "schedule")]
    SchedulePaused(crate::schedule::ScheduleId),
    #[cfg(feature = "schedule")]
    ScheduleResumed(crate::schedule::ScheduleId),
    #[cfg(feature = "schedule")]
    ScheduleCancelled(crate::schedule::ScheduleId),
    #[cfg(feature = "schedule")]
    Occurred(crate::schedule::ScheduleId),
}

/// A committed fact, ordered by revision rather than wall clock time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[non_exhaustive]
pub struct HistoryEntry {
    pub revision: u64,
    /// Host-authenticated principal, independent of the current assignee.
    pub actor: ActorId,
    /// Optional intermediary, not evidence that an external executor ran.
    pub acting_agent: Option<ActorId>,
    pub at: SystemTime,
    pub change: Change,
}

/// A change of work, never a caller identity or an access grant.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Command<'a> {
    Create(&'a str),
    UpdateGoal(TaskVersion, &'a str),
    Start(TaskVersion),
    RequestReview(TaskVersion),
    Complete(TaskVersion),
    Cancel(TaskVersion),
    Assign(TaskVersion, Option<ActorId>),
    Link(TaskVersion, Relation),
    Unlink(TaskVersion, Relation),
    Attach(TaskVersion, &'a ExternalRef),
    Detach(TaskVersion, &'a ExternalRef),
    /// Record a host-managed, read-only execution step. This never invokes a program.
    Execution(TaskVersion, &'a Execution),
    /// A reviewed change or host-reported effect, never an external call.
    Policy(TaskVersion, &'a Policy),
    #[cfg(feature = "schedule")]
    Schedule(TaskVersion, &'a crate::schedule::Schedule),
}

impl Command<'_> {
    pub(crate) fn goal(&self) -> Option<&str> {
        match self {
            Self::Create(goal) | Self::UpdateGoal(_, goal) => Some(goal.trim()),
            _ => None,
        }
    }

    pub(crate) fn target(self) -> Option<TaskVersion> {
        match self {
            Self::Create(_) => None,
            #[cfg(feature = "schedule")]
            Self::Schedule(v, _) => Some(v),
            Self::UpdateGoal(v, _)
            | Self::Start(v)
            | Self::RequestReview(v)
            | Self::Complete(v)
            | Self::Cancel(v)
            | Self::Assign(v, _)
            | Self::Link(v, _)
            | Self::Unlink(v, _)
            | Self::Attach(v, _)
            | Self::Detach(v, _)
            | Self::Execution(v, _)
            | Self::Policy(v, _) => Some(v),
        }
    }

    pub(crate) fn relation(self) -> Option<Relation> {
        match self {
            Self::Link(_, link) | Self::Unlink(_, link) => Some(link),
            _ => None,
        }
    }

    pub(crate) fn change(self) -> Change {
        match self {
            Self::Create(_) => Change::Created,
            Self::UpdateGoal(..) => Change::GoalUpdated,
            Self::Start(_) => Change::Started,
            Self::RequestReview(_) => Change::ReviewRequested,
            Self::Complete(_) => Change::Completed,
            Self::Cancel(_) => Change::Cancelled,
            Self::Assign(_, assignee) => Change::Assigned(assignee),
            Self::Link(_, link) => Change::Linked(link.kind),
            Self::Unlink(_, link) => Change::Unlinked(link.kind),
            Self::Attach(..) => Change::ReferenceAttached,
            Self::Detach(..) => Change::ReferenceDetached,
            Self::Execution(_, action) => action.change(),
            Self::Policy(_, action) => action.change(),
            #[cfg(feature = "schedule")]
            Self::Schedule(_, action) => action.change(),
        }
    }
}

impl Task {
    pub(crate) fn new(id: TaskId, goal: &str, actor: ActorId, now: SystemTime) -> Self {
        Self {
            version: TaskVersion { id, revision: 1 },
            goal: goal.into(),
            status: TaskStatus::Open,
            created_by: actor,
            assignee: None,
            references: Vec::new(),
            required_evidence: None,
            created_at: now,
            updated_at: now,
            definition_at: 1,
            assigned_at: 0,
        }
    }

    /// Capture the current goal and required links, optionally binding the assigned account.
    pub fn basis(&self, input: Input) -> Result<Basis, Error> {
        let assignment = match input {
            Input::Goal => None,
            Input::Assignee if self.assignee.is_some() => Some(self.assigned_at),
            Input::Assignee => return Err(Error::Unassigned),
        };
        Ok(Basis {
            definition: TaskVersion {
                id: self.version.id,
                revision: self.definition_at,
            },
            assignment,
        })
    }

    /// Compare an input against this snapshot. Read the current task first.
    /// A subsequent write still checks access, revision, status, and requirements.
    pub fn version_for(&self, basis: Basis) -> Result<TaskVersion, Error> {
        if basis.definition.id != self.version.id
            || basis.definition.revision != self.definition_at
            || basis.assignment.is_some_and(|r| r != self.assigned_at)
        {
            return Err(Error::OutdatedInput);
        }
        Ok(self.version)
    }

    pub(crate) fn check_edit(&self, expected: u64) -> Result<(), Error> {
        if self.version.revision != expected {
            return Err(Error::StaleRevision {
                current: self.version.revision,
            });
        }
        self.check_open()
    }

    pub(crate) fn check_open(&self) -> Result<(), Error> {
        if matches!(self.status, TaskStatus::Completed | TaskStatus::Cancelled) {
            return Err(Error::Closed(self.status));
        }
        Ok(())
    }

    pub(crate) fn apply(&mut self, command: Command<'_>, now: SystemTime) -> Result<(), Error> {
        self.stage(command)?;
        self.version.revision += 1;
        self.updated_at = now;
        Ok(())
    }

    // A reviewed batch stages all changes on one copy and commits one revision.
    pub(crate) fn stage(&mut self, command: Command<'_>) -> Result<(), Error> {
        use TaskStatus::*;
        let next = self.version.revision + 1;
        match command {
            Command::UpdateGoal(_, goal) => {
                let goal = goal.trim();
                if goal.is_empty() {
                    return Err(Error::EmptyGoal);
                }
                if self.goal == goal {
                    return Err(Error::UnchangedGoal);
                }
                self.goal = goal.to_owned();
                self.definition_at = next;
            }
            Command::Assign(_, assignee) => {
                if self.assignee == assignee {
                    return Err(Error::UnchangedAssignment);
                }
                self.assignee = assignee;
                self.assigned_at = next;
            }
            Command::Link(_, link) | Command::Unlink(_, link) => {
                if link.required() {
                    self.definition_at = next;
                }
            }
            Command::Attach(_, reference) => {
                if self.references.contains(reference) {
                    return Err(Error::AlreadyLinked);
                }
                self.references.push(reference.clone());
            }
            Command::Detach(_, reference) => {
                let index = self
                    .references
                    .iter()
                    .position(|r| r == reference)
                    .ok_or(Error::NotLinked)?;
                self.references.remove(index);
            }
            Command::Start(_) if matches!(self.status, Open | InReview) => self.status = InProgress,
            Command::RequestReview(_) if self.status == InProgress => self.status = InReview,
            Command::Execution(_, Execution::RequireEvidence(kind)) => {
                if self.required_evidence == *kind
                    || kind.as_ref().is_some_and(|s| s.trim().is_empty())
                {
                    return Err(Error::InvalidExecution);
                }
                self.required_evidence.clone_from(kind);
                self.definition_at = next;
            }
            Command::Complete(_) | Command::Execution(_, Execution::Accept(_)) => {
                self.status = Completed
            }
            #[cfg(feature = "schedule")]
            Command::Schedule(..) => {}
            Command::Execution(..) | Command::Policy(..) => {}
            Command::Cancel(_) => self.status = Cancelled,
            _ => return Err(Error::InvalidTransition(self.status)),
        }
        // Only the step changing the definition invalidates review, not a later explicit review step.
        let changes_definition = matches!(
            command,
            Command::UpdateGoal(..) | Command::Execution(_, Execution::RequireEvidence(_))
        ) || command.relation().is_some_and(Relation::required);
        if self.status == InReview && changes_definition {
            self.status = Open;
        }
        Ok(())
    }
}
