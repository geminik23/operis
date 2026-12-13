//! Track work in memory or use the optional `sqlite` feature for durable workspaces.
//! The default memory API requires no database, background worker, or async runtime.
//! Assigning a task does not grant access. The host uses [`Operis::set_access`] and selects a [`Session`].
//! For a handoff, parse the displayed [`TaskId`] in the same workspace and read the current task and history.
//! Look up prior attempts with [`Session::executions`] and check [`Review::reconciliation_required`] before retrying an external action.
//! Enable `sqlite` for owned, asynchronous reads from a persistent workspace and `schedule` for host-driven occurrences.
//! No feature starts a worker or invokes an external service.
//!
//! # Execution and recovery
//!
//! Inspect [`Session::candidates`] before calling [`Session::claim`]. Only [`Claim::Acquired`] permits one invocation.
//! [`Claim::Replayed`] identifies a previous attempt. A claim made via [`Session::submit`] returns [`Error::ClaimReplayed`] on replay.
//! [`Execution::Accept`] completes a task using a result; [`Policy::Approve`] authorizes a reviewed proposal instead.
//! [`Error::OutcomeUnknown`] concerns a local commit. [`EffectState::Unknown`] concerns an unresolved external action.
//! Never infer that an external action did not happen from a lost response.
//!
//! # First task
//!
//! ```
//! use operis::{Operis, TaskStatus};
//!
//! let mut work = Operis::memory();
//! let created = work.create("Review the report")?;
//! let current = work.get(created.id)?;
//! let updated = work.update_goal(current.version, "Review the final report")?;
//! work.complete(updated)?;
//! assert_eq!(work.get(created.id)?.status, TaskStatus::Completed);
//! # Ok::<(), operis::Error>(())
//! ```

mod error;
mod execution;
mod id;
mod page;
mod policy;
mod relations;
#[cfg(feature = "schedule")]
pub mod schedule;
#[cfg(feature = "sqlite")]
mod sqlite;
mod store;
mod task;

pub use error::Error;
pub use execution::{
    Candidate, Claim, ClaimMode, Execution, Executions, Outcome, Output, Request, RequestId,
    RequestState, Run, RunId,
};
pub use id::{ActorId, CommandId, TaskId};
pub use page::{Cursor, Page};
pub use policy::{
    Disclosure, Edit, Effect, EffectState, EffectView, Grant, GrantId, Permission, Policy,
    Proposal, Resolution, Review, ReviewState, Step, Usage,
};
pub use relations::{Blockers, ExternalRef, Relation, RelationKind};
#[cfg(feature = "sqlite")]
pub use sqlite::{Sqlite, SqliteSession};
use store::{Caller, Storage, Store};
pub use task::{Basis, Change, Command, HistoryEntry, Input, Task, TaskStatus, TaskVersion};

/// Host-managed task access. Neither level authorizes external effects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Read,
    Edit,
}

/// The trusted host owns this workspace. Do not expose it directly to untrusted callers.
/// Its task operations use the local participant, not an unrestricted administrator.
/// Dropping it discards tasks, access, history, and command receipts.
pub struct Operis {
    caller: Caller,
    store: Store,
}

/// A bounded host-selected caller. Only the host can select a session or change access.
pub struct Session<'a> {
    caller: Caller,
    store: &'a mut Store,
}

impl Operis {
    /// Start an empty workspace with an automatically registered local actor.
    pub fn memory() -> Self {
        let store = Store::new();
        let caller = Caller {
            actor: store.workspace,
            agent: None,
        };
        Self { caller, store }
    }

    /// Register a workspace participant with no access to existing tasks.
    /// The host owns the mapping to authenticated identities.
    pub fn register_actor(&mut self) -> ActorId {
        self.store.register()
    }

    /// Grant or revoke access independently of assignment. Pass `None` to revoke.
    pub fn set_access(
        &mut self,
        id: TaskId,
        actor: ActorId,
        access: Option<Access>,
    ) -> Result<(), Error> {
        self.store.set_access(id, actor, access)
    }

    /// Open a session for a participant authenticated by the host.
    pub fn session(&mut self, actor: ActorId) -> Result<Session<'_>, Error> {
        self.store.check_actor(actor)?;
        Ok(Session {
            caller: Caller { actor, agent: None },
            store: &mut self.store,
        })
    }

    /// Attribute a change to a principal and an intermediary, intersecting their task access.
    /// These sessions can only act on existing tasks and cannot grant access by creating work.
    pub fn via_agent(&mut self, actor: ActorId, agent: ActorId) -> Result<Session<'_>, Error> {
        self.store.check_actor(agent)?;
        let mut session = self.session(actor)?;
        session.caller.agent = Some(agent);
        Ok(session)
    }
}

// Only the host handle selects authenticated identities and manages task access.
macro_rules! work_api {
    () => {
        /// The authenticated principal attributed to changes on this handle.
        pub fn actor(&self) -> ActorId {
            self.caller.actor
        }

        /// Read the current task. Inaccessible IDs are treated as missing.
        pub fn get(&self, id: TaskId) -> Result<&Task, Error> {
            Ok(&self.store.read(self.caller, id)?.task)
        }

        /// Iterate over visible tasks in unspecified order.
        pub fn list(&self) -> impl Iterator<Item = &Task> {
            self.store.list(self.caller)
        }

        /// Page visible tasks by goal and then ID. Use the returned cursor only in this scope.
        pub fn page(&self, limit: usize, after: Option<&Cursor>) -> Result<Page, Error> {
            self.store.page(self.caller, limit, after)
        }

        /// Read confirmed changes in increasing revision order.
        pub fn history(&self, id: TaskId) -> Result<&[HistoryEntry], Error> {
            Ok(&self.store.read(self.caller, id)?.history)
        }

        /// Read schedules and recorded occurrences without advancing timers or dispatching work.
        #[cfg(feature = "schedule")]
        pub fn schedules(&self, id: TaskId) -> Result<schedule::ScheduleBook, Error> {
            self.store.schedules(self.caller, id)
        }

        /// Read requests and results with freshness evaluated against the same task snapshot.
        pub fn executions(&self, id: TaskId) -> Result<Executions, Error> {
            self.store.executions(self.caller, id)
        }

        /// Inspect this direct executor's requests at the observed revision, including blocked ones.
        pub fn candidates(&self, version: TaskVersion) -> Result<Vec<Candidate>, Error> {
            self.store.candidates(self.caller, version)
        }

        /// Reserve once. Only `Claim::Acquired` permits starting work; a replay is historical.
        pub fn claim(
            &mut self,
            key: CommandId,
            version: TaskVersion,
            request: RequestId,
            mode: ClaimMode,
        ) -> Result<Claim, Error> {
            self.store.claim(self.caller, key, version, request, mode)
        }

        /// Validate a proposal against current permissions without recording it or consuming a grant.
        pub fn preview(&self, version: TaskVersion, proposal: &Proposal) -> Result<(), Error> {
            self.store.preview(self.caller, version, proposal)
        }

        /// Read scoped review and reconciliation states without the proposed arguments.
        pub fn review(&self, id: TaskId) -> Result<Review, Error> {
            self.store.review(self.caller, id)
        }

        /// Release only the selected output to a host that has verified the destination.
        pub fn disclose(
            &mut self,
            key: CommandId,
            version: TaskVersion,
            disclosure: &Disclosure,
        ) -> Result<Output, Error> {
            self.store.disclose(self.caller, key, version, disclosure)
        }

        /// Outgoing links whose endpoints are both visible.
        pub fn relations(&self, id: TaskId) -> Result<Vec<Relation>, Error> {
            self.store.relations(self.caller, id)
        }

        /// Inspect incomplete requirements without revealing inaccessible targets.
        pub fn blockers(&self, id: TaskId) -> Result<Blockers, Error> {
            self.store.blockers(self.caller, id)
        }

        /// Create a distinct open task. Leading and trailing whitespace is trimmed.
        pub fn create(&mut self, goal: &str) -> Result<TaskVersion, Error> {
            self.execute(Command::Create(goal))
        }

        /// Change a goal. A task under review returns to open for the new goal.
        pub fn update_goal(
            &mut self,
            version: TaskVersion,
            goal: &str,
        ) -> Result<TaskVersion, Error> {
            self.execute(Command::UpdateGoal(version, goal))
        }

        /// Assign one participant or clear the assignment. This does not grant access.
        pub fn assign(
            &mut self,
            version: TaskVersion,
            assignee: Option<ActorId>,
        ) -> Result<TaskVersion, Error> {
            self.execute(Command::Assign(version, assignee))
        }

        /// Add a child or prerequisite. Requires edit access to the source and read access to the target.
        pub fn link(&mut self, version: TaskVersion, link: Relation) -> Result<TaskVersion, Error> {
            self.execute(Command::Link(version, link))
        }

        /// Remove an exact outgoing relationship without modifying its target.
        pub fn unlink(
            &mut self,
            version: TaskVersion,
            link: Relation,
        ) -> Result<TaskVersion, Error> {
            self.execute(Command::Unlink(version, link))
        }

        /// Start open work or return from review to work in progress.
        pub fn start(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
            self.execute(Command::Start(version))
        }

        /// Mark work in progress as ready for review without completing it.
        pub fn request_review(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
            self.execute(Command::RequestReview(version))
        }

        /// Confirm completion once every required child and prerequisite is complete.
        pub fn complete(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
            self.execute(Command::Complete(version))
        }

        /// Cancel unfinished work without removing its history.
        pub fn cancel(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
            self.execute(Command::Cancel(version))
        }

        /// Express a new intent without retaining a retry key.
        pub fn execute(&mut self, command: Command<'_>) -> Result<TaskVersion, Error> {
            self.store.submit(self.caller, None, command)
        }

        /// Submit a change with a caller-held retry key. Rejected calls do not reserve the key.
        /// A matching caller with current read access can recover the original receipt until the workspace is dropped.
        /// Replaying a claim returns `Error::ClaimReplayed`; prefer `claim` for explicit outcomes.
        /// Replaying a dispatch reservation requires reconciliation instead of returning permission to send again.
        pub fn submit(
            &mut self,
            id: CommandId,
            command: Command<'_>,
        ) -> Result<TaskVersion, Error> {
            self.store.submit(self.caller, Some(id), command)
        }
    };
}

impl Operis {
    work_api!();
}
impl Session<'_> {
    work_api!();
}
