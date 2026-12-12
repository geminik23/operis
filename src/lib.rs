//! Track manual work in a single trusted, in-memory session.
//! No database, background worker, or async runtime is required.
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
mod id;
mod task;

pub use error::Error;
pub use id::{ActorId, CommandId, TaskId};
pub use task::{Change, Command, HistoryEntry, Task, TaskStatus, TaskVersion};

use std::{
    collections::{HashMap, hash_map::Entry},
    time::SystemTime,
};

struct Record {
    task: Task,
    history: Vec<HistoryEntry>,
}

#[derive(PartialEq, Eq)]
struct Intent {
    target: Option<TaskVersion>,
    change: Change,
    goal_hash: Option<blake3::Hash>,
}

/// An isolated, synchronous workspace for one trusted local participant.
/// Dropping this value discards tasks, history, and command receipts.
pub struct Operis {
    actor: ActorId,
    tasks: HashMap<TaskId, Record>,
    receipts: HashMap<CommandId, (Intent, TaskVersion)>,
}

impl Operis {
    /// Start a new, empty workspace with its own local actor.
    pub fn memory() -> Self {
        Self {
            actor: ActorId::new(),
            tasks: HashMap::new(),
            receipts: HashMap::new(),
        }
    }

    /// The participant attributed to all changes in this workspace.
    pub fn actor(&self) -> ActorId {
        self.actor
    }

    /// Read the current task, not the state at the time of a past receipt.
    pub fn get(&self, id: TaskId) -> Result<&Task, Error> {
        Ok(&self.tasks.get(&id).ok_or(Error::NotFound)?.task)
    }

    /// Read the confirmed changes in increasing revision order.
    pub fn history(&self, id: TaskId) -> Result<&[HistoryEntry], Error> {
        Ok(&self.tasks.get(&id).ok_or(Error::NotFound)?.history)
    }

    /// Create a distinct open task. Leading and trailing whitespace is trimmed.
    pub fn create(&mut self, goal: &str) -> Result<TaskVersion, Error> {
        self.apply(Command::Create(goal))
    }

    /// Change a goal. A task under review returns to open for the new goal.
    pub fn update_goal(&mut self, version: TaskVersion, goal: &str) -> Result<TaskVersion, Error> {
        self.apply(Command::UpdateGoal(version, goal))
    }

    /// Start open work or return from review to work in progress.
    pub fn start(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
        self.apply(Command::Start(version))
    }

    /// Mark work in progress as ready for review without completing it.
    pub fn request_review(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
        self.apply(Command::RequestReview(version))
    }

    /// Confirm completion directly from any nonterminal state.
    pub fn complete(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
        self.apply(Command::Complete(version))
    }

    /// Cancel unfinished work without removing its history.
    pub fn cancel(&mut self, version: TaskVersion) -> Result<TaskVersion, Error> {
        self.apply(Command::Cancel(version))
    }

    /// Submit a change with a caller-held key instead of making a fresh convenience call.
    /// Retrying the same operation, target revision, and trimmed goal returns the original receipt even after later changes.
    /// Rejected calls do not bind the ID.
    /// Receipts live only in this workspace, with no expiry until it is dropped.
    pub fn submit(&mut self, id: CommandId, command: Command<'_>) -> Result<TaskVersion, Error> {
        let intent = Intent {
            target: command.target(),
            change: command.change(),
            goal_hash: command.goal().map(|goal| blake3::hash(goal.as_bytes())),
        };
        if let Some((previous, version)) = self.receipts.get(&id) {
            return if previous == &intent {
                Ok(*version)
            } else {
                Err(Error::CommandConflict)
            };
        }
        let version = self.apply(command)?;
        self.receipts.insert(id, (intent, version));
        Ok(version)
    }

    fn apply(&mut self, command: Command<'_>) -> Result<TaskVersion, Error> {
        if command.goal() == Some("") {
            return Err(Error::EmptyGoal);
        }
        let now = SystemTime::now();
        let record = match command {
            Command::Create(goal) => loop {
                let version = TaskVersion {
                    id: TaskId::new(),
                    revision: 1,
                };
                if let Entry::Vacant(slot) = self.tasks.entry(version.id) {
                    break slot.insert(Record {
                        task: Task {
                            version,
                            goal: goal.trim().to_owned(),
                            status: TaskStatus::Open,
                            created_at: now,
                            updated_at: now,
                        },
                        history: Vec::new(),
                    });
                }
            },
            Command::UpdateGoal(version, _)
            | Command::Start(version)
            | Command::RequestReview(version)
            | Command::Complete(version)
            | Command::Cancel(version) => {
                let record = self.tasks.get_mut(&version.id).ok_or(Error::NotFound)?;
                record.task.apply(version.revision, command, now)?;
                record
            }
        };
        let version = record.task.version;
        record.history.push(HistoryEntry {
            revision: version.revision,
            actor: self.actor,
            at: now,
            change: command.change(),
        });
        Ok(version)
    }
}
