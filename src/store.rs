use crate::{
    Access, ActorId, Blockers, Change, Command, CommandId, Error, HistoryEntry, Relation, Task,
    TaskId, TaskStatus, TaskVersion,
};
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    time::SystemTime,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Caller {
    pub actor: ActorId,
    pub agent: Option<ActorId>,
}

pub(crate) struct Record {
    pub task: Task,
    pub history: Vec<HistoryEntry>,
    links: Vec<Relation>,
    access: HashMap<ActorId, Access>,
}

impl Record {
    fn access(&self, caller: Caller) -> Option<Access> {
        let principal = *self.access.get(&caller.actor)?;
        let Some(agent) = caller.agent else {
            return Some(principal);
        };
        let agent = *self.access.get(&agent)?;
        Some(if principal == Access::Edit && agent == Access::Edit {
            Access::Edit
        } else {
            Access::Read
        })
    }
}

#[derive(PartialEq, Eq)]
struct Intent {
    caller: Caller,
    target: Option<TaskVersion>,
    change: Change,
    related: Option<TaskId>,
    text_hash: Option<blake3::Hash>,
}

impl Intent {
    fn new(caller: Caller, command: Command<'_>) -> Self {
        let text_hash = match command {
            Command::Attach(_, reference) | Command::Detach(_, reference) => {
                // Separate opaque components even if their concatenations match.
                let mut hash = blake3::Hasher::new();
                hash.update(&(reference.source().len() as u64).to_le_bytes());
                hash.update(reference.source().as_bytes());
                hash.update(reference.key().as_bytes());
                Some(hash.finalize())
            }
            _ => command.goal().map(|goal| blake3::hash(goal.as_bytes())),
        };
        Self {
            caller,
            target: command.target(),
            change: command.change(),
            related: command.relation().map(|link| link.target),
            text_hash,
        }
    }
}

#[derive(Default)]
pub(crate) struct Store {
    actors: HashSet<ActorId>,
    tasks: HashMap<TaskId, Record>,
    receipts: HashMap<CommandId, (Intent, TaskVersion)>,
}

impl Store {
    pub fn register(&mut self) -> ActorId {
        loop {
            let actor = ActorId::new();
            if self.actors.insert(actor) {
                return actor;
            }
        }
    }

    pub fn check_actor(&self, actor: ActorId) -> Result<(), Error> {
        if self.actors.contains(&actor) {
            Ok(())
        } else {
            Err(Error::UnknownActor)
        }
    }

    pub fn set_access(
        &mut self,
        id: TaskId,
        actor: ActorId,
        access: Option<Access>,
    ) -> Result<(), Error> {
        self.check_actor(actor)?;
        let record = self.tasks.get_mut(&id).ok_or(Error::NotFound)?;
        if let Some(access) = access {
            record.access.insert(actor, access);
        } else {
            record.access.remove(&actor);
        }
        Ok(())
    }

    pub fn read(&self, caller: Caller, id: TaskId) -> Result<&Record, Error> {
        self.tasks
            .get(&id)
            .filter(|r| r.access(caller).is_some())
            .ok_or(Error::NotFound)
    }

    pub fn list(&self, caller: Caller) -> impl Iterator<Item = &Task> {
        self.tasks
            .values()
            .filter(move |r| r.access(caller).is_some())
            .map(|r| &r.task)
    }

    pub fn relations(&self, caller: Caller, id: TaskId) -> Result<Vec<Relation>, Error> {
        Ok(self
            .read(caller, id)?
            .links
            .iter()
            .copied()
            .filter(|link| self.read(caller, link.target).is_ok())
            .collect())
    }

    fn unfinished<'a>(&'a self, record: &'a Record) -> impl Iterator<Item = Relation> + 'a {
        record.links.iter().copied().filter(|link| {
            link.required() && self.tasks[&link.target].task.status != TaskStatus::Completed
        })
    }

    pub fn blockers(&self, caller: Caller, id: TaskId) -> Result<Blockers, Error> {
        let mut result = Blockers::default();
        for link in self.unfinished(self.read(caller, id)?) {
            if self.read(caller, link.target).is_ok() {
                result.visible.push(link);
            } else {
                result.restricted = true;
            }
        }
        Ok(result)
    }

    // Check containment and completion waits independently, including paths hidden from the caller.
    fn reaches(&self, from: TaskId, to: TaskId, follow: fn(Relation) -> bool) -> bool {
        let mut pending = vec![from];
        let mut visited = HashSet::new();
        while let Some(id) = pending.pop() {
            if id == to {
                return true;
            }
            if visited.insert(id) {
                pending.extend(
                    self.tasks[&id]
                        .links
                        .iter()
                        .filter(|edge| follow(**edge))
                        .map(|edge| edge.target),
                );
            }
        }
        false
    }

    fn validate(&self, record: &Record, command: Command<'_>) -> Result<(), Error> {
        let id = record.task.version.id;
        match command {
            Command::Assign(_, Some(actor)) => self.check_actor(actor)?,
            Command::Link(_, link) => {
                if record
                    .links
                    .iter()
                    .any(|edge| edge.target == link.target && edge.child() == link.child())
                {
                    return Err(Error::AlreadyLinked);
                }
                if (link.child() && self.reaches(link.target, id, Relation::child))
                    || (link.required() && self.reaches(link.target, id, Relation::required))
                {
                    return Err(Error::Cycle);
                }
            }
            Command::Unlink(_, link) if !record.links.contains(&link) => {
                return Err(Error::NotLinked);
            }
            Command::Complete(_) if self.unfinished(record).next().is_some() => {
                return Err(Error::Blocked);
            }
            _ => {}
        }
        Ok(())
    }

    pub fn submit(
        &mut self,
        caller: Caller,
        key: Option<CommandId>,
        command: Command<'_>,
    ) -> Result<TaskVersion, Error> {
        // Check both ends before examining receipts, revisions, or the existence of a link.
        let target = command.target();
        if let Some(version) = target {
            self.read(caller, version.id)?;
        } else if caller.agent.is_some() {
            return Err(Error::AgentCreationDenied);
        }
        if let Some(link) = command.relation() {
            self.read(caller, link.target)?;
        }
        let pending = key.map(|id| (id, Intent::new(caller, command)));
        if let Some((id, intent)) = &pending
            && let Some((previous, version)) = self.receipts.get(id)
        {
            if previous.caller != caller {
                return Err(Error::CommandConflict);
            }
            self.read(caller, version.id)?;
            return if previous == intent {
                Ok(*version)
            } else {
                Err(Error::CommandConflict)
            };
        }
        let now = SystemTime::now();
        let record = if let Some(version) = target {
            let existing = self.read(caller, version.id)?;
            if existing.access(caller) != Some(Access::Edit) {
                return Err(Error::ReadOnly);
            }
            existing.task.check_edit(version.revision)?;
            self.validate(existing, command)?;
            let record = self.tasks.get_mut(&version.id).ok_or(Error::NotFound)?;
            record.task.apply(command, now)?;
            match command {
                Command::Link(_, link) => record.links.push(link),
                Command::Unlink(_, link) => record.links.retain(|edge| *edge != link),
                _ => {}
            }
            record
        } else {
            let goal = command
                .goal()
                .filter(|goal| !goal.is_empty())
                .ok_or(Error::EmptyGoal)?;
            loop {
                let id = TaskId::new();
                if let Entry::Vacant(slot) = self.tasks.entry(id) {
                    let access = HashMap::from([(caller.actor, Access::Edit)]);
                    break slot.insert(Record {
                        task: Task::new(id, goal, caller.actor, now),
                        history: Vec::new(),
                        links: Vec::new(),
                        access,
                    });
                }
            }
        };
        let version = record.task.version;
        record.history.push(HistoryEntry {
            revision: version.revision,
            actor: caller.actor,
            acting_agent: caller.agent,
            at: now,
            change: command.change(),
        });
        if let Some((id, intent)) = pending {
            self.receipts.insert(id, (intent, version));
        }
        Ok(version)
    }
}
