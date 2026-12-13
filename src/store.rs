use crate::{
    Access, ActorId, Blockers, Change, Command, CommandId, Cursor, Error, Execution, Executions,
    ExternalRef, HistoryEntry, Page, Relation, Task, TaskId, TaskStatus, TaskVersion,
};
use std::{
    collections::{HashMap, HashSet},
    time::SystemTime,
};

#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Caller {
    pub actor: ActorId,
    pub agent: Option<ActorId>,
}

pub(crate) struct Record {
    pub task: Task,
    pub history: Vec<HistoryEntry>,
    links: Vec<Relation>,
    executions: Executions,
    access: HashMap<ActorId, Access>,
}

#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Intent {
    caller: Caller,
    target: Option<TaskVersion>,
    change: Change,
    related: Option<TaskId>,
    text_hash: Option<[u8; 32]>,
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
            Command::Execution(_, action) => Some(blake3::Hash::from(action.fingerprint())),
            _ => command.goal().map(|goal| blake3::hash(goal.as_bytes())),
        };
        Self {
            caller,
            target: command.target(),
            change: command.change(),
            related: command.relation().map(|link| link.target),
            text_hash: text_hash.map(Into::into),
        }
    }
}

// Each operation sees one consistent view. A writer owns it through receipt publication.
pub(crate) trait Storage {
    fn check_actor(&self, actor: ActorId) -> Result<(), Error>;
    fn access(&self, id: TaskId, actor: ActorId) -> Result<Option<Access>, Error>;
    fn task(&self, id: TaskId) -> Result<Task, Error>;
    fn links(&self, id: TaskId) -> Result<Vec<Relation>, Error>;
    fn receipt(&self, id: CommandId) -> Result<Option<(Intent, TaskVersion)>, Error>;
    fn execution_log(&self, id: TaskId) -> Result<Executions, Error>;
    fn external_bound(&self, reference: &ExternalRef) -> Result<bool, Error>;
    fn executions(&self, caller: Caller, id: TaskId) -> Result<Executions, Error> {
        self.permission(caller, id)?;
        let mut log = self.execution_log(id)?;
        log.refresh(&self.task(id)?);
        Ok(log)
    }
    fn save(
        &mut self,
        task: Task,
        links: Vec<Relation>,
        event: HistoryEntry,
        receipt: Option<(CommandId, Intent)>,
        executions: Option<Executions>,
    ) -> Result<(), Error>;

    fn permission(&self, caller: Caller, id: TaskId) -> Result<Access, Error> {
        let principal = self.access(id, caller.actor)?.ok_or(Error::NotFound)?;
        let Some(agent) = caller.agent else {
            return Ok(principal);
        };
        let agent = self.access(id, agent)?.ok_or(Error::NotFound)?;
        Ok(if principal == Access::Edit && agent == Access::Edit {
            Access::Edit
        } else {
            Access::Read
        })
    }

    fn relations(&self, caller: Caller, id: TaskId) -> Result<Vec<Relation>, Error> {
        self.permission(caller, id)?;
        let mut result = Vec::new();
        for link in self.links(id)? {
            match self.permission(caller, link.target) {
                Ok(_) => result.push(link),
                Err(Error::NotFound) => (),
                Err(e) => return Err(e),
            }
        }
        Ok(result)
    }

    fn blockers(&self, caller: Caller, id: TaskId) -> Result<Blockers, Error> {
        self.permission(caller, id)?;
        let mut result = Blockers::default();
        for link in self.links(id)? {
            if !link.required() || self.task(link.target)?.status == TaskStatus::Completed {
                continue;
            }
            match self.permission(caller, link.target) {
                Ok(_) => result.visible.push(link),
                Err(Error::NotFound) => result.restricted = true,
                Err(e) => return Err(e),
            }
        }
        Ok(result)
    }

    // Hidden edges count for cycle detection, not for disclosure.
    fn reaches(
        &self,
        from: TaskId,
        to: TaskId,
        follow: fn(Relation) -> bool,
    ) -> Result<bool, Error> {
        let mut pending = vec![from];
        let mut visited = HashSet::new();
        while let Some(id) = pending.pop() {
            if id == to {
                return Ok(true);
            }
            if visited.insert(id) {
                pending.extend(
                    self.links(id)?
                        .into_iter()
                        .filter(|edge| follow(*edge))
                        .map(|edge| edge.target),
                );
            }
        }
        Ok(false)
    }

    fn submit(
        &mut self,
        caller: Caller,
        key: Option<CommandId>,
        command: Command<'_>,
    ) -> Result<TaskVersion, Error> {
        // Recheck visibility before replay, but check stale revisions only for new changes.
        let target = command.target();
        let access = target.map(|v| self.permission(caller, v.id)).transpose()?;
        if target.is_none() && caller.agent.is_some() {
            return Err(Error::AgentCreationDenied);
        }
        if let Some(link) = command.relation() {
            self.permission(caller, link.target)?;
        }
        let pending = key.map(|id| (id, Intent::new(caller, command)));
        if let Some((id, intent)) = &pending
            && let Some((previous, version)) = self.receipt(*id)?
        {
            if previous.caller != caller {
                return Err(Error::CommandConflict);
            }
            self.permission(caller, version.id)?;
            return if previous == *intent {
                Ok(version)
            } else {
                Err(Error::CommandConflict)
            };
        }
        let now = SystemTime::now();
        let mut executions = None;
        let (task, links) = if let Some(version) = target {
            if access != Some(Access::Edit) {
                return Err(Error::ReadOnly);
            }
            let id = version.id;
            let mut task = self.task(id)?;
            task.check_edit(version.revision)?;
            let mut links = self.links(id)?;
            match command {
                Command::Assign(_, Some(actor)) => self.check_actor(actor)?,
                Command::Link(_, link) => {
                    if links
                        .iter()
                        .any(|e| e.target == link.target && e.child() == link.child())
                    {
                        return Err(Error::AlreadyLinked);
                    }
                    if (link.child() && self.reaches(link.target, id, Relation::child)?)
                        || (link.required() && self.reaches(link.target, id, Relation::required)?)
                    {
                        return Err(Error::Cycle);
                    }
                    links.push(link);
                }
                Command::Unlink(_, link) => {
                    let i = links
                        .iter()
                        .position(|e| *e == link)
                        .ok_or(Error::NotLinked)?;
                    links.remove(i);
                }
                Command::Execution(_, action) => {
                    if caller.agent.is_some() {
                        return Err(Error::NotOwner);
                    }
                    let mut log = self.execution_log(id)?;
                    match action {
                        Execution::Request { executor, .. } => {
                            self.check_actor(*executor)?;
                            if self.access(id, *executor)? != Some(Access::Edit) {
                                return Err(Error::NotOwner);
                            }
                        }
                        Execution::Claim(request) => {
                            let requester = log.request(*request)?.requester;
                            if self.access(id, requester)? != Some(Access::Edit) {
                                return Err(Error::NotOwner);
                            }
                            for link in &links {
                                if !link.child()
                                    && self.task(link.target)?.status != TaskStatus::Completed
                                {
                                    return Err(Error::Blocked);
                                }
                            }
                        }
                        _ => {}
                    }
                    log.apply(&task, caller.actor, action)?;
                    if let Execution::Connect(_, reference) = action
                        && self.external_bound(reference)?
                    {
                        return Err(Error::ExternalIdConflict);
                    }
                    executions = Some(log);
                }
                Command::Detach(_, reference) => {
                    let mut log = self.execution_log(id)?;
                    log.invalidate(reference);
                    executions = Some(log);
                }
                Command::Complete(_) | Command::Cancel(_) => {
                    if self.execution_log(id)?.active().is_some() {
                        return Err(Error::ActiveRun);
                    }
                    if matches!(command, Command::Complete(_)) && task.required_evidence.is_some() {
                        return Err(Error::EvidenceRequired);
                    }
                }
                _ => {}
            }
            if matches!(
                command,
                Command::Complete(_) | Command::Execution(_, Execution::Accept(_))
            ) {
                let blockers = self.blockers(caller, id)?;
                if blockers.restricted || !blockers.visible.is_empty() {
                    return Err(Error::Blocked);
                }
            }
            task.apply(command, now)?;
            (task, links)
        } else {
            let goal = command
                .goal()
                .filter(|g| !g.is_empty())
                .ok_or(Error::EmptyGoal)?;
            (
                Task::new(TaskId::new(), goal, caller.actor, now),
                Vec::new(),
            )
        };
        let version = task.version;
        let event = HistoryEntry {
            revision: version.revision,
            actor: caller.actor,
            acting_agent: caller.agent,
            at: now,
            change: command.change(),
        };
        self.save(task, links, event, pending, executions)?;
        Ok(version)
    }
}

pub(crate) struct Store {
    pub workspace: ActorId,
    actors: HashSet<ActorId>,
    tasks: HashMap<TaskId, Record>,
    receipts: HashMap<CommandId, (Intent, TaskVersion)>,
}

impl Store {
    pub fn new() -> Self {
        let workspace = ActorId::new();
        Self {
            workspace,
            actors: HashSet::from([workspace]),
            tasks: HashMap::new(),
            receipts: HashMap::new(),
        }
    }

    pub fn register(&mut self) -> ActorId {
        loop {
            let actor = ActorId::new();
            if self.actors.insert(actor) {
                return actor;
            }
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
        self.permission(caller, id)?;
        self.tasks.get(&id).ok_or(Error::NotFound)
    }

    pub fn list(&self, caller: Caller) -> impl Iterator<Item = &Task> {
        self.tasks
            .iter()
            .filter(move |(id, _)| self.permission(caller, **id).is_ok())
            .map(|(_, r)| &r.task)
    }

    pub fn page(
        &self,
        caller: Caller,
        limit: usize,
        after: Option<&Cursor>,
    ) -> Result<Page, Error> {
        let start = Page::check(self.workspace, caller, limit, after)?;
        let mut visible: Vec<_> = self.list(caller).collect();
        let total = visible.len();
        visible.retain(|t| start.is_none_or(|s| (t.goal.as_str(), t.version.id) > s));
        visible.sort_unstable_by(|a, b| a.goal.cmp(&b.goal).then(a.version.id.cmp(&b.version.id)));
        let items = visible.into_iter().take(limit + 1).cloned().collect();
        Ok(Page::finish(self.workspace, caller, limit, total, items))
    }
}

impl Storage for Store {
    fn check_actor(&self, actor: ActorId) -> Result<(), Error> {
        if self.actors.contains(&actor) {
            Ok(())
        } else {
            Err(Error::UnknownActor)
        }
    }
    fn access(&self, id: TaskId, actor: ActorId) -> Result<Option<Access>, Error> {
        Ok(self
            .tasks
            .get(&id)
            .and_then(|r| r.access.get(&actor).copied()))
    }
    fn task(&self, id: TaskId) -> Result<Task, Error> {
        Ok(self.tasks.get(&id).ok_or(Error::NotFound)?.task.clone())
    }
    fn links(&self, id: TaskId) -> Result<Vec<Relation>, Error> {
        Ok(self.tasks.get(&id).ok_or(Error::NotFound)?.links.clone())
    }
    fn receipt(&self, id: CommandId) -> Result<Option<(Intent, TaskVersion)>, Error> {
        Ok(self.receipts.get(&id).cloned())
    }
    fn execution_log(&self, id: TaskId) -> Result<Executions, Error> {
        Ok(self
            .tasks
            .get(&id)
            .ok_or(Error::NotFound)?
            .executions
            .clone())
    }
    fn external_bound(&self, reference: &ExternalRef) -> Result<bool, Error> {
        Ok(self.tasks.values().any(|r| {
            r.executions
                .runs()
                .iter()
                .any(|run| run.external.as_ref() == Some(reference))
        }))
    }
    fn save(
        &mut self,
        task: Task,
        links: Vec<Relation>,
        event: HistoryEntry,
        receipt: Option<(CommandId, Intent)>,
        executions: Option<Executions>,
    ) -> Result<(), Error> {
        let version = task.version;
        if event.change == Change::Created {
            let std::collections::hash_map::Entry::Vacant(slot) = self.tasks.entry(version.id)
            else {
                return Err(Error::Storage);
            };
            slot.insert(Record {
                task,
                links,
                history: vec![event],
                executions: Executions::default(),
                access: HashMap::from([(event.actor, Access::Edit)]),
            });
        } else {
            let record = self.tasks.get_mut(&version.id).ok_or(Error::NotFound)?;
            record.task = task;
            record.links = links;
            record.history.push(event);
            if let Some(log) = executions {
                record.executions = log;
            }
        }
        if let Some((id, intent)) = receipt {
            self.receipts.insert(id, (intent, version));
        }
        Ok(())
    }
}
