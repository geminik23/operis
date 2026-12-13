use crate::{
    Access, ActorId, Blockers, Candidate, Change, Claim, ClaimMode, Command, CommandId, Cursor,
    Disclosure, Error, Execution, Executions, ExternalRef, HistoryEntry, Outcome, Output, Page,
    Policy, Proposal, Relation, Request, RequestId, RequestState, Review, Run, RunId, Task, TaskId,
    TaskStatus, TaskVersion,
    policy::{Ledger, ReviewContext},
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
    ledger: Ledger,
    #[cfg(feature = "schedule")]
    schedules: crate::schedule::ScheduleBook,
    access: HashMap<ActorId, Access>,
}

#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Intent {
    pub(crate) caller: Caller,
    pub(crate) target: Option<TaskVersion>,
    pub(crate) change: Change,
    pub(crate) related: Option<TaskId>,
    pub(crate) text_hash: Option<[u8; 32]>,
    #[cfg(feature = "sqlite")]
    #[serde(default)]
    pub(crate) policy: Option<crate::policy::PolicyLinks>,
    #[cfg(all(feature = "sqlite", feature = "schedule"))]
    #[serde(default)]
    pub(crate) scheduled_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl Intent {
    fn new(caller: Caller, command: Command<'_>) -> Self {
        let text_hash = match command {
            Command::Attach(_, reference) | Command::Detach(_, reference) => {
                Some(blake3::Hash::from(reference.fingerprint()))
            }
            Command::Execution(_, action) => Some(blake3::Hash::from(action.fingerprint())),
            Command::Policy(_, action) => Some(blake3::Hash::from(action.fingerprint())),
            #[cfg(feature = "schedule")]
            Command::Schedule(_, action) => Some(blake3::Hash::from(action.fingerprint())),
            _ => command.goal().map(|goal| blake3::hash(goal.as_bytes())),
        };
        Self {
            caller,
            target: command.target(),
            change: command.change(),
            related: command.relation().map(|link| link.target),
            text_hash: text_hash.map(Into::into),
            #[cfg(feature = "sqlite")]
            policy: match command {
                Command::Policy(_, action) => action.links(),
                _ => None,
            },
            #[cfg(all(feature = "sqlite", feature = "schedule"))]
            scheduled_at: match command {
                Command::Schedule(
                    _,
                    crate::schedule::Schedule::Add { at, .. }
                    | crate::schedule::Schedule::Replace { at, .. },
                ) => Some(*at),
                _ => None,
            },
        }
    }
}

#[derive(Default)]
pub(crate) struct Updates {
    pub executions: Option<Executions>,
    pub ledger: Option<Ledger>,
    #[cfg(feature = "schedule")]
    pub schedules: Option<crate::schedule::ScheduleBook>,
}

// One read view per inspection or claim. Do not fetch previous outputs, grants or prerequisites per request.
struct ClaimChecks<'a, S> {
    store: &'a S,
    task: &'a Task,
    links: &'a [Relation],
    active: Option<&'a Run>,
    succeeded: HashSet<u64>,
    prerequisites: Option<bool>,
    #[cfg(feature = "schedule")]
    schedule: Option<(crate::schedule::ScheduleBook, Ledger)>,
    #[cfg(feature = "schedule")]
    now: SystemTime,
}

impl<'a, S: Storage> ClaimChecks<'a, S> {
    fn new(
        store: &'a S,
        task: &'a Task,
        links: &'a [Relation],
        log: &'a Executions,
        _now: SystemTime,
    ) -> Self {
        Self {
            store,
            task,
            links,
            active: log.active(),
            succeeded: log
                .runs()
                .iter()
                .filter(|r| matches!(r.outcome, Some(Outcome::Succeeded { .. })))
                .map(|r| r.request.0.revision)
                .collect(),
            prerequisites: None,
            #[cfg(feature = "schedule")]
            schedule: None,
            #[cfg(feature = "schedule")]
            now: _now,
        }
    }
    fn state(&mut self, r: &Request) -> Result<RequestState, Error> {
        use RequestState::*;
        if r.cancelled {
            return Ok(Cancelled);
        }
        if self.succeeded.contains(&r.id.0.revision) {
            return Ok(Succeeded);
        }
        if let Some(run) = self.active {
            return Ok(if run.request != r.id {
                Unavailable(Error::ActiveRun)
            } else if run.accepted() {
                Active(run.id)
            } else {
                Unconfirmed(run.id)
            });
        }
        if let Err(e) = self.task.check_open() {
            return Ok(Unavailable(e));
        }
        let id = self.task.version.id;
        if self.store.access(id, r.requester)? != Some(Access::Edit) {
            return Ok(Unavailable(Error::NotOwner));
        }
        #[cfg(feature = "schedule")]
        if let Some(occurrence) = r.occurrence {
            if self.schedule.is_none() {
                self.schedule = Some((self.store.schedule_book(id)?, self.store.ledger(id)?));
            }
            let (book, ledger) = self.schedule.as_ref().ok_or(Error::InvalidStore)?;
            match crate::schedule::check_claim(book, ledger, self.task, r, occurrence, self.now) {
                Ok(()) => (),
                Err(
                    e @ (Error::ScheduleInactive
                    | Error::ScheduleChanged
                    | Error::PermissionDenied
                    | Error::OutdatedInput),
                ) => return Ok(Unavailable(e)),
                Err(e) => return Err(e),
            }
        }
        if !r.current(self.task) {
            return Ok(Unavailable(Error::OutdatedInput));
        }
        if self.prerequisites.is_none() {
            let mut complete = true;
            for link in self.links {
                if !link.child() && self.store.task(link.target)?.status != TaskStatus::Completed {
                    complete = false;
                    break;
                }
            }
            self.prerequisites = Some(complete);
        }
        Ok(if self.prerequisites == Some(true) {
            Ready
        } else {
            Unavailable(Error::Blocked)
        })
    }
}

// Each operation sees one consistent view. A writer owns it through receipt publication.
pub(crate) trait Storage: Sized {
    #[cfg(feature = "schedule")]
    fn schedule_book(&self, id: TaskId) -> Result<crate::schedule::ScheduleBook, Error>;
    #[cfg(feature = "schedule")]
    fn schedules(
        &self,
        caller: Caller,
        id: TaskId,
    ) -> Result<crate::schedule::ScheduleBook, Error> {
        self.permission(caller, id)?;
        if caller.agent.is_some() {
            return Err(Error::PermissionDenied);
        }
        let mut book = self.schedule_book(id)?;
        book.close(self.task(id)?.status);
        Ok(book)
    }
    fn ledger(&self, id: TaskId) -> Result<Ledger, Error>;
    fn uncertain(&self, identity: [u8; 32]) -> Result<bool, Error>;

    fn review(&self, caller: Caller, id: TaskId) -> Result<Review, Error> {
        self.permission(caller, id)?;
        self.ledger(id)?.view(self, &self.task(id)?, caller)
    }

    fn preview(
        &self,
        caller: Caller,
        version: TaskVersion,
        proposal: &Proposal,
    ) -> Result<(), Error> {
        if self.permission(caller, version.id)? != Access::Edit {
            return Err(Error::ReadOnly);
        }
        let mut task = self.task(version.id)?;
        task.check_edit(version.revision)?;
        ReviewContext {
            store: self,
            caller,
            task: &mut task,
            links: &mut self.links(version.id)?,
            ledger: &mut self.ledger(version.id)?,
            now: SystemTime::now(),
        }
        .preview(caller, proposal)
    }

    fn disclose(
        &mut self,
        caller: Caller,
        key: CommandId,
        version: TaskVersion,
        d: &Disclosure,
    ) -> Result<Output, Error> {
        self.commit(
            caller,
            Some(key),
            Command::Policy(version, &Policy::Disclose(d.clone())),
        )?
        .1
        .ok_or(Error::PermissionDenied)
    }
    fn check_actor(&self, actor: ActorId) -> Result<(), Error>;
    fn access(&self, id: TaskId, actor: ActorId) -> Result<Option<Access>, Error>;
    fn task(&self, id: TaskId) -> Result<Task, Error>;
    fn links(&self, id: TaskId) -> Result<Vec<Relation>, Error>;
    fn receipt(&self, id: CommandId) -> Result<Option<(Intent, TaskVersion)>, Error>;
    fn execution_log(&self, id: TaskId) -> Result<Executions, Error>;
    fn external_bound(&self, reference: &ExternalRef) -> Result<bool, Error>;
    fn executions(&self, caller: Caller, id: TaskId) -> Result<Executions, Error> {
        self.permission(caller, id)?;
        if caller.agent.is_some() {
            return Err(Error::PermissionDenied);
        }
        let mut log = self.execution_log(id)?;
        #[cfg(feature = "schedule")]
        let schedules = if log.requests().iter().any(|r| r.occurrence.is_some()) {
            Some(self.schedule_book(id)?)
        } else {
            None
        };
        log.refresh(
            &self.task(id)?,
            #[cfg(feature = "schedule")]
            schedules.as_ref(),
        );
        Ok(log)
    }
    fn save(
        &mut self,
        task: Task,
        links: Vec<Relation>,
        event: HistoryEntry,
        receipt: Option<(CommandId, Intent)>,
        updates: Updates,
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

    fn validate_edit(
        &self,
        id: TaskId,
        links: &mut Vec<Relation>,
        command: Command<'_>,
    ) -> Result<(), Error> {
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
            _ => {}
        }
        Ok(())
    }

    fn candidates(&self, caller: Caller, version: TaskVersion) -> Result<Vec<Candidate>, Error> {
        let access = self.permission(caller, version.id)?;
        if caller.agent.is_some() {
            return Err(Error::PermissionDenied);
        }
        if access != Access::Edit {
            return Err(Error::ReadOnly);
        }
        let task = self.task(version.id)?;
        if task.version != version {
            return Err(Error::StaleRevision {
                current: task.version.revision,
            });
        }
        let log = self.execution_log(version.id)?;
        let links = self.links(version.id)?;
        let mut checks = ClaimChecks::new(self, &task, &links, &log, SystemTime::now());
        log.requests()
            .iter()
            .filter(|r| r.executor == caller.actor)
            .map(|r| {
                Ok(Candidate {
                    request: r.id,
                    operation: r.operation.clone(),
                    state: checks.state(r)?,
                })
            })
            .collect()
    }

    fn claim(
        &mut self,
        caller: Caller,
        key: CommandId,
        v: TaskVersion,
        request: RequestId,
        mode: ClaimMode,
    ) -> Result<Claim, Error> {
        let action = match mode {
            ClaimMode::Local => Execution::ClaimLocal(request),
            ClaimMode::External => Execution::Claim(request),
        };
        match self.submit(caller, Some(key), Command::Execution(v, &action)) {
            Ok(v) => Ok(Claim::Acquired(RunId(v))),
            Err(Error::ClaimReplayed(run)) => Ok(Claim::Replayed(run)),
            Err(e) => Err(e),
        }
    }

    fn submit(
        &mut self,
        caller: Caller,
        key: Option<CommandId>,
        command: Command<'_>,
    ) -> Result<TaskVersion, Error> {
        if matches!(command, Command::Policy(_, Policy::Disclose(_))) {
            return Err(Error::PermissionDenied);
        }
        self.commit(caller, key, command)
            .map(|(version, _)| version)
    }

    fn commit(
        &mut self,
        caller: Caller,
        key: Option<CommandId>,
        command: Command<'_>,
    ) -> Result<(TaskVersion, Option<Output>), Error> {
        // Recheck visibility before replay, but check stale revisions only for new changes.
        let target = command.target();
        let access = target.map(|v| self.permission(caller, v.id)).transpose()?;
        if target.is_none() && caller.agent.is_some() {
            return Err(Error::AgentCreationDenied);
        }
        if let Some(link) = command.relation() {
            self.permission(caller, link.target)?;
        }
        if let Command::Policy(_, action) = command {
            for related in action.targets() {
                self.permission(caller, related.id)?;
            }
        }
        let pending = key.map(|id| (id, Intent::new(caller, command)));
        if let Some((id, intent)) = &pending
            && let Some((previous, version)) = self.receipt(*id)?
        {
            if previous.caller != caller {
                return Err(Error::CommandConflict);
            }
            self.permission(caller, version.id)?;
            if previous != *intent {
                return Err(Error::CommandConflict);
            }
            // A historical receipt is never another dispatch or another release of data.
            return match command {
                Command::Execution(_, Execution::Claim(_) | Execution::ClaimLocal(_)) => {
                    Err(Error::ClaimReplayed(RunId(version)))
                }
                Command::Policy(_, Policy::Begin { .. }) => Err(Error::ReconciliationRequired),
                Command::Policy(_, Policy::Disclose(_)) => Err(Error::PermissionDenied),
                _ => Ok((version, None)),
            };
        }
        let now = SystemTime::now();
        let mut updates = Updates::default();
        let mut disclosed = None;
        let (task, links) = if let Some(version) = target {
            if access != Some(Access::Edit)
                && !matches!(command, Command::Policy(_, Policy::Disclose(_)))
            {
                return Err(Error::ReadOnly);
            }
            let id = version.id;
            let mut task = self.task(id)?;
            if matches!(
                command,
                Command::Policy(
                    _,
                    Policy::Resolve { .. } | Policy::Revoke(_) | Policy::Disclose(_)
                )
            ) {
                if task.version != version {
                    return Err(Error::StaleRevision {
                        current: task.version.revision,
                    });
                }
            } else {
                task.check_edit(version.revision)?;
            }
            if caller.agent.is_some()
                && !matches!(command, Command::Policy(..) | Command::Execution(..))
            {
                return Err(Error::PermissionDenied);
            }
            let mut links = self.links(id)?;
            self.validate_edit(id, &mut links, command)?;
            match command {
                Command::Policy(_, action) => {
                    let mut log = self.ledger(id)?;
                    disclosed = ReviewContext {
                        store: self,
                        caller,
                        task: &mut task,
                        links: &mut links,
                        ledger: &mut log,
                        now,
                    }
                    .apply(action)?;
                    #[cfg(feature = "schedule")]
                    if matches!(
                        action,
                        Policy::Grant(crate::Grant {
                            permission: crate::Permission::Schedule(_),
                            ..
                        })
                    ) {
                        // A scheduled grant already carries input state that a non-scheduling writer cannot preserve.
                        updates.schedules = Some(self.schedule_book(id)?);
                    }
                    updates.ledger = Some(log);
                }
                #[cfg(feature = "schedule")]
                Command::Schedule(_, action) => {
                    if task.created_by != caller.actor {
                        return Err(Error::NotOwner);
                    }
                    updates = crate::schedule::stage(self, caller, &task, action, now)?;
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
                        Execution::Claim(request) | Execution::ClaimLocal(request) => {
                            let request = log.request(*request)?;
                            if request.executor != caller.actor {
                                return Err(Error::NotOwner);
                            }
                            match ClaimChecks::new(self, &task, &links, &log, now).state(request)? {
                                RequestState::Ready => (),
                                RequestState::Active(_) | RequestState::Unconfirmed(_) => {
                                    return Err(Error::ActiveRun);
                                }
                                RequestState::Succeeded | RequestState::Cancelled => {
                                    return Err(Error::InvalidExecution);
                                }
                                RequestState::Unavailable(e) => return Err(e),
                            }
                        }
                        #[cfg(feature = "schedule")]
                        Execution::Accept(run) => {
                            if let Some(occurrence) =
                                log.request(log.run(*run)?.request)?.occurrence
                            {
                                let book = self.schedule_book(id)?;
                                book.check_current(occurrence)?;
                                if !matches!(
                                    book.occurrence(occurrence)?.rule.trigger,
                                    crate::schedule::Trigger::Once(_)
                                ) {
                                    return Err(Error::InvalidExecution);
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
                    updates.executions = Some(log);
                }
                Command::Detach(_, reference) => {
                    let mut log = self.execution_log(id)?;
                    log.invalidate(reference);
                    updates.executions = Some(log);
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
                if self.ledger(id)?.unknown().next().is_some() {
                    return Err(Error::ReconciliationRequired);
                }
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
        self.save(task, links, event, pending, updates)?;
        Ok((version, disclosed))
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
    #[cfg(feature = "schedule")]
    fn schedule_book(&self, id: TaskId) -> Result<crate::schedule::ScheduleBook, Error> {
        Ok(self
            .tasks
            .get(&id)
            .ok_or(Error::NotFound)?
            .schedules
            .clone())
    }
    fn ledger(&self, id: TaskId) -> Result<Ledger, Error> {
        Ok(self.tasks.get(&id).ok_or(Error::NotFound)?.ledger.clone())
    }
    fn uncertain(&self, identity: [u8; 32]) -> Result<bool, Error> {
        Ok(self
            .tasks
            .values()
            .any(|r| r.ledger.unknown().any(|digest| digest == identity)))
    }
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
        updates: Updates,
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
                ledger: Ledger::default(),
                #[cfg(feature = "schedule")]
                schedules: Default::default(),
                access: HashMap::from([(event.actor, Access::Edit)]),
            });
        } else {
            let record = self.tasks.get_mut(&version.id).ok_or(Error::NotFound)?;
            record.task = task;
            record.links = links;
            record.history.push(event);
            #[cfg(feature = "schedule")]
            if let Some(book) = updates.schedules {
                record.schedules = book;
            }
            if let Some(log) = updates.ledger {
                record.ledger = log;
            }
            if let Some(log) = updates.executions {
                record.executions = log;
            }
        }
        if let Some((id, intent)) = receipt {
            self.receipts.insert(id, (intent, version));
        }
        Ok(())
    }
}
