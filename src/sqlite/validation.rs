//! Validate one SQLite snapshot before publishing a session. Never replay commands as today's caller.
use super::*;
use crate::{TaskStatus, policy::PolicyLinks};
use std::collections::{HashMap, HashSet};

pub(super) fn invalid(e: rusqlite::Error) -> Error {
    use rusqlite::ErrorCode::*;
    match e.sqlite_error_code() {
        Some(
            DatabaseBusy | DatabaseLocked | SystemIoFailure | DiskFull | ReadOnly | OutOfMemory
            | OperationInterrupted,
        ) => Error::Storage,
        _ => Error::InvalidStore,
    }
}

pub(crate) fn require(ok: bool) -> Result<(), Error> {
    ok.then_some(()).ok_or(Error::InvalidStore)
}

// Only the SDK writes this schema. Compare the same DDL used to create it, including unique keys.
fn structure(tx: &Transaction<'_>, scheduled: bool) -> Result<(), Error> {
    let normalize = |s: &str| s.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut expected: HashSet<_> = [
        SCHEMA,
        EXECUTIONS,
        POLICIES,
        RECEIPT_INDEX,
        if scheduled { SCHEDULES } else { "" },
    ]
    .into_iter()
    .flat_map(|s| s.split(';'))
    .map(str::trim)
    .filter(|s| s.starts_with("CREATE "))
    .map(normalize)
    .collect();
    let mut stmt = tx
        .prepare("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT GLOB 'sqlite_*'")
        .map_err(invalid)?;
    for row in stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(invalid)?
    {
        require(expected.remove(&normalize(&row.map_err(invalid)?)))?;
    }
    require(expected.is_empty())?;
    let mut check = tx.prepare("PRAGMA foreign_key_check").map_err(invalid)?;
    require(!check.exists([]).map_err(invalid)?)?;
    require(tx.query_row("SELECT (SELECT count(*) FROM workspace)=1 AND NOT EXISTS(SELECT 1 FROM permissions WHERE edit NOT IN (0,1))",[],|r| r.get(0)).map_err(invalid)?)
}

pub(crate) struct Fact {
    pub event: HistoryEntry,
    pub intent: Intent,
    pub basis: crate::Basis,
}

pub(crate) struct Trail<'a> {
    pub task: &'a Task,
    pub facts: Vec<Fact>,
    pub actors: &'a HashSet<ActorId>,
}

impl Trail<'_> {
    pub fn version(&self, revision: u64) -> TaskVersion {
        TaskVersion {
            id: self.task.version.id,
            revision,
        }
    }
    pub fn fact(&self, v: TaskVersion) -> Result<&Fact, Error> {
        require(
            v.id == self.task.version.id
                && v.revision > 0
                && v.revision <= self.task.version.revision,
        )?;
        self.facts
            .get((v.revision - 1) as usize)
            .ok_or(Error::InvalidStore)
    }
    pub fn check_basis(
        &self,
        revision: TaskVersion,
        basis: crate::Basis,
        input: crate::Input,
    ) -> Result<(), Error> {
        let mut expected = self.fact(revision)?.basis;
        if input == crate::Input::Goal {
            expected.assignment = None;
        } else {
            require(expected.assignment.is_some())?;
        }
        require(expected == basis)
    }
    pub fn caller(&self, c: Caller) -> bool {
        self.actors.contains(&c.actor) && c.agent.is_none_or(|a| self.actors.contains(&a))
    }
}

fn history<'a>(
    tx: &Transaction<'_>,
    task: &'a Task,
    actors: &'a HashSet<ActorId>,
) -> Result<(Trail<'a>, Vec<Relation>), Error> {
    use Change::*;
    let id = task.version.id;
    let mut trail = Trail {
        task,
        actors,
        facts: Vec::new(),
    };
    let mut stmt = tx
        .prepare_cached(
            "SELECT h.revision,h.event,r.id,r.intent FROM history h
        LEFT JOIN receipts r ON r.task=h.task AND r.revision=h.revision
        WHERE h.task=? ORDER BY h.revision",
        )
        .map_err(invalid)?;
    let mut rows = stmt.query([id.to_string()]).map_err(invalid)?;
    let mut definition = 1;
    let mut assigned = 0;
    let mut assignee = None;
    let mut status = TaskStatus::Open;
    let mut goal_hash = None;
    let mut links = HashMap::new();
    let mut evidence = None;
    let mut attached = HashSet::new();
    while let Some(row) = rows.next().map_err(invalid)? {
        let n = trail.facts.len() as u64 + 1;
        let event: HistoryEntry = decode(row.get(1).map_err(invalid)?)?;
        let _: CommandId = row
            .get::<_, String>(2)
            .map_err(invalid)?
            .parse()
            .map_err(|_| Error::InvalidStore)?;
        let intent: Intent = decode(row.get(3).map_err(invalid)?)?;
        require(
            row.get::<_, i64>(0).map_err(invalid)? == n as i64
                && event.revision == n
                && event.change == intent.change
                && intent.caller.actor == event.actor
                && intent.caller.agent == event.acting_agent
                && trail.caller(intent.caller),
        )?;
        require(
            intent.target == (n > 1).then(|| trail.version(n - 1))
                && (n == 1) == (event.change == Created),
        )?;
        require(intent.related.is_some() == matches!(event.change, Linked(_) | Unlinked(_)))?;
        require(
            intent.text_hash.is_none()
                == matches!(
                    event.change,
                    Started
                        | ReviewRequested
                        | Completed
                        | Cancelled
                        | Assigned(_)
                        | Linked(_)
                        | Unlinked(_)
                ),
        )?;
        if matches!(status, TaskStatus::Cancelled | TaskStatus::Completed) {
            require(matches!(
                event.change,
                PermissionRevoked | EffectConfirmed | EffectNotStarted | Disclosure
            ))?;
        }
        require(
            event.acting_agent.is_none()
                || matches!(event.change, DelegatedChange | Proposed | Disclosure),
        )?;
        let mut edit = |change: Change,
                        related: Option<TaskId>,
                        hash: Option<[u8; 32]>|
         -> Result<(), Error> {
            let mut changes_definition = false;
            match change {
                Created => {
                    require(event.actor == task.created_by && event.at == task.created_at)?;
                    goal_hash = hash;
                }
                GoalUpdated => {
                    goal_hash = hash;
                    changes_definition = true;
                }
                Started => {
                    require(matches!(status, TaskStatus::Open | TaskStatus::InReview))?;
                    status = TaskStatus::InProgress;
                }
                ReviewRequested => {
                    require(status == TaskStatus::InProgress)?;
                    status = TaskStatus::InReview;
                }
                Completed | Accepted(_) => status = TaskStatus::Completed,
                Cancelled => status = TaskStatus::Cancelled,
                Assigned(a) => {
                    require(a != assignee && a.is_none_or(|who| actors.contains(&who)))?;
                    assigned = n;
                    assignee = a;
                }
                ReferenceAttached => require(attached.insert(hash.ok_or(Error::InvalidStore)?))?,
                ReferenceDetached => require(attached.remove(&hash.ok_or(Error::InvalidStore)?))?,
                EvidencePolicyChanged => {
                    evidence = hash;
                    changes_definition = true;
                }
                Linked(kind) | Unlinked(kind) => {
                    let link = Relation::new(kind, related.ok_or(Error::InvalidStore)?);
                    let key = (link.target, link.child());
                    if matches!(change, Linked(_)) {
                        require(links.insert(key, link).is_none())?;
                    } else {
                        require(links.remove(&key) == Some(link))?;
                    }
                    changes_definition = link.required();
                }
                _ => {}
            }
            if changes_definition {
                definition = n;
                if status == TaskStatus::InReview {
                    status = TaskStatus::Open;
                }
            }
            Ok(())
        };
        if matches!(event.change, Approved | DelegatedChange) {
            let Some(PolicyLinks::Edits { steps, .. }) = &intent.policy else {
                return Err(Error::InvalidStore);
            };
            for step in steps {
                edit(step.change, step.target.map(|v| v.id), step.input)?;
            }
        } else {
            edit(event.change, intent.related, intent.text_hash)?;
        }
        let basis = crate::Basis {
            definition: trail.version(definition),
            assignment: assignee.map(|_| assigned),
        };
        trail.facts.push(Fact {
            event,
            intent,
            basis,
        });
    }
    require(
        task.version.revision == trail.facts.len() as u64
            && trail.fact(task.version)?.event.at == task.updated_at
            && task.definition_at == definition
            && task.assigned_at == assigned
            && task.assignee == assignee
            && task.status == status,
    )?;
    require(
        !task.goal.is_empty()
            && task.goal.trim() == task.goal
            && goal_hash == Some(blake3::hash(task.goal.as_bytes()).into()),
    )?;
    require(
        task.required_evidence
            .as_ref()
            .is_none_or(|s| !s.trim().is_empty())
            && match evidence {
                Some(hash) => {
                    hash == crate::Execution::RequireEvidence(task.required_evidence.clone())
                        .fingerprint()
                }
                None => task.required_evidence.is_none(),
            },
    )?;
    require(attached.len() == task.references.len())?;
    for r in &task.references {
        require(
            !r.source().trim().is_empty()
                && !r.key().trim().is_empty()
                && attached.remove(&r.fingerprint()),
        )?;
    }
    let stored = tx.links(id)?;
    for link in &stored {
        require(links.remove(&(link.target, link.child())) == Some(*link))?;
    }
    require(links.is_empty())?;
    Ok((trail, stored))
}

type Graph = HashMap<TaskId, (TaskVersion, TaskStatus, Vec<Relation>)>;
fn acyclic(graph: &Graph, follow: fn(Relation) -> bool) -> Result<(), Error> {
    let mut incoming: HashMap<_, usize> = graph.keys().map(|id| (*id, 0)).collect();
    for (_, status, links) in graph.values() {
        for &edge in links {
            if follow(edge) {
                *incoming.get_mut(&edge.target).ok_or(Error::InvalidStore)? += 1;
                if *status == TaskStatus::Completed && edge.required() {
                    require(graph[&edge.target].1 == TaskStatus::Completed)?;
                }
            }
        }
    }
    let mut ready: Vec<_> = incoming
        .iter()
        .filter_map(|(id, n)| (*n == 0).then_some(*id))
        .collect();
    let mut remaining = graph.len();
    while let Some(id) = ready.pop() {
        remaining -= 1;
        for &edge in &graph[&id].2 {
            if follow(edge) {
                let n = incoming.get_mut(&edge.target).ok_or(Error::InvalidStore)?;
                *n -= 1;
                if *n == 0 {
                    ready.push(edge.target);
                }
            }
        }
    }
    require(remaining == 0)
}

pub(super) fn workspace(tx: &Transaction<'_>, local: ActorId) -> Result<(), Error> {
    let format = check_format(tx)?;
    let scheduled = matches!(format, 6 | 8);
    structure(tx, scheduled)?;
    let mut actors = HashSet::new();
    let mut stmt = tx.prepare("SELECT id FROM actors").map_err(invalid)?;
    for row in stmt
        .query_map([], |r| r.get::<_, String>(0))
        .map_err(invalid)?
    {
        let a: ActorId = row
            .map_err(invalid)?
            .parse()
            .map_err(|_| Error::InvalidStore)?;
        actors.insert(a);
    }
    require(actors.contains(&local))?;
    let mut graph = Graph::new();
    let mut targets = Vec::new();
    let mut bindings = 0i64;
    let mut unknown = 0i64;
    let mut stmt = tx.prepare("SELECT id,body FROM tasks").map_err(invalid)?;
    let mut rows = stmt.query([]).map_err(invalid)?;
    while let Some(row) = rows.next().map_err(invalid)? {
        let id = row
            .get::<_, String>(0)
            .map_err(invalid)?
            .parse()
            .map_err(|_| Error::InvalidStore)?;
        let task = decode_task(id, row.get(1).map_err(invalid)?)?;
        let (trail, links) = history(tx, &task, &actors)?;
        let log = tx.execution_log(id)?;
        let ledger = tx.ledger(id)?;
        log.validate(&trail, format >= 7)?;
        #[cfg(feature = "schedule")]
        let book = tx.schedule_book(id)?;
        #[cfg(feature = "schedule")]
        book.validate(&trail, &log, scheduled)?;
        ledger.validate(
            &trail,
            &mut targets,
            #[cfg(feature = "schedule")]
            &book,
            #[cfg(feature = "schedule")]
            scheduled,
        )?;
        for run in log.runs() {
            if let Some(r) = &run.external {
                let mut binding=tx.prepare_cached("SELECT 1 FROM bindings WHERE source=? AND external_key=? AND task=? AND revision=?").map_err(invalid)?;
                require(
                    binding
                        .exists(params![
                            r.source(),
                            r.key(),
                            id.to_string(),
                            run.id.0.revision as i64
                        ])
                        .map_err(invalid)?,
                )?;
                bindings += 1;
            }
        }
        let mut seen = HashSet::new();
        for identity in ledger.unknown() {
            require(
                seen.insert(identity)
                    && tx
                        .prepare_cached("SELECT 1 FROM uncertain WHERE identity=? AND task=?")
                        .map_err(invalid)?
                        .exists(params![identity.as_slice(), id.to_string()])
                        .map_err(invalid)?,
            )?;
            unknown += 1;
        }
        graph.insert(id, (task.version, task.status, links));
    }
    require(
        tx.query_row(
            "SELECT (SELECT count(*) FROM bindings)=? AND (SELECT count(*) FROM uncertain)=?",
            params![bindings, unknown],
            |r| r.get(0),
        )
        .map_err(invalid)?,
    )?;
    for v in targets {
        require(
            v.revision > 0
                && graph
                    .get(&v.id)
                    .is_some_and(|(last, _, _)| last.revision >= v.revision),
        )?;
    }
    acyclic(&graph, Relation::child)?;
    acyclic(&graph, Relation::required)
}
