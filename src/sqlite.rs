//! One durable workspace per SQLite file. The connection thread never runs host callbacks.
use crate::{
    Access, ActorId, Blockers, Change, Command, CommandId, Cursor, Disclosure, Error, Executions,
    ExternalRef, HistoryEntry, Output, Page, Proposal, Relation, Review, Task, TaskId, TaskVersion,
    policy::Ledger,
    store::{Caller, Intent, Storage, Updates},
};
use std::{path::Path, time::Duration};
use tokio_rusqlite::{
    Connection,
    rusqlite::{self, OptionalExtension, Transaction, TransactionBehavior, params},
};

pub(crate) mod validation;

const SCHEMA: &str = "
CREATE TABLE actors(id TEXT PRIMARY KEY NOT NULL);
CREATE TABLE workspace(local_actor TEXT NOT NULL REFERENCES actors(id));
CREATE TABLE tasks(id TEXT PRIMARY KEY NOT NULL, body TEXT NOT NULL, links TEXT NOT NULL,
    goal TEXT GENERATED ALWAYS AS (json_extract(body, '$.goal')) VIRTUAL NOT NULL);
CREATE INDEX ordered_tasks ON tasks(goal,id);
CREATE TABLE permissions(actor TEXT REFERENCES actors(id), task TEXT REFERENCES tasks(id), edit INTEGER NOT NULL, PRIMARY KEY(actor,task)) WITHOUT ROWID;
CREATE TABLE history(task TEXT REFERENCES tasks(id), revision INTEGER, event TEXT NOT NULL, PRIMARY KEY(task,revision)) WITHOUT ROWID;
CREATE TABLE receipts(id TEXT PRIMARY KEY NOT NULL, intent TEXT NOT NULL, task TEXT NOT NULL, revision INTEGER NOT NULL,
    FOREIGN KEY(task,revision) REFERENCES history(task,revision));
PRAGMA application_id = 1330664019;";
const EXECUTIONS: &str = "CREATE TABLE executions(task TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id), body TEXT NOT NULL);
CREATE TABLE bindings(source TEXT, external_key TEXT, task TEXT NOT NULL REFERENCES tasks(id), revision INTEGER NOT NULL,
PRIMARY KEY(source, external_key), FOREIGN KEY(task, revision) REFERENCES history(task, revision)) WITHOUT ROWID;";
const POLICIES: &str = "CREATE TABLE policies(task TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id), body TEXT NOT NULL);
CREATE TABLE uncertain(identity BLOB PRIMARY KEY NOT NULL, task TEXT NOT NULL REFERENCES tasks(id));
CREATE INDEX uncertain_task ON uncertain(task);";
const SCHEDULES: &str = "CREATE TABLE schedules(task TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id), body TEXT NOT NULL);";
const RECEIPT_INDEX: &str = "CREATE UNIQUE INDEX receipt_version ON receipts(task,revision);";

fn storage(error: rusqlite::Error) -> Error {
    use rusqlite::ErrorCode::{DatabaseCorrupt, NotADatabase};
    match error.sqlite_error_code() {
        Some(DatabaseCorrupt | NotADatabase) => Error::InvalidStore,
        _ => Error::Storage,
    }
}
fn encode(value: &impl serde::Serialize) -> Result<String, Error> {
    serde_json::to_string(value).map_err(|_| Error::Storage)
}
fn decode<T: serde::de::DeserializeOwned>(text: String) -> Result<T, Error> {
    serde_json::from_str(&text).map_err(|_| Error::InvalidStore)
}

fn decode_task(id: TaskId, body: String) -> Result<Task, Error> {
    let task: Task = decode(body)?;
    if task.version.id != id
        || task.version.revision == 0
        || task.version.revision > i64::MAX as u64
    {
        return Err(Error::InvalidStore);
    }
    Ok(task)
}

fn initialize(conn: &mut rusqlite::Connection, create: bool) -> Result<ActorId, Error> {
    conn.busy_timeout(Duration::from_secs(5)).map_err(storage)?;
    conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")
        .map_err(storage)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(storage)?;
    let app: i64 = tx
        .query_row("PRAGMA application_id", [], |r| r.get(0))
        .map_err(storage)?;
    let format: i64 = tx
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(storage)?;
    let local = match (app, format) {
        (0, 0)
            if create
                && tx
                    .query_row("SELECT NOT EXISTS(SELECT 1 FROM sqlite_schema)", [], |r| {
                        r.get::<_, bool>(0)
                    })
                    .map_err(storage)? =>
        {
            let local = ActorId::new();
            tx.execute_batch(SCHEMA).map_err(storage)?;
            tx.execute("INSERT INTO actors VALUES (?)", [local.to_string()])
                .map_err(storage)?;
            tx.execute("INSERT INTO workspace VALUES (?)", [local.to_string()])
                .map_err(storage)?;
            local
        }
        (1330664019, 1..=8)
            if !create && (!matches!(format, 4 | 6 | 8) || cfg!(feature = "schedule")) =>
        {
            let id: String = tx
                .query_row(
                    "SELECT local_actor FROM workspace JOIN actors ON id=local_actor",
                    [],
                    |r| r.get(0),
                )
                .map_err(validation::invalid)?;
            id.parse().map_err(|_| Error::InvalidStore)?
        }
        _ => return Err(Error::InvalidStore),
    };
    if format < 2 {
        tx.execute_batch(EXECUTIONS).map_err(validation::invalid)?;
    }
    if format < 3 {
        tx.execute_batch(POLICIES).map_err(validation::invalid)?;
    }

    if format < 5 {
        tx.execute_batch(RECEIPT_INDEX)
            .map_err(validation::invalid)?;
        tx.pragma_update(None, "user_version", if format == 4 { 6 } else { 5 })
            .map_err(storage)?;
    }
    validation::workspace(&tx, local)?;
    tx.commit().map_err(|_| Error::OutcomeUnknown)?;
    Ok(local)
}

// Another connection may have enabled scheduling since this file was opened.
fn check_format(tx: &Transaction<'_>) -> Result<i64, Error> {
    let version: i64 = tx
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(storage)?;
    if matches!(version, 5 | 7) || (matches!(version, 6 | 8) && cfg!(feature = "schedule")) {
        Ok(version)
    } else {
        Err(Error::InvalidStore)
    }
}

/// Trusted host handle. Each open file uses a dedicated SQLite connection thread.
pub struct Sqlite {
    local: SqliteSession,
}

/// A scoped async handle. Reads return owned values, not references into a global snapshot.
#[derive(Clone)]
pub struct SqliteSession {
    connection: Connection,
    workspace: ActorId,
    caller: Caller,
}

impl Sqlite {
    /// Create a new workspace exclusively. Even an empty existing file is never reused.
    pub async fn create(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::connect(path.as_ref(), true).await
    }

    /// Reopen an existing workspace without creating or initializing a missing or empty file.
    /// Checks stored relationships and upgrades compatible formats before returning a session.
    /// A format or consistency error leaves the workspace unmodified. Do not fall back to creation.
    /// Compare the local actor with the identity retained by your host before resuming work.
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::connect(path.as_ref(), false).await
    }

    async fn connect(path: &Path, create: bool) -> Result<Self, Error> {
        if path.as_os_str().is_empty() || path == Path::new(":memory:") {
            return Err(Error::InvalidStore);
        }
        // Reserve the path exclusively on the connection thread, not on the host executor.
        let path = path.to_owned();
        let connection = Connection::open_in_memory().await.map_err(storage)?;
        let actor = connection
            .call_raw(move |conn| {
                if create {
                    std::fs::File::create_new(&path).map_err(|_| Error::Storage)?;
                }
                *conn = rusqlite::Connection::open_with_flags(
                    path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
                )
                .map_err(storage)?;
                initialize(conn, create)
            })
            .await
            .map_err(|_| Error::Storage)??;
        Ok(Self {
            local: SqliteSession {
                connection,
                workspace: actor,
                caller: Caller { actor, agent: None },
            },
        })
    }

    /// The same local participant is restored on each open of the file.
    pub fn local(&self) -> &SqliteSession {
        &self.local
    }

    /// Register a participant without access to existing work.
    pub async fn register_actor(&self) -> Result<ActorId, Error> {
        self.local
            .write(|tx| {
                let id = ActorId::new();
                tx.execute("INSERT INTO actors VALUES (?)", [id.to_string()])
                    .map_err(storage)?;
                Ok(id)
            })
            .await
    }

    /// Only the trusted host should map authenticated identities to sessions.
    pub async fn session(&self, actor: ActorId) -> Result<SqliteSession, Error> {
        self.scoped(Caller { actor, agent: None }).await
    }

    /// Intersect access on every operation, including retries and page requests.
    pub async fn via_agent(&self, actor: ActorId, agent: ActorId) -> Result<SqliteSession, Error> {
        self.scoped(Caller {
            actor,
            agent: Some(agent),
        })
        .await
    }

    async fn scoped(&self, caller: Caller) -> Result<SqliteSession, Error> {
        self.local
            .read(move |tx| {
                tx.check_actor(caller.actor)?;
                if let Some(agent) = caller.agent {
                    tx.check_actor(agent)?;
                }
                Ok(())
            })
            .await?;
        Ok(SqliteSession {
            caller,
            ..self.local.clone()
        })
    }

    /// Grant or revoke task access without changing the task's assignee.
    pub async fn set_access(
        &self,
        id: TaskId,
        actor: ActorId,
        access: Option<Access>,
    ) -> Result<(), Error> {
        self.local.write(move |tx| {
            tx.check_actor(actor)?;
            if !tx.query_row("SELECT EXISTS(SELECT 1 FROM tasks WHERE id=?)", [id.to_string()], |r| r.get::<_,bool>(0)).map_err(storage)? { return Err(Error::NotFound); }
            if let Some(level) = access {
                tx.execute("INSERT INTO permissions VALUES (?,?,?) ON CONFLICT(actor,task) DO UPDATE SET edit=excluded.edit", params![actor.to_string(), id.to_string(), level==Access::Edit]).map_err(storage)?;
            } else {
                tx.execute("DELETE FROM permissions WHERE actor=? AND task=?", [actor.to_string(), id.to_string()]).map_err(storage)?;
            }
            Ok(())
        }).await
    }

    /// Close this connection, including its scoped handles. Other connections are independent.
    pub async fn close(self) -> Result<(), Error> {
        self.local
            .connection
            .close()
            .await
            .map_err(|_| Error::Storage)
    }
}

impl SqliteSession {
    pub fn actor(&self) -> ActorId {
        self.caller.actor
    }

    async fn read<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        self.connection
            .call_raw(move |conn| {
                let tx = conn.transaction().map_err(storage)?;
                check_format(&tx)?;
                f(&tx)
            })
            .await
            .map_err(|_| Error::Storage)?
    }

    async fn write<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        self.connection
            .call_raw(move |conn| {
                // Reserve the writer before checking permissions or the command ledger, even across connections.
                let mut tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(storage)?;
                check_format(&tx)?;
                let result = f(&mut tx)?;
                tx.commit().map_err(|_| Error::OutcomeUnknown)?;
                Ok(result)
            })
            .await
            .map_err(|_| Error::OutcomeUnknown)?
    }

    /// Inspect this direct executor's requests at the observed revision without reserving them.
    pub async fn candidates(&self, version: TaskVersion) -> Result<Vec<crate::Candidate>, Error> {
        let caller = self.caller;
        self.read(move |tx| tx.candidates(caller, version)).await
    }

    /// Keep the key before awaiting. Only `Claim::Acquired` permits one invocation.
    pub async fn claim(
        &self,
        key: CommandId,
        version: TaskVersion,
        request: crate::RequestId,
        mode: crate::ClaimMode,
    ) -> Result<crate::Claim, Error> {
        let caller = self.caller;
        self.write(move |tx| tx.claim(caller, key, version, request, mode))
            .await
    }

    /// Submit one logical command. Keep the key before awaiting and reuse it if the response is lost.
    /// Generic claim retries return `Error::ClaimReplayed`; prefer `claim` for explicit outcomes.
    pub async fn submit(&self, key: CommandId, command: Command<'_>) -> Result<TaskVersion, Error> {
        let caller = self.caller;
        // Own borrowed payloads before handing the operation to the connection thread.
        macro_rules! send {
            ($command:expr) => {
                self.write(move |tx| tx.submit(caller, Some(key), $command))
                    .await
            };
        }
        use Command::*;
        match command {
            Create(goal) => {
                let text = goal.to_owned();
                send!(Create(&text))
            }
            UpdateGoal(v, goal) => {
                let text = goal.to_owned();
                send!(UpdateGoal(v, &text))
            }
            Attach(v, reference) => {
                let r = reference.clone();
                send!(Attach(v, &r))
            }
            Detach(v, reference) => {
                let r = reference.clone();
                send!(Detach(v, &r))
            }
            #[cfg(feature = "schedule")]
            Schedule(v, action) => {
                let action = action.clone();
                send!(Schedule(v, &action))
            }
            Policy(v, action) => {
                let action = action.clone();
                send!(Policy(v, &action))
            }
            Execution(v, action) => {
                let action = action.clone();
                send!(Execution(v, &action))
            }
            Start(v) => send!(Start(v)),
            RequestReview(v) => send!(RequestReview(v)),
            Complete(v) => send!(Complete(v)),
            Cancel(v) => send!(Cancel(v)),
            Assign(v, actor) => send!(Assign(v, actor)),
            Link(v, r) => send!(Link(v, r)),
            Unlink(v, r) => send!(Unlink(v, r)),
        }
    }

    /// Fetch a schedule snapshot without recording occurrences.
    #[cfg(feature = "schedule")]
    pub async fn schedules(&self, id: TaskId) -> Result<crate::schedule::ScheduleBook, Error> {
        let caller = self.caller;
        self.read(move |tx| tx.schedules(caller, id)).await
    }

    /// Validate without consuming grants or recording a proposal.
    pub async fn preview(&self, version: TaskVersion, proposal: &Proposal) -> Result<(), Error> {
        let caller = self.caller;
        let proposal = proposal.clone();
        self.read(move |tx| tx.preview(caller, version, &proposal))
            .await
    }
    /// Read scoped status. An empty effects list does not imply that reconciliation is unnecessary.
    pub async fn review(&self, id: TaskId) -> Result<Review, Error> {
        let caller = self.caller;
        self.read(move |tx| tx.review(caller, id)).await
    }
    /// Release the selected output only after the permission use commits.
    pub async fn disclose(
        &self,
        key: CommandId,
        version: TaskVersion,
        disclosure: &Disclosure,
    ) -> Result<Output, Error> {
        let caller = self.caller;
        let disclosure = disclosure.clone();
        self.write(move |tx| tx.disclose(caller, key, version, &disclosure))
            .await
    }

    /// Read an owned task at the current access level. Separate reads need not share a revision.
    pub async fn get(&self, id: TaskId) -> Result<Task, Error> {
        let caller = self.caller;
        self.read(move |tx| {
            tx.permission(caller, id)?;
            tx.task(id)
        })
        .await
    }

    /// Read committed changes in revision order without restoring earlier goal text.
    pub async fn history(&self, id: TaskId) -> Result<Vec<HistoryEntry>, Error> {
        let caller = self.caller;
        self.read(move |tx| {
            tx.permission(caller, id)?;
            let mut stmt = tx
                .prepare("SELECT event FROM history WHERE task=? ORDER BY revision")
                .map_err(storage)?;
            stmt.query_map([id.to_string()], |r| r.get(0))
                .map_err(storage)?
                .map(|row| decode(row.map_err(storage)?))
                .collect()
        })
        .await
    }

    /// Read the task's execution log and input freshness in one scoped transaction.
    pub async fn executions(&self, id: TaskId) -> Result<Executions, Error> {
        let caller = self.caller;
        self.read(move |tx| tx.executions(caller, id)).await
    }

    /// Return outgoing relationships whose targets are visible to the caller.
    pub async fn relations(&self, id: TaskId) -> Result<Vec<Relation>, Error> {
        let caller = self.caller;
        self.read(move |tx| tx.relations(caller, id)).await
    }

    /// Inspect unfinished requirements. Hidden ones set `restricted` without exposing their IDs.
    pub async fn blockers(&self, id: TaskId) -> Result<Blockers, Error> {
        let caller = self.caller;
        self.read(move |tx| tx.blockers(caller, id)).await
    }

    /// Count and page only visible tasks, in goal and ID order, within one read transaction.
    pub async fn page(&self, limit: usize, after: Option<&Cursor>) -> Result<Page, Error> {
        let (workspace, caller) = (self.workspace, self.caller);
        let start = Page::check(workspace, caller, limit, after)?
            .map(|(goal, id)| (goal.to_owned(), id.to_string()))
            .unwrap_or_default();
        self.read(move |tx| {
            const VISIBLE: &str = " FROM tasks t JOIN permissions p ON p.task=t.id AND p.actor=?1
                WHERE EXISTS (SELECT 1 FROM permissions a WHERE a.task=t.id AND a.actor=?2)";
            let actor = caller.actor.to_string();
            let agent = caller.agent.unwrap_or(caller.actor).to_string();
            let count: i64 = tx.query_row(&format!("SELECT COUNT(*){VISIBLE}"), [&actor,&agent], |r| r.get(0)).map_err(storage)?;
                        let total = usize::try_from(count).map_err(|_| Error::InvalidStore)?;
            let mut stmt = tx.prepare(&format!("SELECT t.id,t.body{VISIBLE} AND (t.goal,t.id) > (?3,?4) ORDER BY t.goal,t.id LIMIT ?5")).map_err(storage)?;
            let items = stmt.query_map(params![actor, agent, start.0, start.1, (limit+1) as i64], |r| Ok((r.get::<_,String>(0)?,r.get(1)?))).map_err(storage)?.map(|row| {
                            let (id, body) = row.map_err(storage)?;
                            decode_task(id.parse().map_err(|_| Error::InvalidStore)?,body)
                        }).collect::<Result<Vec<_>,Error>>()?;
            Ok(Page::finish(workspace, caller, limit, total, items))
        }).await
    }
}

impl Storage for Transaction<'_> {
    #[cfg(feature = "schedule")]
    fn schedule_book(&self, id: TaskId) -> Result<crate::schedule::ScheduleBook, Error> {
        if matches!(check_format(self)?, 5 | 7) {
            return Ok(Default::default());
        }
        let body: Option<String> = self
            .query_row(
                "SELECT body FROM schedules WHERE task=?",
                [id.to_string()],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage)?;
        let book: crate::schedule::ScheduleBook = body.map(decode).transpose()?.unwrap_or_default();
        if book.entries().iter().any(|s| s.id.0.id != id)
            || book.occurrences().iter().any(|o| o.id.0.id != id)
        {
            return Err(Error::InvalidStore);
        }
        Ok(book)
    }
    fn ledger(&self, id: TaskId) -> Result<Ledger, Error> {
        let body: Option<String> = self
            .query_row(
                "SELECT body FROM policies WHERE task=?",
                [id.to_string()],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage)?;
        Ok(body.map(decode).transpose()?.unwrap_or_default())
    }
    fn uncertain(&self, identity: [u8; 32]) -> Result<bool, Error> {
        self.query_row(
            "SELECT EXISTS(SELECT 1 FROM uncertain WHERE identity=?)",
            [identity.as_slice()],
            |r| r.get(0),
        )
        .map_err(storage)
    }
    fn check_actor(&self, actor: ActorId) -> Result<(), Error> {
        if self
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM actors WHERE id=?)",
                [actor.to_string()],
                |r| r.get::<_, bool>(0),
            )
            .map_err(storage)?
        {
            Ok(())
        } else {
            Err(Error::UnknownActor)
        }
    }
    fn access(&self, id: TaskId, actor: ActorId) -> Result<Option<Access>, Error> {
        self.query_row(
            "SELECT edit FROM permissions WHERE actor=? AND task=?",
            [actor.to_string(), id.to_string()],
            |row| {
                Ok(if row.get::<_, bool>(0)? {
                    Access::Edit
                } else {
                    Access::Read
                })
            },
        )
        .optional()
        .map_err(storage)
    }
    fn task(&self, id: TaskId) -> Result<Task, Error> {
        decode_task(
            id,
            self.query_row("SELECT body FROM tasks WHERE id=?", [id.to_string()], |r| {
                r.get(0)
            })
            .map_err(storage)?,
        )
    }
    fn links(&self, id: TaskId) -> Result<Vec<Relation>, Error> {
        decode(
            self.query_row(
                "SELECT links FROM tasks WHERE id=?",
                [id.to_string()],
                |r| r.get(0),
            )
            .map_err(storage)?,
        )
    }
    fn receipt(&self, id: CommandId) -> Result<Option<(Intent, TaskVersion)>, Error> {
        let row: Option<(String, String, i64)> = self
            .query_row(
                "SELECT intent,task,revision FROM receipts WHERE id=?",
                [id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(storage)?;
        row.map(|(text, id, revision)| {
            Ok((
                decode(text)?,
                TaskVersion {
                    id: id.parse().map_err(|_| Error::InvalidStore)?,
                    revision: u64::try_from(revision).map_err(|_| Error::InvalidStore)?,
                },
            ))
        })
        .transpose()
    }
    fn execution_log(&self, id: TaskId) -> Result<Executions, Error> {
        let body: Option<String> = self
            .query_row(
                "SELECT body FROM executions WHERE task=?",
                [id.to_string()],
                |r| r.get(0),
            )
            .optional()
            .map_err(storage)?;
        let log: Executions = body.map(decode).transpose()?.unwrap_or_default();
        if log.requests().iter().any(|r| r.id.0.id != id)
            || log
                .runs()
                .iter()
                .any(|r| r.id.0.id != id || r.request.0.id != id)
        {
            return Err(Error::InvalidStore);
        }
        Ok(log)
    }
    fn external_bound(&self, reference: &ExternalRef) -> Result<bool, Error> {
        self.query_row(
            "SELECT EXISTS(SELECT 1 FROM bindings WHERE source=? AND external_key=?)",
            [reference.source(), reference.key()],
            |row| row.get(0),
        )
        .map_err(storage)
    }
    fn save(
        &mut self,
        task: Task,
        links: Vec<Relation>,
        event: HistoryEntry,
        receipt: Option<(CommandId, Intent)>,
        updates: Updates,
    ) -> Result<(), Error> {
        let id = task.version.id.to_string();
        let revision = i64::try_from(event.revision).map_err(|_| Error::Storage)?;
        let body = encode(&task)?;
        let edges = encode(&links)?;
        if event.change == Change::Created {
            self.execute(
                "INSERT INTO tasks(id,body,links) VALUES (?,?,?)",
                params![id, body, edges],
            )
            .map_err(storage)?;
            self.execute(
                "INSERT INTO permissions VALUES (?,?,1)",
                params![event.actor.to_string(), id],
            )
            .map_err(storage)?;
        } else {
            self.execute(
                "UPDATE tasks SET body=?, links=? WHERE id=?",
                params![body, edges, id],
            )
            .map_err(storage)?;
        }
        self.execute(
            "INSERT INTO history VALUES (?,?,?)",
            params![id, revision, encode(&event)?],
        )
        .map_err(storage)?;
        #[cfg(feature = "schedule")]
        if let Some(book) = updates.schedules {
            // Merely opening an existing workspace with extra features must not upgrade it.
            let format = check_format(self)?;
            if matches!(format, 5 | 7) {
                self.execute_batch(SCHEDULES).map_err(storage)?;
                self.pragma_update(None, "user_version", format + 1)
                    .map_err(storage)?;
            }
            self.execute("INSERT INTO schedules VALUES (?,?) ON CONFLICT(task) DO UPDATE SET body=excluded.body",params![id,encode(&book)?]).map_err(storage)?;
        }
        if let Some(log) = updates.executions {
            // Old readers must not mistake a local acceptance for an unconfirmed external attempt.
            if matches!(event.change, Change::ClaimedLocal(_)) {
                let format = check_format(self)?;
                if format < 7 {
                    self.pragma_update(None, "user_version", format + 2)
                        .map_err(storage)?;
                }
            }
            if let Change::Connected(run) = event.change {
                let external = log.run(run)?.external.as_ref().ok_or(Error::InvalidStore)?;
                let claimed = i64::try_from(run.0.revision).map_err(|_| Error::InvalidStore)?;
                self.execute(
                    "INSERT INTO bindings VALUES (?,?,?,?)",
                    params![external.source(), external.key(), id, claimed],
                )
                .map_err(storage)?;
            }
            self.execute("INSERT INTO executions VALUES (?,?) ON CONFLICT(task) DO UPDATE SET body=excluded.body", params![id,encode(&log)?]).map_err(storage)?;
        }
        if let Some(log) = updates.ledger {
            self.execute("INSERT INTO policies VALUES (?,?) ON CONFLICT(task) DO UPDATE SET body=excluded.body",params![id,encode(&log)?]).map_err(storage)?;
            self.execute("DELETE FROM uncertain WHERE task=?", [&id])
                .map_err(storage)?;
            for identity in log.unknown() {
                self.execute(
                    "INSERT INTO uncertain VALUES (?,?)",
                    params![identity.as_slice(), id],
                )
                .map_err(storage)?;
            }
        }
        if let Some((key, intent)) = receipt {
            self.execute(
                "INSERT INTO receipts VALUES (?,?,?,?)",
                params![key.to_string(), encode(&intent)?, id, revision],
            )
            .map_err(storage)?;
        }
        Ok(())
    }
}
