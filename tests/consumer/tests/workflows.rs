//! The same report desk scenarios run against memory or an application-owned file.
use operis::{
    Access, ActorId, Claim, ClaimMode, Command, CommandId, Edit, Error, Execution, ExternalRef,
    Grant, GrantId, Input, Outcome, Output, Permission, Policy, Proposal, Relation, RelationKind,
    RequestState, Step, TaskId, TaskStatus, TaskVersion, Usage,
};

// Only the SQLite client needs an executor. Keep assertions and decisions identical.
#[cfg(feature = "sqlite")]
use futures_lite::future::block_on;
#[cfg(not(feature = "sqlite"))]
fn block_on<T>(value: T) -> T {
    value
}

#[cfg(feature = "sqlite")]
#[path = "workflows/restart.rs"]
mod restart;
#[cfg(feature = "schedule")]
#[path = "workflows/schedule.rs"]
mod schedule;

#[cfg(feature = "sqlite")]
type Client<'a> = operis::SqliteSession;
#[cfg(not(feature = "sqlite"))]
type Client<'a> = operis::Session<'a>;

struct Desk {
    #[cfg(feature = "sqlite")]
    db: operis::Sqlite,
    #[cfg(feature = "sqlite")]
    _dir: tempfile::TempDir,
    #[cfg(not(feature = "sqlite"))]
    db: operis::Operis,
    author: ActorId,
    reviewer: ActorId,
    assistant: ActorId,
}

impl Desk {
    #[cfg(not(feature = "sqlite"))]
    fn new() -> Result<Self, Error> {
        let mut db = operis::Operis::memory();
        Ok(Self {
            author: db.actor(),
            reviewer: db.register_actor(),
            assistant: db.register_actor(),
            db,
        })
    }

    #[cfg(feature = "sqlite")]
    fn new() -> Result<Self, Error> {
        let dir = tempfile::tempdir().unwrap();
        let db = block_on(operis::Sqlite::create(dir.path().join("reports.db")))?;
        Ok(Self {
            author: db.local().actor(),
            reviewer: block_on(db.register_actor())?,
            assistant: block_on(db.register_actor())?,
            db,
            _dir: dir,
        })
    }

    fn login(&mut self, actor: ActorId) -> Result<Client<'_>, Error> {
        block_on(self.db.session(actor))
    }

    fn tool(&mut self) -> Result<Client<'_>, Error> {
        block_on(self.db.via_agent(self.author, self.assistant))
    }

    fn change(&mut self, command: Command<'_>) -> Result<TaskVersion, Error> {
        block_on(self.login(self.author)?.submit(CommandId::new(), command))
    }
}

#[test]
fn handoff_is_not_an_access_grant() -> Result<(), Error> {
    let mut desk = Desk::new()?;
    let report = desk.change(Command::Create("Verify report"))?;
    let private = desk.change(Command::Create("Private sign-off"))?;
    let report = desk.change(Command::Link(
        report,
        Relation::new(RelationKind::Prerequisite, private.id),
    ))?;
    let report = desk.change(Command::Assign(report, Some(desk.reviewer)))?;
    let author = desk.author;
    let saved = report.id.to_string();
    let id: TaskId = saved.parse()?;
    assert_eq!(
        block_on(desk.login(desk.reviewer)?.get(id)),
        Err(Error::NotFound)
    );
    block_on(desk.db.set_access(id, desk.reviewer, Some(Access::Edit)))?;
    {
        let inbox = desk.login(desk.reviewer)?;
        let page = block_on(inbox.page(1, None))?;
        assert_eq!(page.total, 1);
        assert_eq!(page.items[0].version, report);
        let blocked = block_on(inbox.blockers(id))?;
        assert!(blocked.restricted && blocked.visible.is_empty());
        assert!(block_on(inbox.relations(id))?.is_empty());
        assert_eq!(block_on(inbox.history(id))?[0].actor, author);
    }
    let complete = Command::Complete(report);
    let key = CommandId::new();
    assert_eq!(
        block_on(desk.login(desk.reviewer)?.submit(key, complete)),
        Err(Error::Blocked)
    );
    desk.change(Command::Complete(private))?;
    let finished = block_on(desk.login(desk.reviewer)?.submit(key, complete))?;
    assert_eq!(
        block_on(desk.login(desk.reviewer)?.submit(key, complete))?,
        finished
    );
    let reviewer = desk.reviewer;
    let inbox = desk.login(reviewer)?;
    assert_eq!(block_on(inbox.get(id))?.status, TaskStatus::Completed);
    assert_eq!(block_on(inbox.history(id))?.last().unwrap().actor, reviewer);
    assert!(block_on(inbox.executions(id))?.runs().is_empty());
    Ok(())
}

#[test]
fn review_uses_the_actual_inputs_not_just_the_last_success() -> Result<(), Error> {
    let mut desk = Desk::new()?;
    for (operation, input, output, artifact, change_goal, current) in [
        (
            "count",
            Input::Goal,
            Some(Output::Count(128)),
            None,
            false,
            true,
        ),
        ("inspect", Input::Assignee, None, None, false, false),
        (
            "render",
            Input::Goal,
            None,
            Some(ExternalRef::new("documents", "november")?),
            true,
            false,
        ),
    ] {
        let t = desk.change(Command::Create("November"))?;
        let t = desk.change(Command::Assign(t, Some(desk.author)))?;
        block_on(desk.db.set_access(t.id, desk.reviewer, Some(Access::Edit)))?;
        let spec = Execution::Request {
            operation: operation.into(),
            executor: desk.author,
            input,
            materials: vec![],
        };
        let v = desk.change(Command::Execution(t, &spec))?;
        let candidate = block_on(desk.login(desk.author)?.candidates(v))?.remove(0);
        assert_eq!(candidate.state, RequestState::Ready);
        let key = CommandId::new();
        let claim = block_on(desk.login(desk.author)?.claim(
            key,
            v,
            candidate.request,
            ClaimMode::External,
        ))?;
        let Claim::Acquired(run) = claim else {
            panic!("first invocation was a replay")
        };
        let external = ExternalRef::new("report-queue", operation)?;
        let v2 = desk.change(Command::Execution(
            run.0,
            &Execution::Connect(run, external),
        ))?;
        let result = Outcome::Succeeded {
            output,
            artifact,
            evidence: None,
        };
        let reported = desk.change(Command::Execution(
            v2,
            &Execution::Report(run, result.clone()),
        ))?;
        let assigned = desk.change(Command::Assign(reported, Some(desk.reviewer)))?;
        if change_goal {
            desk.change(Command::UpdateGoal(assigned, "December"))?;
        }
        assert_eq!(
            block_on(desk.login(desk.author)?.claim(
                key,
                v,
                candidate.request,
                ClaimMode::External
            ))?,
            Claim::Replayed(run)
        );
        let inbox = desk.login(desk.reviewer)?;
        let latest = block_on(inbox.get(t.id))?.version;
        let log = block_on(inbox.executions(t.id))?;
        assert_eq!(log.runs().len(), 1);
        let found = &log.runs()[0];
        assert_eq!(found.outcome.as_ref(), Some(&result));
        assert_eq!(log.is_current(found.id)?, current);
        let accept = Execution::Accept(found.id);
        let result = block_on(
            desk.login(desk.reviewer)?
                .submit(CommandId::new(), Command::Execution(latest, &accept)),
        );
        if current {
            result?;
        } else {
            assert_eq!(result, Err(Error::OutdatedInput));
        }
    }
    Ok(())
}

#[test]
fn suggestions_are_scoped_and_never_authorize_their_own_changes() -> Result<(), Error> {
    let mut desk = Desk::new()?;
    let report = desk.change(Command::Create("private-original"))?;
    let other = desk.change(Command::Create("private-other"))?;
    for id in [report.id, other.id] {
        block_on(desk.db.set_access(id, desk.assistant, Some(Access::Edit)))?;
    }
    let grant = Grant {
        principal: desk.author,
        agent: Some(desk.assistant),
        permission: Permission::Change(Edit::Goal("Final".into())),
        usage: Usage::Once,
        expires_at: None,
    };
    let issued = desk.change(Command::Policy(report, &Policy::Grant(grant)))?;
    let make = |goal: &str| Proposal {
        steps: vec![Step {
            grant: GrantId(issued),
            edit: Edit::Goal(goal.into()),
        }],
        effect: None,
    };
    // Only the host binds the task, caller, intermediary and retry key. No session escapes.
    let mut call = |key: CommandId, id: TaskId, args: &[&str]| -> Result<&'static str, Error> {
        if id != report.id {
            return Err(Error::NotFound);
        }
        match args {
            ["read"] => {
                let tool = desk.tool()?;
                let status = block_on(tool.get(id))?.status;
                Ok(if status == TaskStatus::Open {
                    "open"
                } else {
                    "not open"
                })
            }
            ["suggest", goal] => {
                let policy = Policy::Propose(make(goal));
                block_on(desk.tool()?.submit(key, Command::Policy(issued, &policy)))?;
                Ok("submitted")
            }
            _ => Err(Error::PermissionDenied),
        }
    };
    let key = CommandId::new();
    assert_eq!(call(key, report.id, &["read"])?, "open");
    assert_eq!(call(key, other.id, &["read"]), Err(Error::NotFound));
    for args in [
        &["approve"][..],
        &["set-status", "completed"],
        &["suggest", "Final", "as=owner"],
    ] {
        assert_eq!(call(key, report.id, args), Err(Error::PermissionDenied));
    }
    let args = ["suggest", "Final"];
    assert_eq!(call(key, report.id, &args)?, "submitted");
    assert_eq!(call(key, report.id, &args)?, "submitted");
    assert_eq!(
        call(key, report.id, &["suggest", "Changed"]),
        Err(Error::CommandConflict)
    );
    assert!(matches!(
        call(CommandId::new(), report.id, &args),
        Err(Error::StaleRevision { .. })
    ));
    let assistant = desk.assistant;
    let author = desk.login(desk.author)?;
    let task = block_on(author.get(report.id))?;
    assert_eq!(task.goal, "private-original");
    let pending = task.version;
    assert_eq!(pending.revision, issued.revision + 1);
    assert_eq!(
        block_on(author.history(report.id))?
            .last()
            .unwrap()
            .acting_agent,
        Some(assistant)
    );
    let policy = Policy::Approve(make("Final"));
    assert_eq!(
        block_on(
            desk.tool()?
                .submit(CommandId::new(), Command::Policy(pending, &policy))
        ),
        Err(Error::PermissionDenied)
    );
    desk.change(Command::Policy(pending, &policy))?;
    assert_eq!(
        block_on(desk.login(desk.author)?.get(report.id))?.goal,
        "Final"
    );
    Ok(())
}
