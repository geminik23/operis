#![cfg(feature = "sqlite")]

use futures_lite::future::block_on;
use operis::{
    Access, ActorId, Command, CommandId, Error, ExternalRef, Input, Operis, Relation, RelationKind,
    Sqlite, TaskId, TaskStatus,
};
use std::{path::Path, process::Command as Process, sync::Barrier, thread};
use tokio_rusqlite::rusqlite::Connection;

#[test]
fn memory_and_sqlite_have_the_same_command_contract() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    block_on(async {
        let db = Sqlite::create(dir.path().join("tasks.db")).await?;
        let durable = db.local();
        let mut memory = Operis::memory();
        let key = CommandId::new();
        let create = Command::Create("  검토  ");
        let a = memory.submit(key, create)?;
        let b = durable.submit(key, create).await?;
        let id: TaskId = b.id.to_string().parse()?;
        assert_eq!(memory.get(a.id)?.goal, durable.get(id).await?.goal);
        let edit = CommandId::new();
        let start = CommandId::new();
        let done = CommandId::new();
        let run = |initial: operis::TaskVersion| {
            let at = |revision| operis::TaskVersion {
                revision,
                ..initial
            };
            [
                (edit, Command::UpdateGoal(initial, " ")),
                (edit, Command::UpdateGoal(initial, "Revised")),
                (start, Command::Start(initial)),
                (start, Command::Start(at(2))),
                (done, Command::Complete(at(3))),
                (edit, Command::UpdateGoal(initial, " Revised ")),
                (edit, Command::UpdateGoal(initial, "Wrong")),
                (done, Command::Cancel(at(3))),
                (key, create),
                (CommandId::new(), Command::Start(at(4))),
            ]
        };
        for ((left_key, left), (right_key, right)) in run(a).into_iter().zip(run(b)) {
            let expected = memory.submit(left_key, left).map(|v| v.revision);
            assert_eq!(
                durable.submit(right_key, right).await.map(|v| v.revision),
                expected
            );
        }
        let persisted = durable.history(id).await?;
        assert_eq!(persisted.len(), 4);
        for (left, right) in memory.history(a.id)?.iter().zip(&persisted) {
            assert_eq!((left.change, left.revision), (right.change, right.revision));
            assert_eq!(right.actor, durable.actor());
        }
        assert_eq!(durable.get(id).await?.status, TaskStatus::Completed);
        db.close().await
    })
}

#[test]
fn a_committed_command_survives_lost_reply_and_process_exit() -> Result<(), Error> {
    const PATH: &str = "OPERIS_CHILD_DB";
    const KEY: &str = "OPERIS_CHILD_KEY";
    if let (Some(path), Ok(key)) = (std::env::var_os(PATH), std::env::var(KEY)) {
        return block_on(async {
            let db = Sqlite::create(path).await?;
            let _ = db
                .local()
                .submit(key.parse()?, Command::Create("Review"))
                .await?;
            // The submitting host exits after commit without passing the result to the caller.
            std::process::exit(0);
        });
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("work.db");
    let key = CommandId::new();
    let status = Process::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_committed_command_survives_lost_reply_and_process_exit",
        ])
        .env(PATH, &path)
        .env(KEY, key.to_string())
        .status()
        .unwrap();
    assert!(status.success());
    block_on(async {
        let db = Sqlite::open(&path).await?;
        let work = db.local();
        let before = work.page(5, None).await?;
        assert_eq!(before.total, 1);
        let original = before.items[0].version;
        assert_eq!(work.submit(key, Command::Create("Review")).await?, original);
        let edit_key = CommandId::new();
        let edited = work
            .submit(edit_key, Command::UpdateGoal(original, "New"))
            .await?;
        let closed = work
            .submit(CommandId::new(), Command::Complete(edited))
            .await?;
        db.close().await?;
        let reopened = Sqlite::open(&path).await?;
        let work = reopened.local();
        assert_eq!(
            work.submit(edit_key, Command::UpdateGoal(original, "New"))
                .await?,
            edited
        );
        assert_eq!(work.get(original.id).await?.version, closed);
        assert_eq!(work.history(original.id).await?.len(), 3);
        work.submit(CommandId::new(), Command::Create("Another"))
            .await?;
        assert_eq!(work.page(5, None).await?.total, 2);
        reopened.close().await
    })
}

#[test]
fn failure_at_receipt_insertion_rolls_back_every_write() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("work.db");
    block_on(async {
        let db = Sqlite::create(&path).await?;
        let conn = Connection::open(&path).unwrap();
        let task = db
            .local()
            .submit(CommandId::new(), Command::Create("Old"))
            .await?;
        conn.execute_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        let key = CommandId::new();
        let edit = Command::UpdateGoal(task, "New");
        assert_eq!(db.local().submit(key, edit).await, Err(Error::Storage));
        assert_eq!(
            db.local()
                .submit(CommandId::new(), Command::Create("Failed"))
                .await,
            Err(Error::Storage)
        );
        db.close().await?;
        for table in ["tasks", "permissions", "history", "receipts"] {
            assert_eq!(
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row
                    .get::<_, i64>(0))
                    .unwrap(),
                1
            );
        }
        conn.execute_batch("DROP TRIGGER fail_receipt;").unwrap();
        let db = Sqlite::open(&path).await?;
        assert_eq!(db.local().get(task.id).await?.goal, "Old");
        assert_eq!(db.local().submit(key, edit).await?.revision, 2);
        db.close().await
    })
}

#[test]
fn competing_connections_commit_once() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("work.db");
    let first = block_on(Sqlite::create(&path))?;
    let second = block_on(Sqlite::open(&path))?;
    let barrier = Barrier::new(2);
    let key = CommandId::new();
    let submit = |db: &Sqlite| {
        barrier.wait();
        block_on(db.local().submit(key, Command::Create("Shared")))
    };
    let (a, b) = thread::scope(|s| {
        let a = s.spawn(|| submit(&first));
        let b = submit(&second);
        (a.join().unwrap(), b)
    });
    let task = a?;
    assert_eq!(b?, task);
    let edit = |db: &Sqlite, goal: &str| {
        barrier.wait();
        block_on(
            db.local()
                .submit(CommandId::new(), Command::UpdateGoal(task, goal)),
        )
    };
    let (a, b) = thread::scope(|s| {
        let a = s.spawn(|| edit(&first, "Left"));
        let b = edit(&second, "Right");
        (a.join().unwrap(), b)
    });
    assert!(matches!(
        (a, b),
        (Ok(_), Err(Error::StaleRevision { current: 2 }))
            | (Err(Error::StaleRevision { current: 2 }), Ok(_))
    ));
    assert_eq!(block_on(first.local().page(5, None))?.total, 1);
    assert_eq!(block_on(second.local().history(task.id))?.len(), 2);
    block_on(first.close())?;
    block_on(second.close())
}

#[test]
fn scoped_pages_and_live_revocation_survive_reopen() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.db");
    block_on(async {
        let db = Sqlite::create(&path).await?;
        let actor = db.register_actor().await?;
        let agent = db.register_actor().await?;
        let create = || db.local().submit(CommandId::new(), Command::Create("A"));
        for _ in 0..9 {
            create().await?;
        }
        for _ in 0..7 {
            db.local()
                .submit(CommandId::new(), Command::Create("B"))
                .await?;
        }
        let mut ids = Vec::new();
        for _ in 0..5 {
            let id = db
                .local()
                .submit(CommandId::new(), Command::Create("B"))
                .await?
                .id;
            db.set_access(id, actor, Some(Access::Read)).await?;
            db.set_access(id, agent, Some(Access::Edit)).await?;
            ids.push(id);
        }
        ids.sort();
        let reader = db.session(actor).await?;
        let first = reader.page(2, None).await?;
        assert_eq!(first.total, 5);
        assert_eq!(
            first.items.iter().map(|t| t.version.id).collect::<Vec<_>>(),
            ids[..2]
        );
        let cursor = first.next.unwrap();
        assert_eq!(
            db.local().page(2, Some(&cursor)).await,
            Err(Error::InvalidCursor)
        );
        assert_eq!(
            db.via_agent(actor, agent)
                .await?
                .page(2, Some(&cursor))
                .await,
            Err(Error::InvalidCursor)
        );
        assert_eq!(reader.page(0, None).await, Err(Error::InvalidPageSize));
        db.close().await?;
        let other = Sqlite::create(dir.path().join("other.db")).await?;
        assert_eq!(
            other.local().page(2, Some(&cursor)).await,
            Err(Error::InvalidCursor)
        );
        other.close().await?;
        let db = Sqlite::open(&path).await?;
        let actor: ActorId = actor.to_string().parse()?;
        let reader = db.session(actor).await?;
        let via = db.via_agent(actor, agent).await?;
        db.set_access(ids[2], actor, None).await?;
        db.set_access(ids[3], agent, None).await?;
        let next = reader.page(2, Some(&cursor)).await?;
        assert_eq!(next.total, 4);
        assert_eq!(
            next.items.iter().map(|t| t.version.id).collect::<Vec<_>>(),
            ids[3..]
        );
        assert!(next.next.is_none());
        assert_eq!(via.page(1, None).await?.total, 3);
        assert_eq!(reader.get(ids[2]).await, Err(Error::NotFound));
        db.close().await
    })
}

#[test]
fn handoffs_relations_and_caller_bound_receipts_persist() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.db");
    block_on(async {
        let db = Sqlite::create(&path).await?;
        let actor = db.register_actor().await?;
        let agent = db.register_actor().await?;
        let source = db
            .local()
            .submit(CommandId::new(), Command::Create("Report"))
            .await?;
        let target = db
            .local()
            .submit(CommandId::new(), Command::Create("Check"))
            .await?;
        let relation = Relation::new(RelationKind::RequiredChild, target.id);
        let source = db
            .local()
            .submit(CommandId::new(), Command::Link(source, relation))
            .await?;
        let cycle = Relation::new(RelationKind::Prerequisite, source.id);
        assert_eq!(
            db.local()
                .submit(CommandId::new(), Command::Link(target, cycle))
                .await,
            Err(Error::Cycle)
        );
        let source = db
            .local()
            .submit(CommandId::new(), Command::Assign(source, Some(actor)))
            .await?;
        let reference = ExternalRef::new("ticket", " T ")?;
        let key = CommandId::new();

        for participant in [actor, agent] {
            db.set_access(source.id, participant, Some(Access::Edit))
                .await?;
        }
        use operis::{Edit, Grant, GrantId, Permission, Policy, Step, Usage};
        let edit = Edit::Attach(reference.clone());
        let issued = db
            .local()
            .submit(
                CommandId::new(),
                Command::Policy(
                    source,
                    &Policy::Grant(Grant {
                        principal: actor,
                        agent: Some(agent),
                        permission: Permission::Change(edit.clone()),
                        usage: Usage::Once,
                        expires_at: None,
                    }),
                ),
            )
            .await?;
        let action = Policy::Change(Step {
            grant: GrantId(issued),
            edit,
        });
        let attach = Command::Policy(issued, &action);
        let via = db.via_agent(actor, agent).await?;
        let linked = via.submit(key, attach).await?;
        let basis = via.get(source.id).await?.basis(Input::Assignee)?;
        db.close().await?;
        let db = Sqlite::open(&path).await?;
        let via = db.via_agent(actor, agent).await?;
        let current = via.get(source.id).await?;
        assert_eq!(current.version_for(basis)?, linked);
        assert_eq!(current.references[0], reference);
        assert_eq!(
            via.history(source.id).await?.last().unwrap().acting_agent,
            Some(agent)
        );
        assert_eq!(via.submit(key, attach).await?, linked);
        assert_eq!(
            db.session(actor).await?.submit(key, attach).await,
            Err(Error::CommandConflict)
        );
        assert!(via.relations(source.id).await?.is_empty());
        assert!(via.blockers(source.id).await?.restricted);
        assert_eq!(
            via.submit(CommandId::new(), Command::Complete(linked))
                .await,
            Err(Error::PermissionDenied)
        );
        assert_eq!(
            db.session(actor)
                .await?
                .submit(CommandId::new(), Command::Complete(linked))
                .await,
            Err(Error::Blocked)
        );
        db.set_access(source.id, agent, None).await?;
        assert_eq!(via.submit(key, attach).await, Err(Error::NotFound));
        assert_eq!(via.history(source.id).await, Err(Error::NotFound));
        db.local()
            .submit(CommandId::new(), Command::Complete(target))
            .await?;
        db.session(actor)
            .await?
            .submit(CommandId::new(), Command::Complete(linked))
            .await?;
        db.close().await
    })
}

#[test]
fn inconsistent_task_identity_cannot_redirect_a_write() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.db");
    block_on(async {
        let db = Sqlite::create(&path).await?;
        let work = db.local();
        let a = work.submit(CommandId::new(), Command::Create("A")).await?;
        let b = work.submit(CommandId::new(), Command::Create("B")).await?;
        let conn = Connection::open(&path).unwrap();
        conn.execute(
            "UPDATE tasks SET body=(SELECT body FROM tasks WHERE id=?) WHERE id=?",
            [b.id.to_string(), a.id.to_string()],
        )
        .unwrap();
        assert_eq!(work.get(a.id).await, Err(Error::InvalidStore));
        assert_eq!(work.page(10, None).await, Err(Error::InvalidStore));
        assert_eq!(
            work.submit(CommandId::new(), Command::Cancel(a)).await,
            Err(Error::InvalidStore)
        );
        assert_eq!(work.get(b.id).await?.version, b);
        db.close().await
    })
}

#[cfg(not(feature = "schedule"))]
#[test]
fn a_sqlite_only_handle_refuses_schedule_format_even_after_open() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    block_on(async {
        for version in [6, 8] {
            let file = dir.path().join(format!("work-{version}.db"));
            let db = Sqlite::create(&file).await?;
            Connection::open(&file)
                .unwrap()
                .pragma_update(None, "user_version", version)
                .unwrap();
            assert_eq!(db.local().page(1, None).await, Err(Error::InvalidStore));
            assert_eq!(
                db.local()
                    .submit(CommandId::new(), Command::Create("No write"))
                    .await,
                Err(Error::InvalidStore)
            );
            db.close().await?;
            assert!(matches!(
                Sqlite::open(&file).await,
                Err(Error::InvalidStore)
            ));
        }
        Ok(())
    })
}

#[test]
fn storage_does_not_replace_an_unknown_database() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("other.db");
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE existing(value); INSERT INTO existing VALUES (42);")
        .unwrap();
    assert!(matches!(
        block_on(Sqlite::open(&path)),
        Err(Error::InvalidStore)
    ));
    assert_eq!(
        conn.query_row("SELECT value FROM existing", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        42
    );
    assert!(matches!(
        block_on(Sqlite::open(Path::new(":memory:"))),
        Err(Error::InvalidStore)
    ));
}
