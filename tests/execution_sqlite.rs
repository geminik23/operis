#![cfg(feature = "sqlite")]
use futures_lite::future::block_on;
use operis::{
    Access, Command, CommandId, Error, Execution, ExternalRef, Input, Outcome, Output, RequestId,
    RunId, Sqlite, TaskStatus,
};
use std::collections::HashMap;
use tokio_rusqlite::rusqlite::Connection;

#[test]
fn upgrading_manual_work_and_competing_claims_preserve_one_owner() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("prior.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let key = CommandId::new();
        let t = db.local().submit(key, Command::Create("Existing")).await?;
        db.close().await?;
        // Reconstruct the previous on-disk shape without keeping a second library build.
        Connection::open(&file).unwrap().execute_batch("DROP INDEX receipt_version; UPDATE receipts SET intent=json_remove(intent, '$.policy', '$.scheduled_at'); DROP TABLE uncertain; DROP TABLE policies; DROP TABLE bindings; DROP TABLE executions; UPDATE tasks SET body=json_remove(body, '$.required_evidence'); PRAGMA user_version=1;").unwrap();
        let a = Sqlite::open(&file).await?;
        let b = Sqlite::open(&file).await?;
        assert_eq!(a.local().submit(key, Command::Create("Existing")).await?, t);
        let spec = Execution::Request {
            operation: "verify".into(),
            executor: a.local().actor(),
            input: Input::Goal,
            materials: vec![],
        };
        let v = a
            .local()
            .submit(CommandId::new(), Command::Execution(t, &spec))
            .await?;
        let claim = Execution::Claim(RequestId(v));
        let (left, right) = futures_lite::future::zip(
            a.local()
                .submit(CommandId::new(), Command::Execution(v, &claim)),
            b.local()
                .submit(CommandId::new(), Command::Execution(v, &claim)),
        )
        .await;
        assert!(matches!(
            (left, right),
            (Ok(_), Err(Error::StaleRevision { .. })) | (Err(Error::StaleRevision { .. }), Ok(_))
        ));
        let log = a.local().executions(t.id).await?;
        assert_eq!(log.runs().len(), 1);
        assert_eq!(log.active().unwrap().owner, a.local().actor());
        assert_eq!(b.local().history(t.id).await?.len(), 3);
        a.close().await?;
        b.close().await
    })
}

#[derive(Default)]
struct Counter {
    jobs: HashMap<String, (ExternalRef, Outcome)>,
    dispatches: usize,
}

impl Counter {
    fn dispatch(&mut self, run: RunId) -> Result<(), Error> {
        self.dispatches += 1;
        let external = ExternalRef::new("counter", &self.dispatches.to_string())?;
        let result = Outcome::Succeeded {
            output: Some(Output::Count(2)),
            artifact: None,
            evidence: Some("counted".into()),
        };
        self.jobs.insert(run.to_string(), (external, result));
        Ok(())
    }
}

#[test]
fn reconnect_after_each_dispatch_boundary_without_a_second_delivery() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    block_on(async {
        let mut program = Counter::default();
        let db = Sqlite::create(&file).await?;
        let actor = db.local().actor();
        let worker = db.register_actor().await?;
        let t = db
            .local()
            .submit(CommandId::new(), Command::Create("Count"))
            .await?;
        db.set_access(t.id, worker, Some(Access::Edit)).await?;
        let spec = Execution::Request {
            operation: "count".into(),
            executor: worker,
            input: Input::Goal,
            materials: vec![],
        };
        let request_key = CommandId::new();
        let requested = db
            .local()
            .submit(request_key, Command::Execution(t, &spec))
            .await?;
        db.close().await?;

        let db = Sqlite::open(&file).await?;
        assert_eq!(
            db.local()
                .submit(request_key, Command::Execution(t, &spec))
                .await?,
            requested
        );
        let session = db.session(worker).await?;
        let initial = session.executions(t.id).await?;
        assert_eq!(initial.requests().len(), 1);
        assert!(initial.active().is_none());
        let claim = Execution::Claim(RequestId(requested));
        let first = session
            .submit(CommandId::new(), Command::Execution(requested, &claim))
            .await?;
        db.close().await?;

        // The host can prove this first attempt never reached the counter.
        let db = Sqlite::open(&file).await?;
        let session = db.session(worker).await?;
        let first_run = session.executions(t.id).await?.active().unwrap().id;
        assert!(!program.jobs.contains_key(&first_run.to_string()));
        let failed = session
            .submit(
                CommandId::new(),
                Command::Execution(first, &Execution::Report(first_run, Outcome::NotDelivered)),
            )
            .await?;
        let claim_key = CommandId::new();
        let second = session
            .submit(claim_key, Command::Execution(failed, &claim))
            .await?;
        program.dispatch(RunId(second))?;
        // Accepted, but the reply and external ID were not recorded locally.
        db.close().await?;

        let db = Sqlite::open(&file).await?;
        let session = db.session(worker).await?;
        assert_eq!(
            session
                .submit(claim_key, Command::Execution(failed, &claim))
                .await,
            Err(Error::ClaimReplayed(RunId(second)))
        );
        let unknown = session.executions(t.id).await?;
        let active = unknown.active().unwrap();
        assert!(active.external.is_none());
        assert_eq!(
            session
                .submit(CommandId::new(), Command::Execution(second, &claim))
                .await,
            Err(Error::ActiveRun)
        );
        let (external, _) = program.jobs.get(&active.id.to_string()).unwrap();
        let connected = session
            .submit(
                CommandId::new(),
                Command::Execution(second, &Execution::Connect(active.id, external.clone())),
            )
            .await?;
        db.close().await?;

        // The program finished, but its result was not saved before disconnect.
        let db = Sqlite::open(&file).await?;
        let session = db.session(worker).await?;
        let log = session.executions(t.id).await?;
        let run = log.active().unwrap();
        let (external, result) = program.jobs.get(&run.id.to_string()).unwrap();
        assert_eq!(run.external.as_ref(), Some(external));
        let action = Execution::Report(run.id, result.clone());
        let key = CommandId::new();
        let recorded = session
            .submit(key, Command::Execution(connected, &action))
            .await?;
        db.close().await?;

        let db = Sqlite::open(&file).await?;
        let session = db.session(worker).await?;
        assert_eq!(
            session
                .submit(key, Command::Execution(connected, &action))
                .await?,
            recorded
        );
        let log = db.local().executions(t.id).await?;
        assert_eq!(log.runs().len(), 2);
        assert_eq!(log.run(run.id)?.outcome.as_ref(), Some(result));
        assert!(log.is_current(run.id)?);
        assert_eq!(db.local().get(t.id).await?.status, TaskStatus::Open);
        assert_eq!(
            db.local().history(t.id).await?.len() as u64,
            recorded.revision
        );
        db.set_access(t.id, worker, None).await?;
        assert_eq!(
            session
                .submit(key, Command::Execution(connected, &action))
                .await,
            Err(Error::NotFound)
        );
        let accepted = db
            .local()
            .submit(
                CommandId::new(),
                Command::Execution(recorded, &Execution::Accept(run.id)),
            )
            .await?;
        assert_eq!(db.local().history(t.id).await?.last().unwrap().actor, actor);
        assert_eq!(program.dispatches, 1);
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        let final_task = db.local().get(t.id).await?;
        assert_eq!(final_task.version, accepted);
        assert_eq!(final_task.status, TaskStatus::Completed);
        db.close().await
    })
}

#[test]
fn failed_commit_rolls_back_the_binding_attempt_history_and_receipt() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let work = db.local();
        let t = work
            .submit(CommandId::new(), Command::Create("Count"))
            .await?;
        let spec = Execution::Request {
            operation: "count".into(),
            executor: work.actor(),
            input: Input::Goal,
            materials: vec![],
        };
        let v = work
            .submit(CommandId::new(), Command::Execution(t, &spec))
            .await?;
        let claimed = work
            .submit(
                CommandId::new(),
                Command::Execution(v, &Execution::Claim(RequestId(v))),
            )
            .await?;
        let conn = Connection::open(&file).unwrap();
        conn.execute_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        let id = CommandId::new();
        let connect = Execution::Connect(RunId(claimed), ExternalRef::new("counter", "id")?);
        let command = Command::Execution(claimed, &connect);
        assert_eq!(work.submit(id, command).await, Err(Error::Storage));
        assert!(
            work.executions(t.id)
                .await?
                .active()
                .unwrap()
                .external
                .is_none()
        );
        assert_eq!(work.history(t.id).await?.len(), 3);
        conn.execute_batch("DROP TRIGGER fail_receipt;").unwrap();
        let connected = work.submit(id, command).await?;
        let changed = work
            .submit(
                CommandId::new(),
                Command::UpdateGoal(connected, "Different"),
            )
            .await?;
        let report = Execution::Report(
            RunId(claimed),
            Outcome::Succeeded {
                output: None,
                artifact: None,
                evidence: None,
            },
        );
        let v = work
            .submit(CommandId::new(), Command::Execution(changed, &report))
            .await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        assert!(
            !db.local()
                .executions(t.id)
                .await?
                .is_current(RunId(claimed))?
        );
        assert_eq!(
            db.local()
                .submit(
                    CommandId::new(),
                    Command::Execution(v, &Execution::Accept(RunId(claimed)))
                )
                .await,
            Err(Error::OutdatedInput)
        );
        db.close().await
    })
}
