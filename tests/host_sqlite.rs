#![cfg(feature = "sqlite")]
use futures_lite::future::{block_on, zip};
use operis::{
    Access, Claim, ClaimMode, Command, CommandId, Error, Execution, Input, Outcome, RequestId,
    RequestState, RunId, Sqlite, SqliteSession, TaskVersion,
};
use tokio_rusqlite::rusqlite::Connection;

async fn request(s: &SqliteSession, v: TaskVersion) -> Result<TaskVersion, Error> {
    let spec = Execution::Request {
        operation: "inspect".into(),
        input: Input::Goal,
        executor: s.actor(),
        materials: vec![],
    };
    s.submit(CommandId::new(), Command::Execution(v, &spec))
        .await
}

#[test]
fn concurrent_identical_claims_have_one_dispatch_even_after_reopen() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    block_on(async {
        let a = Sqlite::create(&file).await?;
        let b = Sqlite::open(&file).await?;
        let s = a.local();
        let t = s.submit(CommandId::new(), Command::Create("check")).await?;
        let first = request(s, t).await?;
        let v = request(s, first).await?;
        let id = RequestId(first);
        let key = CommandId::new();
        assert_eq!(b.local().candidates(v).await?[0].state, RequestState::Ready);
        let (x, y) = zip(
            s.claim(key, v, id, ClaimMode::Local),
            b.local().claim(key, v, id, ClaimMode::Local),
        )
        .await;
        let run = match (x?, y?) {
            (Claim::Acquired(x), Claim::Replayed(y)) | (Claim::Replayed(y), Claim::Acquired(x))
                if x == y =>
            {
                x
            }
            pair => panic!("{pair:?}"),
        };
        assert_eq!(
            s.claim(key, v, id, ClaimMode::External).await,
            Err(Error::CommandConflict)
        );
        assert_eq!(
            s.claim(key, v, RequestId(v), ClaimMode::Local).await,
            Err(Error::CommandConflict)
        );
        assert_eq!(
            s.submit(key, Command::Execution(v, &Execution::ClaimLocal(id)))
                .await,
            Err(Error::ClaimReplayed(run))
        );
        assert!(matches!(
            b.local()
                .claim(CommandId::new(), v, id, ClaimMode::Local)
                .await,
            Err(Error::StaleRevision { .. })
        ));
        assert_eq!(
            b.local().candidates(run.0).await?[1].state,
            RequestState::Unavailable(Error::ActiveRun)
        );
        assert_eq!(
            b.local()
                .claim(CommandId::new(), run.0, id, ClaimMode::External)
                .await,
            Err(Error::ActiveRun)
        );
        a.close().await?;
        b.close().await?;
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        assert_eq!(
            s.claim(key, v, id, ClaimMode::Local).await?,
            Claim::Replayed(run)
        );
        assert_eq!(
            s.candidates(run.0).await?[0].state,
            RequestState::Active(run)
        );
        let log = s.executions(t.id).await?;
        assert_eq!(log.active().unwrap().mode, ClaimMode::Local);
        assert!(log.active().unwrap().external.is_none());
        let independent = s.submit(CommandId::new(), Command::Create("other")).await?;
        s.submit(CommandId::new(), Command::Complete(independent))
            .await?;
        let result = Outcome::Succeeded {
            output: None,
            artifact: None,
            evidence: None,
        };
        let reported = s
            .submit(
                CommandId::new(),
                Command::Execution(run.0, &Execution::Report(run, result)),
            )
            .await?;
        let done = s
            .submit(
                CommandId::new(),
                Command::Execution(reported, &Execution::Accept(run)),
            )
            .await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        db.set_access(t.id, s.actor(), Some(Access::Read)).await?;
        assert_eq!(
            s.claim(key, v, id, ClaimMode::Local).await?,
            Claim::Replayed(run)
        );
        assert_eq!(s.history(t.id).await?.len() as u64, done.revision);
        db.set_access(t.id, s.actor(), None).await?;
        assert_eq!(
            s.claim(key, v, id, ClaimMode::Local).await,
            Err(Error::NotFound)
        );
        db.close().await
    })
}

#[test]
fn lost_external_claim_is_not_local_acceptance() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("unknown.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let t = s.submit(CommandId::new(), Command::Create("check")).await?;
        let v = request(s, t).await?;
        let id = RequestId(v);
        let key = CommandId::new();
        let _ = s.claim(key, v, id, ClaimMode::External).await?;
        db.close().await?;
        Connection::open(&file)
            .unwrap()
            .execute_batch("UPDATE executions SET body=json_remove(body,'$.runs[0].mode')")
            .unwrap();
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        let Claim::Replayed(run) = s.claim(key, v, id, ClaimMode::External).await? else {
            panic!()
        };
        assert_eq!(
            s.candidates(run.0).await?[0].state,
            RequestState::Unconfirmed(run)
        );
        assert_eq!(
            s.submit(
                CommandId::new(),
                Command::Execution(run.0, &Execution::Cancel(id))
            )
            .await,
            Err(Error::ActiveRun)
        );
        let retry = s
            .submit(
                CommandId::new(),
                Command::Execution(run.0, &Execution::Report(run, Outcome::NotDelivered)),
            )
            .await?;
        assert_eq!(s.candidates(retry).await?[0].state, RequestState::Ready);
        let Claim::Acquired(new) = s
            .claim(CommandId::new(), retry, id, ClaimMode::Local)
            .await?
        else {
            panic!()
        };
        assert_ne!(run, new);
        let cancelled = s
            .submit(
                CommandId::new(),
                Command::Execution(new.0, &Execution::Cancel(id)),
            )
            .await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        assert_eq!(
            db.local().candidates(cancelled).await?[0].state,
            RequestState::Cancelled
        );
        db.close().await
    })
}

#[test]
fn local_upgrade_is_atomic_and_cannot_be_reinterpreted() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("version.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let t = s.submit(CommandId::new(), Command::Create("local")).await?;
        let v = request(s, t).await?;
        let key = CommandId::new();
        let c = Connection::open(&file).unwrap();
        let format = || {
            c.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap()
        };
        c.execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'test'); END;",
        )
        .unwrap();
        assert_eq!(
            s.claim(key, v, RequestId(v), ClaimMode::Local).await,
            Err(Error::Storage)
        );
        assert_eq!(format(), 5);
        assert_eq!(s.candidates(v).await?[0].state, RequestState::Ready);
        c.execute_batch("DROP TRIGGER fail").unwrap();
        let Claim::Acquired(RunId(_)) = s.claim(key, v, RequestId(v), ClaimMode::Local).await?
        else {
            panic!()
        };
        assert_eq!(format(), 7);
        db.close().await?;
        for sql in [
            "PRAGMA user_version=5",
            "UPDATE executions SET body=json_remove(body,'$.runs[0].mode')",
            "UPDATE executions SET body=json_set(body,'$.runs[0].external',json('{\"source\":\"fake\",\"key\":\"id\"}'))",
        ] {
            let copy = dir.path().join("bad.db");
            std::fs::copy(&file, &copy).unwrap();
            Connection::open(&copy).unwrap().execute_batch(sql).unwrap();
            assert!(
                matches!(Sqlite::open(&copy).await, Err(Error::InvalidStore)),
                "{sql}"
            );
        }
        Ok(())
    })
}
