#![cfg(feature = "sqlite")]

use futures_lite::future::{block_on, zip};
use operis::{
    Access, Change, Command, CommandId, Edit, Effect, EffectState, Error, Grant, GrantId,
    Permission, Policy, Proposal, Resolution, ReviewState, Sqlite, SqliteSession, Step, TaskStatus,
    TaskVersion, Usage,
};
use tokio_rusqlite::rusqlite::Connection;

fn send() -> Effect {
    Effect {
        operation: "deliver".into(),
        contract: "v1:private-contract".into(),
        target: "private-recipient".into(),
        content: b"private-payload".to_vec(),
    }
}
async fn apply(s: &SqliteSession, v: TaskVersion, p: Policy) -> Result<TaskVersion, Error> {
    s.submit(CommandId::new(), Command::Policy(v, &p)).await
}
fn issue(s: &SqliteSession, p: Permission) -> Policy {
    Policy::Grant(Grant {
        principal: s.actor(),
        agent: None,
        permission: p,
        usage: Usage::Once,
        expires_at: None,
    })
}
async fn prepare(s: &SqliteSession, e: Effect) -> Result<TaskVersion, Error> {
    let v = s
        .submit(CommandId::new(), Command::Create("Submission"))
        .await?;
    let g = apply(s, v, issue(s, Permission::Effect(e.clone()))).await?;
    let p = Proposal {
        steps: vec![],
        effect: Some((GrantId(g), e)),
    };
    let v = apply(s, g, Policy::Propose(p.clone())).await?;
    apply(s, v, Policy::Approve(p)).await
}

#[test]
fn failed_batch_commit_preserves_permissions_and_private_arguments() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.db");
    block_on(async {
        let db = Sqlite::create(&path).await?;
        let s = db.local();
        let t = s.submit(CommandId::new(), Command::Create("Check")).await?;
        let a = apply(s, t, issue(s, Permission::Change(Edit::Start))).await?;
        let b = apply(s, a, issue(s, Permission::Change(Edit::RequestReview))).await?;
        let c = apply(s, b, issue(s, Permission::Effect(send()))).await?;
        let p = Proposal {
            steps: vec![
                Step {
                    grant: GrantId(a),
                    edit: Edit::Start,
                },
                Step {
                    grant: GrantId(b),
                    edit: Edit::RequestReview,
                },
            ],
            effect: Some((GrantId(c), send())),
        };
        s.preview(c, &p).await?;
        let v = apply(s, c, Policy::Propose(p.clone())).await?;
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'private-error'); END;").unwrap();
        let id = CommandId::new();
        let action = Policy::Approve(p.clone());
        let command = Command::Policy(v, &action);
        let err = s.submit(id, command).await.unwrap_err();
        assert_eq!(err, Error::Storage);
        assert!(!err.to_string().contains("private-error"));
        assert_eq!(s.get(t.id).await?.status, TaskStatus::Open);
        assert_eq!(s.review(t.id).await?.proposal, Some(ReviewState::Pending));
        assert!(s.review(t.id).await?.effects.is_empty());
        assert_eq!(s.history(t.id).await?.len(), 5);
        conn.execute_batch("DROP TRIGGER fail_receipt").unwrap();
        db.close().await?;
        let db = Sqlite::open(&path).await?;
        let s = db.local();
        let approved = s.submit(id, command).await?;
        assert_eq!(s.get(t.id).await?.status, TaskStatus::InReview);
        assert_eq!(s.submit(id, command).await?, approved);
        assert_eq!(s.preview(approved, &p).await, Err(Error::PermissionDenied));
        let records:String=conn.query_row("SELECT group_concat(data) FROM (SELECT body AS data FROM policies UNION ALL SELECT intent FROM receipts UNION ALL SELECT event FROM history)",[],|r|r.get(0)).unwrap();
        assert!(!records.contains("private-"));
        let begin = Policy::Begin {
            approval: approved,
            effect: send(),
        };
        conn.execute_batch("CREATE TRIGGER fail_send BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        assert_eq!(apply(s, approved, begin.clone()).await, Err(Error::Storage));
        assert_eq!(s.review(t.id).await?.effects[0].state, EffectState::Ready);
        conn.execute_batch("DROP TRIGGER fail_send").unwrap();
        apply(s, approved, begin).await?;
        db.close().await
    })
}

#[derive(Default)]
struct Provider {
    calls: Vec<TaskVersion>,
}

impl Provider {
    fn deliver(&mut self, attempt: TaskVersion, lose_reply: bool) -> Option<Resolution> {
        self.calls.push(attempt);
        if lose_reply {
            None
        } else {
            Some(Resolution::Confirmed)
        }
    }
}

#[test]
fn competing_sends_leave_one_unknown_across_cancel_and_restart() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.db");
    block_on(async {
        let db = Sqlite::create(&path).await?;
        let other = Sqlite::open(&path).await?;
        let a = prepare(db.local(), send()).await?;
        let b = prepare(other.local(), send()).await?;
        let begin = |approval| Policy::Begin {
            approval,
            effect: send(),
        };
        let (x, y) = zip(
            apply(db.local(), a, begin(a)),
            apply(other.local(), b, begin(b)),
        )
        .await;
        let (attempt, blocked) = match (x, y) {
            (Ok(v), Err(Error::ReconciliationRequired)) => (v, b),
            (Err(Error::ReconciliationRequired), Ok(v)) => (v, a),
            result => panic!("unexpected results: {result:?}"),
        };
        let mut provider = Provider::default();
        assert_eq!(provider.deliver(attempt, true), None);
        let cancelled = db
            .local()
            .submit(CommandId::new(), Command::Cancel(attempt))
            .await?;
        db.close().await?;
        other.close().await?;
        let db = Sqlite::open(&path).await?;
        let s = db.local();
        assert_eq!(
            s.review(cancelled.id).await?.effects[0].state,
            EffectState::Unknown
        );
        assert_eq!(
            s.review(blocked.id).await?.effects[0].state,
            EffectState::ReconciliationRequired
        );
        assert_eq!(
            apply(s, blocked, begin(blocked)).await,
            Err(Error::ReconciliationRequired)
        );
        assert_eq!(prepare(s, send()).await, Err(Error::ReconciliationRequired));
        let mut independent = send();
        independent.target = "another".into();
        let ready = prepare(s, independent.clone()).await?;
        let second = apply(
            s,
            ready,
            Policy::Begin {
                approval: ready,
                effect: independent,
            },
        )
        .await?;
        let result = provider.deliver(second, false).unwrap();
        apply(
            s,
            second,
            Policy::Resolve {
                attempt: second,
                result,
            },
        )
        .await?;
        assert_eq!(provider.calls, [attempt, second]);
        assert_eq!(
            s.review(second.id).await?.effects[0].state,
            EffectState::Confirmed
        );
        let fixed = apply(
            s,
            cancelled,
            Policy::Resolve {
                attempt,
                result: Resolution::NotStarted,
            },
        )
        .await?;
        assert_eq!(s.get(fixed.id).await?.status, TaskStatus::Cancelled);
        assert_eq!(
            apply(s, fixed, begin(fixed)).await,
            Err(Error::Closed(TaskStatus::Cancelled))
        );
        apply(s, blocked, begin(blocked)).await?;
        db.close().await
    })
}

#[test]
fn disclosure_and_live_agent_permissions_are_checked_at_commit() -> Result<(), Error> {
    use operis::{Disclosure, Execution, ExternalRef, Input, Outcome, Output, RequestId, RunId};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tasks.db");
    block_on(async {
        let db = Sqlite::create(&path).await?;
        let s = db.local();
        let agent = db.register_actor().await?;
        let t = s
            .submit(CommandId::new(), Command::Create("Review"))
            .await?;
        db.set_access(t.id, agent, Some(Access::Read)).await?;
        let spec = Execution::Request {
            operation: "read".into(),
            executor: s.actor(),
            input: Input::Goal,
            materials: vec![],
        };
        let v = s
            .submit(CommandId::new(), Command::Execution(t, &spec))
            .await?;
        let claimed = s
            .submit(
                CommandId::new(),
                Command::Execution(v, &Execution::Claim(RequestId(v))),
            )
            .await?;
        let run = RunId(claimed);
        let v = s
            .submit(
                CommandId::new(),
                Command::Execution(
                    claimed,
                    &Execution::Connect(run, ExternalRef::new("host", "hidden-id")?),
                ),
            )
            .await?;
        let value = Output::Text("selected-text".into());
        let outcome = Outcome::Succeeded {
            output: Some(value.clone()),
            artifact: None,
            evidence: None,
        };
        let v = s
            .submit(
                CommandId::new(),
                Command::Execution(v, &Execution::Report(run, outcome)),
            )
            .await?;
        let grant = Grant {
            principal: s.actor(),
            agent: Some(agent),
            usage: Usage::Once,
            expires_at: None,
            permission: Permission::Disclose {
                run,
                destination: "local".into(),
            },
        };
        let v = apply(s, v, Policy::Grant(grant)).await?;
        let d = Disclosure {
            grant: GrantId(v),
            run,
            destination: "local".into(),
        };
        let tool = db.via_agent(s.actor(), agent).await?;
        assert_eq!(tool.executions(t.id).await, Err(Error::PermissionDenied));
        let key = CommandId::new();
        assert_eq!(tool.disclose(key, v, &d).await?, value);
        assert_eq!(
            tool.history(t.id).await?.last().unwrap().change,
            Change::Disclosure
        );
        db.close().await?;
        let db = Sqlite::open(&path).await?;
        let tool = db.via_agent(db.local().actor(), agent).await?;
        assert_eq!(
            tool.disclose(key, v, &d).await,
            Err(Error::PermissionDenied)
        );
        db.set_access(t.id, agent, None).await?;
        assert_eq!(tool.review(t.id).await, Err(Error::NotFound));
        db.close().await
    })
}
