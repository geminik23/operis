#![cfg(all(feature = "sqlite", feature = "schedule"))]
use futures_lite::future::{block_on, zip};
use operis::schedule::{
    Action, OccurrenceId, Rule, Schedule, ScheduleId, ScheduledRequest, Trigger,
};
use operis::{
    Command, CommandId, Effect, EffectState, Error, Execution, ExternalRef, Grant, GrantId, Input,
    Permission, Policy, Proposal, RequestId, Resolution, RunId, Sqlite, SqliteSession, TaskStatus,
    TaskVersion, Usage,
};
use tokio_rusqlite::rusqlite::Connection;

async fn submit(session: &SqliteSession, cmd: Command<'_>) -> Result<TaskVersion, Error> {
    session.submit(CommandId::new(), cmd).await
}
fn rule(action: Action) -> Rule {
    Rule {
        trigger: Trigger::Event {
            kind: "update".into(),
        },
        action,
    }
}
fn add(action: Action) -> Schedule {
    Schedule::Add {
        rule: rule(action),
        at: "2026-12-01T00:00:00Z".parse().unwrap(),
    }
}
fn deliver(id: TaskVersion, event: &str) -> Schedule {
    Schedule::Deliver {
        id: ScheduleId(id),
        kind: "update".into(),
        at: "2026-12-13T00:00:00Z".parse().unwrap(),
        delivery: ExternalRef::new("tracker", event).unwrap(),
    }
}
fn grant(session: &SqliteSession, permission: Permission) -> Policy {
    Policy::Grant(Grant {
        principal: session.actor(),
        agent: None,
        usage: Usage::Once,
        expires_at: None,
        permission,
    })
}
fn effect() -> Effect {
    Effect {
        operation: "post".into(),
        contract: "v1:body".into(),
        target: "mock".into(),
        content: b"report".to_vec(),
    }
}
async fn review(
    s: &SqliteSession,
    version: TaskVersion,
    id: OccurrenceId,
) -> Result<TaskVersion, Error> {
    let g = submit(
        s,
        Command::Policy(version, &grant(s, Permission::Occurrence(id, effect()))),
    )
    .await?;
    let p = Proposal {
        steps: vec![],
        effect: Some((GrantId(g), effect())),
    };
    let pending = submit(s, Command::Policy(g, &Policy::Propose(p.clone()))).await?;
    submit(s, Command::Policy(pending, &Policy::Approve(p))).await
}

#[test]
fn occurrence_request_grant_and_receipt_commit_together_across_connections() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let t = submit(s, Command::Create("Check")).await?;
        let request = ScheduledRequest {
            operation: "inspect".into(),
            executor: s.actor(),
            input: Input::Goal,
            materials: vec![],
        };
        let g = submit(
            s,
            Command::Policy(t, &grant(s, Permission::Schedule(request.clone()))),
        )
        .await?;
        let a = submit(
            s,
            Command::Schedule(
                g,
                &add(Action::Request {
                    grant: GrantId(g),
                    request,
                }),
            ),
        )
        .await?;
        let conn = Connection::open(&file).unwrap();
        conn.execute_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        let key = CommandId::new();
        let event = deliver(a, "1");
        let command = Command::Schedule(a, &event);
        assert_eq!(s.submit(key, command).await, Err(Error::Storage));
        assert!(s.schedules(t.id).await?.occurrences().is_empty());
        assert!(s.executions(t.id).await?.requests().is_empty());
        assert_eq!(s.get(t.id).await?.version, a);
        conn.execute_batch("DROP TRIGGER fail_receipt").unwrap();
        let other = Sqlite::open(&file).await?;
        let (first, second) = zip(s.submit(key, command), other.local().submit(key, command)).await;
        let recorded = first?;
        assert_eq!(second?, recorded);
        db.close().await?;
        other.close().await?;
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        let book = s.schedules(t.id).await?;
        assert_eq!(book.occurrences().len(), 1);
        assert_eq!(book.occurrences()[0].request, Some(RequestId(recorded)));
        assert_eq!(
            s.executions(t.id).await?.requests()[0].occurrence,
            Some(OccurrenceId(recorded))
        );
        assert_eq!(
            submit(s, Command::Schedule(recorded, &event)).await,
            Err(Error::DuplicateOccurrence)
        );
        assert_eq!(
            submit(s, Command::Schedule(recorded, &deliver(a, "2"))).await,
            Err(Error::PermissionDenied)
        );
        let active = submit(
            s,
            Command::Execution(recorded, &Execution::Claim(RequestId(recorded))),
        )
        .await?;
        let replaced = Schedule::Replace {
            id: ScheduleId(a),
            rule: rule(Action::Record),
            at: "2026-12-14T00:00:00Z".parse().unwrap(),
        };
        let updated = submit(s, Command::Schedule(active, &replaced)).await?;
        let run = RunId(active);
        let connected = submit(
            s,
            Command::Execution(
                updated,
                &Execution::Connect(run, ExternalRef::new("inspect", "1")?),
            ),
        )
        .await?;
        let reported = submit(
            s,
            Command::Execution(
                connected,
                &Execution::Report(
                    run,
                    operis::Outcome::Succeeded {
                        output: None,
                        artifact: None,
                        evidence: None,
                    },
                ),
            ),
        )
        .await?;
        assert_eq!(
            submit(s, Command::Execution(reported, &Execution::Accept(run))).await,
            Err(Error::ScheduleChanged)
        );
        let history = s.executions(t.id).await?;
        assert!(history.run(run)?.outcome.is_some());
        assert!(!history.is_current(run)?);
        assert_eq!(s.get(t.id).await?.status, TaskStatus::Open);
        db.close().await
    })
}

#[test]
fn each_review_is_bound_to_its_occurrence_and_unknown_blocks_the_next() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let t = submit(s, Command::Create("Review")).await?;
        let independent = submit(s, Command::Schedule(t, &add(Action::Record))).await?;
        let a = submit(s, Command::Schedule(independent, &add(Action::Review))).await?;
        let first = submit(s, Command::Schedule(a, &deliver(a, "1"))).await?;
        let mut blanket = match grant(s, Permission::Occurrence(OccurrenceId(first), effect())) {
            Policy::Grant(g) => g,
            _ => unreachable!(),
        };
        blanket.usage = Usage::Persistent;
        assert_eq!(
            submit(s, Command::Policy(first, &Policy::Grant(blanket))).await,
            Err(Error::PermissionDenied)
        );
        let approval = review(s, first, OccurrenceId(first)).await?;
        let begin = Policy::Begin {
            approval,
            effect: effect(),
        };
        let paused = submit(
            s,
            Command::Schedule(approval, &Schedule::Pause(ScheduleId(independent))),
        )
        .await?;
        assert_eq!(s.review(t.id).await?.effects[0].state, EffectState::Ready);
        let attempt = submit(s, Command::Policy(paused, &begin)).await?;
        let second = submit(s, Command::Schedule(attempt, &deliver(a, "2"))).await?;
        assert!(s.executions(t.id).await?.requests().is_empty());
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        let view = s.review(t.id).await?;
        assert_eq!(view.effects[0].occurrence, Some(OccurrenceId(first)));
        assert_eq!(view.effects[0].state, EffectState::Unknown);
        assert!(submit(s, Command::Policy(second, &begin)).await.is_err());
        assert_eq!(
            review(s, second, OccurrenceId(second)).await,
            Err(Error::ReconciliationRequired)
        );
        let current = s.get(t.id).await?.version;
        let resolved = submit(
            s,
            Command::Policy(
                current,
                &Policy::Resolve {
                    attempt,
                    result: Resolution::Confirmed,
                },
            ),
        )
        .await?;
        let ready = review(s, resolved, OccurrenceId(second)).await?;
        assert_eq!(
            s.review(t.id).await?.effects[1].occurrence,
            Some(OccurrenceId(second))
        );
        let cancelled = submit(
            s,
            Command::Schedule(ready, &Schedule::Cancel(ScheduleId(a))),
        )
        .await?;
        assert!(
            submit(
                s,
                Command::Policy(
                    cancelled,
                    &Policy::Begin {
                        approval: ready,
                        effect: effect()
                    }
                )
            )
            .await
            .is_err()
        );
        assert_eq!(
            s.review(t.id).await?.effects[0].state,
            EffectState::Confirmed
        );
        db.close().await
    })
}

#[test]
fn schedule_format_is_opted_in_only_on_first_successful_write() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let conn = Connection::open(&file).unwrap();
        let format = || {
            conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
                .unwrap()
        };
        let t = submit(db.local(), Command::Create("Check")).await?;
        assert!(db.local().schedules(t.id).await?.entries().is_empty());
        assert_eq!(format(), 5);
        conn.execute_batch("CREATE TRIGGER fail_receipt BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
        assert_eq!(
            submit(db.local(), Command::Schedule(t, &add(Action::Record))).await,
            Err(Error::Storage)
        );
        assert_eq!(format(), 5);
        conn.execute_batch("DROP TRIGGER fail_receipt").unwrap();
        submit(db.local(), Command::Schedule(t, &add(Action::Record))).await?;
        assert_eq!(format(), 6);
        db.close().await
    })
}

#[test]
fn both_orders_of_local_acceptance_and_scheduling_restore_format_eight() -> Result<(), Error> {
    use operis::{Claim, ClaimMode, Outcome, RequestState};
    for scheduled_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("local.db");
        block_on(async {
            let db = Sqlite::create(&file).await?;
            let s = db.local();
            let t = submit(s, Command::Create("Inspect")).await?;
            let (version, request) = if scheduled_first {
                let spec = ScheduledRequest {
                    operation: "inspect".into(),
                    executor: s.actor(),
                    input: Input::Goal,
                    materials: vec![],
                };
                let g = submit(
                    s,
                    Command::Policy(t, &grant(s, Permission::Schedule(spec.clone()))),
                )
                .await?;
                let rule = submit(
                    s,
                    Command::Schedule(
                        g,
                        &add(Action::Request {
                            grant: GrantId(g),
                            request: spec,
                        }),
                    ),
                )
                .await?;
                let occurrence = submit(s, Command::Schedule(rule, &deliver(rule, "1"))).await?;
                (occurrence, RequestId(occurrence))
            } else {
                let v = submit(
                    s,
                    Command::Execution(
                        t,
                        &Execution::Request {
                            operation: "inspect".into(),
                            executor: s.actor(),
                            input: Input::Goal,
                            materials: vec![],
                        },
                    ),
                )
                .await?;
                (v, RequestId(v))
            };
            assert_eq!(s.candidates(version).await?[0].state, RequestState::Ready);
            let Claim::Acquired(run) = s
                .claim(CommandId::new(), version, request, ClaimMode::Local)
                .await?
            else {
                panic!()
            };
            let current = if scheduled_first {
                run.0
            } else {
                submit(s, Command::Schedule(run.0, &add(Action::Review))).await?
            };
            db.close().await?;
            assert_eq!(
                Connection::open(&file)
                    .unwrap()
                    .query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
                    .unwrap(),
                8
            );
            let db = Sqlite::open(&file).await?;
            let s = db.local();
            assert_eq!(
                s.candidates(current).await?[0].state,
                RequestState::Active(run)
            );
            assert_eq!(s.schedules(t.id).await?.entries().len(), 1);
            submit(
                s,
                Command::Execution(current, &Execution::Report(run, Outcome::Failed)),
            )
            .await?;
            db.close().await
        })?;
    }
    Ok(())
}

#[test]
fn restart_coalesces_a_long_backlog_without_dispatching_a_write() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let t = submit(s, Command::Create("Weekly review")).await?;
        let rule = Rule {
            trigger: Trigger::Daily {
                zone: "Asia/Seoul".parse().unwrap(),
                time: "09:00".parse().unwrap(),
            },
            action: Action::Review,
        };
        let v = submit(
            s,
            Command::Schedule(
                t,
                &Schedule::Add {
                    rule,
                    at: "2026-01-01T00:00:00Z".parse().unwrap(),
                },
            ),
        )
        .await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        let tick = Schedule::Tick {
            id: ScheduleId(v),
            at: "2030-12-13T00:02:00Z".parse().unwrap(),
        };
        let recorded = submit(s, Command::Schedule(v, &tick)).await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        assert_eq!(
            submit(s, Command::Schedule(recorded, &tick)).await,
            Err(Error::NotDue)
        );
        let book = s.schedules(t.id).await?;
        assert_eq!(book.occurrences().len(), 1);
        assert!(book.occurrences()[0].coalesced);
        assert_eq!(
            book.next_due(),
            Some("2030-12-14T00:00:00Z".parse().unwrap())
        );
        assert!(s.review(t.id).await?.effects.is_empty());
        assert!(s.executions(t.id).await?.requests().is_empty());
        db.close().await
    })
}
