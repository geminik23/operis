use super::corrupt_copy;
use futures_lite::future::block_on;
use operis::{schedule::*, *};
use std::{fs, io::Write, path::Path, process};

fn effect() -> Effect {
    Effect {
        operation: "send".into(),
        contract: "mail-v1".into(),
        target: "private-recipient".into(),
        content: b"private-report".to_vec(),
    }
}
fn grant(s: &SqliteSession, permission: Permission) -> Policy {
    Policy::Grant(Grant {
        principal: s.actor(),
        agent: None,
        permission,
        usage: Usage::Once,
        expires_at: None,
    })
}
async fn submit(s: &SqliteSession, c: Command<'_>) -> Result<TaskVersion, Error> {
    s.submit(CommandId::new(), c).await
}
async fn add(s: &SqliteSession, t: TaskVersion, action: Action) -> Result<TaskVersion, Error> {
    submit(
        s,
        Command::Schedule(
            t,
            &Schedule::Add {
                rule: Rule {
                    trigger: Trigger::Event {
                        kind: "report".into(),
                    },
                    action,
                },
                at: "2026-12-13T00:00:00Z".parse().unwrap(),
            },
        ),
    )
    .await
}
async fn deliver(
    s: &SqliteSession,
    t: TaskVersion,
    id: TaskVersion,
    key: &str,
) -> Result<TaskVersion, Error> {
    submit(
        s,
        Command::Schedule(
            t,
            &Schedule::Deliver {
                id: ScheduleId(id),
                kind: "report".into(),
                at: "2026-12-13T01:00:00Z".parse().unwrap(),
                delivery: ExternalRef::new("system", key)?,
            },
        ),
    )
    .await
}
async fn approve(s: &SqliteSession, t: TaskVersion, p: Permission) -> Result<TaskVersion, Error> {
    let g = submit(s, Command::Policy(t, &grant(s, p))).await?;
    let proposal = Proposal {
        steps: vec![],
        effect: Some((GrantId(g), effect())),
    };
    let v = submit(s, Command::Policy(g, &Policy::Propose(proposal.clone()))).await?;
    submit(s, Command::Policy(v, &Policy::Approve(proposal))).await
}

// Only a newly committed reservation reaches this file-backed provider. Its reply is lost.
async fn dispatch(
    dir: &Path,
    s: &SqliteSession,
    key: CommandId,
    approval: TaskVersion,
) -> Result<TaskVersion, Error> {
    let v = s
        .submit(
            key,
            Command::Policy(
                approval,
                &Policy::Begin {
                    approval,
                    effect: effect(),
                },
            ),
        )
        .await?;
    let mut calls = fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(dir.join("calls"))
        .unwrap();
    writeln!(calls, "{}:{}", v.id, v.revision).unwrap();
    calls.sync_all().unwrap();
    Ok(v)
}

async fn originate(dir: &Path) -> Result<(), Error> {
    let db = Sqlite::create(dir.join("work.db")).await?;
    let s = db.local();
    let worker = db.register_actor().await?;
    let next = db.register_actor().await?;
    let t = submit(s, Command::Create("Report")).await?;
    for actor in [worker, next] {
        db.set_access(t.id, actor, Some(Access::Edit)).await?;
    }
    let t = submit(s, Command::Assign(t, Some(worker))).await?;
    let spec = ScheduledRequest {
        executor: worker,
        operation: "count".into(),
        input: Input::Goal,
        materials: vec![],
    };
    let g = submit(
        s,
        Command::Policy(t, &grant(s, Permission::Schedule(spec.clone()))),
    )
    .await?;
    let timer = add(
        s,
        g,
        Action::Request {
            grant: GrantId(g),
            request: spec,
        },
    )
    .await?;
    let request = deliver(s, timer, timer, "counts").await?;
    let w = db.session(worker).await?;
    let run = submit(
        &w,
        Command::Execution(request, &Execution::Claim(RequestId(request))),
    )
    .await?;
    let v = submit(
        &w,
        Command::Execution(
            run,
            &Execution::Connect(RunId(run), ExternalRef::new("worker", "remote")?),
        ),
    )
    .await?;
    let v = submit(
        &w,
        Command::Execution(
            v,
            &Execution::Report(
                RunId(run),
                Outcome::Succeeded {
                    output: Some(Output::Count(9)),
                    artifact: None,
                    evidence: None,
                },
            ),
        ),
    )
    .await?;
    let v = submit(s, Command::Policy(v, &Policy::Revoke(GrantId(g)))).await?;
    let v = submit(s, Command::Assign(v, Some(next))).await?;
    db.set_access(t.id, worker, None).await?;
    let v = submit(s, Command::Schedule(v, &Schedule::Pause(ScheduleId(timer)))).await?;
    let review = add(s, v, Action::Review).await?;
    let occurrence = deliver(s, review, review, "send").await?;
    let approval = approve(
        s,
        occurrence,
        Permission::Occurrence(OccurrenceId(occurrence), effect()),
    )
    .await?;
    let key = CommandId::new();
    fs::write(
        dir.join("host"),
        format!("{}\n{}\n{}\n{}\n{}", t.id, s.actor(), worker, next, key),
    )
    .unwrap();
    let attempt = dispatch(dir, s, key, approval).await?;
    submit(s, Command::Cancel(attempt)).await?;
    process::exit(0)
}

#[test]
fn cancelled_unknown_across_processes() -> Result<(), Error> {
    const CHILD: &str = "OPERIS_RECOVERY_DIR";
    if let Some(dir) = std::env::var_os(CHILD) {
        return block_on(originate(Path::new(&dir)));
    }
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let status = process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "flow::cancelled_unknown_across_processes"])
        .env(CHILD, dir)
        .status()
        .unwrap();
    assert!(status.success());
    let file = dir.join("work.db");
    for sql in [
        "DELETE FROM uncertain",
        "INSERT INTO uncertain SELECT zeroblob(32),id FROM tasks LIMIT 1",
        "DELETE FROM bindings",
        "UPDATE bindings SET revision=1",
        "INSERT INTO bindings SELECT 'worker','other',id,1 FROM tasks",
        "DELETE FROM policies",
        "DELETE FROM executions",
        "DELETE FROM schedules",
        "UPDATE policies SET body=json_set(body,'$.grants[0].used_by',NULL)",
        "UPDATE policies SET body=json_set(body,'$.grants[1].used_by.revision',1)",
        "UPDATE policies SET body=json_set(body,'$.effects[0].attempt.revision',1)",
        "UPDATE policies SET body=json_set(body,'$.effects[0].ready_at.revision',json_extract(body,'$.effects[0].attempt.revision'))",
        "UPDATE policies SET body=json_set(body,'$.effects[0].state','Confirmed')",
        "UPDATE executions SET body=json_set(body,'$.runs[0].owner',json_extract(body,'$.requests[0].requester'))",
        "UPDATE executions SET body=json_set(body,'$.runs[0].request.revision',1)",
        "UPDATE executions SET body=json_set(body,'$.runs[0].outcome.Succeeded.output.Count',10)",
        "UPDATE executions SET body=json_set(body,'$.requests[0].operation','different')",
        "UPDATE executions SET body=json_set(body,'$.requests[0].occurrence',NULL)",
        "UPDATE schedules SET body=json_set(body,'$.occurrences[0].request',NULL)",
        "UPDATE schedules SET body=json_set(body,'$.occurrences[0].definition.revision',1)",
        "UPDATE schedules SET body=json_insert(body,'$.occurrences[#]',json_extract(body,'$.occurrences[0]'))",
        "UPDATE receipts SET intent=json_set(intent,'$.text_hash[0]',(json_extract(intent,'$.text_hash[0]')+1)%256) WHERE revision=8",
        "DROP INDEX receipt_version; PRAGMA user_version=4; UPDATE receipts SET intent=json_remove(intent,'$.policy','$.scheduled_at')",
    ] {
        corrupt_copy(&file, sql);
    }
    let host = fs::read_to_string(dir.join("host")).unwrap();
    let mut lines = host.lines();
    let id: TaskId = lines.next().unwrap().parse()?;
    let local: ActorId = lines.next().unwrap().parse()?;
    let worker: ActorId = lines.next().unwrap().parse()?;
    let next: ActorId = lines.next().unwrap().parse()?;
    let key = lines.next().unwrap().parse()?;
    block_on(async {
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        assert_eq!(s.actor(), local);
        let reader = db.session(next).await?;
        let t = reader.get(id).await?;
        assert_eq!(t.status, TaskStatus::Cancelled);
        assert_eq!(t.assignee, Some(next));
        assert_eq!(t.goal, "Report");
        let log = reader.executions(id).await?;
        assert_eq!(log.runs()[0].owner, worker);
        assert!(matches!(
            log.runs()[0].outcome,
            Some(Outcome::Succeeded {
                output: Some(Output::Count(9)),
                ..
            })
        ));
        assert!(!log.is_current(log.runs()[0].id)?);
        assert_eq!(
            db.session(worker).await?.get(id).await,
            Err(Error::NotFound)
        );
        let history = reader.history(id).await?;
        assert!(
            history
                .iter()
                .any(|e| e.actor == worker && matches!(e.change, Change::Reported(_)))
        );
        assert!(
            history
                .iter()
                .any(|e| e.actor == local && e.change == Change::Approved)
        );
        let hidden = reader.review(id).await?;
        assert!(hidden.reconciliation_required && hidden.effects.is_empty());
        let tool = db.via_agent(local, next).await?;
        assert_eq!(tool.executions(id).await, Err(Error::PermissionDenied));
        assert_eq!(tool.review(id).await?, hidden);
        assert!(!format!("{history:?}{hidden:?}").contains("private-"));
        let book = s.schedules(id).await?;
        assert_eq!(book.occurrences().len(), 2);
        assert_eq!(book.occurrences()[0].request, Some(log.requests()[0].id));
        let e = s.review(id).await?.effects[0];
        assert_eq!(e.state, EffectState::Unknown);
        assert_eq!(e.occurrence, Some(book.occurrences()[1].id));
        assert_eq!(
            dispatch(dir, s, key, e.approval).await,
            Err(Error::ReconciliationRequired)
        );
        assert_eq!(s.history(id).await?, history);
        let other = submit(s, Command::Create("Independent")).await?;
        assert_eq!(
            approve(s, other, Permission::Effect(effect())).await,
            Err(Error::ReconciliationRequired)
        );
        let attempt = e.attempt.unwrap();
        let accepted = fs::read_to_string(dir.join("calls")).unwrap();
        assert_eq!(
            accepted.trim(),
            format!("{}:{}", attempt.id, attempt.revision)
        );
        let v = submit(
            s,
            Command::Policy(
                t.version,
                &Policy::Resolve {
                    attempt,
                    result: Resolution::Confirmed,
                },
            ),
        )
        .await?;
        assert_eq!(
            submit(
                s,
                Command::Policy(
                    v,
                    &Policy::Begin {
                        approval: e.approval,
                        effect: effect()
                    }
                )
            )
            .await,
            Err(Error::Closed(TaskStatus::Cancelled))
        );
        assert_eq!(
            submit(
                s,
                Command::Execution(v, &Execution::Claim(log.requests()[0].id))
            )
            .await,
            Err(Error::Closed(TaskStatus::Cancelled))
        );
        let independent = submit(s, Command::Complete(s.get(other.id).await?.version)).await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        assert_eq!(db.local().get(other.id).await?.version, independent);
        assert_eq!(db.local().get(id).await?.status, TaskStatus::Cancelled);
        assert_eq!(
            db.local().review(id).await?.effects[0].state,
            EffectState::Confirmed
        );
        assert_eq!(
            fs::read_to_string(dir.join("calls"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        db.close().await
    })?;
    corrupt_copy(
        &file,
        "INSERT INTO uncertain SELECT zeroblob(32),id FROM tasks LIMIT 1",
    );
    Ok(())
}

#[test]
fn legacy_schedule_grant_without_a_rule_can_upgrade() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("grant.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let task = submit(s, Command::Create("daily")).await?;
        let request = ScheduledRequest {
            executor: s.actor(),
            operation: "count".into(),
            input: Input::Goal,
            materials: vec![],
        };
        let g = submit(
            s,
            Command::Policy(task, &grant(s, Permission::Schedule(request.clone()))),
        )
        .await?;
        db.close().await?;
        let conn = tokio_rusqlite::rusqlite::Connection::open(&file).unwrap();
        conn.execute_batch("DROP INDEX receipt_version; PRAGMA user_version=4; UPDATE receipts SET intent=json_remove(intent,'$.policy','$.scheduled_at')").unwrap();
        let db = Sqlite::open(&file).await?;
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
                .unwrap(),
            6
        );
        let id = add(
            db.local(),
            g,
            Action::Request {
                grant: GrantId(g),
                request,
            },
        )
        .await?;
        deliver(db.local(), id, id, "new").await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        assert_eq!(db.local().executions(task.id).await?.requests().len(), 1);
        db.close().await
    })
}

#[test]
fn rule_replacement_and_consumed_grants_survive_reopen() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("rules.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let t = submit(s, Command::Create("Draft")).await?;
        let g = submit(
            s,
            Command::Policy(t, &grant(s, Permission::Change(Edit::Goal("Final".into())))),
        )
        .await?;
        let step = Policy::Change(Step {
            grant: GrantId(g),
            edit: Edit::Goal("Final".into()),
        });
        let v = submit(s, Command::Policy(g, &step)).await?;
        let timer = add(s, v, Action::Record).await?;
        let first = deliver(s, timer, timer, "first").await?;
        let replaced = submit(
            s,
            Command::Schedule(
                first,
                &Schedule::Replace {
                    id: ScheduleId(timer),
                    rule: Rule {
                        trigger: Trigger::Event {
                            kind: "report".into(),
                        },
                        action: Action::Review,
                    },
                    at: "2026-12-13T00:00:00Z".parse().unwrap(),
                },
            ),
        )
        .await?;
        let second = deliver(s, replaced, timer, "second").await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        assert_eq!(
            submit(s, Command::Policy(second, &step)).await,
            Err(Error::PermissionDenied)
        );
        assert_eq!(
            s.schedules(t.id).await?.check_current(OccurrenceId(first)),
            Err(Error::ScheduleChanged)
        );
        assert_eq!(
            deliver(s, second, timer, "first").await,
            Err(Error::DuplicateOccurrence)
        );
        db.close().await
    })?;
    corrupt_copy(
        &file,
        "UPDATE schedules SET body=json_set(body,'$.occurrences[1].delivery',json_extract(body,'$.occurrences[0].delivery'))",
    );
    Ok(())
}
