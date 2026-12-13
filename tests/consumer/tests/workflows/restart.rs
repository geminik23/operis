use super::*;
use operis::{Change, Effect, EffectState, Resolution, Sqlite, SqliteSession};
use std::{fs, path::Path, process};

async fn submit(s: &SqliteSession, cmd: Command<'_>) -> Result<TaskVersion, Error> {
    s.submit(CommandId::new(), cmd).await
}

#[test]
fn a_new_reviewer_finishes_manual_work_after_reopen() -> Result<(), Error> {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("manual.db");
    block_on(async {
        let (workspace, reviewer, saved) = {
            let db = Sqlite::create(&file).await?;
            let author = db.local().actor();
            let reviewer = db.register_actor().await?;
            let task = submit(db.local(), Command::Create("Check invoice")).await?;
            submit(db.local(), Command::Assign(task, Some(reviewer))).await?;
            db.set_access(task.id, reviewer, Some(Access::Edit)).await?;
            db.close().await?;
            (
                author.to_string(),
                reviewer.to_string(),
                task.id.to_string(),
            )
        };
        let db = Sqlite::open(&file).await?;
        assert_eq!(db.local().actor(), workspace.parse()?);
        let inbox = db.session(reviewer.parse()?).await?;
        let id = saved.parse()?;
        let task = inbox.get(id).await?;
        assert_eq!(task.assignee, Some(inbox.actor()));
        assert_eq!(inbox.history(id).await?[0].actor, db.local().actor());
        submit(&inbox, Command::Complete(task.version)).await?;
        assert!(inbox.executions(id).await?.runs().is_empty());
        assert_eq!(inbox.get(id).await?.status, TaskStatus::Completed);
        db.close().await
    })
}

async fn produce(root: &Path) -> Result<(), Error> {
    let db = Sqlite::create(root.join("desk.db")).await?;
    let author = db.local();
    let reviewer = db.register_actor().await?;
    let t = submit(author, Command::Create("November report")).await?;
    db.set_access(t.id, reviewer, Some(Access::Edit)).await?;
    let v = submit(author, Command::Assign(t, Some(author.actor()))).await?;
    let spec = Execution::Request {
        operation: "measure".into(),
        executor: author.actor(),
        input: Input::Goal,
        materials: vec![],
    };
    let request = submit(author, Command::Execution(v, &spec)).await?;
    let candidate = author.candidates(request).await?.remove(0);
    let Claim::Acquired(run) = author
        .claim(
            CommandId::new(),
            request,
            candidate.request,
            ClaimMode::External,
        )
        .await?
    else {
        panic!()
    };
    let connected = submit(
        author,
        Command::Execution(
            run.0,
            &Execution::Connect(run, ExternalRef::new("metrics", "batch-a")?),
        ),
    )
    .await?;
    let result = Outcome::Succeeded {
        output: Some(Output::Count(128)),
        artifact: Some(ExternalRef::new("documents", "report-a")?),
        evidence: Some("verified".into()),
    };
    let v = submit(
        author,
        Command::Execution(connected, &Execution::Report(run, result)),
    )
    .await?;
    let v = submit(author, Command::Assign(v, Some(reviewer))).await?;
    #[cfg(feature = "schedule")]
    let (v, permission) = review_slot(author, v).await?;
    #[cfg(not(feature = "schedule"))]
    let permission = Permission::Effect(mail());
    let grant = Grant {
        principal: author.actor(),
        agent: None,
        permission,
        usage: Usage::Once,
        expires_at: None,
    };
    let g = submit(author, Command::Policy(v, &Policy::Grant(grant))).await?;
    let proposal = Proposal {
        steps: vec![],
        effect: Some((GrantId(g), mail())),
    };
    let pending = submit(
        author,
        Command::Policy(g, &Policy::Propose(proposal.clone())),
    )
    .await?;
    let approval = submit(author, Command::Policy(pending, &Policy::Approve(proposal))).await?;
    fs::write(
        root.join("account"),
        format!("{}\n{}\n{}", author.actor(), reviewer, t.id),
    )
    .unwrap();
    let attempt = submit(
        author,
        Command::Policy(
            approval,
            &Policy::Begin {
                approval,
                effect: mail(),
            },
        ),
    )
    .await?;
    // Only the simulated mail service knows the acceptance record. Its reply never reaches Operis.
    use std::io::Write;
    let mut service = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join("mail-service"))
        .unwrap();
    writeln!(service, "{}:{}", attempt.id, attempt.revision).unwrap();
    service.sync_all().unwrap();
    process::exit(0)
}

fn mail() -> Effect {
    Effect {
        operation: "mail".into(),
        contract: "document-v1".into(),
        target: "private-recipient".into(),
        content: b"private-message".to_vec(),
    }
}

#[cfg(feature = "schedule")]
async fn review_slot(
    s: &SqliteSession,
    v: TaskVersion,
) -> Result<(TaskVersion, Permission), Error> {
    use operis::schedule::{Action, OccurrenceId, Rule, Schedule, ScheduleId, Trigger};
    let at = "2026-12-01T00:00:00Z".parse().unwrap();
    let rule = Rule {
        trigger: Trigger::Once(at),
        action: Action::Review,
    };
    let added = submit(s, Command::Schedule(v, &Schedule::Add { rule, at })).await?;
    let v = submit(
        s,
        Command::Schedule(
            added,
            &Schedule::Tick {
                id: ScheduleId(added),
                at,
            },
        ),
    )
    .await?;
    Ok((v, Permission::Occurrence(OccurrenceId(v), mail())))
}

#[test]
fn resume_by_task_id_without_a_second_send() -> Result<(), Error> {
    const ROOT: &str = "REPORT_DESK_CHILD";
    if let Some(path) = std::env::var_os(ROOT) {
        return block_on(produce(Path::new(&path)));
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let status = process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "restart::resume_by_task_id_without_a_second_send",
        ])
        .env(ROOT, root)
        .status()
        .unwrap();
    assert!(status.success());
    let account = fs::read_to_string(root.join("account")).unwrap();
    let mut lines = account.lines();
    let user: ActorId = lines.next().unwrap().parse()?;
    let reviewer: ActorId = lines.next().unwrap().parse()?;
    let id: TaskId = lines.next().unwrap().parse()?;
    assert_eq!(lines.next(), None);
    block_on(async {
        let db = Sqlite::open(root.join("desk.db")).await?;
        assert_eq!(db.local().actor(), user);
        let next = db.session(reviewer).await?;
        let task = next.get(id).await?;
        assert_eq!(task.goal, "November report");
        assert_eq!(task.assignee, Some(reviewer));
        let history = next.history(id).await?;
        assert!(
            history
                .iter()
                .any(|e| e.actor == user && e.change == Change::Assigned(Some(reviewer)))
        );
        let log = next.executions(id).await?;
        let run = log
            .runs()
            .iter()
            .find(|r| matches!(r.outcome, Some(Outcome::Succeeded { .. })))
            .unwrap();
        assert!(log.is_current(run.id)?);
        assert_eq!(log.request(run.request)?.operation, "measure");
        assert!(
            history
                .iter()
                .any(|e| e.actor == run.owner && e.change == Change::Reported(run.id))
        );
        let Some(Outcome::Succeeded {
            output,
            artifact,
            evidence,
        }) = &run.outcome
        else {
            panic!("missing result")
        };
        assert_eq!(*output, Some(Output::Count(128)));
        assert_eq!(artifact.as_ref().unwrap().key(), "report-a");
        assert_eq!(evidence.as_deref(), Some("verified"));
        let review = next.review(id).await?;
        assert!(review.reconciliation_required && review.effects.is_empty());
        assert!(!format!("{review:?}{history:?}").contains("private-"));
        assert_eq!(
            submit(&next, Command::Complete(task.version)).await,
            Err(Error::ReconciliationRequired)
        );
        let stranger = db.session(db.register_actor().await?).await?;
        assert_eq!(stranger.get(id).await, Err(Error::NotFound));
        assert_eq!(stranger.review(id).await, Err(Error::NotFound));
        assert_eq!(stranger.executions(id).await, Err(Error::NotFound));
        let owner = db.local();
        let duplicate = submit(owner, Command::Create("Another delivery")).await?;
        let grant = Grant {
            principal: user,
            agent: None,
            permission: Permission::Effect(mail()),
            usage: Usage::Once,
            expires_at: None,
        };
        let issued = submit(owner, Command::Policy(duplicate, &Policy::Grant(grant))).await?;
        let retry = Proposal {
            steps: vec![],
            effect: Some((GrantId(issued), mail())),
        };
        assert_eq!(
            submit(owner, Command::Policy(issued, &Policy::Propose(retry))).await,
            Err(Error::ReconciliationRequired)
        );
        let visible = owner.review(id).await?;
        let outstanding = visible
            .effects
            .iter()
            .find(|e| e.state == EffectState::Unknown)
            .unwrap();
        #[cfg(feature = "schedule")]
        assert_eq!(
            outstanding.occurrence,
            Some(owner.schedules(id).await?.occurrences()[0].id)
        );
        let attempt = outstanding.attempt.unwrap();
        assert_eq!(
            format!("{}:{}", attempt.id, attempt.revision),
            fs::read_to_string(root.join("mail-service"))
                .unwrap()
                .trim()
        );
        submit(
            owner,
            Command::Policy(
                task.version,
                &Policy::Resolve {
                    attempt,
                    result: Resolution::Confirmed,
                },
            ),
        )
        .await?;
        assert!(matches!(
            submit(&next, Command::Complete(task.version)).await,
            Err(Error::StaleRevision { .. })
        ));
        let latest = next.get(id).await?.version;
        submit(
            &next,
            Command::Execution(latest, &Execution::Accept(run.id)),
        )
        .await?;
        assert_eq!(next.get(id).await?.status, TaskStatus::Completed);
        assert_eq!(
            fs::read_to_string(root.join("mail-service"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        db.close().await
    })
}
