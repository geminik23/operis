#![cfg(feature = "sqlite")]

use futures_lite::future::block_on;
use operis::{Command, CommandId, Error, Sqlite};
use std::{fs, path::Path};
use tokio_rusqlite::rusqlite::Connection;

#[test]
fn exclusive_creation_and_workspace_identity() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("new.db");
    let gate = std::sync::Barrier::new(2);
    let start = || {
        gate.wait();
        block_on(Sqlite::create(&file))
    };
    let db = std::thread::scope(|s| {
        let a = s.spawn(start);
        match (start(), a.join().unwrap()) {
            (Ok(db), Err(_)) | (Err(_), Ok(db)) => db,
            _ => panic!("expected one creator"),
        }
    });
    let actor = db.local().actor();
    block_on(db.close())?;
    assert!(block_on(Sqlite::create(&file)).is_err());
    let reopened = block_on(Sqlite::open(&file))?;
    assert_eq!(reopened.local().actor(), actor);
    let other = block_on(Sqlite::create(dir.path().join("other.db")))?;
    assert_ne!(other.local().actor(), actor);
    Ok(())
}

#[cfg(feature = "schedule")]
#[path = "recovery/flow.rs"]
mod flow;

#[test]
fn hidden_edges_and_active_attempts_are_not_optional() -> Result<(), Error> {
    use operis::{Execution, Input, Relation, RelationKind, RequestId};
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("graph.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let a = s.submit(CommandId::new(), Command::Create("a")).await?;
        let b = s.submit(CommandId::new(), Command::Create("b")).await?;
        let edge = Relation::new(RelationKind::RequiredChild, b.id);
        let a = s.submit(CommandId::new(), Command::Link(a, edge)).await?;
        db.set_access(b.id, s.actor(), None).await?;
        let request = Execution::Request {
            operation: "check".into(),
            executor: s.actor(),
            input: Input::Goal,
            materials: vec![],
        };
        let r = s
            .submit(CommandId::new(), Command::Execution(a, &request))
            .await?;
        s.submit(
            CommandId::new(),
            Command::Execution(r, &Execution::Claim(RequestId(r))),
        )
        .await?;
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        assert!(db.local().blockers(a.id).await?.restricted);
        assert!(db.local().executions(a.id).await?.active().is_some());
        db.close().await?;
        corrupt_copy(
            &file,
            &format!(
                "DELETE FROM tasks WHERE id='{0}'; DELETE FROM history WHERE task='{0}'; DELETE FROM receipts WHERE task='{0}';",
                b.id
            ),
        );
        corrupt_copy(
            &file,
            &format!(
                "UPDATE tasks SET links=json_set(links,'$[0].target',json_extract(body,'$.version.id')) WHERE id='{0}'; UPDATE receipts SET intent=json_set(intent,'$.related',json_extract(intent,'$.target.id')) WHERE revision=2 AND task='{0}'",
                a.id
            ),
        );
        corrupt_copy(
            &file,
            "UPDATE executions SET body=json_insert(body,'$.runs[#]',json_extract(body,'$.runs[0]'))",
        );
        corrupt_copy(
            &file,
            "UPDATE executions SET body=json_set(body,'$.requests[0].basis.definition.revision',1)",
        );
        Ok(())
    })
}

#[test]
fn compatible_legacy_receipts_upgrade_and_still_deduplicate() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    for version in [2, 3] {
        let file = dir.path().join(format!("old-{version}.db"));
        let db = block_on(Sqlite::create(&file))?;
        let key = CommandId::new();
        let t = block_on(db.local().submit(key, Command::Create("manual")))?;
        block_on(db.close())?;
        let conn = Connection::open(&file).unwrap();
        conn.execute_batch("DROP INDEX receipt_version; UPDATE receipts SET intent=json_remove(intent,'$.policy','$.scheduled_at');").unwrap();
        if version == 2 {
            conn.execute_batch("DROP TABLE policies; DROP TABLE uncertain;")
                .unwrap();
        }
        conn.pragma_update(None, "user_version", version).unwrap();
        let db = block_on(Sqlite::open(&file))?;
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
                .unwrap(),
            5
        );
        assert_eq!(
            block_on(db.local().submit(key, Command::Create("manual")))?,
            t
        );
        block_on(db.local().submit(CommandId::new(), Command::Complete(t)))?;
        block_on(db.close())?;
    }
    Ok(())
}

#[test]
fn a_proven_non_start_retains_the_original_batch_and_allows_only_a_new_attempt() -> Result<(), Error>
{
    use operis::{
        Edit, Effect, EffectState, Grant, GrantId, Permission, Policy, Proposal, Resolution, Step,
        Usage,
    };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("review.db");
    block_on(async {
        let db = Sqlite::create(&file).await?;
        let s = db.local();
        let t = s.submit(CommandId::new(), Command::Create("draft")).await?;
        let effect = Effect {
            operation: "post".into(),
            contract: "message".into(),
            target: "recipient".into(),
            content: vec![5],
        };
        let grant = |permission| {
            Policy::Grant(Grant {
                principal: s.actor(),
                agent: None,
                permission,
                usage: Usage::Once,
                expires_at: None,
            })
        };
        let edit = Edit::Start;
        let a = s
            .submit(
                CommandId::new(),
                Command::Policy(t, &grant(Permission::Change(edit.clone()))),
            )
            .await?;
        let b = s
            .submit(
                CommandId::new(),
                Command::Policy(a, &grant(Permission::Effect(effect.clone()))),
            )
            .await?;
        let p = Proposal {
            steps: vec![Step {
                grant: GrantId(a),
                edit,
            }],
            effect: Some((GrantId(b), effect.clone())),
        };
        let v = s
            .submit(
                CommandId::new(),
                Command::Policy(b, &Policy::Propose(p.clone())),
            )
            .await?;
        let approval = s
            .submit(CommandId::new(), Command::Policy(v, &Policy::Approve(p)))
            .await?;
        let begin = Policy::Begin { approval, effect };
        let first = s
            .submit(CommandId::new(), Command::Policy(approval, &begin))
            .await?;
        let v = s
            .submit(
                CommandId::new(),
                Command::Policy(
                    first,
                    &Policy::Resolve {
                        attempt: first,
                        result: Resolution::NotStarted,
                    },
                ),
            )
            .await?;
        db.close().await?;
        corrupt_copy(
            &file,
            "UPDATE policies SET body=json_set(body,'$.grants[0].used_by',NULL)",
        );
        corrupt_copy(
            &file,
            "DROP INDEX receipt_version; PRAGMA user_version=3; UPDATE receipts SET intent=json_remove(intent,'$.policy','$.scheduled_at')",
        );
        let db = Sqlite::open(&file).await?;
        let s = db.local();
        assert_eq!(
            s.review(t.id).await?.effects[0].state,
            EffectState::NotStarted
        );
        let second = s
            .submit(CommandId::new(), Command::Policy(v, &begin))
            .await?;
        assert_ne!(first, second);
        db.close().await?;
        let db = Sqlite::open(&file).await?;
        assert_eq!(
            db.local().review(t.id).await?.effects[0].attempt,
            Some(second)
        );
        db.close().await
    })
}

fn rejected(path: &Path) {
    let bytes = fs::read(path).unwrap();
    assert!(matches!(
        block_on(Sqlite::open(path)),
        Err(Error::InvalidStore)
    ));
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn reopening_never_creates_a_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("missing.db");
    assert!(block_on(Sqlite::open(&file)).is_err());
    assert!(!file.exists());
    fs::write(&file, []).unwrap();
    rejected(&file);
    assert!(block_on(Sqlite::create(&file)).is_err());
    assert_eq!(fs::metadata(&file).unwrap().len(), 0);
    fs::write(&file, [42; 512]).unwrap();
    rejected(&file);
}

fn corrupt_copy(original: &Path, sql: &str) {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("corrupt.db");
    fs::copy(original, &copy).unwrap();
    let conn = Connection::open(&copy).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
    conn.execute_batch(sql).unwrap();
    drop(conn);
    let before = fs::read(&copy).unwrap();
    assert!(
        matches!(block_on(Sqlite::open(&copy)), Err(Error::InvalidStore)),
        "accepted or misclassified: {sql}"
    );
    assert_eq!(fs::read(&copy).unwrap(), before, "changed: {sql}");
}

#[test]
fn inconsistent_history_and_failed_upgrade_preserve_the_original() -> Result<(), Error> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("work.db");
    let db = block_on(Sqlite::create(&file))?;
    let t = block_on(
        db.local()
            .submit(CommandId::new(), Command::Create("review")),
    )?;
    block_on(db.local().submit(CommandId::new(), Command::Start(t)))?;
    block_on(db.close())?;
    for sql in [
        "UPDATE tasks SET body=json_set(body,'$.status','Completed')",
        "UPDATE tasks SET body=json_set(body,'$.version.revision',3)",
        "UPDATE tasks SET body=json_set(body,'$.definition_at',2)",
        "UPDATE tasks SET body=json_set(body,'$.goal','different')",
        "UPDATE history SET event=json_set(event,'$.revision',9)",
        "UPDATE receipts SET intent=json_set(intent,'$.change','Cancelled') WHERE revision=2",
        "UPDATE receipts SET intent=json_set(intent,'$.target.revision',4) WHERE revision=2",
        "DELETE FROM actors",
        "DELETE FROM receipts WHERE revision=1",
        "DELETE FROM history WHERE revision=2",
        "INSERT INTO workspace SELECT * FROM workspace",
        "UPDATE permissions SET edit=2",
        "DROP TABLE bindings",
        "PRAGMA user_version=999",
        "DROP INDEX receipt_version; DROP TABLE uncertain; DROP TABLE policies; PRAGMA user_version=2; DELETE FROM receipts;",
    ] {
        corrupt_copy(&file, sql);
    }
    Ok(())
}
