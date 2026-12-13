# Operis

A Rust SDK for tracking and coordinating work across people, software, and AI agents.

**Status:** Early development. This checkout supports manual tasks, scoped handoffs, relationships and host-reported execution results in memory or in an optional SQLite file. The API and storage format are experimental.

## Work continues beyond a single execution

An agent drafts a report. A person reviews it. A service submits it. If the service loses the response, the next step is to check whether the report arrived, not to submit it again.

Operis is designed to keep that work together as one task, even when the people, tools, and sessions involved change.

## Try it locally

Run `cargo run --locked --example manual_task` from this checkout. No database, server, model key, or async runtime is required.

```rust
use operis::{Error, Operis, TaskId, TaskStatus};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let created = work.create("Review the report")?;
    let id: TaskId = created.id.to_string().parse()?;
    let current = work.get(id)?;
    let updated = work.update_goal(current.version, "Review the final report")?;
    work.complete(updated)?;

    assert_eq!(work.get(id)?.status, TaskStatus::Completed);
    for entry in work.history(id)? {
        println!("{}: {:?} by {}", entry.revision, entry.change, entry.actor);
    }
    Ok(())
}
```

A `TaskVersion` pairs a task ID with the revision you observed. Pass it to mutations instead of writing a task directly. Each accepted task change adds one history entry with the principal, optional acting agent, time, change kind, and revision. Order entries by revision, not by wall clock time. History does not retain earlier goal text.

- `create` starts a distinct `Open` task at revision 1. Goals are trimmed. Blank goals and edits that leave the goal unchanged are rejected.
- `start` moves open work or work under review to `InProgress`. `request_review` moves work in progress to `InReview`. Changing the goal during review returns the task to `Open`.
- `complete` requires all required children and prerequisites to be complete. `complete` and `cancel` do not require a run or file for ordinary manual work. Resolve active attempts first. Tasks requiring evidence must instead accept a matching successful attempt. Completed and cancelled tasks remain readable but cannot be edited or reopened.
- Match `Error::StaleRevision` to read the latest task and reconsider your edit. Do not blindly replace a rejected revision with the current one. Invalid IDs, missing tasks, closed tasks, and invalid transitions have distinct errors.

## Hand work to another participant

The trusted host keeps `Operis`, maps authenticated identities to registered actors, and opens a short-lived session per caller. Never select a session from a caller-supplied actor ID alone. A workspace is an isolation boundary. Registering someone or assigning a task does **not** share it.

```rust
use operis::{Access, Error, Operis, Relation, RelationKind};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let reviewer = work.register_actor();
    let report = work.create("Review report")?;
    let check = work.create("Verify totals")?;
    let link = Relation::new(RelationKind::RequiredChild, check.id);
    let report = work.link(report, link)?;
    let report = work.assign(report, Some(reviewer))?;
    work.set_access(report.id, reviewer, Some(Access::Edit))?;
    work.set_access(check.id, reviewer, Some(Access::Edit))?;

    let mut session = work.session(reviewer)?;
    let current = session.get(report.id)?;
    assert_eq!(current.assignee, Some(reviewer));
    assert_eq!(session.blockers(report.id)?.visible, [link]);
    session.complete(check)?;
    session.complete(report)?;
    assert_eq!(session.history(report.id)?.last().unwrap().actor, reviewer);
    Ok(())
}
```

Run `cargo run --locked --example handoff` for an example that follows the change of responsibility. `assign(version, None)` clears the current assignment. The creator and prior changes remain in history. A handoff does not revoke the previous participant's access; the host must do that separately.

### Access and attribution

- A direct session can create work. Only its creator starts with edit access, even if another participant owns the host. `Access::Read` permits inspection, and `Access::Edit` also permits task changes. The host controls access separately from task revisions. Call `set_access(id, actor, None)` to revoke future access. Previously copied data cannot be recalled.
- `list()` returns visible tasks in unspecified order. `get`, `history`, `relations`, `blockers`, changes and retries check current visibility. Hidden tasks return `Error::NotFound`. A visible but read-only task rejects changes with `Error::ReadOnly`.
- `via_agent(principal, agent)` uses the intersection of both participants' rights on existing tasks. It cannot create work. History distinguishes the principal, intermediary and assignee. This does not run an agent, identify an external executor, or authorize external effects.

### Requirements, inputs and references

`link` and `unlink` edit the source task and require read access to the target. `RequiredChild` and `OptionalChild` express containment. `Prerequisite` expresses a completion dependency. Containment must be acyclic, and required children plus prerequisites must not form a cycle together. Optional children do not block completion. A cancelled requirement is not complete; resolve it or explicitly unlink it. `relations` returns visible outgoing links only. `blockers` indicates inaccessible unfinished requirements with `restricted` instead of disclosing their IDs. Completion always checks the full set again.

To compare inputs across a handoff, capture `task.basis(Input::Goal)` or `task.basis(Input::Assignee)` before doing work. Call `work.get(id)?.version_for(basis)` on a fresh read to obtain the current version or `Error::OutdatedInput`. Changing the goal or required links invalidates both bases and ends an ongoing review. Only the assignee-bound form also rejects reassignment, even if the original assignee returns. This comparison is not a completion or an access grant. The host must still check changes to data it owns.

`ExternalRef::new(source, key)` preserves two nonblank opaque strings. Use `execute(Command::Attach(version, &reference))` or `Command::Detach` to manage `task.references`. These identifiers are visible to task readers; do not embed secrets. References do not fetch data, grant access, or change the goal basis.

## Delegate read-only work to an existing program

Operis records the delegation; **the host runs the program**. No operation here sends data to a service, executes a command string or authorizes external writes. Use trusted, non-mutating programs only. `operation` is the host's descriptive name for the work, not a script. Run `cargo run --locked --example delegated_work` for the two-participant example.

```rust
use operis::{Command, CommandId, Execution, ExternalRef, Input, Operis, Outcome, Output, RequestId, RunId};

fn main() -> Result<(), operis::Error> {
    let mut work = Operis::memory();
    let task = work.create("Check the report")?;
    let request = Execution::Request {
        operation: "count-sections".into(),
        executor: work.actor(),
        input: Input::Goal,
        materials: vec![],
    };
    let requested = work.execute(Command::Execution(task, &request))?;
    let claim = Execution::Claim(RequestId(requested));
    let claim_key = CommandId::new();
    let claimed = work.submit(claim_key, Command::Execution(requested, &claim))?;
    let run = RunId(claimed);
    let id = ExternalRef::new("counter", &run.to_string())?;
    let accepted = work.execute(Command::Execution(claimed, &Execution::Connect(run, id)))?;
    let outcome = Outcome::Succeeded {
        output: Some(Output::Count(2)), artifact: None, evidence: None,
    };
    let reported = work.execute(Command::Execution(accepted, &Execution::Report(run, outcome)))?;
    assert!(work.executions(task.id)?.is_current(run)?);
    // A separate decision after review, not a side effect of reporting success.
    work.execute(Command::Execution(reported, &Execution::Accept(run)))?;
    Ok(())
}
```

Use the same `Command::Execution` actions with `SqliteSession::submit(...).await` to persist each step. Keep each logical command key and its original inputs before submitting. The version returned by `Request` identifies the delegation; the version returned by each `Claim` identifies one attempt. Use a fresh task version for each new change, not a stale claim receipt. `executions(id)` returns a scoped snapshot of requests, attempts, active ownership and results separately from task lists. Only store data suitable for all task readers, never credentials or raw diagnostics.

### Delivery and recovery

- A direct editor requests work from a designated editor. Only that executor can claim, connect and report. Intermediary sessions cannot submit execution actions. At claim time the requester must still have edit access, prerequisites must be complete and inputs current. Several requests may exist but only one run can be active per task.
- After claim, use the `RunId` string as a correlation key **before** delivery. An active run without an external ID might already have been accepted. A replayed claim is not an instruction to dispatch again. Query the program by that key; if acceptance is unknown, keep the attempt open. Only report `NotDelivered` when the host has proof. A timeout, lost response or dropped future is not proof.
- `Connect` binds a confirmed external source/key to one run across the workspace. Reconnect by reading the same run, not by claiming another. Report `Failed` or `Succeeded` only after connection. Failure or proven non-delivery permits an explicit new claim for the same request. A completed request cannot run again. An owner or requester can cancel a pending or connected request locally; cancellation does not stop an external program. Unknown delivery must be reconciled first.
- Success can have no value, a count, flag or text, with an independent optional artifact reference and evidence class. A result never automatically closes the task. `RequireEvidence(Some(class))` makes explicit acceptance of a matching current success mandatory. The host vouches for the evidence; Operis checks identity, class, input freshness and completion requirements, not the truth of the result.
- `Input::Goal` survives a handoff. Use `Input::Assignee` for account-dependent work. Select attached references through `materials` and notify Operis with `MaterialChanged` when the host's data changes. Detaching a selected input also invalidates it. New goals, required links or evidence requirements invalidate old results without erasing them. `is_current` checks inputs, not success or authority. Acceptance checks again at commit time.

## Page through visible tasks

Use `work.page(20, None)?` in memory or `session.page(20, None).await?` with SQLite. `Page` contains owned `items`, `total` before pagination, and an optional `next` cursor. Pass `page.next.as_ref()` only when `next` is present. A limit outside 1 to 100 is rejected. Visibility is applied before counting, ordering by goal then task ID, and limiting. Each call reads a fresh view: permissions are rechecked and concurrent edits may move items between pages. Restart from the first page for a fresh traversal.

A cursor is opaque and bound to the workspace, principal and intermediary. It is not a credential, a serialized token or a frozen snapshot. Keep cursors in the host; do not hand them to another caller.

## Retrying a change

Convenience calls express fresh intent. To retry a particular change, keep a `CommandId` **before** submitting it and reuse the same input, including the original `TaskVersion` for edits.

```rust
use operis::{Command, CommandId, Error, Operis};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let key = CommandId::new();
    let command = Command::Create("Check the totals");
    let first = work.submit(key, command)?;
    let latest = work.complete(first)?;
    let replay = work.submit(key, command)?;
    assert_eq!(replay, first);
    assert_eq!(work.get(replay.id)?.version, latest);
    Ok(())
}
```

An exact retry by the same principal and intermediary with current read access returns the originally committed version, not a historical task body or the latest state. Command IDs are workspace-wide. Changing the caller or input (including the assignment, related task, reference, revision or trimmed goal) conflicts with a committed key. Access checks may reject a request before comparing inputs. A rejected command does not reserve its key. Keep the displayed task and command ID strings intact when passing them to another part of the application.

**Memory lifetime:** Each `Operis::memory()` creates a new local actor and an empty workspace. Tasks, history, and explicit command receipts grow with accepted changes and are lost when the workspace is dropped. Reusing an ID in a new workspace does not restore or deduplicate anything.

## Persist work with SQLite

Enable the optional `sqlite` feature on `operis`. Run `cargo run --locked --features sqlite --example persistent_task` for a temporary-file example. The bundled SQLite build needs a C compiler. The default library does not include the DB driver. No database server or global Tokio runtime is required. The example uses a development-only executor. In an async application, await the methods directly on the host's executor.

```rust
fn main() -> Result<(), operis::Error> {
    use operis::{Command, CommandId, Sqlite};
    let dir = tempfile::tempdir().unwrap();
    futures_lite::future::block_on(async {
        let file = dir.path().join("work.db");
        let key = CommandId::new();
        let create = Command::Create("Verify totals");
        let db = Sqlite::open(&file).await?;
        let initial = db.local().submit(key, create).await?;
        db.close().await?;

        let db = Sqlite::open(&file).await?;
        let work = db.local();
        assert_eq!(work.submit(key, create).await?, initial);
        let latest = work.get(initial.id).await?;
        work.submit(CommandId::new(), Command::Complete(latest.version)).await?;
        db.close().await
    })
}

```

- Supply an application-owned file path in an existing directory. An empty file initializes a workspace. Reopening the same file restores the local actor, registered participants, permissions, tasks, history, links and receipts. Protect the file like application data: a process with direct file access is outside the session boundary. This is not encryption or a backup/import facility. Opening an Operis format 1 file adds execution and external binding tables transactionally, upgrading it to format 2. Older builds cannot open the upgraded file. Back up important data before upgrading. Other application files and unknown format versions are rejected.
- `db.local()` selects the original local actor. The host can also await `register_actor`, `set_access`, `session` and `via_agent`. Persist the displayed actor ID with the host's authenticated mapping and parse it as `ActorId` when reconnecting. An ID by itself never authenticates a caller.
- `SqliteSession` returns owned results from `get`, `history`, `executions`, `relations`, `blockers` and `page`. Use `submit` with an explicit key for every durable task command. Retain the key and input before submitting, including across host restarts. A receipt records a fingerprint and the committed task version, not the old goal body. There is no automatic expiry or deletion. Plan for file growth.
- A dedicated thread per open connection handles SQLite I/O. Writers reserve the transaction before checking access, retries or revisions. Task changes, history, initial access and the receipt commit together. Independent connections coordinate through SQLite. A busy writer may cause `Error::Storage` before commit after a five-second lock wait. `Error::InvalidStore` indicates unsupported or inconsistent data. Do not discard the original file.
- If a task submission returns `Error::OutcomeUnknown`, or its future is dropped after dispatch, the change may have committed. Retry the **same** `CommandId` and input with current read access; never assume it failed or generate a replacement key. Host administration calls have no command receipts. `close` closes that connection and its sessions. Other connections are independent.

There is no identity provider, built-in executor, external write authorization, scheduling or automatic task processing yet.

## Longer-term design goals

- **Track work without taking over execution.** Manage tasks directly or connect an existing worker, queue, or agent framework.
- **Keep outcomes distinct.** A successful run, a reviewed result, and a completed task can mean different things.
- **Make handoffs clear.** Record who requested, performed, and approved an action so the next participant knows what remains.
- **Resume safely.** Preserve enough history to distinguish a new request from a retry and an unknown outcome from a confirmed failure.

The SDK is intended to work without an AI model or a separate server. Applications can choose which operations to expose through their own tools or APIs.

## License

Operis is licensed under the [Apache License, Version 2.0](LICENSE-APACHE).
