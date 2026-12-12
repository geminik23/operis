# Operis

A Rust SDK for tracking and coordinating work across people, software, and AI agents.

**Status:** Early development. This checkout supports synchronous tasks, scoped handoffs, and work relationships in memory. The API is experimental.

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
- `complete` requires all required children and prerequisites to be complete. `cancel` can stop any unfinished task. Neither requires a run or file. Completed and cancelled tasks remain readable but cannot be edited or reopened.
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

**Lifetime:** Each `Operis::memory()` creates a new local actor and an empty workspace. Tasks, history, and explicit command receipts grow with accepted changes and are lost when the workspace is dropped. IDs are not credentials. Reusing an ID in another workspace or after restart does not restore or deduplicate anything. There is no persistence, deletion, identity provider, external execution, scheduling, or background processing yet.

## Longer-term design goals

- **Track work without taking over execution.** Manage tasks directly or connect an existing worker, queue, or agent framework.
- **Keep outcomes distinct.** A successful run, a reviewed result, and a completed task can mean different things.
- **Make handoffs clear.** Record who requested, performed, and approved an action so the next participant knows what remains.
- **Resume safely.** Preserve enough history to distinguish a new request from a retry and an unknown outcome from a confirmed failure.

The SDK is intended to work without an AI model or a separate server. Applications can choose which operations to expose through their own tools or APIs.

## License

Operis is licensed under the [Apache License, Version 2.0](LICENSE-APACHE).
