# Operis

A Rust SDK for tracking and coordinating work across people, software, and AI agents.

**0.1.0 · Experimental Rust SDK · Rust 1.89+ · Edition 2024.** The default workspace is in memory and disappears when dropped. Enable `sqlite` for persistence or `schedule` for calendar and event rules. Operis does not start a worker, call a model or send data to another service.

## Work continues beyond a single execution

An agent drafts a report. A person reviews it. A service submits it. If the service loses the response, the next step is to check whether the report arrived, not to submit it again.

## Why Operis?

Operis grew out of a to-do list for a personal assistant application. As we planned how to delegate work to AI agents, a single checkbox could no longer tell us what was done and what still needed attention.

We redesigned the application's task model and implemented it independently as a Rust SDK. Operis tracks each handoff and execution attempt as part of the same task. Each application decides how to organize the work and who or what performs it.

## Add Operis to your application

### From crates.io

Install [Operis 0.1.0](https://crates.io/crates/operis/0.1.0) from your Rust application's directory:

```sh
cargo add operis@0.1.0
```

Or add the dependency to your application's `Cargo.toml`:

```toml
[dependencies]
operis = "0.1.0"
```

For both optional features, replace the `operis` line with `operis = { version = "0.1.0", features = ["sqlite", "schedule"] }`. See [Choose a configuration](#choose-a-configuration) for prerequisites or browse the [0.1.0 API reference](https://docs.rs/operis/0.1.0/operis/).

### From a source checkout

To try Operis without creating an app, run `cargo run --locked --example manual_task` from the checkout root. No database, server, model key, or async runtime is required. All `cargo run --example` commands in this guide use the checkout root.

To use an unpublished or modified checkout in your own app, put the application and the `operis` checkout in sibling directories and use this dependency **instead of** the registry entry:

```toml
[dependencies]
operis = { path = "../operis" }
```

## Create your first task

With either dependency source, save the following as your application's `src/main.rs` and run `cargo run` in the application directory. The same task ID survives the edit and completion. You should see three history entries in order: `Created`, `GoalUpdated`, `Completed`. The in-memory workspace itself does not survive process exit.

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
- `complete` requires all required children and prerequisites to be complete. `complete` and `cancel` do not require a run or file for ordinary manual work. Resolve active attempts first. Tasks requiring evidence must instead accept a matching successful attempt. Completed and cancelled tasks remain readable but cannot be edited or reopened. Revocation, separately authorized disclosure and reconciliation of an existing effect remain possible.
- Match `Error::StaleRevision` to read the latest task and reconsider your edit. Do not blindly replace a rejected revision with the current one. Invalid IDs, missing tasks, closed tasks, and invalid transitions have distinct errors.

## Choose a configuration

| Dependency features | What the application provides |
|---|---|
| None | A synchronous `Operis::memory()` workspace. Reads such as `get` borrow the current task. |
| `schedule` | The host supplies UTC clock readings or events. No timer, daemon or database is required. |
| `sqlite` | An application-owned file path, an async executor and a C compiler to build bundled SQLite. Session reads return owned results. |
| `sqlite`, `schedule` | Both capabilities, including durable scheduled requests and reviewed occurrences. |

For a local checkout with both features, use `operis = { path = "../operis", features = ["sqlite", "schedule"] }`. Operis 0.1.0 has been tested on Windows ARM64 (`aarch64-pc-windows-msvc`). Other targets have not been verified.

## Upgrading during 0.x

- **Rust API:** `operis = "0.1.0"` accepts compatible `0.1.x` updates, not `0.2.0`. We aim to keep the public API compatible within `0.1.x` and reserve breaking changes for a new minor version. Use `"=0.1.0"` to reproduce that exact release.
- **Stored work:** A compatible Rust API does not guarantee that an older binary can reopen a file after a new feature writes to it. Check [storage compatibility](#recovery-and-storage-compatibility), close older clients and back up important files before upgrading.
- **Host integrations:** Version your network protocol separately. Do not use the internal database representation as a wire format.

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
- `via_agent(principal, agent)` uses the intersection of both participants' rights on existing tasks. It cannot create work, submit ordinary edits directly, inspect the full execution log, issue grants, approve proposals or dispatch effects. **Breaking change:** `Access::Edit` alone no longer enables mediated edits. Use a granted `Policy::Change` or a reviewed proposal. Direct manual sessions are unchanged. The host must never let tool inputs select the principal, intermediary, issuer or approver.

### Requirements, inputs and references

`link` and `unlink` edit the source task and require read access to the target. `RequiredChild` and `OptionalChild` express containment. `Prerequisite` expresses a completion dependency. Containment must be acyclic, and required children plus prerequisites must not form a cycle together. Optional children do not block completion. A cancelled requirement is not complete; resolve it or explicitly unlink it. `relations` returns visible outgoing links only. `blockers` indicates inaccessible unfinished requirements with `restricted` instead of disclosing their IDs. Completion always checks the full set again.

To compare inputs across a handoff, capture `task.basis(Input::Goal)` or `task.basis(Input::Assignee)` before doing work. Call `work.get(id)?.version_for(basis)` on a fresh read to obtain the current version or `Error::OutdatedInput`. Changing the goal or required links invalidates both bases and ends an ongoing review. Only the assignee-bound form also rejects reassignment, even if the original assignee returns. This comparison is not a completion or an access grant. The host must still check changes to data it owns.

`ExternalRef::new(source, key)` preserves two nonblank opaque strings. Use `execute(Command::Attach(version, &reference))` or `Command::Detach` to manage `task.references`. These identifiers are visible to task readers; do not embed secrets. References do not fetch data, grant access, or change the goal basis.

## Process read-only work locally or with an existing program

Operis records the delegation; **the host runs the program**. No operation here sends data to a service, executes a command string or authorizes external writes. Use trusted, non-mutating programs only. `operation` is the host's descriptive name for the work, not a script. Run `cargo run --locked --example delegated_work` to compare one local invocation with a simulated external queue. The host chooses its own order, clock, stop policy and retry budget.

```rust
use operis::{Claim, ClaimMode, Command, CommandId, Execution, Input, Operis, Outcome, Output, RequestState};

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
    let candidate = work.candidates(requested)?.remove(0);
    assert_eq!(candidate.state, RequestState::Ready);
    let key = CommandId::new();
    let Claim::Acquired(run) = work.claim(key, requested, candidate.request, ClaimMode::Local)? else {
        return Ok(()); // A replay is never a new invocation.
    };
    let count = ["intro", "results"].len() as u64;
    let outcome = Outcome::Succeeded {
        output: Some(Output::Count(count)), artifact: None, evidence: None,
    };
    let reported = work.execute(Command::Execution(run.0, &Execution::Report(run, outcome)))?;
    assert!(work.executions(task.id)?.is_current(run)?);
    // A separate decision after review, not a side effect of reporting success.
    work.execute(Command::Execution(reported, &Execution::Accept(run)))?;
    Ok(())
}
```

Use the same `Command::Execution` actions with `SqliteSession::submit(...).await` to persist each step. Keep each logical command key and its original inputs before submitting. The version returned by `Request` identifies the delegation; `claim` identifies one attempt by `RunId`. Use a fresh task version for each new change, not a stale claim receipt. `executions(id)` returns a scoped snapshot of requests, attempts, active ownership and results separately from task lists. Only store data suitable for all task readers, never credentials or raw diagnostics.

`candidates(version)` lists the direct editor's own requests on that task, including terminal and unavailable requests, without returning previous outputs. `Ready` is a hint, not authority. Inspect `Unavailable(reason)` for a prerequisite, changed input, revoked permission or a different active request. `Active` is accepted but unfinished; `Unconfirmed` needs a delivery check. `Succeeded` and `Cancelled` are not candidates for another attempt. Read a fresh version after a stale revision. Polling does not consume grants, record occurrences or start jobs.

### Delivery and recovery

- Persist the key, observed version, request and mode before calling `claim` on a durable session. Only a fresh `Claim::Acquired(run)` permits one invocation. `Claim::Replayed(run)` identifies the original attempt even after completion. Never dispatch from a cached response. **Breaking change:** a retry via generic `submit` of `Execution::Claim` or `Execution::ClaimLocal` returns `Error::ClaimReplayed(run)` instead of a second success. Use `SqliteSession::candidates(...).await` and `SqliteSession::claim(...).await` for typed inspection and acquisition.
- `ClaimMode::Local` accepts responsibility atomically. Report directly without `Connect` or a fabricated ID. After interruption inspect the active run; acceptance does not prove the function ran. Report a verified result or explicitly cancel the request when appropriate. Do not infer failure or report `NotDelivered` for a local run.

- A direct editor requests work from a designated editor. Only that executor can claim, connect and report. Intermediary sessions cannot submit execution actions. At claim time the requester must still have edit access, prerequisites must be complete and inputs current. Several requests may exist but only one run can be active per task.
- With `ClaimMode::External`, use the `RunId` string as a correlation key **before** delivery. An external run without an ID might already have been accepted. A replayed claim is not an instruction to dispatch again. Query the program by that key; if acceptance is unknown, keep the attempt open. Only report `NotDelivered` when the host has proof. A timeout, lost response or dropped future is not proof.
- `Connect` binds a confirmed external source/key to one run across the workspace. Reconnect by reading the same run, not by claiming another. For external attempts report `Failed` or `Succeeded` only after connection. Failure or proven non-delivery permits an explicit new claim for the same request. A successful or cancelled request cannot run again. The designated executor or requester can cancel a pending or accepted request locally; cancellation does not stop an external program. Unknown delivery must be reconciled first.
- Success can have no value, a count, flag or text, with an independent optional artifact reference and evidence class. A result never automatically closes the task. `RequireEvidence(Some(class))` makes explicit acceptance of a matching current success mandatory. The host vouches for the evidence; Operis checks identity, class, input freshness and completion requirements, not the truth of the result.
- `Input::Goal` survives a handoff. Use `Input::Assignee` for account-dependent work. Select attached references through `materials` and notify Operis with `MaterialChanged` when the host's data changes. Detaching a selected input also invalidates it. New goals, required links or evidence requirements invalidate old results without erasing them. `is_current` checks inputs, not success or authority. Acceptance checks again at commit time.

### Resume a handoff

With [SQLite storage](#persist-work-with-sqlite), keep the workspace location, authenticated actor mapping and displayed `TaskId` in the host. After reopening, select the reviewer's session, parse the task ID, and use `get`, `history` and `executions` to find the contributors and previous runs. Use the `RunId` returned by that log rather than parsing a formatted correlation key. Check `is_current` as well as the outcome: a change of reviewer alone preserves a goal-based result, but changing the goal invalidates it.

Check `blockers` for prerequisites and `review` for unresolved sends. An empty `effects` list does not override `reconciliation_required`. Let the authorized participant confirm the original attempt with the provider. Separate reads are not a single snapshot. Re-read before a change and handle `StaleRevision` by reconsidering the action, not by resubmitting with an updated revision unconditionally.

## Review changes and track external effects

Operis records decisions. The trusted host authenticates the caller, shows the actual proposed steps and destination to the user, obtains consent, and owns all provider I/O. Never expose the direct creator session or translate an untrusted approval flag into an approval command. The library cannot stop a host from bypassing it.

Run `cargo run --locked --example review` for a simulated external effect. No network, model or service credentials are needed. Use SQLite for recovery across restarts; memory alone cannot protect a real send after process exit.

```rust
use operis::{Access, Command, Edit, Grant, GrantId, Operis, Permission, Policy, Step, Usage};

fn main() -> Result<(), operis::Error> {
    let mut work = Operis::memory();
    let user = work.actor();
    let agent = work.register_actor();
    let task = work.create("Review totals")?;
    work.set_access(task.id, agent, Some(Access::Edit))?;
    let grant = Grant {
        principal: user, agent: Some(agent),
        permission: Permission::Change(Edit::Start),
        usage: Usage::Once, expires_at: None,
    };
    let issued = work.execute(Command::Policy(task, &Policy::Grant(grant)))?;
    let change = Policy::Change(Step { grant: GrantId(issued), edit: Edit::Start });
    work.via_agent(user, agent)?.execute(Command::Policy(issued, &change))?;
    Ok(())
}
```

- The direct task creator with edit access issues and revokes grants. Each binds the task, principal, optional intermediary and exact change, disclosure or external effect. `Once` covers one committed use; `Persistent` permits new matching uses until expiry or revocation. Neither bypasses current task access. A host can prompt for each use or use an existing setting. An effect still requires explicit review for each new request.
- A `Proposal` contains ordered, granted edits on one source task and optionally one effect. `preview` checks without saving or consuming. `Policy::Propose` records the proposer and a fingerprint, not the raw arguments. Keep the exact proposal in the host. One pending proposal per task is supported; a new proposal replaces the previous one. The creator submits `Policy::Approve` against the returned version with exactly the reviewed proposal. The batch, grant use, history and approval commit together. A changed source or linked target, reordered step or changed operation, contract, destination or bytes requires fresh review. Ordinary changes that become part of the task, such as its new goal, remain visible to task readers.
- `disclose(key, version, &disclosure)` releases only the selected successful run's output to the host, not its artifact, external ID or evidence. A `Permission::Disclose` must match that run and the verified destination. The host must route the value only to that destination. Never send an entire task, history or execution log to a model. Direct task readers still see local execution details; local visibility is not permission to transmit them.
- `review(id).reconciliation_required` tells any authorized task reader whether an unresolved effect on this task blocks completion. It reveals no destination, payload, count or other task ID. The scoped `effects` list can be empty even when this flag is true. Only the creator and relevant participants see the corresponding review details. A read is not a grant. Grant and policy changes advance the task revision. `Execution::Accept` completes work, **not** an external authorization.

### Restricting tools

Run `cargo run --locked --example restricted_host` for a status and suggestion allowlist. The host binds the principal, intermediary, task scope and retry key. `via_agent` alone is not a proposal-only interface: never accept arbitrary commands or forward a session to a model. Only release explicitly cleared fields. A suggestion without a grant stays a host draft. `Policy::Propose` records an authorized proposal, not its approval. If the same agent is also an executor, its questions, pause, resume or lost connection do not by themselves create a new run or establish a final result.

### Before and after a provider call

1. Supply stable canonical operation and destination identifiers, exact content bytes and a contract describing actual semantics, not just a version. A workspace blocks another unresolved send of the same operation, target and content even under a different task, grant or contract label. The host must normalize aliases. Only fingerprints of these arguments are persisted, not encrypted payloads.
2. The original principal, without the intermediary, submits `Policy::Begin` against the approval and current revision. Only a **new successful reservation** permits one dispatch. Operis rechecks access, expiry, the original grant, contract, linked targets and requirements. It records `Unknown` before returning the attempt version. Never send on an error, a lost reply or a replay. Check `review` and reconcile with the provider instead.
3. The creator or original principal with edit access records `Policy::Resolve` against the original attempt. Use `Confirmed` only with proof of success, `NotStarted` only with proof the action never started. If unsure, leave it unknown. Counters, logs, timeouts and cancellation are not proof. A proven non-start allows a fresh reservation under the same unchanged and still-authorized approval. A new request cannot borrow that consumed grant.
4. Local cancellation does not erase an unresolved effect. Reconciliation remains possible without reopening or resending the cancelled task. Local transactions do not provide exactly-once execution in another system.

## Schedule work without a background worker

Enable `schedule` for calendar and event support, or `sqlite,schedule` to persist it. Neither feature is required for ordinary in-memory tasks. Run `cargo run --locked --features schedule --example scheduled_work`. Only the direct task creator with edit access manages rules and submits the host's clock readings or deliveries. Operis does not start a timer or wake the OS.

```rust
use operis::{Command, Error, Operis};
use operis::schedule::{Action, Rule, Schedule, ScheduleId, Trigger};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let task = work.create("Review daily totals")?;
    let at = "2026-12-01T00:00:00Z".parse().unwrap();
    let trigger = Trigger::Daily {
        zone: "Asia/Seoul".parse().unwrap(), time: "09:00".parse().unwrap(),
    };
    let rule = Rule { trigger, action: Action::Record };
    let added = work.execute(Command::Schedule(task, &Schedule::Add { rule, at }))?;
    let at = "2026-12-13T01:00:00Z".parse().unwrap();
    let tick = Schedule::Tick { id: ScheduleId(added), at };
    work.execute(Command::Schedule(added, &tick))?;
    let book = work.schedules(task.id)?;
    assert_eq!(book.occurrences().len(), 1);
    assert!(book.occurrences()[0].coalesced);
    assert_eq!(book.next_due(), Some("2026-12-14T00:00:00Z".parse().unwrap()));
    Ok(())
}
```

- `Trigger::next_after` is pure and strictly exclusive. `Once` uses UTC. `Daily` and `Weekly` use minute precision in a named IANA zone. A gap moves that slot to the first valid local minute; a fold selects the earlier instant once. Future slots keep their nominal local time. `Add` and `Replace` include a slot at the supplied start time. `Resume` skips paused slots through the supplied instant.
- `schedules(id)` is a read-only snapshot. Poll `next_due()` per task and submit `Tick` for a due entry with the **latest** task version. One tick records only the latest due instant and advances past the backlog. Early or repeated ticks return `NotDue`. A successful recording's version identifies the `OccurrenceId`; `ScheduleId` always uses the original add receipt. `Replace` preserves old occurrence definitions. Pausing or cancelling affects only that schedule. A closed task has no next due time.
- `Trigger::Event` matches a kind. `Deliver` also needs a stable `ExternalRef` identifying the source and delivery. Preserve that ID across redeliveries and use a distinct ID for a distinct event. The same delivery on the same schedule returns `DuplicateOccurrence` even after replacement. A retry with the original command key and identical input still returns its receipt.
- `Action::Record` creates no request. For `Action::Request`, issue `Permission::Schedule` for the same `ScheduledRequest` to the direct creator and pin its `GrantId`. Use `Persistent` for repeated use. The grant, task inputs and executor rights are checked when recording and before claim. Replacing a revoked grant cannot revive an old request. A refused recording does not advance the timer; the host should pause or correct the rule rather than spin. Recording and creating the read-only request commit together. Follow `occurrence.request` for the existing execution API. A changed rule blocks old claims but not reporting an already started attempt. A recurring or event result cannot complete the whole task through `Accept`.
- `Action::Review` records a review opportunity, not an external write. Use `Permission::Occurrence(occurrence_id, effect)` with `Usage::Once` and the usual explicit proposal, approval and reservation flow. No missed write is dispatched automatically. `review(id)` links the approval to its original occurrence. A later occurrence does not bypass an unresolved action. The host must check the association before delivery and must not expose raw event IDs or grant inputs to untrusted callers.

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

An exact retry by the same principal and intermediary with current read access normally returns the originally committed version, not a historical task body or the latest state. Claim retries identify the original attempt without granting a new invocation, replaying `Begin` requires reconciliation and replaying `disclose` does not return the output again. Command IDs are workspace-wide. Changing the caller or input (including the assignment, related task, reference, revision or trimmed goal) conflicts with a committed key. Access checks may reject a request before comparing inputs. A rejected command does not reserve its key. Keep the displayed task and command ID strings intact when passing them to another part of the application.

**Memory lifetime:** Each `Operis::memory()` creates a new local actor and an empty workspace. Tasks, history, and explicit command receipts grow with accepted changes and are lost when the workspace is dropped. Reusing an ID in a new workspace does not restore or deduplicate anything.

### Which outcome is unknown?

| Observation | What to do |
|---|---|
| `Error::OutcomeUnknown` after submitting a command | The local commit was not confirmed. Keep the key and original input. Check the receipt by retrying that same command, not by issuing a new one. |
| `Claim::Replayed(run)` or `Error::ClaimReplayed(run)` | Read the original run and check delivery. Do not invoke the executor again. |
| `EffectState::Unknown` after `Policy::Begin` | The local reservation exists but the external result is unresolved. Query the provider before `Policy::Resolve`. Replaying `Begin` does not authorize another send. |
| `Error::InvalidStore` on open | Keep the file. Check its format and required features instead of creating a replacement. |

For example, if a `Begin` reply is lost, its local commit may be uncertain. A retry that returns `ReconciliationRequired` is not a successful new reservation. Inspect `review` and verify the original action with the provider. Cancellation stops future work; it does not archive or physically erase the task, remove its receipts or prove that an external action stopped.

## Persist work with SQLite

Enable the optional `sqlite` feature on `operis`. Run `cargo run --locked --features sqlite --example persistent_task` for a temporary-file example. The bundled SQLite build needs a C compiler. The default library does not include the DB driver. No database server or global Tokio runtime is required. To run the snippet below in your own app, enable `sqlite` and add `futures-lite = "2"` and `tempfile = "3"` under `[dependencies]` for the example executor and temporary directory. In an async application, await the methods directly on the host's executor.

```rust
fn main() -> Result<(), operis::Error> {
    use operis::{Command, CommandId, Sqlite};
    let dir = tempfile::tempdir().unwrap();
    futures_lite::future::block_on(async {
        let file = dir.path().join("work.db");
        let key = CommandId::new();
        let create = Command::Create("Verify totals");
        let db = Sqlite::create(&file).await?;
        let workspace = db.local().actor();
        let initial = db.local().submit(key, create).await?;
        db.close().await?;

        let db = Sqlite::open(&file).await?;
        assert_eq!(db.local().actor(), workspace);
        let work = db.local();
        assert_eq!(work.submit(key, create).await?, initial);
        let latest = work.get(initial.id).await?;
        work.submit(CommandId::new(), Command::Complete(latest.version)).await?;
        db.close().await
    })
}

```

**Breaking change:** Use `Sqlite::create(path)` once with a new path in an existing directory. Even an existing empty file is refused. `Sqlite::open(path)` now requires an initialized workspace. Never fall back to creation after a failed reopen: a new workspace has none of the original receipts or outstanding sends. Keep the original local actor ID in the host and check it before resuming work. A different valid workspace is not a substitute for the expected one.

### Recovery and storage compatibility

Opening checks the schema, task history and receipts, relationships, execution ownership and bindings, grant uses, approvals, outstanding sends and scheduled requests in a single transaction before returning a session. This scans stored records and can delay other writers. It does not replay work or require old executors to be online. A revoked grant, a replaced rule or an unresolved send is not corruption. Read the current task and `review` before deciding how to proceed.

| File | Behavior |
|---|---|
| Format 5 | Normal SQLite workspace. Reading with scheduling enabled does not change the format. |
| Format 6 | Like 5 with schedules. The first committed schedule or scheduled request grant enables scheduling. |
| Formats 7 and 8 | The first committed local claim upgrades 5 to 7 or 6 to 8. Adding scheduling to 7 selects 8. Formats 6 and 8 require `sqlite,schedule`, including on already-open handles. Older attempts without a mode remain external, never implicitly accepted locally. |
| Experimental formats 1–4 | Only records with sufficient evidence can upgrade transactionally to 5 (1–3) or 6 (4). Older reviewed actions without grant/attempt links or rules without definition times cannot be reconstructed and are rejected, not reset. |
| Unknown or inconsistent workspace | `InvalidStore`. Preserve the original; do not delete, repair automatically or retry as a new workspace. |

Close older applications and back up important files before upgrading. Older builds cannot open upgraded files. Protect the file and host identity mapping. Checks compare retained facts and reproducible fingerprints; they cannot authenticate a file, reconstruct discarded inputs or protect against direct database edits. There is no encryption, automatic cleanup, physical deletion or backup/import API. Restoring an older copy can lose later receipts and sends. Reconcile externally before acting on it.
- `db.local()` selects the original local actor. The host can also await `register_actor`, `set_access`, `session` and `via_agent`. Persist the displayed actor ID with the host's authenticated mapping and parse it as `ActorId` when reconnecting. An ID by itself never authenticates a caller.
- `SqliteSession` returns owned results from `get`, `history`, `executions`, `candidates`, `relations`, `blockers` and `page`. Use an explicit key for every durable task command. Retain the key and input before submitting, including across host restarts. A receipt records a fingerprint and the committed task version, not the old goal body. There is no automatic expiry or deletion. Plan for file growth.
- A dedicated thread per open connection handles SQLite I/O. Writers reserve the transaction before checking access, retries or revisions. Task changes, history, initial access and the receipt commit together. Independent connections coordinate through SQLite. A busy writer may cause `Error::Storage` before commit after a five-second lock wait. `Error::InvalidStore` indicates unsupported or inconsistent data. Do not discard the original file.
- If a task submission returns `Error::OutcomeUnknown`, or its future is dropped after dispatch, the change may have committed. Retry the **same** `CommandId` and input with current read access; never assume it failed or generate a replacement key. Host administration calls have no command receipts. `close` closes that connection and its sessions. Other connections are independent.

There is no identity provider, built-in executor, provider connector or automatic task processing yet.

## Check an independent consumer (source checkout only)

From a source checkout, run `python tests/consumer/verify.py` with Python 3.9+, Git, a locally installed rustup `stable` toolchain, a C compiler for bundled SQLite and a populated Cargo registry cache. This opt-in check uses the SDK at Git `HEAD` and the current `tests/consumer/` application, not uncommitted library edits. It builds in a new system temporary directory outside the checkout, resolves a fresh application lockfile offline and checks default, `schedule`, `sqlite` and `sqlite,schedule` separately. It refuses inherited Cargo configuration overrides. The normal SDK test command does not run these separate builds.

To verify an unpacked local package instead, run `python tests/consumer/verify.py path/to/operis-0.1.0` from the checkout. Add `--toolchain 1.89.0` to select that installed compiler instead of stable. This tests the extracted source as a local dependency, not a registry installation.

The application prints `Completed: Review the monthly report`. Its handoff test also tries assignment without access and expects `NotFound`. The SQLite scenarios reopen the file under another participant and check an unanswered send against a local stand-in, not a live mail service. No model key or service credentials are needed. Missing or yanked cached dependencies can prevent fresh offline resolution even if the SDK's own locked build works. Prepare the missing crates before retrying; do not copy the SDK lockfile into the app.

## Longer-term design goals

- **Track work without taking over execution.** Manage tasks directly or connect an existing worker, queue, or agent framework.
- **Keep outcomes distinct.** A successful run, a reviewed result, and a completed task can mean different things.
- **Make handoffs clear.** Record who requested, performed, and approved an action so the next participant knows what remains.
- **Resume safely.** Preserve enough history to distinguish a new request from a retry and an unknown outcome from a confirmed failure.

The SDK is intended to work without an AI model or a separate server. Applications can choose which operations to expose through their own tools or APIs.

## License

Operis is licensed under the [Apache License, Version 2.0](LICENSE-APACHE).
