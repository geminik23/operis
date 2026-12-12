# Operis

A Rust SDK for tracking and coordinating work across people, software, and AI agents.

**Status:** Early development. This checkout supports synchronous manual tasks for one trusted local participant in memory. The API is experimental.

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

A `TaskVersion` pairs a task ID with the revision you observed. Pass it to mutations instead of writing a task directly. Each accepted change adds one history entry with the local actor, time, change kind, and revision. Order entries by revision, not by wall clock time. History does not retain earlier goal text.

- `create` starts a distinct `Open` task at revision 1. Goals are trimmed. Blank goals and edits that leave the goal unchanged are rejected.
- `start` moves open work or work under review to `InProgress`. `request_review` moves work in progress to `InReview`. Changing the goal during review returns the task to `Open`.
- `complete` and `cancel` are available from any unfinished state. Neither requires a run or file. Completed and cancelled tasks remain readable but cannot be edited or reopened.
- Match `Error::StaleRevision` to read the latest task and reconsider your edit. Do not blindly replace a rejected revision with the current one. Invalid IDs, missing tasks, closed tasks, and invalid transitions have distinct errors.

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

An exact retry returns the originally committed version, not a historical task body or the latest state. A different operation, target, revision, or trimmed goal with a committed key returns `Error::CommandConflict`. A rejected command does not reserve its key. Keep the displayed task and command ID strings intact when passing them to another part of the application.

**Lifetime:** Each `Operis::memory()` creates a new local actor and an empty workspace. Tasks, history, and explicit command receipts grow with accepted changes and are lost when the workspace is dropped. IDs are not credentials. Reusing an ID in another workspace or after restart does not restore or deduplicate anything. There is no persistence, deletion, multi-user authorization, delegation, scheduling, or automatic execution yet.

## Design goals (not current capabilities)

- **Track work without taking over execution.** Manage tasks directly or connect an existing worker, queue, or agent framework.
- **Keep outcomes distinct.** A successful run, a reviewed result, and a completed task can mean different things.
- **Make handoffs clear.** Record who requested, performed, and approved an action so the next participant knows what remains.
- **Resume safely.** Preserve enough history to distinguish a new request from a retry and an unknown outcome from a confirmed failure.

The SDK is intended to work without an AI model or a separate server. Applications can choose which operations to expose through their own tools or APIs.

## License

Operis is licensed under the [Apache License, Version 2.0](LICENSE-APACHE).
