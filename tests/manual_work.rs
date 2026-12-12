use operis::{Change, Command, CommandId, Error, Operis, TaskId, TaskStatus};

#[test]
fn manual_work_is_traceable_without_an_executor() -> Result<(), Error> {
    let mut work = Operis::memory();
    let created = work.create("  보고서 검토  ")?;
    let id: TaskId = created.id.to_string().parse()?;
    let task = work.get(id)?;
    assert_eq!(task.goal, "보고서 검토");
    assert_eq!(task.version, created);
    assert_eq!(task.status, TaskStatus::Open);
    let updated = work.update_goal(task.version, "최종 보고서 검토")?;
    let done = work.complete(updated)?;
    let task = work.get(id)?;
    assert_eq!(task.version, done);
    assert_eq!(task.status, TaskStatus::Completed);
    assert_eq!(task.goal, "최종 보고서 검토");
    let history = work.history(id)?;
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].at, task.created_at);
    assert_eq!(history[2].at, task.updated_at);
    for (i, change) in [Change::Created, Change::GoalUpdated, Change::Completed]
        .into_iter()
        .enumerate()
    {
        assert_eq!(history[i].change, change);
        assert_eq!(history[i].revision, i as u64 + 1);
        assert_eq!(history[i].actor, work.actor());
    }
    Ok(())
}

#[test]
fn identical_goals_are_independent_and_terminal_work_stays_closed() -> Result<(), Error> {
    let mut work = Operis::memory();
    let first = work.create("Inspect")?;
    let second = work.create("Inspect")?;
    assert_ne!(first.id, second.id);
    let done = work.complete(first)?;
    let cancelled = work.cancel(second)?;
    for (version, status, last) in [
        (done, TaskStatus::Completed, Change::Completed),
        (cancelled, TaskStatus::Cancelled, Change::Cancelled),
    ] {
        let before = work.get(version.id)?.clone();
        let events = work.history(version.id)?.to_vec();
        assert_eq!(before.status, status);
        assert_eq!(events.last().unwrap().change, last);
        for command in [
            Command::UpdateGoal(version, "Changed"),
            Command::Start(version),
            Command::RequestReview(version),
            Command::Complete(version),
            Command::Cancel(version),
        ] {
            assert_eq!(
                work.submit(CommandId::new(), command),
                Err(Error::Closed(status))
            );
        }
        assert_eq!(
            work.update_goal(version, "Changed"),
            Err(Error::Closed(status))
        );
        assert_eq!(work.get(version.id)?, &before);
        assert_eq!(work.history(version.id)?, events);
    }
    Ok(())
}

#[test]
fn invalid_inputs_and_unknown_ids_do_not_change_state() -> Result<(), Error> {
    let mut work = Operis::memory();
    let version = work.create("Inspect")?;
    let before = work.get(version.id)?.clone();
    for invalid in ["", " \t\n", "\u{3000}"] {
        assert_eq!(work.create(invalid), Err(Error::EmptyGoal));
        assert_eq!(work.update_goal(version, invalid), Err(Error::EmptyGoal));
    }
    assert_eq!(
        work.update_goal(version, " Inspect "),
        Err(Error::UnchangedGoal)
    );
    assert_eq!(work.get(version.id)?, &before);
    assert_eq!(work.history(version.id)?.len(), 1);
    let mut other = Operis::memory();
    assert_ne!(work.actor(), other.actor());
    assert_eq!(other.get(version.id), Err(Error::NotFound));
    assert_eq!(other.history(version.id), Err(Error::NotFound));
    assert_eq!(other.cancel(version), Err(Error::NotFound));
    assert_eq!("not an id".parse::<TaskId>(), Err(Error::InvalidTaskId));
    assert_eq!(
        version.id.to_string().parse::<CommandId>(),
        Err(Error::InvalidCommandId)
    );
    assert_eq!(
        CommandId::new().to_string().parse::<TaskId>(),
        Err(Error::InvalidTaskId)
    );
    Ok(())
}

#[test]
fn stale_writes_require_a_fresh_read() -> Result<(), Error> {
    let mut work = Operis::memory();
    let first = work.create("Initial")?;
    let second = work.update_goal(first, "Revised")?;
    let conflict = Err(Error::StaleRevision {
        current: second.revision,
    });
    assert_eq!(work.complete(first), conflict);
    assert_eq!(
        work.submit(CommandId::new(), Command::UpdateGoal(first, "Stale")),
        conflict
    );
    assert_eq!(work.get(first.id)?.version, second);
    assert_eq!(work.history(first.id)?.len(), 2);
    work.complete(work.get(first.id)?.version)?;
    Ok(())
}

#[test]
fn optional_review_is_explicit_and_bound_to_the_goal() -> Result<(), Error> {
    let mut work = Operis::memory();
    let open = work.create("Check")?;
    assert_eq!(
        work.request_review(open),
        Err(Error::InvalidTransition(TaskStatus::Open))
    );
    let started = work.start(open)?;
    assert_eq!(
        work.start(started),
        Err(Error::InvalidTransition(TaskStatus::InProgress))
    );
    let review = work.request_review(started)?;
    assert_eq!(work.get(open.id)?.status, TaskStatus::InReview);
    let editing = work.start(review)?;
    let review = work.request_review(editing)?;
    let revised = work.update_goal(review, "Check new scope")?;
    assert_eq!(work.get(open.id)?.status, TaskStatus::Open);
    assert_eq!(revised.revision, 6);
    let started = work.start(revised)?;
    let ready = work.request_review(started)?;
    work.complete(ready)?;
    assert_eq!(work.get(open.id)?.status, TaskStatus::Completed);
    Ok(())
}

#[test]
fn replay_returns_the_committed_version_not_the_latest_task() -> Result<(), Error> {
    let mut work = Operis::memory();
    let key = CommandId::new();
    let create = Command::Create("Review");
    let task = work.submit(key, create)?;
    let edit_id = CommandId::new();
    let edit = Command::UpdateGoal(task, "Final review");
    let updated = work.submit(edit_id, edit)?;
    let finish_id = CommandId::new();
    let finish = Command::Complete(updated);
    let done = work.submit(finish_id, finish)?;
    assert_eq!(work.submit(key.to_string().parse()?, create)?, task);
    assert_eq!(work.submit(edit_id, edit)?, updated);
    assert_eq!(work.submit(finish_id, finish)?, done);
    assert_eq!(
        work.submit(CommandId::new(), finish),
        Err(Error::StaleRevision {
            current: done.revision
        })
    );
    assert_eq!(
        work.submit(finish_id, Command::Cancel(updated)),
        Err(Error::CommandConflict)
    );
    assert_eq!(
        work.complete(done),
        Err(Error::Closed(TaskStatus::Completed))
    );
    assert_eq!(work.get(task.id)?.version, done);
    assert_eq!(work.history(task.id)?.len(), 3);
    Ok(())
}

#[test]
fn replay_keys_bind_operation_target_revision_and_normalized_goal() -> Result<(), Error> {
    let mut work = Operis::memory();
    let key = CommandId::new();
    let first = work.create("Original")?;
    let other = work.create("Original")?;
    assert_eq!(
        work.submit(key, Command::UpdateGoal(first, " ")),
        Err(Error::EmptyGoal)
    );
    let updated = work.submit(key, Command::UpdateGoal(first, " New "))?;
    assert_eq!(
        work.submit(key, Command::UpdateGoal(first, "New"))?,
        updated
    );
    for different in [
        Command::Create("New"),
        Command::UpdateGoal(first, "Other"),
        Command::UpdateGoal(other, "New"),
        Command::UpdateGoal(updated, "New"),
        Command::Cancel(first),
    ] {
        assert_eq!(work.submit(key, different), Err(Error::CommandConflict));
    }
    assert_eq!(work.history(first.id)?.len(), 2);
    assert_eq!(work.history(other.id)?.len(), 1);
    Ok(())
}

#[test]
fn a_new_workspace_does_not_restore_tasks_or_receipts() -> Result<(), Error> {
    let id = CommandId::new();
    let create = Command::Create("Inspect");
    let previous = Operis::memory().submit(id, create)?;
    let mut fresh = Operis::memory();
    assert_eq!(fresh.get(previous.id), Err(Error::NotFound));
    let new_task = fresh.submit(id, create)?;
    assert_ne!(previous.id, new_task.id);
    let cancel = Command::Cancel(new_task);
    let cancel_id = CommandId::new();
    let cancelled = fresh.submit(cancel_id, cancel)?;
    assert_eq!(fresh.submit(cancel_id, cancel)?, cancelled);
    assert_eq!(fresh.history(new_task.id)?.len(), 2);
    Ok(())
}
