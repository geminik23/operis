use operis::{
    Access, Claim, ClaimMode, Command, CommandId, Error, Execution, ExternalRef, Input, Operis,
    Outcome, Output, Relation, RelationKind, RequestId, RequestState, TaskStatus,
};

fn count(actor: operis::ActorId) -> Execution {
    Execution::Request {
        operation: "count".into(),
        executor: actor,
        input: Input::Goal,
        materials: vec![],
    }
}

#[test]
fn a_replayed_generic_claim_cannot_look_like_a_second_dispatch() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Report")?;
    let v = work.execute(Command::Execution(t, &count(work.actor())))?;
    let claim = Execution::Claim(RequestId(v));
    let key = CommandId::new();
    let mut calls = 0;
    for _ in 0..2 {
        if work.submit(key, Command::Execution(v, &claim)).is_ok() {
            calls += 1;
        }
    }
    assert_eq!(calls, 1);
    Ok(())
}

#[test]
fn local_and_external_hosts_count_once_and_accept_separately() -> Result<(), Error> {
    for mode in [ClaimMode::Local, ClaimMode::External] {
        let mut work = Operis::memory();
        let t = work.create("Count")?;
        let v = work.execute(Command::Execution(t, &count(work.actor())))?;
        let before = work.history(t.id)?.to_vec();
        let candidate = work.candidates(v)?.remove(0);
        assert_eq!(candidate.state, RequestState::Ready);
        assert_eq!(work.history(t.id)?, before);
        let key = CommandId::new();
        let mut calls = 0;
        let mut done = None;
        for _ in 0..2 {
            match work.claim(key, v, candidate.request, mode)? {
                Claim::Replayed(run) => assert_eq!(Some(run), done),
                Claim::Acquired(run) => {
                    calls += 1;
                    let rows = ["a", "", "b"];
                    let n = rows.iter().filter(|r| !r.is_empty()).count() as u64;
                    let accepted = match mode {
                        ClaimMode::Local => {
                            assert_eq!(work.candidates(run.0)?[0].state, RequestState::Active(run));
                            assert_eq!(
                                work.execute(Command::Execution(
                                    run.0,
                                    &Execution::Connect(run, ExternalRef::new("counter", "one")?)
                                )),
                                Err(Error::InvalidExecution)
                            );
                            assert_eq!(
                                work.execute(Command::Execution(
                                    run.0,
                                    &Execution::Report(run, Outcome::NotDelivered)
                                )),
                                Err(Error::InvalidExecution)
                            );
                            run.0
                        }
                        ClaimMode::External => {
                            assert_eq!(
                                work.candidates(run.0)?[0].state,
                                RequestState::Unconfirmed(run)
                            );
                            work.execute(Command::Execution(
                                run.0,
                                &Execution::Connect(run, ExternalRef::new("counter", "one")?),
                            ))?
                        }
                    };
                    let result = Outcome::Succeeded {
                        output: Some(Output::Count(n)),
                        artifact: None,
                        evidence: None,
                    };
                    let reported = work.execute(Command::Execution(
                        accepted,
                        &Execution::Report(run, result),
                    ))?;
                    assert_eq!(work.candidates(reported)?[0].state, RequestState::Succeeded);
                    assert_eq!(work.get(t.id)?.status, TaskStatus::Open);
                    assert!(matches!(
                        work.executions(t.id)?.run(run)?.outcome,
                        Some(Outcome::Succeeded {
                            output: Some(Output::Count(2)),
                            ..
                        })
                    ));
                    work.execute(Command::Execution(reported, &Execution::Accept(run)))?;
                    done = Some(run);
                }
            }
        }
        assert_eq!(calls, 1);
        assert_eq!(work.executions(t.id)?.runs().len(), 1);
        assert_eq!(work.get(t.id)?.status, TaskStatus::Completed);
    }
    Ok(())
}

#[test]
fn candidates_are_scoped_and_checked_again_on_claim() -> Result<(), Error> {
    let mut w = Operis::memory();
    let owner = w.actor();
    let executor = w.register_actor();
    let t = w.create("Analysis")?;
    w.set_access(t.id, executor, Some(Access::Edit))?;
    let child = w.create("Finish later")?;
    let dep = w.create("Private prerequisite")?;
    let t = w.link(t, Relation::new(RelationKind::RequiredChild, child.id))?;
    let t = w.link(t, Relation::new(RelationKind::Prerequisite, dep.id))?;
    let a = w.execute(Command::Execution(t, &count(executor)))?;
    let b = w.execute(Command::Execution(a, &count(owner)))?;
    let id = RequestId(a);
    assert_eq!(w.candidates(b)?.len(), 1);
    assert_eq!(
        w.via_agent(owner, executor)?.candidates(b),
        Err(Error::PermissionDenied)
    );
    assert_eq!(
        w.session(executor)?.candidates(b)?[0].state,
        RequestState::Unavailable(Error::Blocked)
    );
    w.complete(dep)?;
    assert_eq!(
        w.session(executor)?.candidates(b)?[0].state,
        RequestState::Ready
    );
    w.set_access(t.id, owner, None)?;
    let mut s = w.session(executor)?;
    assert_eq!(
        s.claim(CommandId::new(), b, id, ClaimMode::Local),
        Err(Error::NotOwner)
    );
    w.set_access(t.id, owner, Some(Access::Edit))?;
    w.set_access(t.id, executor, None)?;
    let mut s = w.session(executor)?;
    assert_eq!(s.candidates(b), Err(Error::NotFound));
    assert_eq!(
        s.claim(CommandId::new(), b, id, ClaimMode::External),
        Err(Error::NotFound)
    );
    w.set_access(t.id, executor, Some(Access::Edit))?;
    let changed = w.update_goal(b, "Changed")?;
    let mut s = w.session(executor)?;
    assert!(matches!(
        s.claim(CommandId::new(), b, id, ClaimMode::Local),
        Err(Error::StaleRevision { .. })
    ));
    assert_eq!(
        s.candidates(changed)?[0].state,
        RequestState::Unavailable(Error::OutdatedInput)
    );
    assert_eq!(
        s.claim(CommandId::new(), changed, id, ClaimMode::Local),
        Err(Error::OutdatedInput)
    );
    assert!(s.executions(t.id)?.runs().is_empty());
    Ok(())
}

#[test]
fn cancelled_requests_cannot_restart_or_report_late() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Inspect")?;
    let a = work.execute(Command::Execution(t, &count(work.actor())))?;
    let b = work.execute(Command::Execution(a, &count(work.actor())))?;
    assert_eq!(work.candidates(b)?[0].state, RequestState::Ready);
    let cancelled = work.execute(Command::Execution(b, &Execution::Cancel(RequestId(a))))?;
    assert!(matches!(
        work.claim(CommandId::new(), b, RequestId(a), ClaimMode::External),
        Err(Error::StaleRevision { .. })
    ));
    assert_eq!(
        work.candidates(cancelled)?[0].state,
        RequestState::Cancelled
    );
    assert!(
        work.claim(CommandId::new(), cancelled, RequestId(a), ClaimMode::Local)
            .is_err()
    );
    let Claim::Acquired(run) =
        work.claim(CommandId::new(), cancelled, RequestId(b), ClaimMode::Local)?
    else {
        panic!()
    };
    let closed = work.execute(Command::Execution(run.0, &Execution::Cancel(RequestId(b))))?;
    assert_eq!(
        work.execute(Command::Execution(
            closed,
            &Execution::Report(run, Outcome::Failed)
        )),
        Err(Error::InvalidExecution)
    );
    let pending = work.execute(Command::Execution(closed, &count(work.actor())))?;
    let ended = work.cancel(pending)?;
    assert_eq!(
        work.candidates(ended)?[2].state,
        RequestState::Unavailable(Error::Closed(TaskStatus::Cancelled))
    );
    let other = work.create("Manual")?;
    work.complete(other)?;
    Ok(())
}
