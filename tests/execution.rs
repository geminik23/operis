use operis::{
    Access, ActorId, Change, Command, CommandId, Error, Execution, ExternalRef, Input, Operis,
    Outcome, Output, Relation, RelationKind, RequestId, RunId, TaskStatus, TaskVersion,
};

fn request(executor: ActorId) -> Execution {
    Execution::Request {
        operation: "check".into(),
        executor,
        input: Input::Goal,
        materials: vec![],
    }
}

fn success(evidence: Option<&str>) -> Outcome {
    Outcome::Succeeded {
        output: None,
        artifact: None,
        evidence: evidence.map(str::to_owned),
    }
}

fn connected(
    work: &mut Operis,
    version: TaskVersion,
    spec: Execution,
) -> Result<(TaskVersion, RunId), Error> {
    let req = work.execute(Command::Execution(version, &spec))?;
    let claim = work.execute(Command::Execution(req, &Execution::Claim(RequestId(req))))?;
    let run = RunId(claim);
    let reference = ExternalRef::new("processor", &run.to_string())?;
    let bound = work.execute(Command::Execution(
        claim,
        &Execution::Connect(run, reference),
    ))?;
    Ok((bound, run))
}

#[test]
fn success_is_not_completion_and_reports_are_replay_safe() -> Result<(), Error> {
    let mut work = Operis::memory();
    for (output, artifact) in [
        (None, None),
        (Some(Output::Count(0)), None),
        (None, Some(ExternalRef::new("documents", "report")?)),
    ] {
        let task = work.create("Review")?;
        let actor = work.actor();
        let (v, run) = connected(&mut work, task, request(actor))?;
        let result = Outcome::Succeeded {
            output,
            artifact,
            evidence: None,
        };
        let report = Execution::Report(run, result.clone());
        let key = CommandId::new();
        let done = work.submit(key, Command::Execution(v, &report))?;
        assert_eq!(work.submit(key, Command::Execution(v, &report))?, done);
        assert_eq!(
            work.submit(
                key,
                Command::Execution(v, &Execution::Report(run, Outcome::Failed))
            ),
            Err(Error::CommandConflict)
        );
        assert_eq!(
            work.execute(Command::Execution(done, &report)),
            Err(Error::InvalidExecution)
        );
        let log = work.executions(task.id)?;
        assert_eq!(log.run(run)?.outcome, Some(result));
        assert!(log.is_current(run)?);
        assert_eq!(work.get(task.id)?.status, TaskStatus::Open);
        assert_eq!(work.history(task.id)?.len(), 5);
        let accept = Execution::Accept(run);
        let accept_key = CommandId::new();
        let accepted = work.submit(accept_key, Command::Execution(done, &accept))?;
        assert_eq!(
            work.submit(accept_key, Command::Execution(done, &accept))?,
            accepted
        );
        assert_eq!(work.history(task.id)?.len(), 6);
        assert_eq!(work.get(task.id)?.status, TaskStatus::Completed);
        assert_eq!(
            work.history(task.id)?.last().unwrap().change,
            Change::Accepted(run)
        );
        assert_eq!(accepted.revision, 6);
    }
    Ok(())
}

#[test]
fn distinct_operations_and_changed_report_payloads_cannot_reuse_a_receipt() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Summary")?;
    let mut spec = request(work.actor());
    let key = CommandId::new();
    let v = work.submit(key, Command::Execution(t, &spec))?;
    if let Execution::Request { operation, .. } = &mut spec {
        *operation = "other".into();
    }
    assert_eq!(
        work.submit(key, Command::Execution(t, &spec)),
        Err(Error::CommandConflict)
    );
    let next = work.execute(Command::Execution(v, &Execution::Claim(RequestId(v))))?;
    let run = RunId(next);
    let v = work.execute(Command::Execution(
        next,
        &Execution::Connect(run, ExternalRef::new("local", "1")?),
    ))?;
    let report_key = CommandId::new();
    let result = |n| {
        Execution::Report(
            run,
            Outcome::Succeeded {
                output: Some(Output::Count(n)),
                artifact: None,
                evidence: None,
            },
        )
    };
    let done = work.submit(report_key, Command::Execution(v, &result(0)))?;
    assert_eq!(
        work.submit(report_key, Command::Execution(v, &result(1))),
        Err(Error::CommandConflict)
    );
    assert_eq!(
        work.execute(Command::Execution(
            done,
            &Execution::Claim(RequestId(run.0))
        )),
        Err(Error::NotFound)
    );
    assert_eq!(work.history(t.id)?.len(), 5);
    Ok(())
}

#[test]
fn only_the_designated_current_owner_can_claim_bind_or_report() -> Result<(), Error> {
    let mut work = Operis::memory();
    let executor = work.register_actor();
    let bystander = work.register_actor();
    let t = work.create("Check")?;
    let spec = request(executor);
    assert_eq!(
        work.execute(Command::Execution(t, &spec)),
        Err(Error::NotOwner)
    );
    for actor in [executor, bystander] {
        work.set_access(t.id, actor, Some(Access::Edit))?;
    }
    let v = work.execute(Command::Execution(t, &spec))?;
    let claim = Execution::Claim(RequestId(v));
    assert_eq!(
        work.execute(Command::Execution(v, &claim)),
        Err(Error::NotOwner)
    );
    assert_eq!(
        work.via_agent(executor, bystander)?
            .execute(Command::Execution(v, &claim)),
        Err(Error::NotOwner)
    );
    work.set_access(t.id, work.actor(), Some(Access::Read))?;
    assert_eq!(
        work.session(executor)?
            .execute(Command::Execution(v, &claim)),
        Err(Error::NotOwner)
    );
    work.set_access(t.id, work.actor(), Some(Access::Edit))?;
    let owned = work
        .session(executor)?
        .execute(Command::Execution(v, &claim))?;
    let run = RunId(owned);
    let connect = Execution::Connect(run, ExternalRef::new("host", "x")?);
    assert_eq!(
        work.execute(Command::Execution(owned, &connect)),
        Err(Error::NotOwner)
    );
    let bound = work
        .session(executor)?
        .execute(Command::Execution(owned, &connect))?;
    let report = Execution::Report(run, success(None));
    assert_eq!(
        work.session(bystander)?
            .execute(Command::Execution(bound, &report)),
        Err(Error::NotOwner)
    );
    assert_eq!(
        work.session(bystander)?
            .execute(Command::Execution(bound, &Execution::Cancel(RequestId(v)))),
        Err(Error::NotOwner)
    );
    work.set_access(t.id, executor, None)?;
    assert_eq!(
        work.session(executor)?.executions(t.id),
        Err(Error::NotFound)
    );
    assert_eq!(
        work.session(executor)?
            .execute(Command::Execution(bound, &report)),
        Err(Error::NotFound)
    );
    assert_eq!(work.executions(t.id)?.active().unwrap().id, run);
    work.set_access(t.id, executor, Some(Access::Edit))?;
    work.session(executor)?
        .execute(Command::Execution(bound, &report))?;
    Ok(())
}

#[test]
fn cancellation_and_late_reports_never_release_a_new_attempt() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Verify")?;
    let spec = request(work.actor());
    let a = work.execute(Command::Execution(t, &spec))?;
    let b = work.execute(Command::Execution(a, &spec))?;
    let claim = work.execute(Command::Execution(b, &Execution::Claim(RequestId(a))))?;
    let first = RunId(claim);
    let second_claim = Execution::Claim(RequestId(b));
    assert_eq!(
        work.execute(Command::Execution(claim, &second_claim)),
        Err(Error::ActiveRun)
    );
    assert_eq!(
        work.execute(Command::Execution(claim, &spec)),
        Err(Error::Cycle)
    );
    assert_eq!(work.complete(claim), Err(Error::ActiveRun));
    assert_eq!(work.cancel(claim), Err(Error::ActiveRun));
    let cancel = Execution::Cancel(RequestId(a));
    assert_eq!(
        work.execute(Command::Execution(claim, &cancel)),
        Err(Error::ActiveRun)
    );
    let ext = ExternalRef::new("host", "accepted")?;
    let bound = work.execute(Command::Execution(
        claim,
        &Execution::Connect(first, ext.clone()),
    ))?;
    let cancelled = work.execute(Command::Execution(bound, &cancel))?;
    assert!(
        work.execute(Command::Execution(
            cancelled,
            &Execution::Claim(RequestId(a))
        ))
        .is_err()
    );
    let latest = work.execute(Command::Execution(cancelled, &second_claim))?;
    let second = RunId(latest);
    assert_eq!(
        work.execute(Command::Execution(latest, &Execution::Connect(second, ext))),
        Err(Error::ExternalIdConflict)
    );
    assert_eq!(
        work.execute(Command::Execution(
            latest,
            &Execution::Report(first, success(None))
        )),
        Err(Error::InvalidExecution)
    );
    let log = work.executions(t.id)?;
    assert!(log.run(first)?.cancelled);
    assert_eq!(log.active().unwrap().id, second);
    assert_eq!(work.get(t.id)?.version, latest);
    Ok(())
}

#[test]
fn retry_reuses_the_request_but_never_an_attempt() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Verify")?;
    let v = work.execute(Command::Execution(t, &request(work.actor())))?;
    let claim = Execution::Claim(RequestId(v));
    let a = work.execute(Command::Execution(v, &claim))?;
    assert_eq!(
        work.execute(Command::Execution(
            a,
            &Execution::Report(RunId(a), Outcome::Failed)
        )),
        Err(Error::InvalidExecution)
    );
    let no_delivery = work.execute(Command::Execution(
        a,
        &Execution::Report(RunId(a), Outcome::NotDelivered),
    ))?;
    let b = work.execute(Command::Execution(no_delivery, &claim))?;
    let bound = work.execute(Command::Execution(
        b,
        &Execution::Connect(RunId(b), ExternalRef::new("db", "1")?),
    ))?;
    assert_eq!(
        work.execute(Command::Execution(
            bound,
            &Execution::Report(RunId(b), Outcome::NotDelivered)
        )),
        Err(Error::InvalidExecution)
    );
    let failed = work.execute(Command::Execution(
        bound,
        &Execution::Report(RunId(b), Outcome::Failed),
    ))?;
    let c = work.execute(Command::Execution(failed, &claim))?;
    let log = work.executions(t.id)?;
    assert_eq!(log.requests().len(), 1);
    assert_eq!(log.runs().len(), 3);
    assert_eq!(log.active().unwrap().id, RunId(c));
    assert_ne!(RunId(a), RunId(c));
    Ok(())
}

#[test]
fn changed_goals_and_required_links_keep_results_only_as_history() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let requirement = work.create("First")?;
    let t = work.create("Goal")?;
    let (v, run) = connected(&mut work, t, request(actor))?;
    let changed = work.update_goal(v, "Other")?;
    let reported = work.execute(Command::Execution(
        changed,
        &Execution::Report(run, success(None)),
    ))?;
    let log = work.executions(t.id)?;
    assert!(!log.is_current(run)?);
    assert!(log.run(run)?.outcome.is_some());
    assert_eq!(
        work.execute(Command::Execution(reported, &Execution::Accept(run))),
        Err(Error::OutdatedInput)
    );
    let (v, run) = connected(&mut work, reported, request(actor))?;
    let v = work.execute(Command::Execution(
        v,
        &Execution::Report(run, success(None)),
    ))?;
    let linked = work.link(v, Relation::new(RelationKind::Prerequisite, requirement.id))?;
    let pending = work.execute(Command::Execution(linked, &request(actor)))?;
    let claim = Execution::Claim(RequestId(pending));
    assert_eq!(
        work.execute(Command::Execution(pending, &claim)),
        Err(Error::Blocked)
    );
    work.complete(requirement)?;
    assert_eq!(
        work.execute(Command::Execution(pending, &Execution::Accept(run))),
        Err(Error::OutdatedInput)
    );
    work.execute(Command::Execution(pending, &claim))?;
    Ok(())
}

#[test]
fn different_executors_can_supply_the_same_evidence_without_completing_the_task()
-> Result<(), Error> {
    let mut work = Operis::memory();
    let inspector = work.register_actor();
    let counter = work.register_actor();
    let t = work.create("Review totals")?;
    let mut current = work.execute(Command::Execution(
        t,
        &Execution::RequireEvidence(Some("verified".into())),
    ))?;
    let mut proofs = Vec::new();
    for (actor, operation, output) in [
        (inspector, "inspect", None),
        (counter, "recount", Some(Output::Count(2))),
    ] {
        work.set_access(t.id, actor, Some(Access::Edit))?;
        let spec = Execution::Request {
            operation: operation.into(),
            executor: actor,
            input: Input::Goal,
            materials: vec![],
        };
        let requested = work.execute(Command::Execution(current, &spec))?;
        let mut worker = work.session(actor)?;
        let claimed = worker.execute(Command::Execution(
            requested,
            &Execution::Claim(RequestId(requested)),
        ))?;
        let run = RunId(claimed);
        let bound = worker.execute(Command::Execution(
            claimed,
            &Execution::Connect(run, ExternalRef::new(operation, "job")?),
        ))?;
        let result = Outcome::Succeeded {
            output,
            artifact: None,
            evidence: Some("verified".into()),
        };
        current = worker.execute(Command::Execution(bound, &Execution::Report(run, result)))?;
        proofs.push(run);
    }
    let log = work.executions(t.id)?;
    assert_eq!(log.run(proofs[0])?.owner, inspector);
    assert_eq!(log.run(proofs[1])?.owner, counter);
    assert!(log.is_current(proofs[0])? && log.is_current(proofs[1])?);
    assert_eq!(work.get(t.id)?.status, TaskStatus::Open);
    work.execute(Command::Execution(current, &Execution::Accept(proofs[0])))?;
    assert_eq!(work.history(t.id)?.last().unwrap().actor, work.actor());
    Ok(())
}

#[test]
fn evidence_class_is_independent_of_output_and_does_not_skip_blockers() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    for output in [
        None,
        Some(Output::Flag(true)),
        Some(Output::Text("checked".into())),
    ] {
        let t = work.create("Proof")?;
        let t = work.execute(Command::Execution(
            t,
            &Execution::RequireEvidence(Some("valid".into())),
        ))?;
        assert_eq!(work.complete(t), Err(Error::EvidenceRequired));
        let child = work.create("Review")?;
        let t = work.link(t, Relation::new(RelationKind::RequiredChild, child.id))?;
        let (v, run) = connected(&mut work, t, request(actor))?;
        let v = work.execute(Command::Execution(
            v,
            &Execution::Report(run, success(Some("different"))),
        ))?;
        assert_eq!(
            work.execute(Command::Execution(v, &Execution::Accept(run))),
            Err(Error::EvidenceRequired)
        );
        let (v, run) = connected(&mut work, v, request(actor))?;
        let outcome = Outcome::Succeeded {
            output,
            artifact: None,
            evidence: Some("valid".into()),
        };
        let v = work.execute(Command::Execution(v, &Execution::Report(run, outcome)))?;
        assert_eq!(
            work.execute(Command::Execution(v, &Execution::Accept(run))),
            Err(Error::Blocked)
        );
        work.complete(child)?;
        work.execute(Command::Execution(v, &Execution::Accept(run)))?;
    }
    Ok(())
}

#[test]
fn selected_material_and_assignee_changes_are_specific_and_irreversible() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let other = work.register_actor();
    let a = ExternalRef::new("doc", "a")?;
    let b = ExternalRef::new("doc", "b")?;
    let t = work.create("Verify")?;
    let t = work.assign(t, Some(actor))?;
    let t = work.execute(Command::Attach(t, &a))?;
    let t = work.execute(Command::Attach(t, &b))?;
    let selected = Execution::Request {
        operation: "read-document".into(),
        executor: actor,
        input: Input::Goal,
        materials: vec![a.clone()],
    };
    let (v, run) = connected(&mut work, t, selected.clone())?;
    let v = work.execute(Command::Execution(
        v,
        &Execution::Report(run, success(None)),
    ))?;
    let account = Execution::Request {
        operation: "inspect-account".into(),
        executor: actor,
        input: Input::Assignee,
        materials: vec![],
    };
    let v = work.execute(Command::Execution(v, &account))?;
    let assigned = work.assign(v, Some(other))?;
    assert_eq!(
        work.execute(Command::Execution(
            assigned,
            &Execution::Claim(RequestId(v))
        )),
        Err(Error::OutdatedInput)
    );
    let unchanged = work.execute(Command::Execution(assigned, &Execution::MaterialChanged(b)))?;
    assert!(work.executions(t.id)?.is_current(run)?);
    let changed = work.execute(Command::Execution(
        unchanged,
        &Execution::MaterialChanged(a.clone()),
    ))?;
    assert!(!work.executions(t.id)?.is_current(run)?);
    assert_eq!(
        work.execute(Command::Execution(changed, &Execution::Accept(run))),
        Err(Error::OutdatedInput)
    );
    let req = work.execute(Command::Execution(changed, &selected))?;
    let detached = work.execute(Command::Detach(req, &a))?;
    let new = work.execute(Command::Attach(detached, &a))?;
    assert_eq!(
        work.execute(Command::Execution(new, &Execution::Claim(RequestId(req)))),
        Err(Error::OutdatedInput)
    );
    Ok(())
}
