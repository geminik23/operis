use operis::{
    Access, ActorId, Change, Command, CommandId, Disclosure, Edit, Effect, EffectState, Error,
    Execution, ExternalRef, Grant, GrantId, Input, Operis, Outcome, Output, Permission, Policy,
    Proposal, RelationKind, RequestId, Resolution, ReviewState, RunId, Step, TaskStatus,
    TaskVersion, Usage,
};
use std::time::{Duration, SystemTime};

fn grant(
    work: &mut Operis,
    v: TaskVersion,
    agent: Option<ActorId>,
    permission: Permission,
    usage: Usage,
) -> Result<TaskVersion, Error> {
    let grant = Grant {
        principal: work.actor(),
        agent,
        permission,
        usage,
        expires_at: None,
    };
    work.execute(Command::Policy(v, &Policy::Grant(grant)))
}
fn effect() -> Effect {
    Effect {
        operation: "post".into(),
        contract: "v1:semantic-marker".into(),
        target: "destination-marker".into(),
        content: b"private-marker".to_vec(),
    }
}
fn approve(work: &mut Operis, v: TaskVersion, e: &Effect) -> Result<TaskVersion, Error> {
    let g = grant(work, v, None, Permission::Effect(e.clone()), Usage::Once)?;
    let p = Proposal {
        steps: vec![],
        effect: Some((GrantId(g), e.clone())),
    };
    let pending = work.execute(Command::Policy(g, &Policy::Propose(p.clone())))?;
    work.execute(Command::Policy(pending, &Policy::Approve(p)))
}

#[test]
fn one_use_is_bound_to_the_call_and_not_consumed_by_preview_or_failure() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let agent = work.register_actor();
    let t = work.create("Review")?;
    work.set_access(t.id, agent, Some(Access::Edit))?;
    let g = grant(
        &mut work,
        t,
        Some(agent),
        Permission::Change(Edit::Start),
        Usage::Once,
    )?;
    let step = Step {
        grant: GrantId(g),
        edit: Edit::Start,
    };
    let mut tool = work.via_agent(actor, agent)?;
    let p = Proposal {
        steps: vec![step.clone()],
        effect: None,
    };
    tool.preview(g, &p)?;
    tool.preview(g, &p)?;
    assert_eq!(tool.get(t.id)?.version, g);
    let bad = Proposal {
        steps: vec![step.clone(), step.clone()],
        effect: None,
    };
    assert_eq!(
        tool.execute(Command::Policy(g, &Policy::Propose(bad))),
        Err(Error::PermissionDenied)
    );
    assert_eq!(tool.get(t.id)?.status, TaskStatus::Open);
    let action = Policy::Change(step);
    let key = CommandId::new();
    let v = tool.submit(key, Command::Policy(g, &action))?;
    assert_eq!(tool.submit(key, Command::Policy(g, &action))?, v);
    assert_eq!(
        tool.submit(CommandId::new(), Command::Policy(v, &action)),
        Err(Error::PermissionDenied)
    );
    assert_eq!(tool.history(t.id)?.len(), 3);
    assert_eq!(
        tool.execute(Command::Policy(v, &Policy::Revoke(GrantId(g)))),
        Err(Error::PermissionDenied)
    );
    Ok(())
}

#[test]
fn persistent_permission_is_exact_and_revocable() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let agent = work.register_actor();
    let t = work.create("Review")?;
    work.set_access(t.id, agent, Some(Access::Edit))?;
    let g = grant(
        &mut work,
        t,
        Some(agent),
        Permission::Change(Edit::Start),
        Usage::Persistent,
    )?;
    let action = Policy::Change(Step {
        grant: GrantId(g),
        edit: Edit::Start,
    });
    let mut tool = work.via_agent(actor, agent)?;
    assert_eq!(
        tool.execute(Command::Policy(
            g,
            &Policy::Change(Step {
                grant: GrantId(g),
                edit: Edit::Goal("other".into())
            })
        )),
        Err(Error::PermissionDenied)
    );
    let v = tool.execute(Command::Policy(g, &action))?;
    let v = work.request_review(v)?;
    let v = work
        .via_agent(actor, agent)?
        .execute(Command::Policy(v, &action))?;
    let v = work.request_review(v)?;
    let revoked = work.execute(Command::Policy(v, &Policy::Revoke(GrantId(g))))?;
    assert_eq!(
        work.via_agent(actor, agent)?
            .execute(Command::Policy(revoked, &action)),
        Err(Error::PermissionDenied)
    );
    let expired = Grant {
        principal: actor,
        agent: Some(agent),
        permission: Permission::Change(Edit::Start),
        usage: Usage::Once,
        expires_at: Some(SystemTime::now() - Duration::from_secs(10)),
    };
    assert_eq!(
        work.execute(Command::Policy(revoked, &Policy::Grant(expired))),
        Err(Error::PermissionDenied)
    );
    Ok(())
}

#[test]
fn proposal_revalidates_hidden_endpoints_and_their_versions() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let agent = work.register_actor();
    let a = work.create("Review")?;
    let b = work.create("other-owner-marker")?;
    work.set_access(a.id, agent, Some(Access::Edit))?;
    let edit = Edit::Link(b, RelationKind::Prerequisite);
    let g = grant(
        &mut work,
        a,
        Some(agent),
        Permission::Change(edit.clone()),
        Usage::Once,
    )?;
    let step = Step {
        grant: GrantId(g),
        edit,
    };
    let p = Proposal {
        steps: vec![step.clone()],
        effect: None,
    };
    let mut tool = work.via_agent(actor, agent)?;
    assert_eq!(tool.preview(g, &p), Err(Error::NotFound));
    assert_eq!(
        tool.execute(Command::Policy(g, &Policy::Change(step))),
        Err(Error::NotFound)
    );
    assert_eq!(
        tool.execute(Command::Policy(g, &Policy::Propose(p.clone()))),
        Err(Error::NotFound)
    );
    assert!(!format!("{:?}", tool.page(20, None)?).contains("other-owner-marker"));
    work.set_access(b.id, agent, Some(Access::Read))?;
    let v = work
        .via_agent(actor, agent)?
        .execute(Command::Policy(g, &Policy::Propose(p.clone())))?;
    assert_eq!(work.review(a.id)?.proposal, Some(ReviewState::Pending));
    work.set_access(b.id, agent, None)?;
    assert_eq!(
        work.execute(Command::Policy(v, &Policy::Approve(p.clone()))),
        Err(Error::NotFound)
    );
    work.set_access(b.id, agent, Some(Access::Read))?;
    work.update_goal(b, "different")?;
    assert_eq!(work.review(a.id)?.proposal, Some(ReviewState::NeedsReview));
    assert_eq!(
        work.execute(Command::Policy(v, &Policy::Approve(p))),
        Err(Error::ReviewRequired)
    );
    assert!(work.relations(a.id)?.is_empty());
    Ok(())
}

#[test]
fn approval_pins_order_agent_scope_and_exact_effect_without_leaking_inputs() -> Result<(), Error> {
    let mut work = Operis::memory();
    let principal = work.actor();
    let agent = work.register_actor();
    let other = work.register_actor();
    let t = work.create("Review")?;
    for id in [agent, other] {
        work.set_access(t.id, id, Some(Access::Edit))?;
    }
    let a = grant(
        &mut work,
        t,
        Some(agent),
        Permission::Change(Edit::Start),
        Usage::Once,
    )?;
    let b = grant(
        &mut work,
        a,
        Some(agent),
        Permission::Change(Edit::RequestReview),
        Usage::Once,
    )?;
    let e = effect();
    let c = grant(
        &mut work,
        b,
        Some(agent),
        Permission::Effect(e.clone()),
        Usage::Once,
    )?;
    let p = Proposal {
        steps: vec![
            Step {
                grant: GrantId(a),
                edit: Edit::Start,
            },
            Step {
                grant: GrantId(b),
                edit: Edit::RequestReview,
            },
        ],
        effect: Some((GrantId(c), e.clone())),
    };
    let v = work
        .via_agent(principal, agent)?
        .execute(Command::Policy(c, &Policy::Propose(p.clone())))?;
    assert_eq!(work.session(other)?.review(t.id)?.proposal, None);
    for mut wrong in [p.clone(), p.clone(), p.clone(), p.clone()]
        .into_iter()
        .enumerate()
    {
        match wrong.0 {
            0 => wrong.1.steps.reverse(),
            1 => wrong.1.effect.as_mut().unwrap().1.content.push(0),
            2 => wrong.1.effect.as_mut().unwrap().1.target.push('x'),
            _ => wrong.1.effect.as_mut().unwrap().1.contract = "v1:different".into(),
        }
        assert_eq!(
            work.execute(Command::Policy(v, &Policy::Approve(wrong.1))),
            Err(Error::ReviewRequired)
        );
    }
    assert_eq!(
        work.via_agent(principal, agent)?
            .execute(Command::Policy(v, &Policy::Approve(p.clone()))),
        Err(Error::PermissionDenied)
    );
    assert_eq!(
        work.session(other)?
            .execute(Command::Policy(v, &Policy::Approve(p.clone()))),
        Err(Error::PermissionDenied)
    );
    work.set_access(t.id, agent, None)?;
    assert_eq!(
        work.execute(Command::Policy(v, &Policy::Approve(p.clone()))),
        Err(Error::NotFound)
    );
    work.set_access(t.id, agent, Some(Access::Edit))?;
    let key = CommandId::new();
    let action = Policy::Approve(p);
    let ready = work.submit(key, Command::Policy(v, &action))?;
    assert_eq!(work.submit(key, Command::Policy(v, &action))?, ready);
    assert_eq!(work.get(t.id)?.status, TaskStatus::InReview);
    let history = work.history(t.id)?;
    assert_eq!(history[4].acting_agent, Some(agent));
    assert_eq!(history[5].change, Change::Approved);
    assert_eq!(history[5].acting_agent, None);
    let mut drift = e.clone();
    drift.contract = "v1:different".into();
    let error = work
        .execute(Command::Policy(
            ready,
            &Policy::Begin {
                approval: ready,
                effect: drift,
            },
        ))
        .unwrap_err();
    assert_eq!(error, Error::ReviewRequired);
    let views = format!(
        "{:?}{:?}{:?}{:?}{:?}{}",
        ready,
        work.get(t.id)?,
        work.page(5, None)?,
        work.history(t.id)?,
        work.review(t.id)?,
        error
    );
    for marker in ["semantic-marker", "destination-marker", "private-marker"] {
        assert!(!views.contains(marker));
    }
    assert!(work.session(other)?.review(t.id)?.effects.is_empty());
    work.set_access(t.id, agent, None)?;
    assert!(
        work.execute(Command::Policy(
            ready,
            &Policy::Begin {
                approval: ready,
                effect: e
            }
        ))
        .is_err()
    );
    assert_eq!(
        work.review(t.id)?.effects[0].state,
        EffectState::NeedsReview
    );
    Ok(())
}

#[test]
fn approval_cannot_be_reused_after_a_related_task_changes() -> Result<(), Error> {
    let mut work = Operis::memory();
    let source = work.create("Check")?;
    let related = work.create("Attachment")?;
    let edit = Edit::Link(related, RelationKind::OptionalChild);
    let g = grant(
        &mut work,
        source,
        None,
        Permission::Change(edit.clone()),
        Usage::Once,
    )?;
    let e = effect();
    let h = grant(
        &mut work,
        g,
        None,
        Permission::Effect(e.clone()),
        Usage::Once,
    )?;
    let p = Proposal {
        steps: vec![Step {
            grant: GrantId(g),
            edit,
        }],
        effect: Some((GrantId(h), e.clone())),
    };
    let pending = work.execute(Command::Policy(h, &Policy::Propose(p.clone())))?;
    let ready = work.execute(Command::Policy(pending, &Policy::Approve(p)))?;
    work.update_goal(related, "Changed attachment")?;
    assert_eq!(
        work.review(source.id)?.effects[0].state,
        EffectState::NeedsReview
    );
    assert_eq!(
        work.execute(Command::Policy(
            ready,
            &Policy::Begin {
                approval: ready,
                effect: e
            }
        )),
        Err(Error::ReviewRequired)
    );
    Ok(())
}

#[test]
fn retry_requires_proven_non_start_and_the_original_live_grant() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Submit")?;
    let e = effect();
    let g = grant(
        &mut work,
        t,
        None,
        Permission::Effect(e.clone()),
        Usage::Once,
    )?;
    let p = Proposal {
        steps: vec![],
        effect: Some((GrantId(g), e.clone())),
    };
    let v = work.execute(Command::Policy(g, &Policy::Propose(p.clone())))?;
    let ready = work.execute(Command::Policy(v, &Policy::Approve(p.clone())))?;
    assert_eq!(work.preview(ready, &p), Err(Error::PermissionDenied));
    let begin = Policy::Begin {
        approval: ready,
        effect: e,
    };
    let key = CommandId::new();
    let first = work.submit(key, Command::Policy(ready, &begin))?;
    assert_eq!(
        work.submit(key, Command::Policy(ready, &begin)),
        Err(Error::ReconciliationRequired)
    );
    assert_eq!(work.complete(first), Err(Error::ReconciliationRequired));
    let reset = Policy::Resolve {
        attempt: first,
        result: Resolution::NotStarted,
    };
    let next = work.execute(Command::Policy(first, &reset))?;
    assert_eq!(work.review(t.id)?.effects[0].state, EffectState::NotStarted);
    let second = work.submit(CommandId::new(), Command::Policy(next, &begin))?;
    assert_eq!(
        work.execute(Command::Policy(second, &reset)),
        Err(Error::ReviewRequired)
    );
    let next = work.execute(Command::Policy(
        second,
        &Policy::Resolve {
            attempt: second,
            result: Resolution::NotStarted,
        },
    ))?;
    let revoked = work.execute(Command::Policy(next, &Policy::Revoke(GrantId(g))))?;
    assert_eq!(
        work.execute(Command::Policy(revoked, &begin)),
        Err(Error::PermissionDenied)
    );
    Ok(())
}

#[test]
fn uncertain_effect_survives_cancellation_and_only_blocks_the_same_action() -> Result<(), Error> {
    let mut work = Operis::memory();
    let a = work.create("Submit")?;
    let b = work.create("Next occurrence")?;
    let mut e = effect();
    let approval = approve(&mut work, a, &e)?;
    let attempt = work.execute(Command::Policy(
        approval,
        &Policy::Begin {
            approval,
            effect: e.clone(),
        },
    ))?;
    let cancelled = work.cancel(attempt)?;
    assert_eq!(work.review(a.id)?.effects[0].state, EffectState::Unknown);
    e.contract = "new version, same send".into();
    assert_eq!(
        approve(&mut work, b, &e),
        Err(Error::ReconciliationRequired)
    );
    let mut independent = e.clone();
    independent.target = "other".into();
    let c = work.create("Independent")?;
    let ready = approve(&mut work, c, &independent)?;
    let active = work.execute(Command::Policy(
        ready,
        &Policy::Begin {
            approval: ready,
            effect: independent,
        },
    ))?;
    let resolution = Policy::Resolve {
        attempt,
        result: Resolution::Confirmed,
    };
    work.execute(Command::Policy(cancelled, &resolution))?;
    assert_eq!(work.get(a.id)?.status, TaskStatus::Cancelled);
    assert_eq!(work.review(a.id)?.effects[0].state, EffectState::Confirmed);
    assert_eq!(work.review(c.id)?.effects[0].attempt, Some(active));
    Ok(())
}

#[test]
fn disclosure_is_bound_to_the_recipient_run_and_destination() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let agent = work.register_actor();
    let t = work.create("Summarize")?;
    work.set_access(t.id, agent, Some(Access::Read))?;
    let req = work.execute(Command::Execution(
        t,
        &Execution::Request {
            operation: "inspect".into(),
            executor: actor,
            input: Input::Goal,
            materials: vec![],
        },
    ))?;
    let claim = work.execute(Command::Execution(req, &Execution::Claim(RequestId(req))))?;
    let run = RunId(claim);
    let premature = Permission::Disclose {
        run,
        destination: "local-model".into(),
    };
    assert_eq!(
        grant(&mut work, claim, Some(agent), premature, Usage::Once),
        Err(Error::PermissionDenied)
    );
    let bound = work.execute(Command::Execution(
        claim,
        &Execution::Connect(run, ExternalRef::new("test", "control-marker")?),
    ))?;
    let value = Output::Text("allowed-marker".into());
    let v = work.execute(Command::Execution(
        bound,
        &Execution::Report(
            run,
            Outcome::Succeeded {
                output: Some(value.clone()),
                artifact: None,
                evidence: None,
            },
        ),
    ))?;
    let g = grant(
        &mut work,
        v,
        Some(agent),
        Permission::Disclose {
            run,
            destination: "local-model".into(),
        },
        Usage::Once,
    )?;
    let mut d = Disclosure {
        grant: GrantId(g),
        run,
        destination: "other-model".into(),
    };
    let mut tool = work.via_agent(actor, agent)?;
    assert_eq!(tool.executions(t.id), Err(Error::PermissionDenied));
    let key = CommandId::new();
    assert_eq!(tool.disclose(key, g, &d), Err(Error::PermissionDenied));
    d.destination = "local-model".into();
    assert_eq!(tool.disclose(key, g, &d)?, value);
    assert_eq!(tool.disclose(key, g, &d), Err(Error::PermissionDenied));
    let current = tool.get(t.id)?.version;
    assert_eq!(
        tool.disclose(CommandId::new(), current, &d),
        Err(Error::PermissionDenied)
    );
    let views = format!(
        "{:?}{:?}{:?}",
        tool.get(t.id)?,
        tool.history(t.id)?,
        tool.review(t.id)?
    );
    assert!(!views.contains("allowed-marker") && !views.contains("control-marker"));
    Ok(())
}
