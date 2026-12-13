#![cfg(feature = "schedule")]
use operis::schedule::{
    Action, OccurrenceId, Rule, Schedule, ScheduleId, ScheduledRequest, Trigger, Weekday,
};
use operis::{
    Access, Command, CommandId, Error, Execution, ExternalRef, Grant, GrantId, Input, Operis,
    Outcome, Permission, Policy, RequestId, RunId, TaskStatus, TaskVersion, Usage,
};

fn daily() -> Trigger {
    Trigger::Daily {
        zone: "America/New_York".parse().unwrap(),
        time: "02:30".parse().unwrap(),
    }
}
fn record(trigger: Trigger) -> Rule {
    Rule {
        trigger,
        action: Action::Record,
    }
}
fn add(work: &mut Operis, v: TaskVersion, rule: Rule) -> Result<TaskVersion, Error> {
    work.execute(Command::Schedule(
        v,
        &Schedule::Add {
            rule,
            at: "2026-01-01T00:00:00Z".parse().unwrap(),
        },
    ))
}
fn tick(id: TaskVersion, at: &str) -> Schedule {
    Schedule::Tick {
        id: ScheduleId(id),
        at: at.parse().unwrap(),
    }
}
fn event(id: TaskVersion, delivery: &str) -> Schedule {
    Schedule::Deliver {
        id: ScheduleId(id),
        at: "2026-12-10T00:00:00Z".parse().unwrap(),
        kind: "changed".into(),
        delivery: ExternalRef::new("tracker", delivery).unwrap(),
    }
}

#[test]
fn local_calendar_preserves_wall_time_and_emits_only_one_fold() -> Result<(), Error> {
    let gap = daily()
        .next_after("2026-03-08T05:00:00Z".parse().unwrap())?
        .unwrap();
    assert_eq!(
        gap,
        "2026-03-08T07:00:00Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap()
    );
    assert_eq!(
        daily().next_after(gap)?,
        Some("2026-03-09T06:30:00Z".parse().unwrap())
    );
    let fold = Trigger::Daily {
        zone: "America/New_York".parse().unwrap(),
        time: "01:30".parse().unwrap(),
    };
    let earlier = fold
        .next_after("2026-11-01T04:00:00Z".parse().unwrap())?
        .unwrap();
    assert_eq!(
        earlier,
        "2026-11-01T05:30:00Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap()
    );
    assert_eq!(
        fold.next_after(earlier)?,
        Some("2026-11-02T06:30:00Z".parse().unwrap())
    );
    assert_eq!(
        fold.next_after("2026-11-01T06:00:00Z".parse().unwrap())?,
        fold.next_after(earlier)?
    );
    Ok(())
}

#[test]
fn one_shot_and_latest_only_are_independent_and_queries_are_pure() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Review")?;
    let at = "2026-02-01T00:00:00Z".parse().unwrap();
    let a = add(&mut work, t, record(Trigger::Once(at)))?;
    let b = add(&mut work, a, record(daily()))?;
    assert_eq!(
        work.schedules(t.id)?.next_due(),
        Some("2026-01-01T07:30:00Z".parse().unwrap())
    );
    assert_eq!(
        work.execute(Command::Schedule(b, &tick(a, "2026-01-15T00:00:00Z"))),
        Err(Error::NotDue)
    );
    assert_eq!(work.history(t.id)?.len(), 3);
    let v = work.execute(Command::Schedule(b, &tick(a, "2026-02-01T00:00:00Z")))?;
    assert_eq!(
        work.execute(Command::Schedule(v, &tick(a, "2027-02-01T00:00:00Z"))),
        Err(Error::NotDue)
    );
    let late = tick(b, "2076-12-07T07:31:00Z");
    let key = CommandId::new();
    let current = work.submit(key, Command::Schedule(v, &late))?;
    assert_eq!(work.submit(key, Command::Schedule(v, &late))?, current);
    assert_eq!(
        work.execute(Command::Schedule(current, &late)),
        Err(Error::NotDue)
    );
    let book = work.schedules(t.id)?;
    assert_eq!(book.occurrences().len(), 2);
    assert_eq!(
        book.occurrences()[1].due,
        Some("2076-12-07T07:30:00Z".parse().unwrap())
    );
    assert!(book.occurrences()[1].coalesced);
    assert_eq!(
        book.next_due(),
        Some("2076-12-08T07:30:00Z".parse().unwrap())
    );
    assert!(work.executions(t.id)?.requests().is_empty());
    Ok(())
}

#[test]
fn delivery_identity_survives_replacement_and_is_local_to_a_schedule() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Review")?;
    let rule = record(Trigger::Event {
        kind: "changed".into(),
    });
    let a = add(&mut work, t, rule.clone())?;
    let b = add(&mut work, a, rule.clone())?;
    let v = work.execute(Command::Schedule(b, &event(a, "1")))?;
    let changed = work.execute(Command::Schedule(
        v,
        &Schedule::Replace {
            id: ScheduleId(a),
            rule,
            at: "2026-12-09T00:00:00Z".parse().unwrap(),
        },
    ))?;
    assert_eq!(
        work.execute(Command::Schedule(changed, &event(a, "1"))),
        Err(Error::DuplicateOccurrence)
    );
    let v = work.execute(Command::Schedule(changed, &event(b, "1")))?;
    let v = work.execute(Command::Schedule(v, &event(a, "2")))?;
    let mut other = event(a, "2");
    if let Schedule::Deliver { delivery, .. } = &mut other {
        *delivery = ExternalRef::new("another", "2")?;
    }
    let v = work.execute(Command::Schedule(v, &other))?;
    let mut wrong = event(a, "3");
    if let Schedule::Deliver { kind, .. } = &mut wrong {
        *kind = "other".into();
    }
    assert_eq!(
        work.execute(Command::Schedule(v, &wrong)),
        Err(Error::InvalidSchedule)
    );
    assert_eq!(work.schedules(t.id)?.occurrences().len(), 4);
    Ok(())
}

#[test]
fn pause_resume_cancel_and_rule_edits_do_not_move_other_schedules() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Weekly")?;
    let weekly = |weekday, time: &str| {
        record(Trigger::Weekly {
            zone: "Asia/Seoul".parse().unwrap(),
            time: time.parse().unwrap(),
            weekday,
        })
    };
    let a = add(&mut work, t, weekly(Weekday::Mon, "09:00"))?;
    let b = add(&mut work, a, record(daily()))?;
    let before = work.schedules(t.id)?.entry(ScheduleId(b))?.next;
    let v = work.execute(Command::Schedule(b, &tick(a, "2026-01-05T00:00:00Z")))?;
    let at = "2026-01-05T03:00:00Z".parse().unwrap();
    let v = work.execute(Command::Schedule(
        v,
        &Schedule::Replace {
            id: ScheduleId(a),
            rule: weekly(Weekday::Tue, "10:00"),
            at,
        },
    ))?;
    let book = work.schedules(t.id)?;
    assert_eq!(book.occurrences()[0].rule, weekly(Weekday::Mon, "09:00"));
    assert_eq!(
        book.entry(ScheduleId(a))?.next,
        Some("2026-01-06T01:00:00Z".parse().unwrap())
    );
    let v = work.execute(Command::Schedule(v, &Schedule::Pause(ScheduleId(a))))?;
    assert_eq!(
        work.execute(Command::Schedule(v, &tick(a, "2026-01-06T01:00:00Z"))),
        Err(Error::ScheduleInactive)
    );
    let resume = Schedule::Resume {
        id: ScheduleId(a),
        at: "2026-01-13T01:00:00Z".parse().unwrap(),
    };
    let v = work.execute(Command::Schedule(v, &resume))?;
    assert_eq!(
        work.schedules(t.id)?.entry(ScheduleId(a))?.next,
        Some("2026-01-20T01:00:00Z".parse().unwrap())
    );
    let v = work.execute(Command::Schedule(v, &Schedule::Cancel(ScheduleId(a))))?;
    assert_eq!(
        work.execute(Command::Schedule(v, &resume)),
        Err(Error::ScheduleInactive)
    );
    assert_eq!(work.schedules(t.id)?.next_due(), before);
    Ok(())
}

#[test]
fn a_new_goal_cannot_inherit_the_previous_automation_permission() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let t = work.create("Original")?;
    let request = ScheduledRequest {
        operation: "inspect".into(),
        executor: actor,
        input: Input::Goal,
        materials: vec![],
    };
    let grant = Grant {
        principal: actor,
        agent: None,
        permission: Permission::Schedule(request.clone()),
        usage: Usage::Persistent,
        expires_at: None,
    };
    let g = work.execute(Command::Policy(t, &Policy::Grant(grant)))?;
    let a = add(
        &mut work,
        g,
        Rule {
            trigger: daily(),
            action: Action::Request {
                grant: GrantId(g),
                request,
            },
        },
    )?;
    let v = work.update_goal(a, "Changed")?;
    let due = work.schedules(t.id)?.next_due();
    assert_eq!(
        work.execute(Command::Schedule(v, &tick(a, "2026-01-03T09:00:00Z"))),
        Err(Error::OutdatedInput)
    );
    assert_eq!(work.schedules(t.id)?.next_due(), due);
    assert!(work.executions(t.id)?.requests().is_empty());
    Ok(())
}

#[test]
fn replacing_a_rule_at_a_consumed_instant_does_not_stall_it() -> Result<(), Error> {
    let mut work = Operis::memory();
    let t = work.create("Review")?;
    let a = add(&mut work, t, record(daily()))?;
    let at = "2026-01-01T07:30:00Z".parse().unwrap();
    let v = work.execute(Command::Schedule(
        a,
        &Schedule::Tick {
            id: ScheduleId(a),
            at,
        },
    ))?;
    let v = work.execute(Command::Schedule(
        v,
        &Schedule::Replace {
            id: ScheduleId(a),
            at,
            rule: record(daily()),
        },
    ))?;
    assert_eq!(
        work.schedules(t.id)?.next_due(),
        Some("2026-01-02T07:30:00Z".parse().unwrap())
    );
    work.complete(v)?;
    assert!(work.schedules(t.id)?.next_due().is_none());
    Ok(())
}

#[test]
fn scheduled_claim_rechecks_grant_and_never_closes_a_recurring_task() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.actor();
    let t = work.create("Check")?;
    let request = ScheduledRequest {
        operation: "inspect".into(),
        executor: actor,
        input: Input::Goal,
        materials: vec![],
    };
    let grant = Grant {
        principal: actor,
        agent: None,
        permission: Permission::Schedule(request.clone()),
        usage: Usage::Persistent,
        expires_at: None,
    };
    let g = work.execute(Command::Policy(t, &Policy::Grant(grant.clone())))?;
    let rule = Rule {
        trigger: daily(),
        action: Action::Request {
            grant: GrantId(g),
            request,
        },
    };
    let a = add(&mut work, g, rule.clone())?;
    let v = work.execute(Command::Schedule(a, &tick(a, "2026-01-02T09:00:00Z")))?;
    let claim = Execution::Claim(RequestId(v));
    let run = work.execute(Command::Execution(v, &claim))?;
    let connect = Execution::Connect(RunId(run), ExternalRef::new("check", "1")?);
    let v = work.execute(Command::Execution(run, &connect))?;
    let report = Execution::Report(
        RunId(run),
        Outcome::Succeeded {
            output: None,
            artifact: None,
            evidence: None,
        },
    );
    let v = work.execute(Command::Execution(v, &report))?;
    assert_eq!(
        work.execute(Command::Execution(v, &Execution::Accept(RunId(run)))),
        Err(Error::InvalidExecution)
    );
    assert_eq!(work.get(t.id)?.status, TaskStatus::Open);
    let v = work.execute(Command::Schedule(v, &tick(a, "2026-01-03T09:00:00Z")))?;
    let old = Execution::Claim(RequestId(v));
    let observed = v;
    let before = work.schedules(t.id)?;
    let history = work.history(t.id)?.to_vec();
    assert_eq!(work.candidates(v)?[1].state, operis::RequestState::Ready);
    assert_eq!(work.history(t.id)?, history);
    assert_eq!(work.schedules(t.id)?, before);
    let v = work.execute(Command::Schedule(
        v,
        &Schedule::Replace {
            id: ScheduleId(a),
            at: "2026-01-03T10:00:00Z".parse().unwrap(),
            rule,
        },
    ))?;
    assert_eq!(
        work.claim(
            CommandId::new(),
            observed,
            RequestId(observed),
            operis::ClaimMode::Local
        ),
        Err(Error::StaleRevision {
            current: v.revision
        })
    );
    assert_eq!(
        work.execute(Command::Execution(v, &old)),
        Err(Error::ScheduleChanged)
    );
    assert_eq!(
        work.candidates(v)?[1].state,
        operis::RequestState::Unavailable(Error::ScheduleChanged)
    );
    let v = work.execute(Command::Schedule(v, &tick(a, "2026-01-04T09:00:00Z")))?;
    let pending = Execution::Claim(RequestId(v));
    assert_eq!(work.candidates(v)?[2].state, operis::RequestState::Ready);
    let revoked = work.execute(Command::Policy(v, &Policy::Revoke(GrantId(g))))?;
    let again = work.execute(Command::Policy(revoked, &Policy::Grant(grant)))?;
    assert_eq!(
        work.candidates(again)?[2].state,
        operis::RequestState::Unavailable(Error::PermissionDenied)
    );
    assert_eq!(
        work.execute(Command::Execution(again, &pending)),
        Err(Error::PermissionDenied)
    );
    let reader = work.register_actor();
    work.set_access(t.id, reader, Some(Access::Read))?;
    assert_eq!(
        work.session(reader)?.schedules(t.id)?.occurrences()[2].id,
        OccurrenceId(v)
    );
    assert_eq!(
        work.session(reader)?
            .execute(Command::Schedule(again, &Schedule::Pause(ScheduleId(a)))),
        Err(Error::ReadOnly)
    );
    Ok(())
}
