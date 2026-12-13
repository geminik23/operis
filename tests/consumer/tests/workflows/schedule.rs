use super::*;
use operis::schedule::{Action, Rule, Schedule, ScheduleId, ScheduledRequest, Trigger};

#[test]
fn latest_daily_check_runs_once_without_completing_the_series() -> Result<(), Error> {
    let mut desk = Desk::new()?;
    let t = desk.change(Command::Create("Daily totals"))?;
    let spec = ScheduledRequest {
        operation: "count".into(),
        executor: desk.author,
        input: Input::Goal,
        materials: vec![],
    };
    let grant = Grant {
        principal: desk.author,
        agent: None,
        permission: Permission::Schedule(spec.clone()),
        usage: Usage::Persistent,
        expires_at: None,
    };
    let g = desk.change(Command::Policy(t, &Policy::Grant(grant)))?;
    let rule = Rule {
        trigger: Trigger::Daily {
            zone: "Asia/Seoul".parse().unwrap(),
            time: "09:00".parse().unwrap(),
        },
        action: Action::Request {
            grant: GrantId(g),
            request: spec,
        },
    };
    let start = "2026-12-01T00:00:00Z".parse().unwrap();
    let added = desk.change(Command::Schedule(g, &Schedule::Add { rule, at: start }))?;
    let tick = |at| Schedule::Tick {
        id: ScheduleId(added),
        at,
    };
    let late = tick("2026-12-13T03:00:00Z".parse().unwrap());
    let due = desk.change(Command::Schedule(added, &late))?;
    assert_eq!(
        desk.change(Command::Schedule(due, &late)),
        Err(Error::NotDue)
    );
    let s = desk.login(desk.author)?;
    let book = block_on(s.schedules(t.id))?;
    assert_eq!(book.occurrences().len(), 1);
    let slot = &book.occurrences()[0];
    assert!(slot.coalesced);
    assert_eq!(slot.due, Some("2026-12-13T00:00:00Z".parse().unwrap()));
    let candidate = block_on(s.candidates(due))?.remove(0);
    assert_eq!(slot.request, Some(candidate.request));
    assert_eq!(candidate.state, RequestState::Ready);
    let claim = block_on(desk.login(desk.author)?.claim(
        CommandId::new(),
        due,
        candidate.request,
        ClaimMode::Local,
    ))?;
    let Claim::Acquired(run) = claim else {
        panic!("unexpected replay")
    };
    let result = Outcome::Succeeded {
        output: Some(Output::Count(12)),
        artifact: None,
        evidence: None,
    };
    let done = desk.change(Command::Execution(run.0, &Execution::Report(run, result)))?;
    assert_eq!(
        desk.change(Command::Execution(done, &Execution::Accept(run))),
        Err(Error::InvalidExecution)
    );
    let next = desk.change(Command::Schedule(done, &tick(book.next_due().unwrap())))?;
    let pending = block_on(desk.login(desk.author)?.candidates(next))?
        .into_iter()
        .find(|c| c.state == RequestState::Ready)
        .unwrap();
    let revoked = desk.change(Command::Policy(next, &Policy::Revoke(GrantId(g))))?;
    assert_eq!(
        block_on(desk.login(desk.author)?.claim(
            CommandId::new(),
            revoked,
            pending.request,
            ClaimMode::Local
        )),
        Err(Error::PermissionDenied)
    );
    assert_eq!(
        block_on(desk.login(desk.author)?.executions(t.id))?
            .runs()
            .len(),
        1
    );
    Ok(())
}

#[test]
fn event_kind_is_not_a_delivery_key() -> Result<(), Error> {
    let mut desk = Desk::new()?;
    let t = desk.change(Command::Create("Incoming reports"))?;
    let at = "2026-12-01T00:00:00Z".parse().unwrap();
    let rule = Rule {
        trigger: Trigger::Event {
            kind: "incoming".into(),
        },
        action: Action::Review,
    };
    let v = desk.change(Command::Schedule(t, &Schedule::Add { rule, at }))?;
    let event = |key| Schedule::Deliver {
        id: ScheduleId(v),
        at,
        kind: "incoming".into(),
        delivery: ExternalRef::new("mail", key).unwrap(),
    };
    let first = desk.change(Command::Schedule(v, &event("a")))?;
    assert_eq!(
        desk.change(Command::Schedule(first, &event("a"))),
        Err(Error::DuplicateOccurrence)
    );
    let second = desk.change(Command::Schedule(first, &event("b")))?;
    let inbox = desk.login(desk.author)?;
    assert_eq!(block_on(inbox.schedules(t.id))?.occurrences().len(), 2);
    assert!(block_on(inbox.candidates(second))?.is_empty());
    Ok(())
}
