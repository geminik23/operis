//! Host-driven schedules. The host supplies UTC time or stable event identities; no loop is started.
use crate::{
    Access, ActorId, Change, Error, Execution, ExternalRef, GrantId, Input, Request, RequestId,
    Task, TaskStatus, TaskVersion,
    policy::Fingerprint,
    store::{Caller, Storage, Updates},
};
pub use chrono::{DateTime, NaiveTime, Utc, Weekday};
use chrono::{Datelike, Days, Duration, LocalResult, NaiveDate, Offset, TimeZone, Timelike};
pub use chrono_tz::Tz;
use std::time::SystemTime;

/// The creation revision remains the schedule identity across rule replacements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct ScheduleId(pub TaskVersion);

/// The task revision that recorded a particular occurrence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct OccurrenceId(pub TaskVersion);

/// Recurring times have minute precision in an IANA zone. A fold fires once at the earlier instant.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum Trigger {
    Once(DateTime<Utc>),
    Daily {
        zone: Tz,
        time: NaiveTime,
    },
    Weekly {
        zone: Tz,
        time: NaiveTime,
        weekday: Weekday,
    },
    Event {
        kind: String,
    },
}

impl Trigger {
    /// Pure calculation. Find the next instant strictly after the supplied clock reading.
    pub fn next_after(&self, after: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, Error> {
        self.nearest(after, true)
    }

    // Start at the observed local day, never walk the backlog from the schedule's origin.
    fn nearest(&self, at: DateTime<Utc>, forward: bool) -> Result<Option<DateTime<Utc>>, Error> {
        let (zone, time, weekday) = match *self {
            Self::Once(t) => return Ok(((t > at) == forward).then_some(t)),
            Self::Event { ref kind } if kind.trim().is_empty() => {
                return Err(Error::InvalidSchedule);
            }
            Self::Event { .. } => return Ok(None),
            Self::Daily { zone, time } => (zone, time, None),
            Self::Weekly {
                zone,
                time,
                weekday,
            } => (zone, time, Some(weekday)),
        };
        if time.second() != 0 || time.nanosecond() != 0 {
            return Err(Error::InvalidSchedule);
        }
        let local = at.with_timezone(&zone);
        let mut day = at
            .naive_utc()
            .checked_add_offset(local.offset().fix())
            .ok_or(Error::InvalidSchedule)?
            .date();
        loop {
            if weekday.is_none_or(|w| w == day.weekday()) {
                let instant = resolve(zone, day, time)?;
                if (instant > at) == forward {
                    return Ok(Some(instant));
                }
            }
            day = if forward {
                day.checked_add_days(Days::new(1))
            } else {
                day.checked_sub_days(Days::new(1))
            }
            .ok_or(Error::InvalidSchedule)?;
        }
    }
}

fn resolve(zone: Tz, day: NaiveDate, time: NaiveTime) -> Result<DateTime<Utc>, Error> {
    let mut local = day.and_time(time);
    // Advance only this wall-clock slot through a gap, including a skipped calendar day.
    for _ in 0..=1440 {
        match zone.from_local_datetime(&local) {
            LocalResult::Single(t) => return Ok(t.to_utc()),
            LocalResult::Ambiguous(a, b) => return Ok(a.min(b).to_utc()),
            LocalResult::None => {
                local = local
                    .checked_add_signed(Duration::minutes(1))
                    .ok_or(Error::InvalidSchedule)?
            }
        }
    }
    Err(Error::InvalidSchedule)
}

/// A read-only delegation. A grant binds this exact operation and its inputs.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct ScheduledRequest {
    pub operation: String,
    pub executor: ActorId,
    pub input: Input,
    pub materials: Vec<ExternalRef>,
}
impl ScheduledRequest {
    pub(crate) fn execution(&self) -> Execution {
        Execution::Request {
            operation: self.operation.clone(),
            executor: self.executor,
            input: self.input,
            materials: self.materials.clone(),
        }
    }
    pub(crate) fn digest(&self) -> [u8; 32] {
        let mut h = Fingerprint::new();
        h.add("scheduled-request");
        h.add(self.execution().fingerprint());
        h.finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum Action {
    Record,
    Request {
        grant: GrantId,
        request: ScheduledRequest,
    },
    /// Record only. A fresh occurrence-specific grant and review are required for any external action.
    Review,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Rule {
    pub trigger: Trigger,
    pub action: Action,
}

/// Add and replace include a slot exactly at `at`. Resume skips all paused slots through `at`.
#[derive(Clone, Debug)]
pub enum Schedule {
    Add {
        rule: Rule,
        at: DateTime<Utc>,
    },
    Replace {
        id: ScheduleId,
        rule: Rule,
        at: DateTime<Utc>,
    },
    Pause(ScheduleId),
    Resume {
        id: ScheduleId,
        at: DateTime<Utc>,
    },
    Cancel(ScheduleId),
    Tick {
        id: ScheduleId,
        at: DateTime<Utc>,
    },
    Deliver {
        id: ScheduleId,
        at: DateTime<Utc>,
        kind: String,
        delivery: ExternalRef,
    },
}
pub(crate) fn changed_schedule(change: Change, v: TaskVersion) -> Option<ScheduleId> {
    match change {
        Change::ScheduleAdded => Some(ScheduleId(v)),
        Change::ScheduleReplaced(id)
        | Change::ScheduleCancelled(id)
        | Change::SchedulePaused(id)
        | Change::ScheduleResumed(id)
        | Change::Occurred(id) => Some(id),
        _ => None,
    }
}

impl Schedule {
    pub(crate) fn change(&self) -> Change {
        match *self {
            Self::Add { .. } => Change::ScheduleAdded,
            Self::Replace { id, .. } => Change::ScheduleReplaced(id),
            Self::Pause(id) => Change::SchedulePaused(id),
            Self::Resume { id, .. } => Change::ScheduleResumed(id),
            Self::Cancel(id) => Change::ScheduleCancelled(id),
            Self::Tick { id, .. } | Self::Deliver { id, .. } => Change::Occurred(id),
        }
    }
    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        let mut h = Fingerprint::new();
        match self {
            Self::Add { rule, at } | Self::Replace { rule, at, .. } => {
                h.add(at.to_rfc3339());
                match &rule.trigger {
                    Trigger::Once(t) => {
                        h.add("once");
                        h.add(t.to_rfc3339());
                    }
                    Trigger::Daily { zone, time } => {
                        h.add("daily");
                        h.add(zone.name());
                        h.add(time.to_string());
                    }
                    Trigger::Weekly {
                        zone,
                        time,
                        weekday,
                    } => {
                        h.add("weekly");
                        h.add(zone.name());
                        h.add(time.to_string());
                        h.add([weekday.num_days_from_monday() as u8]);
                    }
                    Trigger::Event { kind } => {
                        h.add("event");
                        h.add(kind);
                    }
                }
                match &rule.action {
                    Action::Record => h.add("record"),
                    Action::Review => h.add("review"),
                    Action::Request { grant, request } => {
                        h.add("request");
                        h.version(grant.0);
                        h.add(request.digest());
                    }
                }
            }
            Self::Resume { at, .. } | Self::Tick { at, .. } => h.add(at.to_rfc3339()),
            Self::Deliver {
                at, kind, delivery, ..
            } => {
                h.add(at.to_rfc3339());
                h.add(kind);
                h.add(delivery_digest(delivery));
            }
            Self::Pause(_) | Self::Cancel(_) => {}
        }
        h.finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum State {
    Active,
    Paused,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Entry {
    pub id: ScheduleId,
    pub definition: TaskVersion,
    pub rule: Rule,
    pub state: State,
    pub next: Option<DateTime<Utc>>,
    since: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Occurrence {
    pub id: OccurrenceId,
    pub schedule: ScheduleId,
    pub definition: TaskVersion,
    pub rule: Rule,
    pub observed: DateTime<Utc>,
    pub due: Option<DateTime<Utc>>,
    pub coalesced: bool,
    pub request: Option<RequestId>,
    delivery: Option<[u8; 32]>,
}

/// A read-only snapshot. Historical occurrences retain the original rule, never its replacement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct ScheduleBook {
    entries: Vec<Entry>,
    occurrences: Vec<Occurrence>,
}
impl ScheduleBook {
    pub fn entries(&self) -> &[Entry] {
        &self.entries
    }
    pub fn occurrences(&self) -> &[Occurrence] {
        &self.occurrences
    }
    pub fn entry(&self, id: ScheduleId) -> Result<&Entry, Error> {
        self.entries
            .iter()
            .find(|e| e.id == id)
            .ok_or(Error::NotFound)
    }
    pub fn occurrence(&self, id: OccurrenceId) -> Result<&Occurrence, Error> {
        self.occurrences
            .iter()
            .find(|o| o.id == id)
            .ok_or(Error::NotFound)
    }
    pub fn next_due(&self) -> Option<DateTime<Utc>> {
        self.entries
            .iter()
            .filter(|e| e.state == State::Active)
            .filter_map(|e| e.next)
            .min()
    }
    pub fn check_current(&self, id: OccurrenceId) -> Result<(), Error> {
        let o = self.occurrence(id)?;
        let entry = self.entry(o.schedule)?;
        if entry.definition != o.definition {
            return Err(Error::ScheduleChanged);
        }
        if entry.state != State::Active {
            return Err(Error::ScheduleInactive);
        }
        Ok(())
    }
    pub(crate) fn close(&mut self, status: TaskStatus) {
        if matches!(status, TaskStatus::Cancelled | TaskStatus::Completed) {
            for e in &mut self.entries {
                e.state = State::Cancelled;
                e.next = None;
            }
        }
    }
    pub(crate) fn apply(
        &mut self,
        cmd: &Schedule,
        next: TaskVersion,
    ) -> Result<Option<(GrantId, ScheduledRequest)>, Error> {
        let id = match *cmd {
            Schedule::Add { ref rule, at } => {
                self.entries.push(Entry {
                    id: ScheduleId(next),
                    definition: next,
                    rule: rule.clone(),
                    state: State::Active,
                    next: first(rule, at)?,
                    since: at,
                });
                return Ok(None);
            }
            Schedule::Replace { id, .. }
            | Schedule::Pause(id)
            | Schedule::Resume { id, .. }
            | Schedule::Cancel(id)
            | Schedule::Tick { id, .. }
            | Schedule::Deliver { id, .. } => id,
        };
        let entry = self
            .entries
            .iter_mut()
            .find(|e| e.id == id)
            .ok_or(Error::NotFound)?;
        if entry.state == State::Cancelled {
            return Err(Error::ScheduleInactive);
        }
        let (observed, due, delivery, coalesced) = match cmd {
            Schedule::Replace { rule, at, .. } => {
                if *at < entry.since {
                    return Err(Error::InvalidSchedule);
                }
                entry.definition = next;
                let mut due = first(rule, *at)?;
                // Replacing a rule at an already consumed instant cannot recreate or stall that slot.
                if let Some(t) = due
                    && self
                        .occurrences
                        .iter()
                        .any(|o| o.schedule == id && o.due == Some(t))
                {
                    due = rule.trigger.next_after(t)?;
                }
                entry.next = if entry.state == State::Active {
                    due
                } else {
                    None
                };
                entry.rule = rule.clone();
                entry.since = *at;
                return Ok(None);
            }
            Schedule::Cancel(_) => {
                entry.state = State::Cancelled;
                entry.next = None;
                return Ok(None);
            }
            Schedule::Resume { at, .. } if entry.state == State::Paused && *at >= entry.since => {
                entry.state = State::Active;
                entry.next = entry.rule.trigger.next_after(*at)?;
                entry.since = *at;
                return Ok(None);
            }
            _ if entry.state != State::Active => return Err(Error::ScheduleInactive),
            Schedule::Pause(_) => {
                entry.state = State::Paused;
                entry.next = None;
                return Ok(None);
            }
            Schedule::Tick { at, .. } => {
                let expected = entry.next.filter(|t| t <= at).ok_or(Error::NotDue)?;
                let due = entry
                    .rule
                    .trigger
                    .nearest(*at, false)?
                    .ok_or(Error::NotDue)?;
                if due < expected {
                    return Err(Error::NotDue);
                }
                entry.next = entry.rule.trigger.next_after(*at)?;
                (*at, Some(due), None, due > expected)
            }
            Schedule::Deliver {
                at, kind, delivery, ..
            } => {
                if !matches!(&entry.rule.trigger,Trigger::Event{kind:k} if k==kind) {
                    return Err(Error::InvalidSchedule);
                }
                (*at, None, Some(delivery_digest(delivery)), false)
            }
            _ => return Err(Error::InvalidSchedule),
        };
        if self
            .occurrences
            .iter()
            .any(|o| o.schedule == id && o.due == due && o.delivery == delivery)
        {
            return Err(Error::DuplicateOccurrence);
        }
        if observed < entry.since {
            return Err(Error::NotDue);
        }
        if due.is_some() {
            entry.since = observed;
        }
        let request = match &entry.rule.action {
            Action::Request { grant, request } => Some((*grant, request.clone())),
            _ => None,
        };
        self.occurrences.push(Occurrence {
            id: OccurrenceId(next),
            schedule: id,
            definition: entry.definition,
            rule: entry.rule.clone(),
            observed,
            due,
            delivery,
            coalesced,
            request: request.as_ref().map(|_| RequestId(next)),
        });
        Ok(request)
    }
}

fn delivery_digest(delivery: &ExternalRef) -> [u8; 32] {
    let mut h = Fingerprint::new();
    h.add(delivery.source());
    h.add(delivery.key());
    h.finish()
}

#[cfg(feature = "sqlite")]
mod validation;

pub(crate) fn stage(
    store: &impl Storage,
    caller: Caller,
    task: &Task,
    command: &Schedule,
    now: SystemTime,
) -> Result<Updates, Error> {
    let id = task.version.id;
    let next = TaskVersion {
        id,
        revision: task.version.revision + 1,
    };
    let mut book = store.schedule_book(id)?;
    let mut ledger = store.ledger(id)?;
    if let Schedule::Add { rule, .. } | Schedule::Replace { rule, .. } = command
        && let Action::Request { grant, request } = &rule.action
    {
        ledger.check_schedule_grant(*grant, caller, request, task, now, None)?;
        if store.access(id, request.executor)? != Some(Access::Edit) {
            return Err(Error::NotOwner);
        }
        Request::validate(task, &request.operation, request.input, &request.materials)?;
    }
    let mut updates = Updates::default();
    let scheduled = book.apply(command, next)?;
    let preserved = ledger.advance_independent(&book, command, task.version, next)?;
    if let Some((grant, request)) = scheduled {
        if store.access(id, request.executor)? != Some(Access::Edit) {
            return Err(Error::NotOwner);
        }
        ledger.check_schedule_grant(grant, caller, &request, task, now, None)?;
        ledger.use_grant(grant, caller, request.digest(), now, next)?;
        let mut log = store.execution_log(id)?;
        log.apply(task, caller.actor, &request.execution())?;
        log.bind_occurrence(OccurrenceId(next))?;
        updates.executions = Some(log);
    }
    if preserved || updates.executions.is_some() {
        updates.ledger = Some(ledger);
    }
    updates.schedules = Some(book);
    Ok(updates)
}

pub(crate) fn check_claim(
    store: &impl Storage,
    task: &Task,
    request: &Request,
    id: OccurrenceId,
    now: SystemTime,
) -> Result<(), Error> {
    let book = store.schedule_book(task.version.id)?;
    book.check_current(id)?;
    let occurrence = book.occurrence(id)?;
    let Action::Request {
        grant,
        request: spec,
    } = &occurrence.rule.action
    else {
        return Err(Error::InvalidStore);
    };
    if occurrence.request != Some(request.id)
        || spec.executor != request.executor
        || spec.operation != request.operation
        || spec.input != request.input
        || spec.materials != request.materials
    {
        return Err(Error::InvalidStore);
    }
    store.ledger(task.version.id)?.check_schedule_grant(
        *grant,
        Caller {
            actor: request.requester,
            agent: None,
        },
        spec,
        task,
        now,
        Some(id.0),
    )
}

fn first(rule: &Rule, at: DateTime<Utc>) -> Result<Option<DateTime<Utc>>, Error> {
    let start = at
        .checked_sub_signed(Duration::nanoseconds(1))
        .ok_or(Error::InvalidSchedule)?;
    let first = rule.trigger.next_after(start)?;
    if first.is_none() && !matches!(rule.trigger, Trigger::Event { .. }) {
        return Err(Error::InvalidSchedule);
    }
    Ok(first)
}
