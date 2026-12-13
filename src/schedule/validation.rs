use super::*;
use crate::sqlite::validation::{Trail, require};
use std::collections::{HashMap, HashSet};

impl ScheduleBook {
    pub(crate) fn validate(
        &self,
        trail: &Trail<'_>,
        log: &crate::Executions,
        scheduled: bool,
    ) -> Result<(), Error> {
        let mut requests = HashMap::new();
        for r in log.requests() {
            let occurred = matches!(trail.fact(r.id.0)?.event.change, Change::Occurred(_));
            require(r.occurrence == occurred.then_some(OccurrenceId(r.id.0)))?;
            if occurred {
                requests.insert(r.id.0.revision, r);
            }
        }
        let mut slots = HashSet::new();
        let mut definitions = HashMap::new();
        let mut states = HashMap::new();
        let mut occurrences = self.occurrences.iter();
        let mut entries = self.entries.iter();
        for f in &trail.facts {
            let v = trail.version(f.event.revision);
            let hash = f.intent.text_hash;
            require(
                f.intent.scheduled_at.is_some()
                    == matches!(
                        f.event.change,
                        Change::ScheduleAdded | Change::ScheduleReplaced(_)
                    ),
            )?;
            let Some(id) = changed_schedule(f.event.change, v) else {
                continue;
            };
            require(
                scheduled
                    && f.event.actor == trail.task.created_by
                    && f.event.acting_agent.is_none()
                    && id.0.id == v.id,
            )?;
            if f.event.change == Change::ScheduleAdded {
                let entry = entries.next().ok_or(Error::InvalidStore)?;
                require(entry.id == id)?;
                states.insert(id.0.revision, (entry, v, State::Active));
            }
            let (entry, definition, state) =
                states.get_mut(&id.0.revision).ok_or(Error::InvalidStore)?;
            require(*state != State::Cancelled)?;
            match f.event.change {
                Change::ScheduleAdded | Change::ScheduleReplaced(_) => {
                    *definition = v;
                }
                Change::ScheduleCancelled(_) => {
                    require(hash == Some(Schedule::Cancel(id).fingerprint()))?;
                    *state = State::Cancelled;
                }
                Change::SchedulePaused(_) => {
                    require(
                        *state == State::Active && hash == Some(Schedule::Pause(id).fingerprint()),
                    )?;
                    *state = State::Paused;
                }
                Change::ScheduleResumed(_) => {
                    require(*state == State::Paused)?;
                    *state = State::Active;
                }
                Change::Occurred(_) => {
                    let o = occurrences.next().ok_or(Error::InvalidStore)?;
                    require(
                        *state == State::Active
                            && o.schedule == id
                            && o.id.0 == v
                            && o.definition == *definition
                            && slots.insert((id.0.revision, o.due, o.delivery)),
                    )?;
                    if let Some(old) = definitions.insert(definition.revision, (id, &o.rule)) {
                        require(old == (id, &o.rule))?;
                    }
                    let mut h = Fingerprint::new();
                    h.add(o.observed.to_rfc3339());
                    match &o.rule.trigger {
                        Trigger::Event { kind } => {
                            require(o.due.is_none() && !o.coalesced)?;
                            h.add(kind);
                            h.add(o.delivery.ok_or(Error::InvalidStore)?);
                        }
                        _ => {
                            require(o.delivery.is_none() && o.due.is_some_and(|t| t <= o.observed))?
                        }
                    }
                    require(hash == Some(h.finish()))?;
                    match (&o.rule.action, requests.remove(&v.revision)) {
                        (Action::Request { request, .. }, Some(r)) => require(
                            o.request == Some(r.id)
                                && r.id.0 == v
                                && r.requester == f.event.actor
                                && request.executor == r.executor
                                && request.operation == r.operation
                                && request.input == r.input
                                && request.materials == r.materials,
                        )?,
                        (Action::Record | Action::Review, None) => require(o.request.is_none())?,
                        _ => return Err(Error::InvalidStore),
                    }
                }
                _ => return Err(Error::InvalidStore),
            }
            if entry.definition == v {
                definitions.insert(v.revision, (id, &entry.rule));
            }
        }
        require(entries.next().is_none() && occurrences.next().is_none() && requests.is_empty())?;
        for (entry, definition, state) in states.values() {
            require(
                entry.definition == *definition
                    && entry.state == *state
                    && entry.next.is_none_or(|t| {
                        *state == State::Active
                            && t >= entry.since
                            && !matches!(entry.rule.trigger, Trigger::Event { .. })
                    }),
            )?;
            if *state == State::Active
                && matches!(
                    entry.rule.trigger,
                    Trigger::Daily { .. } | Trigger::Weekly { .. }
                )
            {
                require(entry.next.is_some())?;
            }
        }
        // Compare the committed rules, not a re-evaluation with today's time-zone database.
        for (revision, (id, rule)) in definitions {
            let f = trail.fact(trail.version(revision))?;
            let at = f.intent.scheduled_at.ok_or(Error::InvalidStore)?;
            let cmd = if revision == id.0.revision {
                Schedule::Add {
                    rule: rule.clone(),
                    at,
                }
            } else {
                Schedule::Replace {
                    id,
                    rule: rule.clone(),
                    at,
                }
            };
            require(f.intent.text_hash == Some(cmd.fingerprint()))?;
        }
        Ok(())
    }
}
