use super::*;
impl Executions {
    pub(crate) fn validate(
        &self,
        trail: &crate::sqlite::validation::Trail<'_>,
        supports_local: bool,
    ) -> Result<(), Error> {
        use crate::{TaskStatus, sqlite::validation::require};
        use std::collections::{HashMap, HashSet};
        let mut requests = self.requests.iter().peekable();
        let mut runs = self.runs.iter();
        let mut known = HashMap::new();
        let mut finished = HashSet::new();
        let mut cancelled = HashSet::new();
        let mut active: Option<&Run> = None;
        let mut connected = false;
        let mut accepted = None;
        let mut invalidated = HashMap::new();
        let mut detached = HashMap::new();
        for fact in &trail.facts {
            let event = fact.event;
            let v = trail.version(event.revision);
            let hash = fact.intent.text_hash;
            let requested = event.change == Change::ExecutionRequested;
            #[cfg(feature = "schedule")]
            let requested = requested
                || matches!(event.change, Change::Occurred(_))
                    && requests.peek().is_some_and(|r| r.id.0 == v);
            if requested {
                let r = requests.next().ok_or(Error::InvalidStore)?;
                require(
                    r.id.0 == v
                        && r.requester == event.actor
                        && trail.actors.contains(&r.executor)
                        && !r.operation.trim().is_empty()
                        && active.is_none_or(|a| a.owner != event.actor),
                )?;
                trail.check_basis(v, r.basis, r.input)?;
                if event.change == Change::ExecutionRequested {
                    let cmd = Execution::Request {
                        operation: r.operation.clone(),
                        executor: r.executor,
                        input: r.input,
                        materials: r.materials.clone(),
                    };
                    require(hash == Some(cmd.fingerprint()))?;
                }
                known.insert(v.revision, r);
                continue;
            }
            let command = match event.change {
                Change::MaterialChanged => {
                    invalidated.insert(hash, event.revision);
                    continue;
                }
                Change::ReferenceDetached => {
                    detached.insert(hash, event.revision);
                    continue;
                }
                Change::Claimed(id) | Change::ClaimedLocal(id) => {
                    let r = known.get(&id.0.revision).ok_or(Error::InvalidStore)?;
                    let run = runs.next().ok_or(Error::InvalidStore)?;
                    require(
                        active.is_none()
                            && r.id == id
                            && !finished.contains(&id.0.revision)
                            && run.request == id
                            && run.id.0 == v
                            && run.owner == r.executor
                            && event.actor == run.owner,
                    )?;
                    active = Some(run);
                    connected = false;
                    if matches!(event.change, Change::ClaimedLocal(_)) {
                        require(
                            supports_local
                                && run.mode == ClaimMode::Local
                                && run.external.is_none(),
                        )?;
                        Execution::ClaimLocal(id)
                    } else {
                        require(run.mode == ClaimMode::External)?;
                        Execution::Claim(id)
                    }
                }
                Change::Connected(id) => {
                    let run = active.ok_or(Error::InvalidStore)?;
                    let external = run.external.as_ref().ok_or(Error::InvalidStore)?;
                    require(
                        !connected
                            && run.id == id
                            && run.owner == event.actor
                            && !external.source().trim().is_empty()
                            && !external.key().trim().is_empty(),
                    )?;
                    connected = true;
                    Execution::Connect(id, external.clone())
                }
                Change::Reported(id) => {
                    let run = active.take().ok_or(Error::InvalidStore)?;
                    let outcome = run.outcome.as_ref().ok_or(Error::InvalidStore)?;
                    require(
                        run.id == id
                            && run.owner == event.actor
                            && !run.cancelled
                            && connected == run.external.is_some()
                            && run.accepted() != matches!(outcome, Outcome::NotDelivered),
                    )?;
                    if let Outcome::Succeeded {
                        artifact, evidence, ..
                    } = outcome
                    {
                        require(
                            evidence.as_ref().is_none_or(|s| !s.trim().is_empty())
                                && artifact.as_ref().is_none_or(|r| {
                                    !r.source().trim().is_empty() && !r.key().trim().is_empty()
                                }),
                        )?;
                        finished.insert(run.request.0.revision);
                    }
                    Execution::Report(id, outcome.clone())
                }
                Change::RequestCancelled(id) => {
                    let request = known.get(&id.0.revision).ok_or(Error::InvalidStore)?;
                    require(
                        request.id == id
                            && request.cancelled
                            && finished.insert(id.0.revision)
                            && [request.executor, request.requester].contains(&event.actor),
                    )?;
                    cancelled.insert(id.0.revision);
                    if let Some(run) = active.filter(|run| run.request == id) {
                        require(
                            run.accepted()
                                && connected == run.external.is_some()
                                && run.cancelled
                                && run.outcome.is_none(),
                        )?;
                        active = None;
                    }
                    Execution::Cancel(id)
                }
                Change::Accepted(id) => {
                    require(active.is_none() && id.0.revision < v.revision)?;
                    accepted = Some(id);
                    Execution::Accept(id)
                }
                Change::Completed => {
                    require(trail.task.required_evidence.is_none())?;
                    continue;
                }
                _ => continue,
            };
            require(hash == Some(command.fingerprint()))?;
        }
        require(requests.next().is_none() && runs.next().is_none())?;
        if let Some(run) = active {
            require(
                !matches!(
                    trail.task.status,
                    TaskStatus::Completed | TaskStatus::Cancelled
                ) && !run.cancelled
                    && run.outcome.is_none()
                    && run.external.is_some() == connected,
            )?;
        }
        for r in &self.requests {
            require(r.cancelled == cancelled.contains(&r.id.0.revision))?;
            let mut seen = HashSet::new();
            let mut changed = false;
            for item in &r.materials {
                require(
                    seen.insert((item.source(), item.key()))
                        && !item.source().trim().is_empty()
                        && !item.key().trim().is_empty(),
                )?;
                let material = Some(Execution::MaterialChanged(item.clone()).fingerprint());
                let detach = Some(item.fingerprint());
                changed |= [invalidated.get(&material), detached.get(&detach)]
                    .into_iter()
                    .flatten()
                    .any(|n| *n > r.id.0.revision);
            }
            require(changed == r.material_changed)?;
        }
        if let Some(id) = accepted {
            let run = self.run(id).map_err(|_| Error::InvalidStore)?;
            let Some(Outcome::Succeeded { evidence, .. }) = &run.outcome else {
                return Err(Error::InvalidStore);
            };
            require(
                known[&run.request.0.revision].current(trail.task)
                    && (trail.task.required_evidence.is_none()
                        || trail.task.required_evidence == *evidence),
            )?;
        }
        Ok(())
    }
}
