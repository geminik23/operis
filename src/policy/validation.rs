use super::*;
use crate::sqlite::validation::{Trail, require};
use std::collections::{HashMap, HashSet};

// A past use must have a grant at that revision, not a live grant at reopen time.
struct Grants<'a> {
    issued: HashMap<u64, &'a Issued>,
    spent: HashSet<u64>,
    revoked: HashSet<u64>,
}
impl<'a> Grants<'a> {
    fn check(
        &mut self,
        id: GrantId,
        caller: Caller,
        by: TaskVersion,
        consume: bool,
    ) -> Result<&'a Issued, Error> {
        let n = id.0.revision;
        let g = *self.issued.get(&n).ok_or(Error::InvalidStore)?;
        require(g.id == id && n < by.revision && g.caller == caller && !self.revoked.contains(&n))?;
        if g.usage == Usage::Once {
            require(!self.spent.contains(&n))?;
            if consume {
                require(g.used_by == Some(by))?;
                self.spent.insert(n);
            }
        }
        Ok(g)
    }
}

impl Ledger {
    pub(crate) fn validate(
        &self,
        trail: &Trail<'_>,
        targets: &mut Vec<TaskVersion>,
        #[cfg(feature = "schedule")] book: &crate::schedule::ScheduleBook,
        #[cfg(feature = "schedule")] scheduled: bool,
    ) -> Result<(), Error> {
        #[cfg(feature = "schedule")]
        use crate::schedule::Action;
        use Change::*;
        use PolicyLinks::*;
        let creator = Caller {
            actor: trail.task.created_by,
            agent: None,
        };
        let mut grants = Grants {
            issued: HashMap::new(),
            spent: HashSet::new(),
            revoked: HashSet::new(),
        };
        #[cfg(feature = "schedule")]
        let occurrences: HashMap<_, _> = book
            .occurrences()
            .iter()
            .map(|o| (o.id.0.revision, o))
            .collect();
        let mut effects: HashMap<
            u64,
            (
                &super::Approved,
                Option<TaskVersion>,
                EffectState,
                TaskVersion,
            ),
        > = HashMap::new();
        // Only the approval carried by the immediately preceding revision can advance.
        let mut ready = None;
        let mut attempts = HashMap::new();
        let mut issued = self.grants.iter();
        let mut approved = self.effects.iter();
        let mut pending = None;
        for f in &trail.facts {
            let v = trail.version(f.event.revision);
            let caller = f.intent.caller;
            let hash = f.intent.text_hash;
            let change = f.event.change;
            let prior = ready.take();
            #[cfg(feature = "schedule")]
            if let Some(id) = prior
                && let Some(changed) = crate::schedule::changed_schedule(change, v)
            {
                let (e, _, _, at) = effects.get_mut(&id).ok_or(Error::InvalidStore)?;
                if let Some(o) = grants
                    .issued
                    .get(&e.grant.0.revision)
                    .and_then(|g| g.occurrence)
                    && occurrences
                        .get(&o.0.revision)
                        .is_some_and(|original| original.schedule != changed)
                {
                    *at = v;
                    ready = Some(id);
                }
            }
            let mut h = Fingerprint::new();
            match (change, &f.intent.policy) {
                (PermissionGranted, None) => {
                    let g = issued.next().ok_or(Error::InvalidStore)?;
                    require(caller == creator && g.id.0 == v && trail.caller(g.caller))?;
                    h.grant(
                        g.caller,
                        g.permission,
                        #[cfg(feature = "schedule")]
                        g.occurrence,
                        g.usage,
                        g.expires,
                    );
                    #[cfg(feature = "schedule")]
                    if let Some(id) = g.occurrence {
                        let o = occurrences.get(&id.0.revision).ok_or(Error::InvalidStore)?;
                        require(
                            o.id == id
                                && id.0.revision < v.revision
                                && matches!(o.rule.action, Action::Review)
                                && g.usage == Usage::Once
                                && g.schedule_basis.is_none(),
                        )?;
                    }
                    #[cfg(feature = "schedule")]
                    if let Some(basis) = g.schedule_basis {
                        require(scheduled && g.caller == creator)?;
                        let input = if basis.assignment.is_some() {
                            crate::Input::Assignee
                        } else {
                            crate::Input::Goal
                        };
                        trail.check_basis(v, basis, input)?;
                    }
                    require(g.expires.is_none_or(|t| t > f.event.at))?;
                    grants.issued.insert(v.revision, g);
                }
                (PermissionRevoked, Some(Revoke(g))) => {
                    require(
                        caller == creator
                            && grants.issued.get(&g.0.revision).is_some_and(|x| x.id == *g)
                            && grants.revoked.insert(g.0.revision),
                    )?;
                    h.version(g.0);
                }
                (Disclosure, Some(Disclose(id))) => {
                    let g = grants.check(*id, caller, v, true)?;
                    h.version(id.0);
                    h.add(g.permission);
                }
                (DelegatedChange | Approved | Proposed, Some(Edits { steps, effect })) => {
                    let delegated = change == DelegatedChange;
                    require(!steps.is_empty() || effect.is_some())?;
                    if delegated {
                        require(steps.len() == 1 && effect.is_none())?;
                    }
                    let proposer = if change == Approved {
                        let p: &crate::sqlite::validation::Fact =
                            pending.take().ok_or(Error::InvalidStore)?;
                        require(
                            caller == creator
                                && p.event.revision + 1 == v.revision
                                && p.intent.policy == f.intent.policy
                                && p.intent.text_hash == hash,
                        )?;
                        p.intent.caller
                    } else {
                        caller
                    };
                    let mut proposal = Fingerprint::new();
                    let mut links = Vec::new();
                    for step in steps {
                        let id = step.grant;
                        let g = grants.check(id, proposer, v, change != Proposed)?;
                        let edit = match (step.change, step.target) {
                            (Linked(k), Some(t)) => {
                                targets.push(t);
                                links.push(t);
                                Some(Edit::Link(t, k))
                            }
                            (Assigned(a), None) => Some(Edit::Assign(a)),
                            (Started, None) => Some(Edit::Start),
                            (ReviewRequested, None) => Some(Edit::RequestReview),
                            (ReferenceAttached | GoalUpdated, None) => None,
                            _ => return Err(Error::InvalidStore),
                        };
                        require(edit.is_none_or(|e| e.digest() == g.permission))?;
                        if !delegated {
                            proposal.add("step");
                        }
                        proposal.version(id.0);
                        proposal.add(g.permission);
                    }
                    if let Some((id, identity)) = effect {
                        let g = grants.check(*id, proposer, v, change == Approved)?;
                        proposal.add("external");
                        proposal.version(id.0);
                        proposal.add(g.permission);
                        if change == Approved {
                            let e = approved.next().ok_or(Error::InvalidStore)?;
                            require(
                                e.approval == v
                                    && e.grant == *id
                                    && e.identity == *identity
                                    && e.reviewed == g.permission
                                    && e.caller == proposer
                                    && e.targets == links
                                    && e.ready_at.revision >= v.revision,
                            )?;
                            trail.fact(e.ready_at)?;
                            effects.insert(v.revision, (e, None, EffectState::Ready, v));
                            ready = Some(v.revision);
                        }
                    }
                    if delegated {
                        h = proposal;
                    } else {
                        let digest = proposal.finish();
                        h.add(digest);
                        if change == Proposed {
                            pending = Some(f);
                            if let Some(p) = &self.pending
                                && p.version == v
                            {
                                require(
                                    p.caller == caller
                                        && p.digest == digest
                                        && p.targets == links
                                        && p.grants.iter().copied().eq(steps
                                            .iter()
                                            .map(|s| s.grant)
                                            .chain(effect.map(|(g, _)| g))),
                                )?;
                            }
                        }
                    }
                }
                (EffectReserved, Some(Begin(approval))) => {
                    require(prior == Some(approval.revision))?;
                    let (e, last, state, _) = effects
                        .get_mut(&approval.revision)
                        .ok_or(Error::InvalidStore)?;
                    require(
                        e.approval == *approval
                            && caller.agent.is_none()
                            && caller.actor == e.caller.actor
                            && matches!(state, EffectState::Ready | EffectState::NotStarted)
                            && !grants.revoked.contains(&e.grant.0.revision),
                    )?;
                    h.version(*approval);
                    h.add(e.reviewed);
                    *state = EffectState::Unknown;
                    *last = Some(v);
                    attempts.insert(v.revision, approval.revision);
                }
                (EffectConfirmed | EffectNotStarted, Some(Resolve(attempt))) => {
                    let approval = attempts
                        .remove(&attempt.revision)
                        .ok_or(Error::InvalidStore)?;
                    let (e, last, state, at) =
                        effects.get_mut(&approval).ok_or(Error::InvalidStore)?;
                    if change == EffectNotStarted && v.revision == attempt.revision + 1 {
                        *at = v;
                        ready = Some(approval);
                    }
                    require(
                        *last == Some(*attempt)
                            && caller.agent.is_none()
                            && (caller == creator || caller.actor == e.caller.actor),
                    )?;
                    *state = if change == EffectConfirmed {
                        EffectState::Confirmed
                    } else {
                        EffectState::NotStarted
                    };
                    h.version(*attempt);
                }
                #[cfg(feature = "schedule")]
                (Occurred(_), None) => {
                    let o = occurrences.get(&v.revision).ok_or(Error::InvalidStore)?;
                    if let Action::Request { grant, request } = &o.rule.action {
                        let g = grants.check(*grant, caller, v, true)?;
                        require(
                            g.permission == request.digest()
                                && grant.0.revision < o.definition.revision,
                        )?;
                        trail.check_basis(
                            v,
                            g.schedule_basis.ok_or(Error::InvalidStore)?,
                            request.input,
                        )?;
                    }
                    continue;
                }
                (
                    DelegatedChange | Approved | Proposed | Disclosure | PermissionRevoked
                    | EffectReserved | EffectConfirmed | EffectNotStarted,
                    _,
                )
                | (_, Some(_)) => return Err(Error::InvalidStore),
                _ => continue,
            }
            require(hash == Some(h.finish()))?;
        }
        require(
            issued.next().is_none()
                && approved.next().is_none()
                && pending.map(|p| trail.version(p.event.revision))
                    == self.pending.as_ref().map(|p| p.version),
        )?;
        for (n, g) in &grants.issued {
            require(
                g.revoked == grants.revoked.contains(n)
                    && g.used_by.is_some() == grants.spent.contains(n),
            )?;
        }
        for (e, last, state, at) in effects.values() {
            require(
                e.ready_at == *at
                    && e.attempt == *last
                    && e.state == *state
                    && !(trail.task.status == TaskStatus::Completed
                        && e.state == EffectState::Unknown),
            )?;
        }
        #[cfg(feature = "schedule")]
        for entry in book.entries() {
            if let Action::Request { grant, request } = &entry.rule.action {
                let g = grants
                    .issued
                    .get(&grant.0.revision)
                    .ok_or(Error::InvalidStore)?;
                trail.check_basis(
                    entry.definition,
                    g.schedule_basis.ok_or(Error::InvalidStore)?,
                    request.input,
                )?;
                require(
                    g.id == *grant
                        && trail.actors.contains(&request.executor)
                        && grant.0.revision < entry.definition.revision
                        && g.permission == request.digest(),
                )?;
            }
        }
        Ok(())
    }
}
