//! Permissions and reviewed actions. The trusted host owns authentication, prompts and I/O.
use crate::{
    Access, ActorId, Change, Command, Error, ExternalRef, Outcome, Output, Relation, RelationKind,
    RunId, Task, TaskStatus, TaskVersion,
    store::{Caller, Storage},
};
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "sqlite")]
mod validation;

type Digest = [u8; 32];

/// Identity of the revision that issued a grant. Knowing it does not confer authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct GrantId(pub TaskVersion);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum Usage {
    Once,
    Persistent,
}

/// An exact target and payload. Contract must describe the effective behavior, not just a version label.
/// Do not put credentials in these fields. Only fingerprints are persisted.
#[derive(Clone)]
pub struct Effect {
    pub operation: String,
    pub contract: String,
    pub target: String,
    pub content: Vec<u8>,
}

/// A restricted, non-recursive set of changes on the source task.
#[derive(Clone)]
pub enum Edit {
    Goal(String),
    Start,
    RequestReview,
    Assign(Option<ActorId>),
    Attach(ExternalRef),
    /// The related task must still be visible and at this revision.
    Link(TaskVersion, RelationKind),
}

#[derive(Clone)]
pub enum Permission {
    Change(Edit),
    Disclose {
        run: RunId,
        destination: String,
    },
    Effect(Effect),
    /// Allow the named read-only request. Claim rechecks this exact grant.
    #[cfg(feature = "schedule")]
    Schedule(crate::schedule::ScheduledRequest),
    /// Authorize review for one specific occurrence, never the whole series.
    #[cfg(feature = "schedule")]
    Occurrence(crate::schedule::OccurrenceId, Effect),
}

/// Issued by the direct task creator for one exact principal/intermediary combination.
#[derive(Clone)]
pub struct Grant {
    pub principal: ActorId,
    pub agent: Option<ActorId>,
    pub permission: Permission,
    pub usage: Usage,
    pub expires_at: Option<SystemTime>,
}

#[derive(Clone)]
pub struct Step {
    pub grant: GrantId,
    pub edit: Edit,
}

/// Ordered local edits and at most one external action. Keep the reviewed input in the host.
#[derive(Clone, Default)]
pub struct Proposal {
    pub steps: Vec<Step>,
    pub effect: Option<(GrantId, Effect)>,
}

#[derive(Clone)]
pub struct Disclosure {
    pub grant: GrantId,
    pub run: RunId,
    pub destination: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resolution {
    /// Positive evidence that the action took place.
    Confirmed,
    /// Positive evidence that the action did not start. A timeout is not sufficient.
    NotStarted,
}

/// Operations never perform I/O. Only a newly committed Begin allows the host to dispatch.
#[derive(Clone)]
pub enum Policy {
    Grant(Grant),
    Revoke(GrantId),
    Change(Step),
    /// Use the session's disclose method to retrieve the permitted output.
    Disclose(Disclosure),
    Propose(Proposal),
    /// Direct creator confirmation against the exact revision returned by Propose.
    Approve(Proposal),
    /// Reserve before sending. Only a fresh success authorizes the host to send once.
    /// Reusing the command key returns [`Error::ReconciliationRequired`], not another reservation.
    Begin {
        approval: TaskVersion,
        effect: Effect,
    },
    /// Record a verified provider result even after cancellation. Never guess from a timeout.
    Resolve {
        attempt: TaskVersion,
        result: Resolution,
    },
}

// Frame fields independently so adjacent values cannot alias. No Debug or serialized command text is hashed.
pub(crate) struct Fingerprint(blake3::Hasher);
impl Fingerprint {
    pub(crate) fn new() -> Self {
        Self(blake3::Hasher::new())
    }
    pub(crate) fn add(&mut self, bytes: impl AsRef<[u8]>) {
        let bytes = bytes.as_ref();
        self.0
            .update(&(bytes.len() as u64).to_le_bytes())
            .update(bytes);
    }
    pub(crate) fn version(&mut self, v: TaskVersion) {
        self.add(v.id.to_string());
        self.add(v.revision.to_le_bytes());
    }
    fn grant(
        &mut self,
        caller: Caller,
        permission: Digest,
        #[cfg(feature = "schedule")] occurrence: Option<crate::schedule::OccurrenceId>,
        usage: Usage,
        expires: Option<SystemTime>,
    ) {
        self.add(caller.actor.to_string());
        self.add(caller.agent.map(|id| id.to_string()).unwrap_or_default());
        self.add(permission);
        #[cfg(feature = "schedule")]
        if let Some(id) = occurrence {
            self.version(id.0);
        }
        self.add([u8::from(usage == Usage::Once)]);
        if let Some(expiry) = expires {
            self.add(
                expiry
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
                    .to_le_bytes(),
            );
        }
    }
    pub(crate) fn finish(self) -> Digest {
        self.0.finalize().into()
    }
}

impl Effect {
    // Neither a new task/occurrence nor a new contract label proves that an earlier send failed.
    fn identity(&self) -> Digest {
        let mut h = Fingerprint::new();
        h.add(&self.operation);
        h.add(&self.target);
        h.add(&self.content);
        h.finish()
    }
    fn reviewed(&self) -> Digest {
        let mut h = Fingerprint::new();
        h.add("effect");
        h.add(self.identity());
        h.add(&self.contract);
        h.finish()
    }
}

impl Edit {
    fn command(&self, v: TaskVersion) -> Command<'_> {
        match self {
            Self::Goal(goal) => Command::UpdateGoal(v, goal),
            Self::Start => Command::Start(v),
            Self::RequestReview => Command::RequestReview(v),
            Self::Assign(actor) => Command::Assign(v, *actor),
            Self::Attach(r) => Command::Attach(v, r),
            Self::Link(target, kind) => Command::Link(v, Relation::new(*kind, target.id)),
        }
    }
    fn digest(&self) -> Digest {
        let mut h = Fingerprint::new();
        h.add("change");
        match self {
            Self::Goal(goal) => {
                h.add("goal");
                h.add(goal);
            }
            Self::Start => h.add("start"),
            Self::RequestReview => h.add("review"),
            Self::Assign(actor) => {
                h.add("assign");
                if let Some(actor) = actor {
                    h.add(actor.to_string());
                }
            }
            Self::Attach(r) => {
                h.add("attach");
                h.add(r.source());
                h.add(r.key());
            }
            Self::Link(target, kind) => {
                h.add(match kind {
                    RelationKind::RequiredChild => "required",
                    RelationKind::OptionalChild => "optional",
                    RelationKind::Prerequisite => "prerequisite",
                });
                h.version(*target);
            }
        }
        h.finish()
    }
}

fn disclosure_digest(run: RunId, destination: &str) -> Digest {
    let mut h = Fingerprint::new();
    h.add("disclose");
    h.version(run.0);
    h.add(destination);
    h.finish()
}
impl Permission {
    fn digest(&self) -> Digest {
        match self {
            Self::Change(edit) => edit.digest(),
            Self::Effect(effect) => effect.reviewed(),
            #[cfg(feature = "schedule")]
            Self::Schedule(request) => request.digest(),
            #[cfg(feature = "schedule")]
            Self::Occurrence(_, effect) => effect.reviewed(),
            Self::Disclose { run, destination } => disclosure_digest(*run, destination),
        }
    }
}
impl Proposal {
    fn digest(&self) -> Digest {
        let mut h = Fingerprint::new();
        for step in &self.steps {
            h.add("step");
            h.version(step.grant.0);
            h.add(step.edit.digest());
        }
        if let Some((grant, effect)) = &self.effect {
            h.add("external");
            h.version(grant.0);
            h.add(effect.reviewed());
        }
        h.finish()
    }
}
// Keep the grant and attempt links that cannot be recovered from an opaque input digest.
#[cfg(feature = "sqlite")]
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct StepLink {
    pub grant: GrantId,
    pub change: Change,
    pub target: Option<TaskVersion>,
    pub input: Option<Digest>,
}

#[cfg(feature = "sqlite")]
#[derive(Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum PolicyLinks {
    Revoke(GrantId),
    Disclose(GrantId),
    Edits {
        steps: Vec<StepLink>,
        effect: Option<(GrantId, Digest)>,
    },
    Begin(TaskVersion),
    Resolve(TaskVersion),
}

impl Policy {
    #[cfg(feature = "sqlite")]
    pub(crate) fn links(&self) -> Option<PolicyLinks> {
        let (steps, effect) = match self {
            Self::Grant(_) => return None,
            Self::Revoke(g) => return Some(PolicyLinks::Revoke(*g)),
            Self::Disclose(d) => return Some(PolicyLinks::Disclose(d.grant)),
            Self::Begin { approval, .. } => return Some(PolicyLinks::Begin(*approval)),
            Self::Resolve { attempt, .. } => return Some(PolicyLinks::Resolve(*attempt)),
            Self::Change(step) => (std::slice::from_ref(step), None),
            Self::Propose(p) | Self::Approve(p) => (
                p.steps.as_slice(),
                p.effect.as_ref().map(|(g, e)| (*g, e.identity())),
            ),
        };
        Some(PolicyLinks::Edits {
            steps: steps
                .iter()
                .map(|s| StepLink {
                    grant: s.grant,
                    change: s.edit.command(s.grant.0).change(),
                    target: match s.edit {
                        Edit::Link(v, _) => Some(v),
                        _ => None,
                    },
                    input: match &s.edit {
                        Edit::Attach(r) => Some(r.fingerprint()),
                        Edit::Goal(text) => Some(blake3::hash(text.trim().as_bytes()).into()),
                        _ => None,
                    },
                })
                .collect(),
            effect,
        })
    }

    pub(crate) fn change(&self) -> Change {
        match self {
            Self::Grant(_) => Change::PermissionGranted,
            Self::Revoke(_) => Change::PermissionRevoked,
            Self::Change(_) => Change::DelegatedChange,
            Self::Disclose(_) => Change::Disclosure,
            Self::Propose(_) => Change::Proposed,
            Self::Approve(_) => Change::Approved,
            Self::Begin { .. } => Change::EffectReserved,
            Self::Resolve {
                result: Resolution::Confirmed,
                ..
            } => Change::EffectConfirmed,
            Self::Resolve {
                result: Resolution::NotStarted,
                ..
            } => Change::EffectNotStarted,
        }
    }
    pub(crate) fn fingerprint(&self) -> Digest {
        let mut h = Fingerprint::new();
        match self {
            Self::Grant(g) => {
                h.grant(
                    Caller {
                        actor: g.principal,
                        agent: g.agent,
                    },
                    g.permission.digest(),
                    #[cfg(feature = "schedule")]
                    match &g.permission {
                        Permission::Occurrence(id, _) => Some(*id),
                        _ => None,
                    },
                    g.usage,
                    g.expires_at,
                );
            }
            Self::Revoke(id) => h.version(id.0),
            Self::Change(step) => {
                h.version(step.grant.0);
                h.add(step.edit.digest());
            }
            Self::Disclose(d) => {
                h.version(d.grant.0);
                h.add(disclosure_digest(d.run, &d.destination));
            }
            Self::Propose(p) | Self::Approve(p) => h.add(p.digest()),
            Self::Begin { approval, effect } => {
                h.version(*approval);
                h.add(effect.reviewed());
            }
            Self::Resolve { attempt, .. } => h.version(*attempt),
        }
        h.finish()
    }
    pub(crate) fn targets(&self) -> impl Iterator<Item = TaskVersion> + '_ {
        let steps = match self {
            Self::Change(step) => std::slice::from_ref(step),
            Self::Propose(p) | Self::Approve(p) => p.steps.as_slice(),
            _ => &[],
        };
        steps.iter().filter_map(|step| match step.edit {
            Edit::Link(v, _) => Some(v),
            _ => None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewState {
    Pending,
    NeedsReview,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum EffectState {
    Ready,
    /// An identical action is outstanding elsewhere. No other task ID is disclosed.
    ReconciliationRequired,
    /// A committed reservation whose external result still needs verification.
    Unknown,
    NotStarted,
    Confirmed,
    NeedsReview,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectView {
    #[cfg(feature = "schedule")]
    pub occurrence: Option<crate::schedule::OccurrenceId>,
    pub approval: TaskVersion,
    pub attempt: Option<TaskVersion>,
    pub state: EffectState,
}
/// A scoped summary, without effect arguments, fingerprints or grant contents.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Review {
    /// An unresolved effect on this task blocks completion, even if its details are private.
    pub reconciliation_required: bool,
    pub proposal: Option<ReviewState>,
    pub effects: Vec<EffectView>,
}

#[derive(Clone)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
struct Issued {
    #[cfg(feature = "schedule")]
    #[cfg_attr(feature = "sqlite", serde(default))]
    schedule_basis: Option<crate::Basis>,
    #[cfg(feature = "schedule")]
    #[cfg_attr(feature = "sqlite", serde(default))]
    occurrence: Option<crate::schedule::OccurrenceId>,
    id: GrantId,
    caller: Caller,
    permission: Digest,
    usage: Usage,
    expires: Option<SystemTime>,
    revoked: bool,
    used_by: Option<TaskVersion>,
}
impl Issued {
    fn live(&self, now: SystemTime) -> bool {
        !self.revoked && self.expires.is_none_or(|t| now < t)
    }
}
#[derive(Clone)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
struct Pending {
    version: TaskVersion,
    caller: Caller,
    digest: Digest,
    grants: Vec<GrantId>,
    targets: Vec<TaskVersion>,
}
#[derive(Clone)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
struct Approved {
    approval: TaskVersion,
    attempt: Option<TaskVersion>,
    state: EffectState,
    ready_at: TaskVersion,
    caller: Caller,
    grant: GrantId,
    identity: Digest,
    reviewed: Digest,
    targets: Vec<TaskVersion>,
}
#[derive(Default, Clone)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub(crate) struct Ledger {
    grants: Vec<Issued>,
    pending: Option<Pending>,
    effects: Vec<Approved>,
}

fn targets_current(
    store: &impl Storage,
    targets: &[TaskVersion],
    proposer: Caller,
    owner: ActorId,
) -> Result<bool, Error> {
    for target in targets {
        if store.permission(proposer, target.id).is_err()
            || store.access(target.id, owner)?.is_none()
            || store.task(target.id)?.version != *target
        {
            return Ok(false);
        }
    }
    Ok(true)
}

impl Ledger {
    pub(crate) fn unknown(&self) -> impl Iterator<Item = Digest> + '_ {
        self.effects
            .iter()
            .filter(|e| e.state == EffectState::Unknown)
            .map(|e| e.identity)
    }
    #[cfg(feature = "schedule")]
    fn occurrence(&self, grant: GrantId) -> Option<crate::schedule::OccurrenceId> {
        self.grants
            .iter()
            .find(|g| g.id == grant)
            .and_then(|g| g.occurrence)
    }

    // A bookkeeping change on another timer does not alter the reviewed occurrence or payload.
    // Never advance a stale approval, or change the approval identity used to consume the grant.
    #[cfg(feature = "schedule")]
    pub(crate) fn advance_independent(
        &mut self,
        book: &crate::schedule::ScheduleBook,
        action: &crate::schedule::Schedule,
        previous: TaskVersion,
        next: TaskVersion,
    ) -> Result<bool, Error> {
        let changed = crate::schedule::changed_schedule(action.change(), next)
            .ok_or(Error::InvalidSchedule)?;
        let mut updated = false;
        for effect in &mut self.effects {
            if effect.ready_at != previous
                || !matches!(effect.state, EffectState::Ready | EffectState::NotStarted)
            {
                continue;
            }
            if let Some(id) = self
                .grants
                .iter()
                .find(|g| g.id == effect.grant)
                .and_then(|g| g.occurrence)
                && book.occurrence(id)?.schedule != changed
            {
                effect.ready_at = next;
                updated = true;
            }
        }
        Ok(updated)
    }

    #[cfg(feature = "schedule")]
    pub(crate) fn check_schedule_grant(
        &self,
        id: GrantId,
        caller: Caller,
        request: &crate::schedule::ScheduledRequest,
        task: &Task,
        now: SystemTime,
        by: Option<TaskVersion>,
    ) -> Result<(), Error> {
        let grant = self
            .grants
            .iter()
            .find(|g| g.id == id)
            .ok_or(Error::PermissionDenied)?;
        if !self.allowed(id, now, by)
            || grant.caller != caller
            || grant.permission != request.digest()
        {
            return Err(Error::PermissionDenied);
        }
        task.version_for(grant.schedule_basis.ok_or(Error::PermissionDenied)?)?;
        Ok(())
    }

    pub(crate) fn use_grant(
        &mut self,
        id: GrantId,
        caller: Caller,
        scope: Digest,
        now: SystemTime,
        by: TaskVersion,
    ) -> Result<(), Error> {
        let g = self
            .grants
            .iter_mut()
            .find(|g| g.id == id)
            .ok_or(Error::PermissionDenied)?;
        if !g.live(now) || g.caller != caller || g.permission != scope || g.used_by.is_some() {
            return Err(Error::PermissionDenied);
        }
        if g.usage == Usage::Once {
            g.used_by = Some(by);
        }
        Ok(())
    }
    fn allowed(&self, id: GrantId, now: SystemTime, by: Option<TaskVersion>) -> bool {
        self.grants
            .iter()
            .any(|g| g.id == id && g.live(now) && (g.usage == Usage::Persistent || g.used_by == by))
    }
    pub(crate) fn view(
        &self,
        store: &impl Storage,
        task: &Task,
        caller: Caller,
    ) -> Result<Review, Error> {
        let now = SystemTime::now();
        let owner = caller.agent.is_none() && caller.actor == task.created_by;
        let mut proposal = None;
        if let Some(p) = &self.pending
            && (owner || p.caller == caller)
        {
            let valid = p.version == task.version
                && p.grants.iter().all(|g| self.allowed(*g, now, None))
                && store.permission(p.caller, task.version.id).ok() == Some(Access::Edit)
                && store.access(task.version.id, task.created_by)? == Some(Access::Edit)
                && targets_current(store, &p.targets, p.caller, task.created_by)?;
            proposal = Some(if valid {
                ReviewState::Pending
            } else {
                ReviewState::NeedsReview
            });
        }
        let mut effects = Vec::new();
        for e in &self.effects {
            if !owner
                && caller != e.caller
                && !(caller.agent.is_none() && caller.actor == e.caller.actor)
            {
                continue;
            }
            let mut state = e.state;
            if matches!(state, EffectState::Ready | EffectState::NotStarted)
                && (task.version != e.ready_at
                    || !self.allowed(e.grant, now, Some(e.approval))
                    || store.permission(e.caller, task.version.id).ok() != Some(Access::Edit)
                    || store.access(task.version.id, task.created_by)? != Some(Access::Edit)
                    || !targets_current(store, &e.targets, e.caller, task.created_by)?)
            {
                state = EffectState::NeedsReview;
            }
            if matches!(state, EffectState::Ready | EffectState::NotStarted)
                && store.uncertain(e.identity)?
            {
                state = EffectState::ReconciliationRequired;
            }
            effects.push(EffectView {
                #[cfg(feature = "schedule")]
                occurrence: self.occurrence(e.grant),
                approval: e.approval,
                attempt: e.attempt,
                state,
            });
        }
        Ok(Review {
            reconciliation_required: self.unknown().next().is_some(),
            proposal,
            effects,
        })
    }
}

/// Staged changes are discarded on any error, including failure of a later proposal step.
pub(crate) struct ReviewContext<'a, S> {
    pub store: &'a S,
    pub caller: Caller,
    pub task: &'a mut Task,
    pub links: &'a mut Vec<Relation>,
    pub ledger: &'a mut Ledger,
    pub now: SystemTime,
}
impl<S: Storage> ReviewContext<'_, S> {
    fn owner(&self) -> Result<(), Error> {
        if self.caller.agent.is_some() || self.task.created_by != self.caller.actor {
            return Err(Error::PermissionDenied);
        }
        Ok(())
    }
    fn next(&self) -> TaskVersion {
        TaskVersion {
            id: self.task.version.id,
            revision: self.task.version.revision + 1,
        }
    }
    fn step(&mut self, caller: Caller, step: &Step) -> Result<(), Error> {
        self.ledger.use_grant(
            step.grant,
            caller,
            step.edit.digest(),
            self.now,
            self.next(),
        )?;
        let command = step.edit.command(self.task.version);
        if let Edit::Link(target, _) = step.edit {
            self.store.permission(caller, target.id)?;
            self.store.permission(self.caller, target.id)?;
            if self.store.task(target.id)?.version != target {
                return Err(Error::ReviewRequired);
            }
        }
        self.store
            .validate_edit(self.task.version.id, self.links, command)?;
        self.task.stage(command)
    }
    pub fn preview(&mut self, caller: Caller, p: &Proposal) -> Result<(), Error> {
        if p.steps.is_empty() && p.effect.is_none() {
            return Err(Error::ReviewRequired);
        }
        if self.store.permission(caller, self.task.version.id)? != Access::Edit {
            return Err(Error::ReadOnly);
        }
        for step in &p.steps {
            self.step(caller, step)?;
        }
        if let Some((grant, e)) = &p.effect {
            if [&e.operation, &e.contract, &e.target]
                .iter()
                .any(|s| s.trim().is_empty())
            {
                return Err(Error::ReviewRequired);
            }
            #[cfg(feature = "schedule")]
            if let Some(id) = self.ledger.occurrence(*grant) {
                self.store
                    .schedule_book(self.task.version.id)?
                    .check_current(id)?;
                if self.ledger.effects.iter().any(|a| {
                    self.ledger.occurrence(a.grant) == Some(id)
                        && matches!(a.state, EffectState::Confirmed | EffectState::Unknown)
                }) {
                    return Err(Error::ReviewRequired);
                }
            }
            self.ledger
                .use_grant(*grant, caller, e.reviewed(), self.now, self.next())?;
            if self.store.uncertain(e.identity())? {
                return Err(Error::ReconciliationRequired);
            }
        }
        Ok(())
    }
    pub fn apply(&mut self, action: &Policy) -> Result<Option<Output>, Error> {
        let version = self.task.version;
        let next = self.next();
        let caller = self.caller;
        match action {
            Policy::Grant(g) => {
                self.owner()?;
                let subject = Caller {
                    actor: g.principal,
                    agent: g.agent,
                };
                self.store.permission(subject, version.id)?;
                if g.expires_at.is_some_and(|t| t <= self.now) {
                    return Err(Error::PermissionDenied);
                }
                if let Permission::Disclose { run, destination } = &g.permission {
                    // Never authorize an output that does not exist at the time of consent.
                    if run.0.id != version.id || destination.trim().is_empty() {
                        return Err(Error::PermissionDenied);
                    }
                    output(self.store, version, *run)?;
                }
                #[cfg(feature = "schedule")]
                let occurrence = if let Permission::Occurrence(id, _) = &g.permission {
                    let book = self.store.schedule_book(version.id)?;
                    book.check_current(*id)?;
                    if g.usage != Usage::Once
                        || !matches!(
                            book.occurrence(*id)?.rule.action,
                            crate::schedule::Action::Review
                        )
                    {
                        return Err(Error::PermissionDenied);
                    }
                    Some(*id)
                } else {
                    None
                };
                #[cfg(feature = "schedule")]
                let schedule_basis = if let Permission::Schedule(spec) = &g.permission {
                    if subject != caller {
                        return Err(Error::PermissionDenied);
                    }
                    Some(crate::Request::validate(
                        self.task,
                        &spec.operation,
                        spec.input,
                        &spec.materials,
                    )?)
                } else {
                    None
                };
                self.ledger.grants.push(Issued {
                    #[cfg(feature = "schedule")]
                    schedule_basis,
                    #[cfg(feature = "schedule")]
                    occurrence,
                    id: GrantId(next),
                    caller: subject,
                    permission: g.permission.digest(),
                    usage: g.usage,
                    expires: g.expires_at,
                    revoked: false,
                    used_by: None,
                });
            }
            Policy::Revoke(id) => {
                self.owner()?;
                let g = self
                    .ledger
                    .grants
                    .iter_mut()
                    .find(|g| g.id == *id && !g.revoked)
                    .ok_or(Error::PermissionDenied)?;
                g.revoked = true;
            }
            Policy::Change(step) => self.step(caller, step)?,
            Policy::Disclose(d) => {
                self.ledger.use_grant(
                    d.grant,
                    caller,
                    disclosure_digest(d.run, &d.destination),
                    self.now,
                    next,
                )?;
                return output(self.store, version, d.run).map(Some);
            }
            Policy::Propose(p) => {
                let mut task = self.task.clone();
                let mut links = self.links.clone();
                let mut ledger = self.ledger.clone();
                ReviewContext {
                    store: self.store,
                    caller,
                    task: &mut task,
                    links: &mut links,
                    ledger: &mut ledger,
                    now: self.now,
                }
                .preview(caller, p)?;
                self.ledger.pending = Some(Pending {
                    version: next,
                    caller,
                    digest: p.digest(),
                    grants: p
                        .steps
                        .iter()
                        .map(|s| s.grant)
                        .chain(p.effect.iter().map(|(g, _)| *g))
                        .collect(),
                    targets: action.targets().collect(),
                });
            }
            Policy::Approve(p) => {
                self.owner()?;
                let pending = self.ledger.pending.take().ok_or(Error::ReviewRequired)?;
                if pending.version != version || pending.digest != p.digest() {
                    return Err(Error::ReviewRequired);
                }
                self.preview(pending.caller, p)?;
                if let Some((grant, e)) = &p.effect {
                    self.ledger.effects.push(Approved {
                        approval: next,
                        attempt: None,
                        state: EffectState::Ready,
                        ready_at: next,
                        caller: pending.caller,
                        grant: *grant,
                        identity: e.identity(),
                        reviewed: e.reviewed(),
                        targets: pending.targets,
                    });
                }
            }
            Policy::Begin { approval, effect } => {
                let e = self
                    .ledger
                    .effects
                    .iter()
                    .find(|e| e.approval == *approval)
                    .ok_or(Error::ReviewRequired)?;
                if caller.agent.is_some()
                    || caller.actor != e.caller.actor
                    || self.store.permission(e.caller, version.id)? != Access::Edit
                    || self.store.access(version.id, self.task.created_by)? != Some(Access::Edit)
                    || !self.ledger.allowed(e.grant, self.now, Some(*approval))
                {
                    return Err(Error::PermissionDenied);
                }
                if e.identity != effect.identity()
                    || e.reviewed != effect.reviewed()
                    || e.ready_at != version
                    || !targets_current(self.store, &e.targets, e.caller, self.task.created_by)?
                    || !matches!(e.state, EffectState::Ready | EffectState::NotStarted)
                {
                    return Err(Error::ReviewRequired);
                }
                #[cfg(feature = "schedule")]
                if let Some(id) = self.ledger.occurrence(e.grant) {
                    self.store.schedule_book(version.id)?.check_current(id)?;
                }
                if self.store.uncertain(e.identity)? {
                    return Err(Error::ReconciliationRequired);
                }
                let blockers = self.store.blockers(caller, version.id)?;
                if blockers.restricted || !blockers.visible.is_empty() {
                    return Err(Error::Blocked);
                }
                let e = self
                    .ledger
                    .effects
                    .iter_mut()
                    .find(|e| e.approval == *approval)
                    .ok_or(Error::ReviewRequired)?;
                e.state = EffectState::Unknown;
                e.attempt = Some(next);
            }
            Policy::Resolve { attempt, result } => {
                let e = self
                    .ledger
                    .effects
                    .iter_mut()
                    .find(|e| e.attempt == Some(*attempt) && e.state == EffectState::Unknown)
                    .ok_or(Error::ReviewRequired)?;
                if caller.agent.is_some()
                    || (caller.actor != self.task.created_by && caller.actor != e.caller.actor)
                {
                    return Err(Error::PermissionDenied);
                }
                e.state = match result {
                    Resolution::Confirmed => EffectState::Confirmed,
                    Resolution::NotStarted => {
                        if version == *attempt
                            && !matches!(
                                self.task.status,
                                TaskStatus::Cancelled | TaskStatus::Completed
                            )
                        {
                            e.ready_at = next;
                        }
                        EffectState::NotStarted
                    }
                };
            }
        }
        Ok(None)
    }
}

fn output(store: &impl Storage, version: TaskVersion, run: RunId) -> Result<Output, Error> {
    let log = store.execution_log(version.id)?;
    match &log.run(run).map_err(|_| Error::PermissionDenied)?.outcome {
        Some(Outcome::Succeeded {
            output: Some(value),
            ..
        }) => Ok(value.clone()),
        _ => Err(Error::PermissionDenied),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Operis;
    use std::time::Duration;

    #[test]
    fn grant_expiring_after_review_prevents_dispatch_at_the_deadline() -> Result<(), Error> {
        let mut work = Operis::memory();
        let t = work.create("Submit")?;
        let deadline = SystemTime::now() + Duration::from_secs(3600);
        let effect = Effect {
            operation: "deliver".into(),
            contract: "bytes".into(),
            target: "test".into(),
            content: vec![1],
        };
        let grant = Grant {
            principal: work.actor(),
            agent: None,
            permission: Permission::Effect(effect.clone()),
            usage: Usage::Once,
            expires_at: Some(deadline),
        };
        let g = work.execute(Command::Policy(t, &Policy::Grant(grant)))?;
        let p = Proposal {
            steps: vec![],
            effect: Some((GrantId(g), effect.clone())),
        };
        let v = work.execute(Command::Policy(g, &Policy::Propose(p.clone())))?;
        let approval = work.execute(Command::Policy(v, &Policy::Approve(p)))?;
        let mut ledger = work.store.ledger(t.id)?;
        let mut task = work.store.task(t.id)?;
        let mut context = ReviewContext {
            store: &work.store,
            caller: work.caller,
            task: &mut task,
            links: &mut vec![],
            ledger: &mut ledger,
            now: deadline,
        };
        assert_eq!(
            context.apply(&Policy::Begin { approval, effect }),
            Err(Error::PermissionDenied)
        );
        assert_eq!(ledger.unknown().count(), 0);
        Ok(())
    }
}
