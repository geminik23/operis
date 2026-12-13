#[cfg(feature = "sqlite")]
mod validation;
use crate::{ActorId, Basis, Change, Error, ExternalRef, Input, Task, TaskVersion};
use std::fmt;

/// The version committed by Request, distinct from the task's latest revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct RequestId(pub TaskVersion);

/// The version committed by Claim. Use its display form to correlate a dispatch before sending.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct RunId(pub TaskVersion);

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "run:{}:{}", self.0.id, self.0.revision)
    }
}

/// Who accepts a read-only attempt. Local acceptance commits with the claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum ClaimMode {
    /// The host takes responsibility without an external execution ID.
    Local,
    /// Acceptance is unknown until the executor is connected or non-delivery is proven.
    #[default]
    External,
}

/// Only a newly acquired attempt permits one invocation. Never dispatch from a cached reply.
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum Claim {
    Acquired(RunId),
    /// Historical receipt, not evidence of delivery or current ownership.
    Replayed(RunId),
}

/// A point-in-time observation for the designated executor, never a reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestState {
    Ready,
    /// This request has an accepted attempt, not necessarily a result.
    Active(RunId),
    /// Check the executor by run ID before doing anything else.
    Unconfirmed(RunId),
    Succeeded,
    Cancelled,
    /// Includes ActiveRun when another request occupies the task.
    Unavailable(Error),
}

/// One of the caller's requests without any previous outputs or external identities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub request: RequestId,
    pub operation: String,
    pub state: RequestState,
}

/// A returned value, not necessarily an artifact or evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum Output {
    Count(u64),
    Flag(bool),
    Text(String),
}

/// Conclusions reported by a trusted executor. Absence of a reply is not a failure.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum Outcome {
    /// The host has established that the program never accepted this attempt.
    NotDelivered,
    Failed,
    Succeeded {
        output: Option<Output>,
        artifact: Option<ExternalRef>,
        evidence: Option<String>,
    },
}

/// Host-reported operations for work with no external writes. No variant dispatches a job.
#[derive(Clone, Debug)]
pub enum Execution {
    /// Set the evidence class required for explicit completion, or restore manual completion.
    RequireEvidence(Option<String>),
    /// The host must notify Operis when an attached input changes in its own system.
    MaterialChanged(ExternalRef),
    /// Select only the attached references actually used by this request.
    Request {
        /// A host-defined operation name, not an executable command or a permission.
        operation: String,
        executor: ActorId,
        input: Input,
        materials: Vec<ExternalRef>,
    },
    /// Reserve a new attempt. Its delivery is unconfirmed until connected or proven undelivered.
    Claim(RequestId),
    /// Claim and accept direct execution in one change. Prefer the session's typed claim method.
    ClaimLocal(RequestId),
    /// Bind an accepted external execution to the original attempt.
    Connect(RunId, ExternalRef),
    Report(RunId, Outcome),
    /// Close a request locally. This does not stop a remote program.
    Cancel(RequestId),
    /// Explicitly complete the task using a successful, still applicable attempt.
    Accept(RunId),
}

impl Execution {
    pub(crate) fn change(&self) -> Change {
        match self {
            Self::RequireEvidence(_) => Change::EvidencePolicyChanged,
            Self::MaterialChanged(_) => Change::MaterialChanged,
            Self::Request { .. } => Change::ExecutionRequested,
            Self::Claim(id) => Change::Claimed(*id),
            Self::ClaimLocal(id) => Change::ClaimedLocal(*id),
            Self::Connect(id, _) => Change::Connected(*id),
            Self::Report(id, _) => Change::Reported(*id),
            Self::Cancel(id) => Change::RequestCancelled(*id),
            Self::Accept(id) => Change::Accepted(*id),
        }
    }

    // Change already binds the operation and request/run ID. Frame every variable-length field.
    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        fn field(h: &mut blake3::Hasher, text: &str) {
            h.update(&(text.len() as u64).to_le_bytes());
            h.update(text.as_bytes());
        }
        fn reference(h: &mut blake3::Hasher, r: &ExternalRef) {
            field(h, r.source());
            field(h, r.key());
        }
        let mut h = blake3::Hasher::new();
        match self {
            Self::RequireEvidence(Some(class)) => field(&mut h, class),
            Self::MaterialChanged(r) | Self::Connect(_, r) => reference(&mut h, r),
            Self::Request {
                operation,
                executor,
                input,
                materials,
            } => {
                field(&mut h, operation);
                field(&mut h, &executor.to_string());
                h.update(&[u8::from(*input == Input::Assignee)]);
                for r in materials {
                    reference(&mut h, r);
                }
            }
            Self::Report(_, Outcome::NotDelivered) => {
                h.update(b"undelivered");
            }
            Self::Report(_, Outcome::Failed) => {
                h.update(b"failed");
            }
            Self::Report(
                _,
                Outcome::Succeeded {
                    output,
                    artifact,
                    evidence,
                },
            ) => {
                h.update(b"success");
                match output {
                    None => {
                        h.update(&[0]);
                    }
                    Some(Output::Count(n)) => {
                        h.update(&[1]).update(&n.to_le_bytes());
                    }
                    Some(Output::Flag(v)) => {
                        h.update(&[2, u8::from(*v)]);
                    }
                    Some(Output::Text(s)) => {
                        h.update(&[3]);
                        field(&mut h, s);
                    }
                }
                h.update(&[u8::from(artifact.is_some())]);
                if let Some(r) = artifact {
                    reference(&mut h, r);
                }
                if let Some(s) = evidence {
                    field(&mut h, s);
                }
            }
            Self::RequireEvidence(None)
            | Self::Claim(_)
            | Self::ClaimLocal(_)
            | Self::Cancel(_)
            | Self::Accept(_) => {}
        }
        h.finalize().into()
    }
}

/// One delegation and the input basis captured when it was requested.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Request {
    pub id: RequestId,
    #[cfg(feature = "schedule")]
    #[cfg_attr(feature = "sqlite", serde(default))]
    pub occurrence: Option<crate::schedule::OccurrenceId>,
    pub operation: String,
    pub requester: ActorId,
    pub executor: ActorId,
    pub input: Input,
    pub materials: Vec<ExternalRef>,
    pub cancelled: bool,
    basis: Basis,
    material_changed: bool,
}

/// An attempt with a stable correlation key and an optional external identity.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Run {
    pub id: RunId,
    pub request: RequestId,
    pub owner: ActorId,
    /// Old records only supported external delivery, even when the ID was still missing.
    #[cfg_attr(feature = "sqlite", serde(default))]
    pub mode: ClaimMode,
    pub external: Option<ExternalRef>,
    pub outcome: Option<Outcome>,
    pub cancelled: bool,
}

impl Run {
    pub(crate) fn accepted(&self) -> bool {
        self.mode == ClaimMode::Local || self.external.is_some()
    }
}

/// Execution details are fetched separately from task lists.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Executions {
    requests: Vec<Request>,
    runs: Vec<Run>,
    /// Filled only on a scoped read. Do not persist a derived freshness decision.
    #[cfg_attr(feature = "sqlite", serde(skip))]
    current: Vec<RequestId>,
}

impl Executions {
    pub fn requests(&self) -> &[Request] {
        &self.requests
    }
    pub fn runs(&self) -> &[Run] {
        &self.runs
    }
    pub fn request(&self, id: RequestId) -> Result<&Request, Error> {
        self.requests
            .iter()
            .find(|r| r.id == id)
            .ok_or(Error::NotFound)
    }
    pub fn run(&self, id: RunId) -> Result<&Run, Error> {
        self.runs.iter().find(|r| r.id == id).ok_or(Error::NotFound)
    }
    /// An external attempt without an ID may already have been dispatched. Reconcile it first.
    pub fn active(&self) -> Option<&Run> {
        self.runs
            .iter()
            .rev()
            .find(|r| !r.cancelled && r.outcome.is_none())
    }
    /// Input freshness at read time, independent of success, evidence type and permission.
    pub fn is_current(&self, id: RunId) -> Result<bool, Error> {
        let run = self.run(id)?;
        Ok(!run.cancelled && self.current.contains(&run.request))
    }
    pub(crate) fn refresh(
        &mut self,
        task: &Task,
        #[cfg(feature = "schedule")] schedules: Option<&crate::schedule::ScheduleBook>,
    ) {
        self.current = self
            .requests
            .iter()
            .filter(|r| {
                #[cfg(feature = "schedule")]
                if let Some(id) = r.occurrence
                    && !schedules.is_some_and(|s| s.check_current(id).is_ok())
                {
                    return false;
                }
                r.current(task)
            })
            .map(|r| r.id)
            .collect();
    }
    #[cfg(feature = "schedule")]
    pub(crate) fn bind_occurrence(
        &mut self,
        id: crate::schedule::OccurrenceId,
    ) -> Result<(), Error> {
        let request = self
            .requests
            .last_mut()
            .filter(|r| r.id.0 == id.0)
            .ok_or(Error::InvalidExecution)?;
        request.occurrence = Some(id);
        Ok(())
    }
    pub(crate) fn invalidate(&mut self, material: &ExternalRef) {
        for request in &mut self.requests {
            if request.materials.contains(material) {
                request.material_changed = true;
            }
        }
    }
    fn succeeded(&self, id: RequestId) -> bool {
        self.runs
            .iter()
            .any(|r| r.request == id && matches!(r.outcome, Some(Outcome::Succeeded { .. })))
    }

    fn owned_active(&mut self, id: RunId, actor: ActorId) -> Result<&mut Run, Error> {
        let run = self
            .runs
            .last_mut()
            .filter(|r| r.id == id && !r.cancelled && r.outcome.is_none())
            .ok_or(Error::InvalidExecution)?;
        if run.owner != actor {
            return Err(Error::NotOwner);
        }
        Ok(run)
    }

    pub(crate) fn apply(
        &mut self,
        task: &Task,
        actor: ActorId,
        action: &Execution,
    ) -> Result<(), Error> {
        let next = TaskVersion {
            id: task.version.id,
            revision: task.version.revision + 1,
        };
        match action {
            Execution::RequireEvidence(_) => {}
            Execution::MaterialChanged(material) => {
                if !task.references.contains(material) {
                    return Err(Error::NotLinked);
                }
                self.invalidate(material);
            }
            Execution::Request {
                operation,
                executor,
                input,
                materials,
            } => {
                let basis = Request::validate(task, operation, *input, materials)?;
                if self.active().is_some_and(|run| run.owner == actor) {
                    return Err(Error::Cycle);
                }
                self.requests.push(Request {
                    id: RequestId(next),
                    #[cfg(feature = "schedule")]
                    occurrence: None,
                    operation: operation.clone(),
                    requester: actor,
                    executor: *executor,
                    input: *input,
                    materials: materials.clone(),
                    cancelled: false,
                    basis,
                    material_changed: false,
                });
            }
            Execution::Claim(id) | Execution::ClaimLocal(id) => {
                // Storage checks the same eligibility as the candidate query before staging.
                let mode = if matches!(action, Execution::ClaimLocal(_)) {
                    ClaimMode::Local
                } else {
                    ClaimMode::External
                };
                self.runs.push(Run {
                    id: RunId(next),
                    request: *id,
                    owner: actor,
                    mode,
                    external: None,
                    outcome: None,
                    cancelled: false,
                });
            }
            Execution::Connect(id, external) => {
                let run = self.owned_active(*id, actor)?;
                if run.accepted() {
                    return Err(Error::InvalidExecution);
                }
                run.external = Some(external.clone());
            }
            Execution::Report(id, outcome) => {
                let run = self.owned_active(*id, actor)?;
                if run.accepted() == matches!(outcome, Outcome::NotDelivered) {
                    return Err(Error::InvalidExecution);
                }
                if let Outcome::Succeeded {
                    evidence: Some(class),
                    ..
                } = outcome
                    && class.trim().is_empty()
                {
                    return Err(Error::InvalidExecution);
                }
                run.outcome = Some(outcome.clone());
            }
            Execution::Cancel(id) => {
                let request = self.request(*id)?;
                if actor != request.requester && actor != request.executor {
                    return Err(Error::NotOwner);
                }
                if request.cancelled || self.succeeded(*id) {
                    return Err(Error::InvalidExecution);
                }
                if let Some(run) = self
                    .runs
                    .last_mut()
                    .filter(|r| r.request == *id && r.outcome.is_none())
                {
                    if !run.accepted() {
                        return Err(Error::ActiveRun);
                    }
                    run.cancelled = true;
                }
                self.requests
                    .iter_mut()
                    .find(|r| r.id == *id)
                    .ok_or(Error::NotFound)?
                    .cancelled = true;
            }
            Execution::Accept(id) => {
                if self.active().is_some() {
                    return Err(Error::ActiveRun);
                }
                let run = self.run(*id)?;
                if !self.request(run.request)?.current(task) {
                    return Err(Error::OutdatedInput);
                }
                let Some(Outcome::Succeeded { evidence, .. }) = &run.outcome else {
                    return Err(Error::EvidenceRequired);
                };
                if task.required_evidence.is_some() && task.required_evidence != *evidence {
                    return Err(Error::EvidenceRequired);
                }
            }
        }
        Ok(())
    }
}

impl Request {
    pub(crate) fn validate(
        task: &Task,
        operation: &str,
        input: Input,
        materials: &[ExternalRef],
    ) -> Result<Basis, Error> {
        if operation.trim().is_empty() {
            return Err(Error::InvalidExecution);
        }
        for (i, r) in materials.iter().enumerate() {
            if !task.references.contains(r) {
                return Err(Error::NotLinked);
            }
            if materials[..i].contains(r) {
                return Err(Error::AlreadyLinked);
            }
        }
        task.basis(input)
    }

    pub(crate) fn current(&self, task: &Task) -> bool {
        !self.cancelled && !self.material_changed && task.version_for(self.basis).is_ok()
    }
}
