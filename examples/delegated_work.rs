//! The host decides when to process one request. Operis never starts a worker.
use operis::{
    Access, Claim, ClaimMode, Command, CommandId, Error, Execution, ExternalRef, Input, Operis,
    Outcome, Output, RequestState, RunId, Session, TaskId, TaskStatus,
};

fn count() -> u64 {
    ["one", "", "two"]
        .iter()
        .filter(|line| !line.is_empty())
        .count() as u64
}

// A stand-in for an existing queue. Each accepted job has its own ID and the caller's correlation key.
#[derive(Default)]
struct Counter(Vec<(RunId, u64)>);
impl Counter {
    fn dispatch(&mut self, run: RunId) -> Result<(ExternalRef, u64), Error> {
        let result = count();
        self.0.push((run, result));
        Ok((
            ExternalRef::new("line-counter", &self.0.len().to_string())?,
            result,
        ))
    }
}

#[derive(Default)]
struct Host {
    stopped: bool,
    counter: Counter,
}
impl Host {
    fn process_one(
        &mut self,
        session: &mut Session<'_>,
        task: TaskId,
        mode: ClaimMode,
    ) -> Result<(), Error> {
        if self.stopped {
            return Ok(());
        }
        let version = session.get(task)?.version;
        let Some(candidate) = session
            .candidates(version)?
            .into_iter()
            .find(|c| c.operation == "count-lines" && c.state == RequestState::Ready)
        else {
            return Ok(());
        };
        // A durable host retains the key, version, request and mode before submitting.
        let key = CommandId::new();
        let Claim::Acquired(run) = session.claim(key, version, candidate.request, mode)? else {
            return Ok(());
        };
        let (accepted, n) = match mode {
            ClaimMode::Local => (run.0, count()),
            ClaimMode::External => {
                let (external, result) = self.counter.dispatch(run)?;
                let connected = session.execute(Command::Execution(
                    run.0,
                    &Execution::Connect(run, external),
                ))?;
                (connected, result)
            }
        };
        let outcome = Outcome::Succeeded {
            output: Some(Output::Count(n)),
            artifact: None,
            evidence: None,
        };
        session.execute(Command::Execution(
            accepted,
            &Execution::Report(run, outcome),
        ))?;
        Ok(())
    }
}

fn request(executor: operis::ActorId) -> Execution {
    Execution::Request {
        operation: "count-lines".into(),
        executor,
        input: Input::Goal,
        materials: vec![],
    }
}

fn main() -> Result<(), Error> {
    for mode in [ClaimMode::Local, ClaimMode::External] {
        let mut work = Operis::memory();
        let processor = work.register_actor();
        let task = work.create("Count non-empty lines")?;
        work.set_access(task.id, processor, Some(Access::Edit))?;
        work.execute(Command::Execution(task, &request(processor)))?;
        let mut host = Host::default();
        host.process_one(&mut work.session(processor)?, task.id, mode)?;
        let current = work.get(task.id)?;
        assert_eq!(current.status, TaskStatus::Open);
        let log = work.executions(task.id)?;
        let run = &log.runs()[0];
        assert!(log.is_current(run.id)?);
        println!("{:?}: {:?}", run.mode, run.outcome);
        work.execute(Command::Execution(
            current.version,
            &Execution::Accept(run.id),
        ))?;
        assert_eq!(work.get(task.id)?.status, TaskStatus::Completed);
    }
    Ok(())
}

#[test]
fn a_stopped_host_does_not_drain_new_work_or_stop_another_host() -> Result<(), Error> {
    use operis::RequestId;
    let mut work = Operis::memory();
    let actor = work.actor();
    let mut host = Host::default();
    let t = work.create("Batch")?;
    let first = work.execute(Command::Execution(t, &request(actor)))?;
    let second = work.execute(Command::Execution(first, &request(actor)))?;
    host.process_one(&mut work.session(actor)?, t.id, ClaimMode::External)?;
    assert_eq!(host.counter.0.len(), 1);
    let current = work.get(t.id)?.version;
    let cancelled = work.execute(Command::Execution(
        current,
        &Execution::Cancel(RequestId(second)),
    ))?;
    let next = work.execute(Command::Execution(cancelled, &request(actor)))?;
    host.stopped = true;
    host.process_one(&mut work.session(actor)?, t.id, ClaimMode::External)?;
    assert_eq!(work.get(t.id)?.version, next);
    assert_eq!(host.counter.0.len(), 1);
    Host::default().process_one(&mut work.session(actor)?, t.id, ClaimMode::Local)?;
    let log = work.executions(t.id)?;
    assert_eq!(log.runs().len(), 2);
    assert_eq!(log.runs()[1].request, RequestId(next));
    Ok(())
}
