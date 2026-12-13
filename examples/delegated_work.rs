use operis::{
    Access, Command, Error, Execution, ExternalRef, Input, Operis, Outcome, Output, RequestId,
    RunId, TaskStatus,
};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let processor = work.register_actor();
    let task = work.create("Count non-empty lines")?;
    work.set_access(task.id, processor, Some(Access::Edit))?;
    let request = work.execute(Command::Execution(
        task,
        &Execution::Request {
            operation: "count-lines".into(),
            executor: processor,
            input: Input::Goal,
            materials: vec![],
        },
    ))?;
    let mut session = work.session(processor)?;
    let claimed = session.execute(Command::Execution(
        request,
        &Execution::Claim(RequestId(request)),
    ))?;
    let run = RunId(claimed);
    // A host can use the run as a correlation key before handing work to its existing program.
    let external = ExternalRef::new("line-counter", &run.to_string())?;
    let connected = session.execute(Command::Execution(
        claimed,
        &Execution::Connect(run, external),
    ))?;
    let count = ["one", "", "two"].iter().filter(|s| !s.is_empty()).count();
    let result = Outcome::Succeeded {
        output: Some(Output::Count(count as u64)),
        artifact: None,
        evidence: None,
    };
    let reported = session.execute(Command::Execution(
        connected,
        &Execution::Report(run, result),
    ))?;
    assert_eq!(work.get(task.id)?.status, TaskStatus::Open);
    let log = work.executions(task.id)?;
    assert!(log.is_current(run)?);
    println!("{:?}", log.run(run)?.outcome);
    work.execute(Command::Execution(reported, &Execution::Accept(run)))?;
    assert_eq!(work.get(task.id)?.status, TaskStatus::Completed);
    Ok(())
}
