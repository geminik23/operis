use operis::{Access, Error, Operis, TaskId, TaskStatus};

fn main() -> Result<(), Error> {
    let mut desk = Operis::memory();
    let reviewer = desk.register_actor();
    let report = desk.create("Review the monthly report")?;
    desk.assign(report, Some(reviewer))?;
    desk.set_access(report.id, reviewer, Some(Access::Edit))?;

    let saved = report.id.to_string();
    let mut inbox = desk.session(reviewer)?;
    let id: TaskId = saved.parse()?;
    let version = inbox.get(id)?.version;
    inbox.complete(version)?;
    assert_eq!(inbox.get(id)?.status, TaskStatus::Completed);
    assert_eq!(inbox.history(id)?.last().unwrap().actor, reviewer);
    println!("Completed: {}", inbox.get(id)?.goal);
    Ok(())
}
