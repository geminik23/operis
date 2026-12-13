use operis::{Error, Operis, TaskId, TaskStatus};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let created = work.create("Review the report")?;
    let id: TaskId = created.id.to_string().parse()?;
    let current = work.get(id)?;
    let updated = work.update_goal(current.version, "Review the final report")?;
    work.complete(updated)?;

    assert_eq!(work.get(id)?.status, TaskStatus::Completed);
    for entry in work.history(id)? {
        println!("{}: {:?} by {}", entry.revision, entry.change, entry.actor);
    }
    Ok(())
}
