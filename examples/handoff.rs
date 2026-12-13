use operis::{Access, Change, Command, Error, Operis, Relation, RelationKind};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let author = work.actor();
    let reviewer = work.register_actor();
    let report = work.create("Review the report")?;
    let report = work.assign(report, Some(author))?;
    let check = work.create("Check the totals")?;
    let required = Relation::new(RelationKind::RequiredChild, check.id);
    let report = work.link(report, required)?;
    let report = work.assign(report, Some(reviewer))?;

    // The host grants access independently of assignment.
    work.set_access(report.id, reviewer, Some(Access::Edit))?;
    work.set_access(check.id, reviewer, Some(Access::Edit))?;
    let mut session = work.session(reviewer)?;
    let task = session.get(report.id)?;
    assert_eq!(task.assignee, Some(reviewer));
    assert_eq!(session.history(report.id)?[0].actor, author);
    assert_eq!(session.blockers(report.id)?.visible, [required]);
    let check = session.get(required.target)?.version;
    session.execute(Command::Complete(check))?;
    session.execute(Command::Complete(report))?;
    let last = session.history(report.id)?.last().unwrap();
    assert_eq!(last.change, Change::Completed);
    assert_eq!(last.actor, reviewer);
    println!("{} completed by {}", report.id, reviewer);
    Ok(())
}
