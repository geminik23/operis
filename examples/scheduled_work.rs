use operis::schedule::{Action, Rule, Schedule, ScheduleId, Trigger};
use operis::{Command, Error, Operis};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let task = work.create("Inspect the daily totals")?;
    let rule = Rule {
        trigger: Trigger::Daily {
            zone: "Asia/Seoul".parse().unwrap(),
            time: "09:00".parse().unwrap(),
        },
        action: Action::Record,
    };
    let at = "2026-12-01T00:00:00Z".parse().unwrap();
    let added = work.execute(Command::Schedule(task, &Schedule::Add { rule, at }))?;
    let now = "2026-12-13T01:00:00Z".parse().unwrap();
    let tick = Schedule::Tick {
        id: ScheduleId(added),
        at: now,
    };
    work.execute(Command::Schedule(added, &tick))?;
    let book = work.schedules(task.id)?;
    assert_eq!(book.occurrences().len(), 1);
    println!("Next: {:?}", book.next_due());
    Ok(())
}
