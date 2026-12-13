use operis::{Command, CommandId, Error, ExternalRef, Input, Operis, Relation, RelationKind::*};

#[test]
fn both_graphs_reject_cycles_including_mixed_waits() -> Result<(), Error> {
    let mut work = Operis::memory();
    let a = work.create("A")?;
    let b = work.create("B")?;
    let c = work.create("C")?;
    let ab = Relation::new(RequiredChild, b.id);
    let a = work.link(a, ab)?;
    let b = work.link(b, Relation::new(Prerequisite, c.id))?;
    for kind in [RequiredChild, Prerequisite] {
        assert_eq!(work.link(c, Relation::new(kind, a.id)), Err(Error::Cycle));
    }
    assert_eq!(
        work.link(c, Relation::new(OptionalChild, c.id)),
        Err(Error::Cycle)
    );
    assert_eq!(
        work.link(b, Relation::new(OptionalChild, a.id)),
        Err(Error::Cycle)
    );
    assert_eq!(work.link(a, ab), Err(Error::AlreadyLinked));
    assert_eq!(work.unlink(c, ab), Err(Error::NotLinked));
    assert_eq!(work.get(c.id)?.version, c);
    assert_eq!(work.history(c.id)?.len(), 1);
    work.unlink(a, ab)?;
    work.link(c, Relation::new(Prerequisite, a.id))?;
    Ok(())
}

#[test]
fn only_required_links_change_the_goal_basis_and_block_completion() -> Result<(), Error> {
    let mut work = Operis::memory();
    let a = work.create("Report")?;
    let b = work.create("Optional")?;
    let c = work.create("Collect")?;
    let d = work.create("Review")?;
    let basis = work.get(a.id)?.basis(Input::Goal)?;
    assert_eq!(
        work.get(b.id)?.version_for(basis),
        Err(Error::OutdatedInput)
    );
    let a = work.link(a, Relation::new(OptionalChild, b.id))?;
    assert_eq!(work.get(a.id)?.version_for(basis)?, a);
    let child = Relation::new(RequiredChild, c.id);
    let pre = Relation::new(Prerequisite, d.id);
    let a = work.link(a, child)?;
    assert_eq!(
        work.get(a.id)?.version_for(basis),
        Err(Error::OutdatedInput)
    );
    let a = work.link(a, pre)?;
    let before = work.get(a.id)?.basis(Input::Goal)?;
    assert_eq!(work.blockers(a.id)?.visible, [child, pre]);
    assert_eq!(work.complete(a), Err(Error::Blocked));
    work.complete(c)?;
    work.cancel(d)?;
    assert_eq!(work.blockers(a.id)?.visible, [pre]);
    assert_eq!(work.complete(a), Err(Error::Blocked));
    let a = work.unlink(a, pre)?;
    assert_eq!(
        work.get(a.id)?.version_for(before),
        Err(Error::OutdatedInput)
    );
    let done = work.complete(a)?;
    assert!(matches!(work.unlink(done, child), Err(Error::Closed(_))));
    Ok(())
}

#[test]
fn references_are_opaque_not_requirements_or_permissions() -> Result<(), Error> {
    let mut work = Operis::memory();
    let a = work.create("Investigate")?;
    let basis = work.get(a.id)?.basis(Input::Goal)?;
    let ticket = ExternalRef::new("tickets", " 42 ")?;
    assert_eq!(ticket.key(), " 42 ");
    assert_eq!(ExternalRef::new(" ", "42"), Err(Error::InvalidReference));
    let key = CommandId::new();
    let attach = Command::Attach(a, &ticket);
    let linked = work.submit(key, attach)?;
    assert_eq!(work.submit(key, attach)?, linked);
    let other = ExternalRef::new("tickets ", "42 ")?;
    assert_eq!(
        work.submit(key, Command::Attach(a, &other)),
        Err(Error::CommandConflict)
    );
    assert_eq!(work.get(a.id)?.references, std::slice::from_ref(&ticket));
    assert_eq!(work.get(a.id)?.version_for(basis)?, linked);
    let clean = work.execute(Command::Detach(linked, &ticket))?;
    assert!(work.get(a.id)?.references.is_empty());
    work.complete(clean)?;
    Ok(())
}

#[test]
fn retry_keys_cannot_be_reused_for_a_different_handoff_or_link() -> Result<(), Error> {
    let mut work = Operis::memory();
    let reviewer = work.register_actor();
    let a = work.create("Review")?;
    let b = work.create("First")?;
    let c = work.create("Second")?;
    let key = CommandId::new();
    let assign = Command::Assign(a, Some(reviewer));
    let current = work.submit(key, assign)?;
    assert_eq!(work.submit(key, assign)?, current);
    assert_eq!(
        work.submit(key, Command::Assign(a, None)),
        Err(Error::CommandConflict)
    );
    let link_key = CommandId::new();
    let attach = Command::Link(current, Relation::new(RequiredChild, b.id));
    let linked = work.submit(link_key, attach)?;
    assert_eq!(work.submit(link_key, attach)?, linked);
    for other in [
        Relation::new(RequiredChild, c.id),
        Relation::new(Prerequisite, b.id),
    ] {
        assert_eq!(
            work.submit(link_key, Command::Link(current, other)),
            Err(Error::CommandConflict)
        );
    }
    assert_eq!(work.history(a.id)?.len(), 3);
    Ok(())
}

#[test]
fn a_hidden_intermediate_cannot_bypass_cycle_checks() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.register_actor();
    let a = work.create("A")?;
    let b = work.create("Hidden")?;
    let c = work.create("C")?;
    work.link(a, Relation::new(Prerequisite, b.id))?;
    work.link(b, Relation::new(RequiredChild, c.id))?;
    work.set_access(a.id, actor, Some(operis::Access::Read))?;
    work.set_access(c.id, actor, Some(operis::Access::Edit))?;
    let mut session = work.session(actor)?;
    assert!(session.relations(a.id)?.is_empty());
    assert_eq!(
        session.link(c, Relation::new(Prerequisite, a.id)),
        Err(Error::Cycle)
    );
    assert_eq!(session.history(c.id)?.len(), 1);
    Ok(())
}

#[test]
fn foreign_workspaces_have_no_link_or_assignment_authority() -> Result<(), Error> {
    let mut work = Operis::memory();
    let mut foreign = Operis::memory();
    let a = work.create("Report")?;
    let b = foreign.create("Check")?;
    assert_eq!(
        work.link(a, Relation::new(Prerequisite, b.id)),
        Err(Error::NotFound)
    );
    assert_eq!(
        work.assign(a, Some(foreign.actor())),
        Err(Error::UnknownActor)
    );
    assert!(matches!(
        work.session(foreign.actor()),
        Err(Error::UnknownActor)
    ));
    assert_eq!(work.get(a.id)?.version, a);
    Ok(())
}
