use operis::{
    Access, Change, Command, CommandId, Error, Input, Operis, Relation, RelationKind::*, TaskStatus,
};

#[test]
fn assignment_is_not_access_and_revocation_covers_reads_writes_and_retries() -> Result<(), Error> {
    let mut work = Operis::memory();
    let author = work.actor();
    let reviewer = work.register_actor();
    let task = work.create("Review")?;
    let private = work.create("Review")?;
    let assigned = work.assign(task, Some(reviewer))?;
    let key = CommandId::new();
    let edit = Command::UpdateGoal(assigned, "Revised");
    {
        let mut session = work.session(reviewer)?;
        assert_eq!(session.list().count(), 0);
        assert_eq!(session.get(task.id), Err(Error::NotFound));
        assert_eq!(session.submit(key, edit), Err(Error::NotFound));
    }
    work.set_access(task.id, reviewer, Some(Access::Read))?;
    {
        let mut session = work.session(reviewer)?;
        assert_eq!(
            session.list().map(|t| t.version).collect::<Vec<_>>(),
            [assigned]
        );
        assert_eq!(session.get(private.id), Err(Error::NotFound));
        assert_eq!(
            session.history(task.id)?[1].change,
            Change::Assigned(Some(reviewer))
        );
        assert_eq!(session.submit(key, edit), Err(Error::ReadOnly));
    }
    work.set_access(task.id, reviewer, Some(Access::Edit))?;
    let updated = work.session(reviewer)?.submit(key, edit)?;
    assert_eq!(work.history(task.id)?[2].actor, reviewer);
    let handback = work.assign(updated, Some(author))?;
    work.set_access(task.id, reviewer, None)?;
    let mut session = work.session(reviewer)?;
    assert_eq!(session.get(task.id), Err(Error::NotFound));
    assert_eq!(session.history(task.id), Err(Error::NotFound));
    assert_eq!(session.relations(task.id), Err(Error::NotFound));
    assert_eq!(session.blockers(task.id), Err(Error::NotFound));
    assert_eq!(session.submit(key, edit), Err(Error::NotFound));
    assert_eq!(
        session.execute(Command::Complete(handback)),
        Err(Error::NotFound)
    );
    assert_eq!(session.list().count(), 0);
    Ok(())
}

#[test]
fn delegation_intersects_rights_and_does_not_overwrite_identity() -> Result<(), Error> {
    let mut work = Operis::memory();
    let caller = work.register_actor();
    let agent = work.register_actor();
    assert_eq!(
        work.via_agent(caller, agent)?.create("New"),
        Err(Error::AgentCreationDenied)
    );
    let task = work.create("Check")?;
    let task = work.assign(task, Some(work.actor()))?;
    work.set_access(task.id, caller, Some(Access::Edit))?;
    assert_eq!(
        work.via_agent(caller, agent)?.get(task.id),
        Err(Error::NotFound)
    );
    work.set_access(task.id, agent, Some(Access::Read))?;
    let start = Command::Start(task);
    assert_eq!(
        work.via_agent(caller, agent)?.execute(start),
        Err(Error::ReadOnly)
    );
    work.set_access(task.id, agent, Some(Access::Edit))?;
    use operis::{Edit, Grant, GrantId, Permission, Policy, Step, Usage};
    assert_eq!(
        work.via_agent(caller, agent)?.execute(start),
        Err(Error::PermissionDenied)
    );
    let issued = work.execute(Command::Policy(
        task,
        &Policy::Grant(Grant {
            principal: caller,
            agent: Some(agent),
            permission: Permission::Change(Edit::Start),
            usage: Usage::Once,
            expires_at: None,
        }),
    ))?;
    let action = Policy::Change(Step {
        grant: GrantId(issued),
        edit: Edit::Start,
    });
    let start = Command::Policy(issued, &action);
    let id = CommandId::new();
    let next = work.via_agent(caller, agent)?.submit(id, start)?;
    let entry = work.history(task.id)?[3];
    assert_eq!(entry.actor, caller);
    assert_eq!(entry.acting_agent, Some(agent));
    assert_eq!(work.get(task.id)?.assignee, Some(work.actor()));
    assert_eq!(
        work.session(caller)?.submit(id, start),
        Err(Error::CommandConflict)
    );
    work.set_access(task.id, caller, None)?;
    assert_eq!(
        work.via_agent(caller, agent)?.submit(id, start),
        Err(Error::NotFound)
    );
    assert_eq!(
        work.via_agent(caller, agent)?
            .execute(Command::Complete(next)),
        Err(Error::NotFound)
    );
    Ok(())
}

#[test]
fn handoff_preserves_goal_but_not_an_account_bound_input() -> Result<(), Error> {
    let mut work = Operis::memory();
    let first = work.actor();
    let next = work.register_actor();
    let task = work.create("Inspect")?;
    assert_eq!(
        work.get(task.id)?.basis(Input::Assignee),
        Err(Error::Unassigned)
    );
    let task = work.assign(task, Some(first))?;
    let task = work.start(task)?;
    let task = work.request_review(task)?;
    let goal = work.get(task.id)?.basis(Input::Goal)?;
    let account = work.get(task.id)?.basis(Input::Assignee)?;
    let handoff = work.assign(task, Some(next))?;
    assert_eq!(work.get(task.id)?.status, TaskStatus::InReview);
    assert_eq!(work.get(task.id)?.version_for(goal)?, handoff);
    assert_eq!(
        work.get(task.id)?.version_for(account),
        Err(Error::OutdatedInput)
    );
    assert!(matches!(
        work.assign(task, None),
        Err(Error::StaleRevision { .. })
    ));
    let back = work.assign(handoff, Some(first))?;
    assert_eq!(
        work.get(task.id)?.version_for(account),
        Err(Error::OutdatedInput)
    );
    let clear = work.assign(back, None)?;
    assert_eq!(work.get(task.id)?.assignee, None);
    let edited = work.update_goal(clear, "Different")?;
    work.update_goal(edited, "Inspect")?;
    assert_eq!(
        work.get(task.id)?.version_for(goal),
        Err(Error::OutdatedInput)
    );
    Ok(())
}

#[test]
fn even_created_work_requires_current_access_to_replay() -> Result<(), Error> {
    let mut work = Operis::memory();
    let owner = work.actor();
    let actor = work.register_actor();
    let create = Command::Create("Review");
    let key = CommandId::new();
    let created = work.session(actor)?.submit(key, create)?;
    assert_eq!(work.get(created.id), Err(Error::NotFound));
    assert_eq!(work.submit(key, create), Err(Error::CommandConflict));
    work.set_access(created.id, owner, Some(Access::Read))?;
    assert_eq!(work.get(created.id)?.created_by, actor);
    work.set_access(created.id, actor, Some(Access::Read))?;
    assert_eq!(work.session(actor)?.submit(key, create)?, created);
    work.set_access(created.id, actor, None)?;
    assert_eq!(
        work.session(actor)?.submit(key, create),
        Err(Error::NotFound)
    );
    assert_eq!(work.history(created.id)?.len(), 1);
    Ok(())
}

#[test]
fn hidden_requirements_still_block_without_disclosing_other_tasks() -> Result<(), Error> {
    let mut work = Operis::memory();
    let actor = work.register_actor();
    let parent = work.create("Review")?;
    let child = work.create("Private check")?;
    let link = Relation::new(RequiredChild, child.id);
    let key = CommandId::new();
    work.set_access(parent.id, actor, Some(Access::Edit))?;
    let command = Command::Link(parent, link);
    assert_eq!(
        work.session(actor)?.submit(key, command),
        Err(Error::NotFound)
    );
    work.set_access(child.id, actor, Some(Access::Read))?;
    let linked = work.session(actor)?.submit(key, command)?;
    assert_eq!(work.session(actor)?.blockers(parent.id)?.visible, [link]);
    work.set_access(child.id, actor, None)?;
    let mut session = work.session(actor)?;
    assert!(session.relations(parent.id)?.is_empty());
    assert!(session.blockers(parent.id)?.visible.is_empty());
    assert!(session.blockers(parent.id)?.restricted);
    assert_eq!(session.submit(key, command), Err(Error::NotFound));
    assert_eq!(
        session.execute(Command::Unlink(linked, link)),
        Err(Error::NotFound)
    );
    assert_eq!(
        session.execute(Command::Complete(linked)),
        Err(Error::Blocked)
    );
    assert_eq!(session.history(parent.id)?.len(), 2);
    work.complete(child)?;
    work.session(actor)?.execute(Command::Complete(linked))?;
    Ok(())
}
