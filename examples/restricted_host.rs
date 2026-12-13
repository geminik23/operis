//! A protocol-independent allowlist. The caller supplies only the operation and its arguments.
use operis::{
    Access, ActorId, Command, CommandId, Edit, Error, Grant, GrantId, Operis, Permission, Policy,
    Proposal, Step, TaskStatus, TaskVersion, Usage,
};

// A trusted host binds one reviewed input and its retry key to a logical request.
struct Host {
    user: ActorId,
    agent: ActorId,
    observed: TaskVersion,
    grant: Option<GrantId>,
    key: CommandId,
}

#[derive(Debug, PartialEq)]
enum Reply {
    Status(TaskStatus),
    Draft,
    Submitted,
    Conflict,
    Denied,
}

impl Host {
    fn proposal(grant: GrantId, goal: &str) -> Proposal {
        Proposal {
            steps: vec![Step {
                grant,
                edit: Edit::Goal(goal.into()),
            }],
            effect: None,
        }
    }

    fn call(&self, work: &mut Operis, args: &[&str]) -> Reply {
        let Ok(mut tool) = work.via_agent(self.user, self.agent) else {
            return Reply::Denied;
        };
        let id = self.observed.id;
        let Ok(task) = tool.get(id) else {
            return Reply::Denied;
        };
        match args {
            // Only the status was cleared for model use. Never return the whole task or error.
            ["status", target] if *target == id.to_string() => Reply::Status(task.status),
            ["suggest", target, goal] if *target == id.to_string() && !goal.trim().is_empty() => {
                let Some(grant) = self.grant else {
                    return Reply::Draft;
                };
                let proposal = Self::proposal(grant, goal);
                match tool.submit(
                    self.key,
                    Command::Policy(self.observed, &Policy::Propose(proposal)),
                ) {
                    Ok(_) => Reply::Submitted,
                    Err(Error::CommandConflict) => Reply::Conflict,
                    Err(_) => Reply::Denied,
                }
            }
            _ => Reply::Denied,
        }
    }
}

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let user = work.actor();
    let agent = work.register_actor();
    let t = work.create("Internal report")?;
    work.set_access(t.id, agent, Some(Access::Edit))?;
    let goal = "Verify totals";
    // The user separately authorized this exact edit, not every suggestion from the model.
    let grant = Grant {
        principal: user,
        agent: Some(agent),
        permission: Permission::Change(Edit::Goal(goal.into())),
        usage: Usage::Once,
        expires_at: None,
    };
    let issued = work.execute(Command::Policy(t, &Policy::Grant(grant)))?;
    let host = Host {
        user,
        agent,
        observed: issued,
        grant: Some(GrantId(issued)),
        key: CommandId::new(),
    };
    let id = t.id.to_string();
    assert_eq!(
        host.call(&mut work, &["status", &id]),
        Reply::Status(TaskStatus::Open)
    );
    assert_eq!(
        host.call(&mut work, &["suggest", &id, goal]),
        Reply::Submitted
    );
    assert_eq!(host.call(&mut work, &["approve", &id]), Reply::Denied);
    assert_eq!(work.get(t.id)?.goal, "Internal report");
    println!("Proposal recorded for separate human review");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use operis::{
        Claim, ClaimMode, Execution, ExternalRef, Input, Outcome, Output, RequestId, RequestState,
    };

    #[test]
    fn restricted_tools_never_inherit_executor_powers() -> Result<(), Error> {
        let mut work = Operis::memory();
        let user = work.actor();
        let agent = work.register_actor();
        let hidden = work.create("private-other")?;
        let t = work.create("private-goal")?;
        let t = work.execute(Command::Attach(
            t,
            &ExternalRef::new("private-source", "private-document")?,
        ))?;
        work.set_access(t.id, agent, Some(Access::Edit))?;
        let id = t.id.to_string();
        let goal = "Updated scope";
        let mut host = Host {
            user,
            agent,
            observed: t,
            key: CommandId::new(),
            grant: None,
        };
        let input = ["suggest", &id, goal];
        assert_eq!(host.call(&mut work, &input), Reply::Draft);
        assert_eq!(work.get(t.id)?.version, t);
        assert!(work.review(t.id)?.proposal.is_none());
        let permission = Permission::Change(Edit::Goal(goal.into()));
        let g = work.execute(Command::Policy(
            t,
            &Policy::Grant(Grant {
                principal: user,
                agent: Some(agent),
                permission,
                usage: Usage::Once,
                expires_at: None,
            }),
        ))?;
        host.grant = Some(GrantId(g));
        let request = work.execute(Command::Execution(
            g,
            &Execution::Request {
                operation: "inspect".into(),
                executor: agent,
                input: Input::Goal,
                materials: vec![],
            },
        ))?;
        let key = CommandId::new();
        let Claim::Acquired(run) =
            work.session(agent)?
                .claim(key, request, RequestId(request), ClaimMode::External)?
        else {
            panic!()
        };
        let connected = work.session(agent)?.execute(Command::Execution(
            run.0,
            &Execution::Connect(run, ExternalRef::new("agent", "private-execution")?),
        ))?;
        host.observed = connected;
        let reply = host.call(&mut work, &["status", &id]);
        assert_eq!(reply, Reply::Status(TaskStatus::Open));
        assert!(!format!("{reply:?}").contains("private-"));
        assert_eq!(
            host.call(&mut work, &["status", &hidden.id.to_string()]),
            Reply::Denied
        );
        for verb in [
            "change", "approve", "grant", "disclose", "claim", "report", "begin", "complete",
            "request",
        ] {
            assert_eq!(host.call(&mut work, &[verb, &id, goal]), Reply::Denied);
        }
        assert_eq!(
            host.call(
                &mut work,
                &["suggest", &id, goal, "principal=owner", "approve=true"]
            ),
            Reply::Denied
        );
        assert_eq!(
            host.call(&mut work, &["suggest", &id, "private-unapproved"]),
            Reply::Denied
        );
        assert_eq!(work.get(t.id)?.version, connected);
        assert_eq!(host.call(&mut work, &input), Reply::Submitted);
        let pending = work.get(t.id)?.version;
        assert_eq!(host.call(&mut work, &input), Reply::Submitted);
        assert_eq!(
            host.call(&mut work, &["suggest", &id, "other"]),
            Reply::Conflict
        );
        assert_eq!(work.get(t.id)?.version, pending);
        assert_eq!(work.get(t.id)?.goal, "private-goal");
        // The owner reviews the original proposal outside the tool surface.
        let approved = work.execute(Command::Policy(
            pending,
            &Policy::Approve(Host::proposal(GrantId(g), goal)),
        ))?;
        assert_eq!(
            work.session(agent)?.candidates(approved)?[0].state,
            RequestState::Active(run)
        );
        let result = Outcome::Succeeded {
            output: Some(Output::Count(2)),
            artifact: None,
            evidence: None,
        };
        let latest = work.session(agent)?.get(t.id)?.version;
        assert_eq!(latest, approved);
        let v = work
            .session(agent)?
            .execute(Command::Execution(latest, &Execution::Report(run, result)))?;
        assert_eq!(
            work.execute(Command::Execution(v, &Execution::Accept(run))),
            Err(Error::OutdatedInput)
        );
        work.set_access(t.id, agent, None)?;
        assert_eq!(host.call(&mut work, &input), Reply::Denied);
        assert_eq!(host.call(&mut work, &["status", &id]), Reply::Denied);
        Ok(())
    }

    #[test]
    fn a_question_and_resume_do_not_create_another_run() -> Result<(), Error> {
        enum Event {
            Question,
            Partial,
            CancelRequested,
            Disconnected,
            Resumed,
            Final,
        }
        let mut work = Operis::memory();
        let agent = work.register_actor();
        let t = work.create("Inspect")?;
        work.set_access(t.id, agent, Some(Access::Edit))?;
        let v = work.execute(Command::Execution(
            t,
            &Execution::Request {
                operation: "inspect".into(),
                executor: agent,
                input: Input::Goal,
                materials: vec![],
            },
        ))?;
        let key = CommandId::new();
        let req = RequestId(v);
        let Claim::Acquired(run) = work
            .session(agent)?
            .claim(key, v, req, ClaimMode::External)?
        else {
            panic!()
        };
        let connected = work.session(agent)?.execute(Command::Execution(
            run.0,
            &Execution::Connect(run, ExternalRef::new("agent", "job-1")?),
        ))?;
        for event in [
            Event::Partial,
            Event::Question,
            Event::Disconnected,
            Event::CancelRequested,
            Event::Resumed,
            Event::Final,
        ] {
            let mut session = work.session(agent)?;
            let current = session.get(t.id)?.version;
            assert_eq!(current, connected);
            assert_eq!(
                session.candidates(current)?[0].state,
                RequestState::Active(run)
            );
            match event {
                Event::Resumed => assert_eq!(
                    session.claim(key, v, req, ClaimMode::External)?,
                    Claim::Replayed(run)
                ),
                Event::Final => {
                    let result = Outcome::Succeeded {
                        output: None,
                        artifact: None,
                        evidence: None,
                    };
                    session
                        .execute(Command::Execution(current, &Execution::Report(run, result)))?;
                }
                _ => continue,
            }
        }
        let log = work.executions(t.id)?;
        assert_eq!(log.runs().len(), 1);
        assert!(log.run(run)?.outcome.is_some());
        assert_eq!(work.get(t.id)?.status, TaskStatus::Open);
        Ok(())
    }
}
