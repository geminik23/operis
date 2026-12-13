use operis::{
    Access, Command, CommandId, Effect, EffectState, Error, Grant, GrantId, Operis, Permission,
    Policy, Proposal, Resolution, Usage,
};

fn main() -> Result<(), Error> {
    let mut work = Operis::memory();
    let user = work.actor();
    let agent = work.register_actor();
    let task = work.create("Submit reviewed report")?;
    work.set_access(task.id, agent, Some(Access::Edit))?;
    let effect = Effect {
        operation: "submit-report".into(),
        contract: "report-service:submit:json".into(),
        target: "demo-account".into(),
        content: b"reviewed report".to_vec(),
    };
    let grant = Grant {
        principal: user,
        agent: Some(agent),
        usage: Usage::Once,
        expires_at: None,
        permission: Permission::Effect(effect.clone()),
    };
    let issued = work.execute(Command::Policy(task, &Policy::Grant(grant)))?;
    let proposal = Proposal {
        steps: vec![],
        effect: Some((GrantId(issued), effect.clone())),
    };
    let mut tool = work.via_agent(user, agent)?;
    tool.preview(issued, &proposal)?;
    let pending = tool.execute(Command::Policy(issued, &Policy::Propose(proposal.clone())))?;
    // Only after the user has confirmed this exact proposal in the trusted host.
    let approved = work.execute(Command::Policy(pending, &Policy::Approve(proposal)))?;
    let dispatch = Policy::Begin {
        approval: approved,
        effect,
    };
    let attempt = work.submit(CommandId::new(), Command::Policy(approved, &dispatch))?;
    assert_eq!(work.review(task.id)?.effects[0].state, EffectState::Unknown);
    // Simulate a provider confirmation. No service is contacted.
    let resolution = Policy::Resolve {
        attempt,
        result: Resolution::Confirmed,
    };
    work.execute(Command::Policy(attempt, &resolution))?;
    assert_eq!(
        work.review(task.id)?.effects[0].state,
        EffectState::Confirmed
    );
    Ok(())
}
