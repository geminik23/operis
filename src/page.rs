use crate::{ActorId, Error, Task, TaskId, store::Caller};

/// A continuation for the same workspace, principal and intermediary. Not a snapshot or a grant.
#[derive(Clone, PartialEq, Eq)]
pub struct Cursor {
    workspace: ActorId,
    caller: Caller,
    goal: String,
    id: TaskId,
}

impl std::fmt::Debug for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Cursor(..)")
    }
}

/// Owned tasks and the total visible count before the cursor and limit are applied.
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    pub items: Vec<Task>,
    pub total: usize,
    pub next: Option<Cursor>,
}

impl Page {
    pub(crate) fn check(
        workspace: ActorId,
        caller: Caller,
        limit: usize,
        after: Option<&Cursor>,
    ) -> Result<Option<(&str, TaskId)>, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::InvalidPageSize);
        }
        match after {
            None => Ok(None),
            Some(c) if c.workspace == workspace && c.caller == caller => Ok(Some((&c.goal, c.id))),
            _ => Err(Error::InvalidCursor),
        }
    }

    pub(crate) fn finish(
        workspace: ActorId,
        caller: Caller,
        limit: usize,
        total: usize,
        mut items: Vec<Task>,
    ) -> Self {
        let next = (items.len() > limit).then(|| {
            items.truncate(limit);
            let last = &items[limit - 1];
            Cursor {
                workspace,
                caller,
                goal: last.goal.clone(),
                id: last.version.id,
            }
        });
        Self { items, total, next }
    }
}
