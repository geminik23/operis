use crate::Error;
use std::{fmt, str::FromStr};
use uuid::Uuid;

macro_rules! opaque_id {
    ($name:ident, $prefix:literal, $doc:literal) => {
        #[doc = $doc]
        #[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(Uuid);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}{}", $prefix, self.0)
            }
        }
    };
}

opaque_id!(
    TaskId,
    "task_",
    "Opaque work identity. Store the displayed string, not its components."
);
opaque_id!(
    CommandId,
    "cmd_",
    "Identity of one logical change, reusable for retries of that change only."
);
opaque_id!(
    ActorId,
    "actor_",
    "Workspace participant identity, not a credential."
);

impl TaskId {
    pub(crate) fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl ActorId {
    pub(crate) fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl CommandId {
    /// Allocate before the first submission and keep this ID until the outcome is known.
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for CommandId {
    fn default() -> Self {
        Self::new()
    }
}

// Only accept the canonical representation produced by Display, including the ID kind.
fn parse(value: &str, prefix: &str) -> Option<Uuid> {
    let text = value.strip_prefix(prefix)?;
    let id = Uuid::try_parse(text).ok()?;
    (!id.is_nil() && id.hyphenated().to_string() == text).then_some(id)
}

impl FromStr for TaskId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        parse(value, "task_").map(Self).ok_or(Error::InvalidTaskId)
    }
}

impl FromStr for ActorId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        parse(value, "actor_")
            .map(Self)
            .ok_or(Error::InvalidActorId)
    }
}

impl FromStr for CommandId {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        parse(value, "cmd_")
            .map(Self)
            .ok_or(Error::InvalidCommandId)
    }
}
