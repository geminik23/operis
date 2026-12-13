use crate::{Error, TaskId};

/// Links point from the work being edited to a child or prerequisite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub enum RelationKind {
    RequiredChild,
    OptionalChild,
    Prerequisite,
}

/// A child belongs to the containment graph; only required children and prerequisites block completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct Relation {
    pub kind: RelationKind,
    pub target: TaskId,
}

impl Relation {
    pub fn new(kind: RelationKind, target: TaskId) -> Self {
        Self { kind, target }
    }

    pub(crate) fn required(self) -> bool {
        self.kind != RelationKind::OptionalChild
    }

    pub(crate) fn child(self) -> bool {
        self.kind != RelationKind::Prerequisite
    }
}

/// Unfinished requirements. Hidden targets have neither IDs nor counts here.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Blockers {
    pub visible: Vec<Relation>,
    pub restricted: bool,
}

/// A host-owned reference, not an instruction to fetch data or grant access.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "sqlite", derive(serde::Serialize, serde::Deserialize))]
pub struct ExternalRef {
    source: String,
    key: String,
}

impl ExternalRef {
    /// Preserve both strings exactly. The host decides how to interpret them.
    pub fn new(source: &str, key: &str) -> Result<Self, Error> {
        if source.trim().is_empty() || key.trim().is_empty() {
            return Err(Error::InvalidReference);
        }
        Ok(Self {
            source: source.into(),
            key: key.into(),
        })
    }

    pub(crate) fn fingerprint(&self) -> [u8; 32] {
        // Frame the first component so adjacent opaque values cannot alias.
        let mut hash = blake3::Hasher::new();
        hash.update(&(self.source.len() as u64).to_le_bytes());
        hash.update(self.source.as_bytes());
        hash.update(self.key.as_bytes());
        hash.finalize().into()
    }

    pub fn source(&self) -> &str {
        &self.source
    }
    pub fn key(&self) -> &str {
        &self.key
    }
}
