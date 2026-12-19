//! Durable, credential-free state for future verified NAS recycling.
use super::remote::RemoteEntry;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub fn schema_version() -> u32 {
    1
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecycleId(pub String);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecyclePhase {
    PreparingLocal,
    Queued,
    Sending,
    Checking,
    Recycled,
    RestoreQueued,
    RestoreSending,
    RestoreChecking,
    LocalRecycled,
    Restored,
    Cancelled,
    Conflict,
}
impl RecyclePhase {
    pub fn can_undo(&self) -> bool {
        matches!(self, Self::Queued | Self::LocalRecycled)
    }
    pub fn hides_source(&self) -> bool {
        !matches!(
            self,
            Self::PreparingLocal | Self::Restored | Self::Cancelled
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecycleContent {
    Placeholder,
    Cached,
    LocalEdit,
    LocalOnly,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RecycleCapabilities {
    pub recycle: bool,
    pub lookup: bool,
    pub restore: bool,
    pub read: bool,
}
impl RecycleCapabilities {
    pub fn cloud_ready(&self) -> bool {
        self.recycle && self.lookup && self.restore
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecycleOwner {
    pub task_id: u32,
    pub nas_id: String,
    pub uid: i64,
    pub nas_root: String,
    pub local_root: PathBuf,
    pub mount_id: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecoveryObject {
    pub ino: u64,
    pub device: u64,
    pub object_inode: u64,
    pub size: u64,
    pub ctime: (i64, i64),
    pub hash: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemoteTrashReceipt {
    pub owner: RecycleOwner,
    pub entry_id: String,
    pub original_path: String,
    pub expected: RemoteEntry,
    pub recycled_at_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecycleDirectory {
    pub path: String,
    pub ino: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecycleItem {
    pub path: String,
    pub ino: u64,
    pub alias_ino: u64,
    #[serde(default)]
    pub alias_parents: Vec<RecycleDirectory>,
    #[serde(default)]
    pub source_parents: Vec<RecycleDirectory>,
    pub edit_revision: u64,
    pub revision: u64,
    pub expected: Option<RemoteEntry>,
    pub content: RecycleContent,
    pub alias: String,
    pub object: Option<RecoveryObject>,
    pub phase: RecyclePhase,
    pub original_dirty: bool,
    pub receipt: Option<RemoteTrashReceipt>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RecycleRecord {
    pub id: RecycleId,
    pub owner: RecycleOwner,
    pub revision: u64,
    pub items: Vec<RecycleItem>,
    pub created_at_ms: u64,
    pub next_attempt_ms: u64,
    pub local_entry_cleared: bool,
}

#[cfg(test)]
mod tests;
