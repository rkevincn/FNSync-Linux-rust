//! Operation identity and durable outcomes shared by both sync engines.
use super::remote::RemoteEntry;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameOperationId(pub String);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameReceipt(pub String);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RenameKind {
    CaseOptimization,
    UserRepair,
    NativeMove,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RenamePhase {
    Queued,
    Prepared,
    Submitting,
    Submitted,
    Verified,
    CancelledNoSend,
    CleanupOnly,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LocalObjectIdentity {
    FuseInode(u64),
    Native {
        device: u64,
        inode: u64,
        created: Option<(u64, u32)>,
        changed: (i64, i64),
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameIntent {
    pub id: RenameOperationId,
    pub local_current: String,
    pub remote_from: String,
    pub to: String,
    pub object: LocalObjectIdentity,
    pub expected: RemoteEntry,
    pub kind: RenameKind,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub remote_parents: std::collections::BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedRename {
    pub operation_id: Option<RenameOperationId>,
    pub from: String,
    pub to: String,
    pub receipt: Option<RenameReceipt>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NoSendReason {
    ExperimentalDisabled,
    PolicyChanged,
    SourceChanged,
    TargetExists,
    LocalIdentityChanged,
    Unsupported,
    Busy,
    NameConflict(String),
    ModeDenied,
    PreflightFailed(String),
    PersistFailed(String),
    AuthoritativeReject(i64),
}

impl std::fmt::Display for NoSendReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ExperimentalDisabled => f.write_str("实验性远端改名已关闭"),
            Self::PolicyChanged => f.write_str("名称策略已改变"),
            Self::SourceChanged => f.write_str("提交前改名源或其子树已变化"),
            Self::TargetExists => f.write_str("改名目标已存在"),
            Self::LocalIdentityChanged => f.write_str("本地改名源身份已变化"),
            Self::Unsupported => f.write_str("远端不支持安全改名"),
            Self::Busy => f.write_str("另一个改名操作仍在处理"),
            Self::NameConflict(detail) | Self::PreflightFailed(detail) | Self::PersistFailed(detail) => f.write_str(detail),
            Self::ModeDenied => f.write_str("当前同步模式不能提交改名"),
            Self::AuthoritativeReject(errno) => write!(f, "NAS 拒绝改名，errno={errno}"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CleanupState {
    Complete,
    RetryOwnedArtifacts,
}

#[derive(Clone, Debug)]
pub struct VerifiedRename {
    pub operation: RenameOperationId,
    pub entry: RemoteEntry,
    pub receipt: RenameReceipt,
}

#[derive(Clone, Debug)]
pub enum RenameOutcome {
    LocalOnly,
    NotSubmitted { reason: NoSendReason, cleanup: CleanupState },
    Pending { operation: RenameOperationId, detail: String },
    Verified(VerifiedRename),
}

pub enum LegacyRenameRecovery {
    Verified(RemoteEntry, RenameReceipt),
    NotSubmitted { reason: NoSendReason, cleanup: CleanupState },
}

impl RenameOutcome {
    pub fn not_submitted(reason: NoSendReason) -> Self {
        Self::NotSubmitted { reason, cleanup: CleanupState::Complete }
    }
}

#[derive(Clone, Debug)]
pub struct RepairSelection {
    pub object: LocalObjectIdentity,
    pub from: String,
    pub target: String,
}

#[derive(Clone, Debug)]
pub struct ObservedNameDecision {
    pub issue_id: String,
    pub original: String,
    pub observed: String,
    pub confirmed_tree: std::collections::BTreeMap<String, RemoteEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum NameIssueState {
    Collision,
    Legacy,
    NotSubmitted,
    Pending,
    Cleanup,
}

#[derive(Clone, Debug, Serialize)]
pub struct NameIssue {
    pub from: String,
    pub to: Option<String>,
    pub detail: String,
    pub state: NameIssueState,
    pub object: Option<LocalObjectIdentity>,
    pub repair_allowed: bool,
    pub adopt_allowed: bool,
    pub local_restore_allowed: bool,
    pub ordinary_continue_allowed: bool,
    pub enabled: bool,
    /// Only a confirmed filtered move whose source and target are both gone
    /// may delete the single remote original, after an explicit approval.
    pub remote_delete_allowed: bool,
    pub remote_delete_plan_id: Option<String>,
}

#[derive(Clone, Debug)]
pub enum NameRecoveryAction {
    Retry,
    RestoreLocal,
    ContinueOrdinary,
    Export,
    /// One-shot confirmation bound to a plan id from the name issue list.
    DeleteRemote { plan_id: String },
}
