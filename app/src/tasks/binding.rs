//! Authenticated task identity outlives the route used to reach the NAS.
use crate::{model::Task, proto::addr::Target};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize)]
pub(super) struct Binding {
    schema: u32,
    nas_id: String,
    uid: i64,
    nas_root: String,
    local_root: PathBuf,
    task_id: u32,
    #[serde(default)]
    legacy_route: Option<Target>,
    pub identity: String,
    pub connection_binding: String,
}

pub(super) fn local_root(path: &Path) -> Result<PathBuf, String> {
    let name = path.file_name().ok_or("本地同步根无效")?;
    let parent = path.parent().ok_or("本地同步根缺少父目录")?;
    Ok(std::fs::canonicalize(parent).map_err(|e| e.to_string())?.join(name))
}

pub(super) fn resolve(state: &Path, task: &Task, target: &Target, root: &Path,
    nas_id: &str, uid: i64) -> Result<Binding, String> {
    if uid <= 0 { return Err("任务缺少已认证账号身份".into()); }
    let path = state.join("binding.json");
    let binding = match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice::<Binding>(&bytes).map_err(|_| "任务身份记录损坏，保留基线和恢复事务")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let identity = format!("{}://{}:{}/{}", if target.https { "https" } else { "http" },
                target.host, target.port, task.nas_path);
            check_legacy_state(state, &identity, root)?;
            let connection_binding = serde_json::to_string(&(uid, &target.host, target.port,
                target.https, &task.nas_path, root, task.id)).map_err(|e| e.to_string())?;
            let binding = Binding { schema: 1, nas_id: nas_id.into(), uid, nas_root: task.nas_path.clone(),
                local_root: root.into(), task_id: task.id, legacy_route: nas_id.is_empty().then(|| target.clone()), identity, connection_binding };
            check_connection(state, &binding.connection_binding)?;
            crate::sync::runner::private_directory(state)?;
            crate::sync::runner::atomic_write(&path, &serde_json::to_vec(&binding).map_err(|e| e.to_string())?)?;
            binding
        }
        Err(e) => return Err(e.to_string()),
    };
    if binding.schema != 1 || binding.nas_id != nas_id || binding.uid != uid
        || binding.nas_root != task.nas_path || binding.local_root != root || binding.task_id != task.id
        || binding.identity.is_empty() {
        return Err("任务对应另一台 NAS、账号或同步根；基线和恢复事务已保留".into());
    }
    if nas_id.is_empty() && binding.legacy_route.as_ref() != Some(target) {
        return Err("旧服务端缺少 NAS 身份，无法证明地址变更；保留原任务".into());
    }
    let (saved_uid, _host, _port, _https, saved_nas, saved_local, saved_task):
        (i64, String, u16, bool, String, PathBuf, u32) = serde_json::from_str(&binding.connection_binding)
            .map_err(|_| "任务连接身份记录损坏")?;
    if saved_uid != uid || saved_nas != task.nas_path || saved_local != root || saved_task != task.id {
        return Err("任务连接身份与已认证账号不符".into());
    }
    check_legacy_state(state, &binding.identity, root)?;
    check_connection(state, &binding.connection_binding)?;
    Ok(binding)
}

/// Read-only handover check: an existing binding record must match the
/// authenticated account, NAS, root and task; without one, legacy state is
/// checked but nothing is written.
pub(crate) fn check_readonly(state: &Path, task_id: u32, nas_id: &str, uid: i64,
    nas_root: &str, root: &Path) -> Result<(), String> {
    if uid <= 0 { return Err("任务缺少已认证账号身份".into()); }
    let path = state.join("binding.json");
    match std::fs::read(&path) {
        Ok(bytes) => {
            let binding: Binding = serde_json::from_slice(&bytes)
                .map_err(|_| "任务身份记录损坏，保留基线和恢复事务")?;
            if binding.schema != 1 || binding.nas_id != nas_id || binding.uid != uid
                || binding.nas_root != nas_root || binding.local_root != root || binding.task_id != task_id
                || binding.identity.is_empty() {
                return Err("任务对应另一台 NAS、账号或同步根；基线和恢复事务已保留".into());
            }
            let (saved_uid, _host, _port, _https, saved_nas, saved_local, saved_task):
                (i64, String, u16, bool, String, PathBuf, u32) = serde_json::from_str(&binding.connection_binding)
                    .map_err(|_| "任务连接身份记录损坏")?;
            if saved_uid != uid || saved_nas != nas_root || saved_local != root || saved_task != task_id {
                return Err("任务连接身份与已认证账号不符".into());
            }
            check_legacy_state(state, &binding.identity, root)?;
            check_connection(state, &binding.connection_binding)?;
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // Fresh or legacy task: only verify existing legacy files against
            // this root, without creating a binding record.
            check_legacy_binding(state, root)
        }
        Err(e) => Err(e.to_string()),
    }
}

/// Without a binding record, existing legacy ledger/manifest must still be
/// attributable to this task's root; a fresh state has no such files.
fn check_legacy_binding(state: &Path, root: &Path) -> Result<(), String> {
    for (file, root_key) in [("ledger.json", "local_root"), ("cache/manifest.json", "mountpoint")] {
        match std::fs::read(state.join(file)) {
            Ok(bytes) => {
                let value: serde_json::Value = serde_json::from_slice(&bytes)
                    .map_err(|_| "旧任务基线损坏，拒绝迁移")?;
                if value[root_key].as_str() != root.to_str() {
                    return Err("旧任务缺少同一同步根的绑定证明；基线已保留".into());
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(())
}

fn check_connection(state: &Path, binding: &str) -> Result<(), String> {
    match std::fs::read(state.join("connection.json")) {
        Ok(bytes) => {
            let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| "原连接身份损坏，保留恢复记录")?;
            let fingerprint = value.get("fingerprint").or_else(|| value.get(0)).and_then(|v| v.as_str());
            if fingerprint != Some(crate::sync::remote::digest(binding.as_bytes()).as_str()) {
                return Err("原连接缺少同一账号/目录的绑定证明，保留 connid 和恢复记录".into());
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.to_string()),
    }
}

fn check_legacy_state(state: &Path, identity: &str, root: &Path) -> Result<(), String> {
    for (file, identity_key, root_key) in [("ledger.json", "identity", "local_root"),
        ("cache/manifest.json", "remote_identity", "mountpoint")] {
        match std::fs::read(state.join(file)) {
            Ok(bytes) => {
                let value: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| "旧任务基线损坏，拒绝迁移")?;
                if value[identity_key].as_str() != Some(identity)
                    || value[root_key].as_str() != root.to_str() {
                    return Err("旧任务缺少同一 NAS/账号/目录的绑定证明；基线已保留，请恢复原地址授权".into());
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {},
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Mode,Status};
    fn task(root:&Path)->Task {
        Task {id:7,nas_id:1,name:"binding fixture".into(),mode:Mode::TwoWay,
            nas_path:"/vol1/17/share".into(),pc_path:root.to_string_lossy().into(),
            status:Status::Paused,run_intent:Some(crate::model::RunIntent::Paused),open_cloud:false,
            preserve_remote_originals:true,conflict_preference:Default::default(),cache_limit_mib:0,
            is_init_sync:false,filter:Default::default(),remote:vec![],local:vec![]}
    }
    #[test]
    fn legacy_server_without_nas_id_keeps_same_route_and_refuses_alias_migration() {
        let dir=tempfile::tempdir().unwrap();let root=dir.path().join("files");std::fs::create_dir(&root).unwrap();
        let state=dir.path().join("state");std::fs::create_dir(&state).unwrap();let task=task(&root);
        let target=Target {host:"legacy.invalid".into(),port:5667,https:true};
        let binding=resolve(&state,&task,&target,&root,"",17).expect("old server must keep same-route tasks usable");
        assert_eq!(binding.identity,"https://legacy.invalid:5667//vol1/17/share");
        assert!(resolve(&state,&task,&target,&root,"",17).is_ok());
        let alias=Target {host:"alias.invalid".into(),..target};
        assert!(resolve(&state,&task,&alias,&root,"",17).is_err(),"missing NAS identity must never authorize migration");
    }

    #[test]
    fn authenticated_alias_keeps_exact_legacy_ledger_and_connection_binding() {
        let dir=tempfile::tempdir().unwrap(); let root=dir.path().join("files");std::fs::create_dir(&root).unwrap();
        let state=dir.path().join("state");std::fs::create_dir(&state).unwrap();let task=task(&root);
        let target=Target {host:"old.invalid".into(),port:5667,https:true};
        let identity="https://old.invalid:5667//vol1/17/share";
        let ledger=serde_json::json!({"identity":identity,"local_root":root,"pending_renames":{"doc":"unresolved"},"baseline":{"doc":{"local":null,"remote":null}}}).to_string();
        std::fs::write(state.join("ledger.json"),&ledger).unwrap();
        let binding=resolve(&state,&task,&target,&root,"nas",17).unwrap();
        let connection=serde_json::json!({"fingerprint":crate::sync::remote::digest(binding.connection_binding.as_bytes()),"connid":11,"ops":12}).to_string();
        std::fs::write(state.join("connection.json"),&connection).unwrap();
        let alias=Target {host:"new.invalid".into(),port:5666,https:false};
        let migrated=resolve(&state,&task,&alias,&root,"nas",17).unwrap();
        assert_eq!(migrated.identity,identity);assert_eq!(migrated.connection_binding,binding.connection_binding);
        assert_eq!(std::fs::read_to_string(state.join("ledger.json")).unwrap(),ledger);
        assert_eq!(std::fs::read_to_string(state.join("connection.json")).unwrap(),connection);
        assert_eq!(task.run_intent,Some(crate::model::RunIntent::Paused));
        let saved=std::fs::read(state.join("binding.json")).unwrap();
        for (sid,uid) in [("other-nas",17),("nas",18)] {
            assert!(resolve(&state,&task,&alias,&root,sid,uid).is_err());
            assert_eq!(std::fs::read(state.join("binding.json")).unwrap(),saved);
        }
    }
    #[test]
    fn missing_alias_proof_does_not_reset_legacy_ledger_or_connection() {
        let dir=tempfile::tempdir().unwrap();let root=dir.path().join("files");std::fs::create_dir(&root).unwrap();
        let state=dir.path().join("state");std::fs::create_dir(&state).unwrap();let task=task(&root);
        let target=Target {host:"new.invalid".into(),port:5667,https:true};
        let ledger=serde_json::json!({"identity":"https://old.invalid:5667//vol1/17/share","local_root":root}).to_string();
        std::fs::write(state.join("ledger.json"),&ledger).unwrap();std::fs::write(state.join("connection.json"),b"original").unwrap();
        assert!(resolve(&state,&task,&target,&root,"nas",17).is_err());
        assert_eq!(std::fs::read_to_string(state.join("ledger.json")).unwrap(),ledger);
        assert_eq!(std::fs::read(state.join("connection.json")).unwrap(),b"original");assert!(!state.join("binding.json").exists());
    }
}
