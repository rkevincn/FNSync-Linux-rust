//! Explicit desktop deletion: placeholders never acquire content for trash.
//! Only a durable, verified local recovery copy authorizes deleting local edits.
use super::local_trash::Trash;
use super::*;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
enum Phase {
    Preparing,
    Ready,
    Committed,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Transaction {
    id: String,
    root: String,
    trash: PathBuf,
    name: String,
    nodes: Vec<Node>,
    hashes: BTreeMap<String, String>,
    phase: Phase,
}

impl Transaction {
    pub(super) fn blocks(&self, path: &str) -> bool {
        self.phase != Phase::Committed
            && (names::within(path, &self.root) || names::within(&self.root, path))
    }
}

impl Store {
    pub(super) fn local_delete_busy(&self, path: &str) -> bool {
        self.manifest.local_deletes.iter().any(|t| t.blocks(path))
    }
}

fn eligible(s: &Store, path: &str) -> Result<Vec<Node>, String> {
    if s.stopping {
        return Err("EIO: 按需挂载已停止".into());
    }
    if s.mode != Mode::TwoWay || s.preserve_remote_originals {
        return Err("ENOTSUP: 当前同步模式不允许按需删除".into());
    }
    if path.is_empty() || !valid_relative(path) {
        return Err("EINVAL: 不允许删除同步根或无效路径".into());
    }
    let root = s.inode(path).ok_or("ENOENT: 文件不存在")?;
    let mut nodes: Vec<_> = s
        .manifest
        .nodes
        .values()
        .filter(|n| !n.deleted && names::within(&n.path, path))
        .cloned()
        .collect();
    if !nodes.iter().any(|n| n.ino == root) {
        return Err("ESTALE: 删除源项已变化".into());
    }
    for n in &nodes {
        check_node(s, n)?;
    }
    nodes.sort_by(|a, b| {
        b.path
            .matches('/')
            .count()
            .cmp(&a.path.matches('/').count())
            .then_with(|| a.path.cmp(&b.path))
    });
    Ok(nodes)
}

fn check_node(s: &Store, n: &Node) -> Result<(), String> {
    s.check_automatic_mutation(&n.path)?;
    if n.local_only
        || s.sync_filter
            .as_ref()
            .is_some_and(|f| f.exclude(&n.path, (!n.is_dir).then_some(n.size)).is_some())
    {
        return Err("ENOTSUP: 选择含排除项，原目录已保留".into());
    }
    if s.open.get(&n.ino).copied().unwrap_or(0) > 0
        || s.downloading.contains(&n.ino)
        || s.uploading.contains(&n.ino)
        || s.pending_name(&n.path)
    {
        return Err("EBUSY: 文件正在打开、传输或改名，原目录已保留".into());
    }
    if !n.is_dir && !n.cached && (n.dirty || n.conflict || n.unbased || n.baseline.is_none()) {
        return Err("EIO: 本地内容缺少完整缓存，原项已保留".into());
    }
    if !n.is_dir && n.cached {
        object_stamp(&s.object(n.ino), n.size)?;
    }
    Ok(())
}

type ObjectStamp = (u64, u64, u64, i64, i64);
fn object_stamp(path: &Path, size: u64) -> Result<ObjectStamp, String> {
    let m = fs::symlink_metadata(path).map_err(io)?;
    if !m.is_file() || m.file_type().is_symlink() || m.len() != size {
        return Err("EIO: 本地缓存类型或长度不符，源项已保留".into());
    }
    Ok((m.dev(), m.ino(), m.len(), m.ctime(), m.ctime_nsec()))
}

fn unchanged(a: &Node, b: &Node) -> bool {
    a.ino == b.ino
        && a.path == b.path
        && a.is_dir == b.is_dir
        && a.size == b.size
        && a.baseline == b.baseline
        && a.cached == b.cached
        && a.dirty == b.dirty
        && a.edit_revision == b.edit_revision
        && a.deleted == b.deleted
        && a.conflict == b.conflict
        && a.unbased == b.unbased
        && a.local_only == b.local_only
        && a.perm == b.perm
}

fn validate_scope(s: &Store, guards: &[Node]) -> Result<(), String> {
    if guards.iter().any(|expected| {
        s.inode(&expected.path) != Some(expected.ino)
            || !s
                .node(expected.ino)
                .is_ok_and(|now| unchanged(expected, now))
    }) {
        return Err("ESTALE: 所选目录或子项已被替换，新内容已保留".into());
    }
    Ok(())
}

fn validate(s: &Store, nodes: &[Node], root: &str) -> Result<(), String> {
    if s.stopping || s.mode != Mode::TwoWay || s.preserve_remote_originals {
        return Err("EBUSY: 删除准备期间任务状态已变化，源项已保留".into());
    }
    let current: Vec<_> = s
        .manifest
        .nodes
        .values()
        .filter(|n| !n.deleted && names::within(&n.path, root))
        .collect();
    if current.len() != nodes.len()
        || nodes.iter().any(|n| {
            s.inode(&n.path) != Some(n.ino)
                || !s.node(n.ino).is_ok_and(|now| unchanged(n, now))
                || s.open.get(&n.ino).copied().unwrap_or(0) > 0
                || s.downloading.contains(&n.ino)
                || s.uploading.contains(&n.ino)
                || s.pending_name(&n.path)
                || s.manifest
                    .name_issues
                    .keys()
                    .any(|p| names::within(&n.path, p))
        })
    {
        return Err("ESTALE: 删除准备期间源项已变化，源项和已保存副本均保留".into());
    }
    Ok(())
}

pub(super) type Removed = Vec<(u64, u64, String)>;
fn commit(s: &mut Store, nodes: &[Node], root: &str, id: Option<&str>) -> Result<Removed, String> {
    crate::traffic::checkpoint().map_err(|e| e.to_string())?;
    validate(s, nodes, root)?;
    let before = s.manifest.clone();
    let mut removed = Vec::new();
    for n in nodes {
        let (parent, name) = n.path.rsplit_once('/').unwrap_or(("", &n.path));
        // Resolve parent identities before removing any nodes.
        let parent = if parent.is_empty() {
            1
        } else {
            before
                .nodes
                .values()
                .find(|p| !p.deleted && p.path == parent)
                .map_or(1, |p| p.ino)
        };
        removed.push((n.ino, parent, name.into()));
        if let Some(expected) = &n.baseline {
            if !s
                .manifest
                .deletes
                .iter()
                .any(|d| d.path == n.path && d.expected == *expected)
            {
                s.manifest.deletes.push(PendingDelete {
                    path: n.path.clone(),
                    expected: expected.clone(),
                });
            }
        }
        let node = s.manifest.nodes.get_mut(&n.ino).unwrap();
        node.deleted = true;
        node.dirty = false;
    }
    if let Some(id) = id {
        s.manifest
            .local_deletes
            .iter_mut()
            .find(|t| t.id == id)
            .ok_or("EIO: 本地回收事务缺失")?
            .phase = Phase::Committed;
    }
    s.remote_revision = s.remote_revision.wrapping_add(1);
    if let Err(e) = s.save() {
        s.manifest = before;
        return Err(e);
    }
    for n in nodes {
        s.report.event(&n.path, "local-delete");
    }
    Ok(removed)
}

/// A test override provides an isolated trash; the production caller always
/// chooses a real freedesktop location. No operation enters the FUSE source.
fn run_complete(
    store: &Arc<Mutex<Store>>,
    path: &str,
    trash_override: Option<&Path>,
    guards: &[Node],
) -> Result<Removed, String> {
    let (nodes, cache, mountpoint, stamps) = {
        let mut s = lock(store)?;
        validate_scope(&s, guards)?;
        let nodes = eligible(&s, path)?;
        if !nodes.iter().any(|n| !n.is_dir && n.cached) {
            return commit(&mut s, &nodes, path, None);
        }
        let stamps: BTreeMap<_, _> = nodes
            .iter()
            .filter(|n| !n.is_dir && n.cached)
            .map(|n| object_stamp(&s.object(n.ino), n.size).map(|stamp| (n.ino, stamp)))
            .collect::<Result<_, _>>()?;
        (
            nodes,
            s.cache.clone(),
            PathBuf::from(&s.manifest.mountpoint),
            stamps,
        )
    };
    let trash_path = match trash_override {
        Some(p) => p.to_owned(),
        None => local_trash::choose(&mountpoint)?,
    };
    if trash_path.starts_with(&mountpoint) || trash_path.starts_with(&cache) {
        return Err("EINVAL: 回收站不能位于同步目录或缓存内".into());
    }
    let trash = Trash::open(&trash_path)?;
    let id = crate::sync::client::uuid()?;
    let basename: String = path.rsplit('/').next().unwrap().chars().take(40).collect();
    let name = format!("fnsync-{id}-{basename}");
    let txn = Transaction {
        id: id.clone(),
        root: path.into(),
        trash: trash_path,
        name,
        nodes: nodes.clone(),
        hashes: BTreeMap::new(),
        phase: Phase::Preparing,
    };
    {
        let mut s = lock(store)?;
        validate_scope(&s, guards)?;
        validate(&s, &nodes, path)?;
        if s.local_delete_busy(path) {
            return Err("EBUSY: 本地回收事务待恢复".into());
        }
        s.manifest.local_deletes.push(txn.clone());
        if let Err(e) = s.save() {
            s.manifest.local_deletes.pop();
            return Err(e);
        }
    }
    let is_dir = nodes.iter().find(|n| n.path == path).unwrap().is_dir;
    let prepared = (|| {
        trash.prepare(&id, is_dir)?;
        let mut hashes = BTreeMap::new();
        for n in nodes.iter().filter(|n| !n.is_dir && n.cached) {
            crate::traffic::checkpoint().map_err(|e| e.to_string())?;
            let relative = if is_dir {
                &n.path[path.len() + 1..]
            } else {
                ""
            };
            let hash = trash.copy(
                &id,
                relative,
                &cache.join("objects").join(n.ino.to_string()),
                n.perm,
            )?;
            hashes.insert(relative.into(), hash);
        }
        {
            let mut s = lock(store)?;
            validate_scope(&s, guards)?;
            validate(&s, &nodes, path)?;
            for n in nodes.iter().filter(|n| !n.is_dir && n.cached) {
                if object_stamp(&s.object(n.ino), n.size)? != stamps[&n.ino] {
                    return Err("ESTALE: 本地对象在回收期间已变化，源项已保留".into());
                }
            }
            let before = s.manifest.clone();
            let t = s
                .manifest
                .local_deletes
                .iter_mut()
                .find(|t| t.id == id)
                .ok_or("EIO: 本地回收事务缺失")?;
            t.hashes = hashes.clone();
            t.phase = Phase::Ready;
            if let Err(e) = s.save() {
                s.manifest = before;
                return Err(e);
            }
        }
        let receipt =
            trash.publish_checked(&id, &txn.name, &mountpoint.join(path), is_dir, &hashes)?;
        let mut s = lock(store)?;
        validate_scope(&s, guards)?;
        for n in nodes.iter().filter(|n| !n.is_dir && n.cached) {
            if object_stamp(&s.object(n.ino), n.size)? != stamps[&n.ino] {
                return Err("ESTALE: 本地内容在提交前已变化，源项与回收副本均保留".into());
            }
        }
        trash.validate_receipt(&txn.name, is_dir, &receipt)?;
        commit(&mut s, &nodes, path, Some(&id))
    })();
    if prepared.is_err() {
        let preparing = lock(store)?
            .manifest
            .local_deletes
            .iter()
            .any(|t| t.id == id && t.phase == Phase::Preparing);
        if preparing {
            let mut s = lock(store)?;
            let before = s.manifest.clone();
            s.manifest.local_deletes.retain(|t| t.id != id);
            if s.save().is_err() {
                s.manifest = before;
            }
            s.report.notice(
                path,
                "local-delete-retained",
                format!(
                    "原项已保留；未完成回收暂存保留在 {}",
                    txn.trash
                        .join("files")
                        .join(format!(".fnsync-{id}"))
                        .display()
                ),
            );
        }
    }
    prepared
}

pub(super) struct Outcome {
    pub removed: Removed,
    pub partial: Option<String>,
}

/// A blocked child does not prevent independent siblings from being deleted.
/// Each successful subtree has its own durable recovery transaction; parents
/// remain visible until every child has succeeded.
pub(super) fn run(
    store: &Arc<Mutex<Store>>,
    path: &str,
    trash_override: Option<&Path>,
) -> Result<Outcome, String> {
    run_scoped(store, path, trash_override, &[])
}

fn run_scoped(
    store: &Arc<Mutex<Store>>,
    path: &str,
    trash_override: Option<&Path>,
    previous_guards: &[Node],
) -> Result<Outcome, String> {
    crate::traffic::checkpoint().map_err(|e| e.to_string())?;
    if path.is_empty() || !valid_relative(path) {
        return Err("EINVAL: 不允许删除同步根或无效路径".into());
    }
    let (children, root) = {
        let s = lock(store)?;
        validate_scope(&s, previous_guards)?;
        let root = s.node(s.inode(path).ok_or("ENOENT: 文件不存在")?)?.clone();
        let children = match eligible(&s, path) {
            Ok(_) => None,
            Err(error) => {
                if s.stopping
                    || s.mode != Mode::TwoWay
                    || s.preserve_remote_originals
                    || path.is_empty()
                    || !valid_relative(path)
                {
                    return Err(error);
                }
                let root = s.node(s.inode(path).ok_or("ENOENT: 文件不存在")?)?;
                if !root.is_dir {
                    return Err(error);
                }
                check_node(&s, root)?;
                let children: Vec<_> = s
                    .manifest
                    .nodes
                    .values()
                    .filter(|n| {
                        !n.deleted
                            && n.path
                                .rsplit_once('/')
                                .is_some_and(|(parent, _)| parent == path)
                    })
                    .cloned()
                    .collect();
                if children.is_empty() {
                    return Err(error);
                }
                Some(children)
            }
        };
        (children, root)
    };
    let mut guards = previous_guards.to_vec();
    guards.push(root);
    let Some(children) = children else {
        return run_complete(store, path, trash_override, &guards).map(|removed| Outcome {
            removed,
            partial: None,
        });
    };
    let mut removed = Vec::new();
    let mut failures = Vec::new();
    for child in children {
        if let Err(e) = crate::traffic::checkpoint() {
            failures.push(e.to_string());
            break;
        }
        let mut child_guards = guards.clone();
        child_guards.push(child.clone());
        match run_scoped(store, &child.path, trash_override, &child_guards) {
            Ok(outcome) => {
                removed.extend(outcome.removed);
                if let Some(e) = outcome.partial {
                    failures.push(e);
                }
            }
            Err(e) => failures.push(format!("{}: {e}", child.path)),
        }
    }
    if failures.is_empty() {
        match run_complete(store, path, trash_override, &guards) {
            Ok(parent) => removed.extend(parent),
            Err(e) => failures.push(e),
        }
    }
    let partial = (!failures.is_empty()).then(|| {
        format!(
            "部分完成：已登记删除 {} 项；父目录和未完成项已保留。{}",
            removed.len(),
            failures.join("；")
        )
    });
    if let Some(message) = &partial {
        lock(store)?.report.error(path, message.clone());
    }
    Ok(Outcome { removed, partial })
}

/// Recovery never infers consent to delete a possibly newer source. A ready
/// recovery copy is published once, while an uncommitted source stays visible.
pub(super) fn recover(s: &mut Store) -> Result<(), String> {
    for t in s.manifest.local_deletes.clone() {
        if !valid_relative(&t.root)
            || t.id.len() != 36
            || !t.id.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
            || !t.name.starts_with(&format!("fnsync-{}-", t.id))
            || t.name.contains('/')
            || t.trash.starts_with(Path::new(&s.manifest.mountpoint))
            || t.trash.starts_with(&s.cache)
        {
            return Err("EIO: 本地回收恢复记录无效，缓存已保留".into());
        }
        let result = match t.phase {
            Phase::Committed => Ok(()),
            // Partial writes have no durable hash/identity proof. Retain them
            // rather than deleting whatever now occupies the staging name.
            Phase::Preparing => Ok(()),
            Phase::Ready => Trash::open(&t.trash).and_then(|trash| {
                trash.publish(
                    &t.id,
                    &t.name,
                    &Path::new(&s.manifest.mountpoint).join(&t.root),
                    t.nodes.iter().any(|n| n.path == t.root && n.is_dir),
                    &t.hashes,
                )
            }),
        };
        match result {
            Ok(()) => {
                let before = s.manifest.clone();
                s.manifest.local_deletes.retain(|entry| entry.id != t.id);
                if let Err(e) = s.save() {
                    s.manifest = before;
                    return Err(e);
                }
                if t.phase != Phase::Committed {
                    s.report.notice(
                        &t.root,
                        "local-delete-recovered",
                        if t.phase == Phase::Preparing {
                            format!(
                                "删除准备被中断，原项已保留；未核实暂存保留在 {}",
                                t.trash
                                    .join("files")
                                    .join(format!(".fnsync-{}", t.id))
                                    .display()
                            )
                        } else {
                            "删除准备被中断，原项已保留；完整本地副本仍可回收".into()
                        },
                    );
                }
            }
            Err(e) => s.report.error(&t.root, format!("本地回收事务待恢复：{e}")),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_demand_delete_ready_recovery_keeps_source_and_publishes_once() {
        let (mount, cache, remote, temp) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        s.hydrate(ino).unwrap();
        let trash_path = temp.path().join("Trash");
        let trash = Trash::open(&trash_path).unwrap();
        let id = crate::sync::client::uuid().unwrap();
        let name = format!("fnsync-{id}-old");
        trash.prepare(&id, false).unwrap();
        let hash = trash.copy(&id, "", &s.object(ino), 0o600).unwrap();
        let hashes = BTreeMap::from([(String::new(), hash)]);
        s.manifest.local_deletes.push(Transaction {
            id: id.clone(),
            root: "old".into(),
            trash: trash_path.clone(),
            name: name.clone(),
            nodes: vec![s.node(ino).unwrap().clone()],
            hashes: hashes.clone(),
            phase: Phase::Ready,
        });
        s.save().unwrap();
        // The process died after data publication, before its local tombstone.
        trash
            .publish(&id, &name, &mount.join("old"), false, &hashes)
            .unwrap();
        drop(s);
        let recovered = Store::load(&mount, &cache, remote.clone()).unwrap();
        assert_eq!(recovered.inode("old"), Some(ino));
        assert!(recovered.manifest.deletes.is_empty());
        assert!(recovered.manifest.local_deletes.is_empty());
        assert_eq!(
            fs::read(trash_path.join("files").join(&name)).unwrap(),
            b"data"
        );
        drop(recovered);
        let _ = Store::load(&mount, &cache, remote).unwrap();
        assert_eq!(fs::read_dir(trash_path.join("files")).unwrap().count(), 1);
    }

    #[test]
    fn on_demand_delete_committed_recovery_does_not_recreate_cleared_trash() {
        let (mount, cache, remote, temp) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        s.hydrate(ino).unwrap();
        let store = Arc::new(Mutex::new(s));
        let trash = temp.path().join("Trash");
        run(&store, "old", Some(&trash)).unwrap();
        fs::remove_dir_all(&trash).unwrap();
        drop(store);
        let recovered = Store::load(&mount, &cache, remote).unwrap();
        assert!(recovered.inode("old").is_none());
        assert_eq!(recovered.manifest.deletes.len(), 1);
        assert!(recovered.manifest.local_deletes.is_empty());
        assert!(!trash.exists());
    }

    #[test]
    fn on_demand_delete_old_manifest_without_journal_is_compatible() {
        let (mount, cache, remote, _temp) = super::super::tests::quota_fixture();
        let s = Store::load(&mount, &cache, remote.clone()).unwrap();
        let mut old = serde_json::to_value(&s.manifest).unwrap();
        old.as_object_mut().unwrap().remove("local_deletes");
        persist(
            &cache.join("manifest.json"),
            &serde_json::to_vec(&old).unwrap(),
        )
        .unwrap();
        drop(s);
        let recovered = Store::load(&mount, &cache, remote).unwrap();
        assert!(recovered.inode("old").is_some());
        assert!(recovered.manifest.local_deletes.is_empty());
    }

    #[test]
    fn on_demand_delete_partial_scope_rejects_replaced_child() {
        let (mount, cache, remote, temp) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        let original = s.node(s.inode("old").unwrap()).unwrap().clone();
        s.manifest.nodes.get_mut(&original.ino).unwrap().deleted = true;
        let replacement = s.insert("old".into(), false, original.baseline.clone());
        let store = Arc::new(Mutex::new(s));
        assert!(run_scoped(&store, "old", Some(&temp.path().join("Trash")), &[original]).is_err());
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("old"), Some(replacement));
        assert!(s.manifest.deletes.is_empty());
    }

    #[test]
    fn on_demand_delete_partial_scope_rejects_replaced_parent() {
        let (mount, cache, remote, temp) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote).unwrap();
        let root = s.insert("folder".into(), true, None);
        let original = s.node(root).unwrap().clone();
        s.manifest.nodes.get_mut(&root).unwrap().path = "moved".into();
        let replacement = s.insert("folder".into(), true, None);
        let child = s.insert(
            "folder/new".into(),
            false,
            s.node(s.inode("old").unwrap()).unwrap().baseline.clone(),
        );
        let store = Arc::new(Mutex::new(s));
        assert!(run_scoped(
            &store,
            "folder/new",
            Some(&temp.path().join("Trash")),
            &[original]
        )
        .is_err());
        let s = lock(&store).unwrap();
        assert_eq!(s.inode("folder"), Some(replacement));
        assert_eq!(s.inode("folder/new"), Some(child));
        assert!(s.manifest.deletes.is_empty());
    }

    #[test]
    fn on_demand_delete_preparing_recovery_keeps_ambiguous_stage() {
        let (mount, cache, remote, temp) = super::super::tests::quota_fixture();
        let mut s = Store::load(&mount, &cache, remote.clone()).unwrap();
        let ino = s.inode("old").unwrap();
        let id = crate::sync::client::uuid().unwrap();
        let trash = temp.path().join("Trash");
        let _ = Trash::open(&trash).unwrap();
        let stage = trash.join("files").join(format!(".fnsync-{id}"));
        fs::write(&stage, b"replacement must stay").unwrap();
        s.manifest.local_deletes.push(Transaction {
            id: id.clone(),
            root: "old".into(),
            trash,
            name: format!("fnsync-{id}-old"),
            nodes: vec![s.node(ino).unwrap().clone()],
            hashes: BTreeMap::new(),
            phase: Phase::Preparing,
        });
        s.save().unwrap();
        drop(s);
        let recovered = Store::load(&mount, &cache, remote).unwrap();
        assert_eq!(recovered.inode("old"), Some(ino));
        assert!(recovered.manifest.local_deletes.is_empty());
        assert_eq!(fs::read(stage).unwrap(), b"replacement must stay");
    }
}
