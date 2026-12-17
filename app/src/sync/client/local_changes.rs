//! Local publications excluded from NAS event pulls must still reach peer tasks.
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, BTreeSet, VecDeque}, fs::OpenOptions, os::{fd::AsRawFd, unix::fs::OpenOptionsExt}, path::PathBuf};

const HISTORY: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::sync) struct Cursor { generation: String, sequence: u64 }

pub(in crate::sync) struct Observation {
    pub cursor: Cursor,
    pub paths: BTreeSet<String>,
    pub full: bool,
    pub pending: bool,
    /// Only newly published paths wake a delayed signature. A replay of an
    /// unresolved publication still invalidates the positive cache.
    pub new_changes: super::Changes,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    generation: String,
    sequence: u64,
    floor: u64,
    events: VecDeque<(u64, String)>,
    pending: BTreeMap<String, String>,
}

pub(in crate::sync) struct Journal { path: PathBuf }

impl Journal {
    pub fn at(path: PathBuf) -> Self { Self { path } }

    fn locked<T>(&self, work: impl FnOnce(&mut Stored) -> Result<(T, bool), String>) -> Result<T, String> {
        let guard=OpenOptions::new().create(true).truncate(false).read(true).write(true).mode(0o600)
            .custom_flags(libc::O_NOFOLLOW).open(self.path.with_extension("guard")).map_err(|e|e.to_string())?;
        if unsafe {libc::flock(guard.as_raw_fd(),libc::LOCK_EX)}!=0 {return Err("本机变化日志锁不可用".into());}
        let (mut stored, fresh)=match std::fs::read(&self.path) {
            Ok(bytes) => {
                if bytes.len()>4*1024*1024 {return Err("本机变化日志过长".into());}
                let stored:Stored=serde_json::from_slice(&bytes).map_err(|_|"本机变化日志损坏，保留同步视图")?;
                if stored.generation.is_empty() || stored.floor>stored.sequence || stored.events.len()>HISTORY
                    || stored.events.iter().any(|(sequence,path)|*sequence<=stored.floor||*sequence>stored.sequence||!super::valid_absolute(path))
                    || stored.pending.values().any(|path|!super::valid_absolute(path)) {
                    return Err("本机变化日志记录无效".into());
                }
                (stored,false)
            }
            Err(error) if error.kind()==std::io::ErrorKind::NotFound => (Stored {generation:super::uuid()?,sequence:0,floor:0,
                events:VecDeque::new(),pending:BTreeMap::new()},true),
            Err(error) => return Err(error.to_string()),
        };
        let (result,dirty)=work(&mut stored)?;
        if fresh||dirty {crate::sync::runner::atomic_write(&self.path,&serde_json::to_vec(&stored).map_err(|e|e.to_string())?)?;}
        drop(guard);Ok(result)
    }

    fn append(stored: &mut Stored, path: &str) -> Result<(), String> {
        stored.sequence=stored.sequence.checked_add(1).ok_or("本机变化序号耗尽")?;
        stored.events.push_back((stored.sequence,path.into()));
        while stored.events.len()>HISTORY {stored.floor=stored.events.pop_front().unwrap().0;}
        Ok(())
    }

    pub fn begin(&self, owner: &str, path: &str) -> Result<(), String> {
        if owner.is_empty()||!super::valid_absolute(path) {return Err("本机发布路径无效".into());}
        self.locked(|stored| {
            if let Some(previous)=stored.pending.get(owner) {
                return if previous==path {Ok(((),false))} else {Err("本机发布标识对应其它路径".into())};
            }
            if stored.pending.len()>=1024 {return Err("本机未决发布过多，请先恢复提交".into());}
            stored.pending.insert(owner.into(),path.into());Self::append(stored,path)?;Ok(((),true))
        })
    }

    pub fn finish(&self, owner: &str, path: &str) -> Result<(), String> {
        self.locked(|stored| {
            if let Some(previous)=stored.pending.get(owner) {
                if previous!=path {return Err("本机发布完成路径不符".into());}
                stored.pending.remove(owner);Self::append(stored,path)?;Ok(((),true))
            } else {Ok(((),false))}
        })
    }

    pub fn finish_owner(&self, owner: &str) -> Result<(), String> {
        self.locked(|stored| {
            if let Some(path)=stored.pending.remove(owner) {Self::append(stored,&path)?;Ok(((),true))}
            else {Ok(((),false))}
        })
    }

    #[cfg(test)]
    pub fn observe(&self, cursor: Option<&Cursor>, root: &str) -> Result<Observation, String> {
        self.observe_for_scan(cursor, root, None)
    }

    fn observe_for_scan(&self, cursor: Option<&Cursor>, root: &str, seen: Option<&Cursor>) -> Result<Observation, String> {
        self.locked(|stored| {
            let valid_cursor = |cursor: &&Cursor| {
                cursor.generation == stored.generation
                    && (stored.floor..=stored.sequence).contains(&cursor.sequence)
            };
            let valid = cursor.filter(valid_cursor);
            let mut full = (cursor.is_some() && valid.is_none()) || (cursor.is_none() && stored.floor > 0);
            let mut new_changes = super::Changes {
                full: seen.is_some() && seen.filter(valid_cursor).is_none(),
                ..Default::default()
            };
            let mut paths = BTreeSet::new();
            let mut pending = false;
            let mut record = |path: &str, unresolved: bool, fresh: bool| {
                if path == root || root.strip_prefix(path).is_some_and(|suffix| suffix.starts_with('/')) {
                    full = true;
                    new_changes.full |= fresh;
                } else if super::checked_path(root, path).is_ok() {
                    let relative = &path[root.len() + 1..];
                    paths.insert(relative.into());
                    if fresh { new_changes.paths.insert(relative.into()); }
                } else {
                    return;
                }
                pending |= unresolved;
            };
            for (sequence, path) in &stored.events {
                if valid.is_none_or(|cursor| *sequence > cursor.sequence) {
                    record(path, false, seen.is_some_and(|last| *sequence > last.sequence));
                }
            }
            for path in stored.pending.values() { record(path, true, false); }
            let cursor = Cursor { generation: stored.generation.clone(), sequence: stored.sequence };
            Ok((Observation { cursor, paths, full, pending, new_changes }, false))
        })
    }
}

impl super::SyncClient {
    pub(super) fn local_journal(&self) -> Result<Journal,String> {
        let route=self.login.info.machine_id.is_empty().then_some((&self.login.target.host,self.login.target.port,self.login.target.https));
        let identity=serde_json::to_vec(&(&self.login.info.machine_id,self.login.uid(),&self.login.device_id,route)).map_err(|e|e.to_string())?;
        let directory=self.login.account.settings_path_for_local_changes()?.join("local-publications");
        crate::sync::runner::private_directory(&directory)?;
        Ok(Journal::at(directory.join(format!("{}.json",crate::sync::remote::digest(&identity)))))
    }

    pub(in crate::sync) fn local_publications(&self, cursor: Option<&Cursor>, seen: Option<&Cursor>) -> Result<Observation,String> {
        self.local_journal()?.observe_for_scan(cursor, &self.root, seen)
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_change_journal_keeps_pending_writes_visible_across_restart() {
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("local.json");
        let journal=Journal::at(path.clone());let initial=journal.observe(None,"/share").unwrap();
        assert!(!initial.full && initial.paths.is_empty());
        journal.begin("owner-a","/share/a").unwrap();
        let pending=journal.observe(Some(&initial.cursor),"/share").unwrap();assert!(pending.paths.contains("a"));
        let reopened=Journal::at(path);let still_pending=reopened.observe(Some(&pending.cursor),"/share").unwrap();
        assert!(still_pending.paths.contains("a"),"checkpoint must not consume an unresolved publication");
        reopened.finish("owner-a","/share/a").unwrap();
        let completed=reopened.observe(Some(&still_pending.cursor),"/share").unwrap();assert!(completed.paths.contains("a"));
        assert!(reopened.observe(Some(&completed.cursor),"/share").unwrap().paths.is_empty());
    }

    #[test]
    fn local_change_journal_scopes_roots_and_handles_compaction_or_corruption() {
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("local.json");let journal=Journal::at(path.clone());
        let cursor=journal.observe(None,"/share").unwrap().cursor;
        journal.begin("one","/else/foreign").unwrap();journal.finish("one","/else/foreign").unwrap();
        assert!(journal.observe(Some(&cursor),"/share").unwrap().paths.is_empty());
        for i in 0..1100 {journal.begin(&format!("owner-{i}"),&format!("/share/{i}")).unwrap();journal.finish(&format!("owner-{i}"),&format!("/share/{i}")).unwrap();}
        assert!(journal.observe(Some(&cursor),"/share").unwrap().full,"old cursor cannot skip compacted paths");
        assert!(journal.observe(None,"/share").unwrap().full,"legacy feed cannot skip compacted local history");
        std::fs::write(path,b"corrupt").unwrap();assert!(journal.observe(Some(&cursor),"/share").is_err());
    }

    #[test]
    fn local_change_journal_parallel_writers_do_not_lose_paths() {
        let dir=tempfile::tempdir().unwrap();let path=dir.path().join("local.json");let journal=Journal::at(path.clone());
        let cursor=journal.observe(None,"/share").unwrap().cursor;
        std::thread::scope(|scope| {
            for worker in 0..4 {let path=path.clone();scope.spawn(move || {
                let journal=Journal::at(path);for index in 0..8 {
                    let owner=format!("{worker}-{index}");let path=format!("/share/{owner}");
                    journal.begin(&owner,&path).unwrap();journal.finish(&owner,&path).unwrap();
                }
            });}
        });
        assert_eq!(journal.observe(Some(&cursor),"/share").unwrap().paths.len(),32);
    }

    #[test]
    fn ancestor_publications_invalidate_nested_roots_but_not_prefix_siblings() {
        let dir=tempfile::tempdir().unwrap();let journal=Journal::at(dir.path().join("local.json"));
        let before=journal.observe(None,"/share/folder/child").unwrap().cursor;
        journal.begin("ancestor","/share/folder").unwrap();
        let nested=journal.observe(Some(&before),"/share/folder/child").unwrap();
        assert!(nested.full && nested.pending,"unresolved parent rename/removal must invalidate its descendant root");
        let sibling=journal.observe(Some(&before),"/share/folders/child").unwrap();
        assert!(!sibling.full && !sibling.pending && sibling.paths.is_empty());
        journal.finish("ancestor","/share/folder").unwrap();
        let completed=journal.observe(Some(&nested.cursor),"/share/folder/child").unwrap();
        assert!(completed.full && !completed.pending,"ancestor completion must be re-observed");
    }
}
