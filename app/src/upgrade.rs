//! Capture the previous configuration and task metadata once, before GUI workers start.
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

fn save_file(root: &Path, dest: &Path, relative: &Path) -> io::Result<()> {
    let mut source = match File::open(root.join(relative)) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        result => result?,
    };
    let target = dest.join(relative);
    fs::create_dir_all(target.parent().unwrap())?;
    let mut out = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(target)?;
    io::copy(&mut source, &mut out)?;
    out.sync_all()
}
pub fn snapshot(config: &Path) -> io::Result<()> {
    let dest = config.join("backup-pre-desktop-v1");
    if dest.is_dir() {
        return Ok(());
    }
    if !config.join("settings.json").is_file() && !config.join("tasks.json").is_file() {
        return Ok(());
    }
    let temp = tempfile::Builder::new()
        .prefix(".upgrade-")
        .tempdir_in(config)?;
    for f in ["settings.json", "tasks.json", "logs.sqlite3", "machine_id", "next-task-id"] {
        save_file(config, temp.path(), Path::new(f))?;
    }
    if config.join("tasks").is_dir() {
        for entry in fs::read_dir(config.join("tasks"))? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                continue;
            }
            let dir = Path::new("tasks").join(entry.file_name());
            for f in ["ledger.json", "cache/manifest.json"] {
                save_file(config, temp.path(), &dir.join(f))?;
            }
        }
    }
    File::open(temp.path())?.sync_all()?;
    fs::rename(temp.path(), dest)?;
    File::open(config)?.sync_all()
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    #[test]
    fn initial_private_copy_survives_atomic_edits_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("settings.json"), "old").unwrap();
        let state = dir.path().join("tasks/task-1/cache");
        fs::create_dir_all(&state).unwrap();
        fs::write(state.join("manifest.json"), "journal").unwrap();
        snapshot(dir.path()).unwrap();
        fs::write(dir.path().join("settings.json"), "new").unwrap();
        snapshot(dir.path()).unwrap();
        let saved = dir.path().join("backup-pre-desktop-v1/settings.json");
        assert_eq!(fs::read(&saved).unwrap(), b"old");
        assert_eq!(
            saved.metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            fs::read(
                dir.path()
                    .join("backup-pre-desktop-v1/tasks/task-1/cache/manifest.json")
            )
            .unwrap(),
            b"journal"
        );
    }
}
