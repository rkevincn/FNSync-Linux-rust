//! Pure reconciliation of independently recorded local and remote states.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stamp {
    pub directory: bool,
    pub size: u64,
    pub fingerprint: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pair {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_content_hash: Option<super::remote::ContentHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_revision: Option<super::remote::ServerRevision>,
    pub local: Option<Stamp>,
    pub remote: Option<Stamp>,
}

pub type Ledger = BTreeMap<String, Pair>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operation {
    Upload(String),
    Download(String),
    DeleteLocal(String),
    DeleteRemote(String),
    MkdirLocal(String),
    MkdirRemote(String),
    Conflict(String),
    Accept(String),
}

/// Plan one operation per path, in lexical path order, without doing any I/O.
///
/// `current` must come from a complete, successful scan: absent entries mean
/// deletion. Fingerprints for files must be comparable across the two sides.
/// The executor orders directory creation/deletion and commits each side's own
/// stamp only after execution and verification. `Accept` preserves an intentional
/// one-way divergence; it does not declare the two sides identical. `Conflict`
/// asks the executor to preserve both versions and mark the conflict.
pub fn plan(mode: crate::model::Mode, baseline: &Ledger, current: &Ledger) -> Vec<Operation> {
    let paths: BTreeSet<_> = baseline.keys().chain(current.keys()).collect();
    let missing = Pair::default();
    let mut operations = Vec::with_capacity(paths.len());
    let mut conflicting_directories = BTreeSet::new();
    for path in paths {
        let before = baseline.get(path).unwrap_or(&missing);
        let now = current.get(path).unwrap_or(&missing);
        let mut operation = reconcile(mode, path, before, now);

        let deleting_local = match &operation {
            Operation::DeleteLocal(_) if now.local.as_ref().is_some_and(|s| s.directory) => {
                Some(true)
            }
            Operation::DeleteRemote(_) if now.remote.as_ref().is_some_and(|s| s.directory) => {
                Some(false)
            }
            _ => None,
        };
        if deleting_local.is_some_and(|local| changed_descendants(path, local, baseline, current)) {
            operation = Operation::Conflict(path.into());
        }

        // Preserve the entire conflicting directory. Its unchanged children
        // must not be removed, and a file/directory conflict blocks transfers
        // through that path. Accepting an already-absent child remains safe.
        if !matches!(operation, Operation::Accept(_)) {
            let mut ancestor = path.as_str();
            while let Some((parent, _)) = ancestor.rsplit_once('/') {
                if conflicting_directories.contains(parent) {
                    operation = Operation::Conflict(path.into());
                    break;
                }
                ancestor = parent;
            }
        }
        if matches!(operation, Operation::Conflict(_))
            && [now.local.as_ref(), now.remote.as_ref()]
                .into_iter()
                .flatten()
                .any(|stamp| stamp.directory)
        {
            conflicting_directories.insert(path.as_str());
        }
        operations.push(operation);
    }
    operations
}

fn changed_descendants(path: &str, local: bool, baseline: &Ledger, current: &Ledger) -> bool {
    let prefix = format!("{path}/");
    current
        .range(prefix.clone()..)
        .take_while(|(path, _)| path.starts_with(&prefix))
        .any(|(path, now)| {
            let stamp = if local {
                now.local.as_ref()
            } else {
                now.remote.as_ref()
            };
            let old = baseline.get(path).and_then(|before| {
                if local {
                    before.local.as_ref()
                } else {
                    before.remote.as_ref()
                }
            });
            stamp.is_some() && !equivalent(stamp, old)
        })
}

fn equivalent(left: Option<&Stamp>, right: Option<&Stamp>) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(left), Some(right)) if left.directory && right.directory => true,
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

fn reconcile(mode: crate::model::Mode, path: &str, before: &Pair, now: &Pair) -> Operation {
    use crate::model::Mode;

    let local = now.local.as_ref();
    let remote = now.remote.as_ref();
    if equivalent(local, remote) {
        return Operation::Accept(path.into());
    }

    let local_changed = !equivalent(local, before.local.as_ref());
    let remote_changed = !equivalent(remote, before.remote.as_ref());
    match mode {
        Mode::TwoWay => match (local_changed, remote_changed) {
            (false, false) => Operation::Accept(path.into()),
            (true, false) => transfer(path, local, remote, true),
            (false, true) => transfer(path, remote, local, false),
            (true, true) => Operation::Conflict(path.into()),
        },
        Mode::UploadOnly => {
            if !local_changed || local.is_none() {
                Operation::Accept(path.into())
            } else if remote_changed {
                Operation::Conflict(path.into())
            } else {
                transfer(path, local, remote, true)
            }
        }
        Mode::DownloadOnly => {
            if !remote_changed || remote.is_none() {
                Operation::Accept(path.into())
            } else if local_changed {
                Operation::Conflict(path.into())
            } else {
                transfer(path, remote, local, false)
            }
        }
    }
}

fn transfer(path: &str, source: Option<&Stamp>, target: Option<&Stamp>, upload: bool) -> Operation {
    // A file cannot safely replace a directory (or vice versa) as an ordinary
    // transfer: a directory can contain independently changed descendants.
    if let (Some(source), Some(target)) = (source, target) {
        if source.directory != target.directory {
            return Operation::Conflict(path.into());
        }
    }
    match (source, upload) {
        (None, true) => Operation::DeleteRemote(path.into()),
        (None, false) => Operation::DeleteLocal(path.into()),
        (Some(stamp), true) if stamp.directory => Operation::MkdirRemote(path.into()),
        (Some(stamp), false) if stamp.directory => Operation::MkdirLocal(path.into()),
        (Some(_), true) => Operation::Upload(path.into()),
        (Some(_), false) => Operation::Download(path.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Mode;

    fn file(fingerprint: &str) -> Stamp {
        Stamp {
            directory: false,
            size: 10,
            fingerprint: fingerprint.into(),
        }
    }

    fn directory() -> Stamp {
        Stamp {
            directory: true,
            size: 0,
            fingerprint: String::new(),
        }
    }

    fn pair(local: Option<Stamp>, remote: Option<Stamp>) -> Pair {
        Pair { remote_content_hash: None, remote_revision: None, local, remote }
    }

    fn ledger(value: Pair) -> Ledger {
        BTreeMap::from([("entry".into(), value)])
    }

    fn assert_plan(mode: Mode, before: Pair, now: Pair, expected: Operation) {
        let baseline = ledger(before);
        let current = ledger(now);
        let old_baseline = baseline.clone();
        let old_current = current.clone();
        assert_eq!(plan(mode, &baseline, &current), vec![expected]);
        assert_eq!(
            baseline, old_baseline,
            "planner must not mutate the baseline"
        );
        assert_eq!(current, old_current, "planner must not mutate the scan");
    }

    #[test]
    fn empty_task_has_no_operations() {
        for mode in Mode::all() {
            assert!(plan(mode, &Ledger::new(), &Ledger::new()).is_empty());
        }
    }

    #[test]
    fn first_sync_copies_files_and_creates_directories_without_deleting() {
        let cases = [
            (
                pair(Some(file("a")), None),
                Operation::Upload("entry".into()),
            ),
            (
                pair(None, Some(file("a"))),
                Operation::Download("entry".into()),
            ),
            (
                pair(Some(directory()), None),
                Operation::MkdirRemote("entry".into()),
            ),
            (
                pair(None, Some(directory())),
                Operation::MkdirLocal("entry".into()),
            ),
        ];
        for (now, expected) in cases {
            assert_plan(Mode::TwoWay, Pair::default(), now, expected);
        }
    }

    #[test]
    fn first_sync_accepts_matching_content_and_conflicts_on_different_content() {
        for mode in Mode::all() {
            assert_plan(
                mode,
                Pair::default(),
                pair(Some(file("a")), Some(file("a"))),
                Operation::Accept("entry".into()),
            );
            assert_plan(
                mode,
                Pair::default(),
                pair(Some(file("a")), Some(file("b"))),
                Operation::Conflict("entry".into()),
            );
        }
    }

    #[test]
    fn one_sided_same_size_modification_is_transferred() {
        let before = pair(Some(file("a")), Some(file("a")));
        assert_plan(
            Mode::TwoWay,
            before.clone(),
            pair(Some(file("b")), Some(file("a"))),
            Operation::Upload("entry".into()),
        );
        assert_plan(
            Mode::TwoWay,
            before,
            pair(Some(file("a")), Some(file("b"))),
            Operation::Download("entry".into()),
        );
    }

    #[test]
    fn one_sided_deletion_is_propagated_in_two_way_mode() {
        let before = pair(Some(file("a")), Some(file("a")));
        assert_plan(
            Mode::TwoWay,
            before.clone(),
            pair(None, Some(file("a"))),
            Operation::DeleteRemote("entry".into()),
        );
        assert_plan(
            Mode::TwoWay,
            before,
            pair(Some(file("a")), None),
            Operation::DeleteLocal("entry".into()),
        );
    }

    #[test]
    fn both_deleted_and_missing_scan_entries_are_accepted() {
        let baseline = ledger(pair(Some(file("a")), Some(file("a"))));
        for mode in Mode::all() {
            assert_eq!(
                plan(mode, &baseline, &Ledger::new()),
                vec![Operation::Accept("entry".into())]
            );
        }
    }

    #[test]
    fn equal_concurrent_changes_are_accepted() {
        assert_plan(
            Mode::TwoWay,
            pair(Some(file("a")), Some(file("a"))),
            pair(Some(file("b")), Some(file("b"))),
            Operation::Accept("entry".into()),
        );
    }

    #[test]
    fn divergent_changes_and_modification_deletion_are_conflicts() {
        let before = pair(Some(file("a")), Some(file("a")));
        for now in [
            pair(Some(file("b")), Some(file("c"))),
            pair(Some(file("b")), None),
            pair(None, Some(file("b"))),
        ] {
            assert_plan(
                Mode::TwoWay,
                before.clone(),
                now,
                Operation::Conflict("entry".into()),
            );
        }
    }

    #[test]
    fn changes_are_compared_against_each_sides_own_baseline() {
        let before = pair(Some(file("local-old")), Some(file("remote-old")));
        let cases = [
            (before.clone(), Operation::Accept("entry".into())),
            (
                pair(Some(file("local-new")), Some(file("remote-old"))),
                Operation::Upload("entry".into()),
            ),
            (
                pair(Some(file("local-old")), Some(file("remote-new"))),
                Operation::Download("entry".into()),
            ),
        ];
        for (now, expected) in cases {
            assert_plan(Mode::TwoWay, before.clone(), now, expected);
        }
    }

    #[test]
    fn directory_metadata_does_not_count_as_content_change() {
        let noisy_directory = Stamp {
            directory: true,
            size: 4096,
            fingerprint: "different-metadata".into(),
        };
        for mode in Mode::all() {
            assert_plan(
                mode,
                pair(Some(directory()), Some(directory())),
                pair(Some(noisy_directory.clone()), Some(directory())),
                Operation::Accept("entry".into()),
            );
        }
        assert_plan(
            Mode::TwoWay,
            pair(Some(directory()), Some(directory())),
            pair(None, Some(noisy_directory)),
            Operation::DeleteRemote("entry".into()),
        );
    }

    #[test]
    fn file_directory_replacements_are_conflicts() {
        for mode in Mode::all() {
            for now in [
                pair(Some(directory()), Some(file("a"))),
                pair(Some(file("a")), Some(directory())),
            ] {
                assert_plan(
                    mode,
                    Pair::default(),
                    now,
                    Operation::Conflict("entry".into()),
                );
            }
        }
        assert_plan(
            Mode::TwoWay,
            pair(Some(directory()), Some(directory())),
            pair(Some(file("a")), Some(directory())),
            Operation::Conflict("entry".into()),
        );
        assert_plan(
            Mode::TwoWay,
            pair(Some(file("a")), Some(file("a"))),
            pair(Some(file("a")), Some(directory())),
            Operation::Conflict("entry".into()),
        );
    }

    #[test]
    fn upload_only_transfers_only_when_local_source_changes() {
        let before = pair(Some(file("a")), Some(file("a")));
        let cases = [
            (
                Pair::default(),
                pair(Some(file("a")), None),
                Operation::Upload("entry".into()),
            ),
            (
                before.clone(),
                pair(Some(file("b")), Some(file("a"))),
                Operation::Upload("entry".into()),
            ),
            (
                before.clone(),
                pair(Some(file("a")), Some(file("b"))),
                Operation::Accept("entry".into()),
            ),
            (
                before,
                pair(Some(file("a")), None),
                Operation::Accept("entry".into()),
            ),
            (
                Pair::default(),
                pair(None, Some(file("a"))),
                Operation::Accept("entry".into()),
            ),
        ];
        for (baseline, now, expected) in cases {
            assert_plan(Mode::UploadOnly, baseline, now, expected);
        }
    }

    #[test]
    fn download_only_transfers_only_when_remote_source_changes() {
        let before = pair(Some(file("a")), Some(file("a")));
        let cases = [
            (
                Pair::default(),
                pair(None, Some(file("a"))),
                Operation::Download("entry".into()),
            ),
            (
                before.clone(),
                pair(Some(file("a")), Some(file("b"))),
                Operation::Download("entry".into()),
            ),
            (
                before.clone(),
                pair(Some(file("b")), Some(file("a"))),
                Operation::Accept("entry".into()),
            ),
            (
                before,
                pair(None, Some(file("a"))),
                Operation::Accept("entry".into()),
            ),
            (
                Pair::default(),
                pair(Some(file("a")), None),
                Operation::Accept("entry".into()),
            ),
        ];
        for (baseline, now, expected) in cases {
            assert_plan(Mode::DownloadOnly, baseline, now, expected);
        }
    }

    #[test]
    fn one_way_source_deletions_keep_target_contents() {
        let before = pair(Some(file("a")), Some(file("a")));
        for remote in [file("a"), file("remote-edit")] {
            assert_plan(
                Mode::UploadOnly,
                before.clone(),
                pair(None, Some(remote)),
                Operation::Accept("entry".into()),
            );
        }
        for local in [file("a"), file("local-edit")] {
            assert_plan(
                Mode::DownloadOnly,
                before.clone(),
                pair(Some(local), None),
                Operation::Accept("entry".into()),
            );
        }
    }

    #[test]
    fn one_way_transfers_cannot_overwrite_concurrent_target_changes_or_deletions() {
        let before = pair(Some(file("a")), Some(file("a")));
        for target in [Some(file("target-edit")), None] {
            assert_plan(
                Mode::UploadOnly,
                before.clone(),
                pair(Some(file("source-edit")), target.clone()),
                Operation::Conflict("entry".into()),
            );
            assert_plan(
                Mode::DownloadOnly,
                before.clone(),
                pair(target, Some(file("source-edit"))),
                Operation::Conflict("entry".into()),
            );
        }
    }

    #[test]
    fn one_way_accepted_divergence_is_not_repeatedly_overwritten() {
        let before = pair(Some(file("local")), Some(file("remote")));
        for mode in [Mode::UploadOnly, Mode::DownloadOnly] {
            assert_plan(
                mode,
                before.clone(),
                before.clone(),
                Operation::Accept("entry".into()),
            );
        }
        assert_plan(
            Mode::UploadOnly,
            before.clone(),
            pair(Some(file("local-edited")), Some(file("remote"))),
            Operation::Upload("entry".into()),
        );
        assert_plan(
            Mode::DownloadOnly,
            before,
            pair(Some(file("local")), Some(file("remote-edited"))),
            Operation::Download("entry".into()),
        );
    }

    #[test]
    fn one_way_directories_follow_source_direction() {
        assert_plan(
            Mode::UploadOnly,
            Pair::default(),
            pair(Some(directory()), None),
            Operation::MkdirRemote("entry".into()),
        );
        assert_plan(
            Mode::DownloadOnly,
            Pair::default(),
            pair(None, Some(directory())),
            Operation::MkdirLocal("entry".into()),
        );
    }

    #[test]
    fn size_change_is_detected_even_if_fingerprint_is_unchanged() {
        let mut enlarged = file("a");
        enlarged.size = 11;
        assert_plan(
            Mode::TwoWay,
            pair(Some(file("a")), Some(file("a"))),
            pair(Some(enlarged), Some(file("a"))),
            Operation::Upload("entry".into()),
        );
    }

    #[test]
    fn operations_are_stable_in_path_order_across_current_and_baseline() {
        let baseline = BTreeMap::from([
            ("z".into(), pair(Some(file("a")), Some(file("a")))),
            ("b".into(), pair(Some(file("a")), Some(file("a")))),
        ]);
        let current = BTreeMap::from([
            ("z".into(), pair(Some(file("b")), Some(file("a")))),
            ("a/sub".into(), pair(None, Some(file("a")))),
            ("a".into(), pair(None, Some(directory()))),
        ]);
        assert_eq!(
            plan(Mode::TwoWay, &baseline, &current),
            vec![
                Operation::MkdirLocal("a".into()),
                Operation::Download("a/sub".into()),
                Operation::Accept("b".into()),
                Operation::Upload("z".into()),
            ]
        );
    }

    #[test]
    fn directory_deletion_cannot_remove_changed_or_new_target_descendants() {
        let before = BTreeMap::from([
            ("folder".into(), pair(Some(directory()), Some(directory()))),
            ("folder/old".into(), pair(Some(file("a")), Some(file("a")))),
        ]);
        let cases = [
            (
                BTreeMap::from([
                    ("folder".into(), pair(None, Some(directory()))),
                    ("folder/old".into(), pair(None, Some(file("edited")))),
                ]),
                vec![
                    Operation::Conflict("folder".into()),
                    Operation::Conflict("folder/old".into()),
                ],
            ),
            (
                BTreeMap::from([
                    ("folder".into(), pair(None, Some(directory()))),
                    ("folder/new".into(), pair(None, Some(file("new")))),
                ]),
                vec![
                    Operation::Conflict("folder".into()),
                    Operation::Conflict("folder/new".into()),
                    Operation::Accept("folder/old".into()),
                ],
            ),
        ];
        for (current, expected) in cases {
            assert_eq!(plan(Mode::TwoWay, &before, &current), expected);
            let swap = |ledger: &Ledger| -> Ledger {
                ledger
                    .iter()
                    .map(|(path, pair)| {
                        (
                            path.clone(),
                            super::tests::pair(pair.remote.clone(), pair.local.clone()),
                        )
                    })
                    .collect()
            };
            assert_eq!(
                plan(Mode::TwoWay, &swap(&before), &swap(&current)),
                expected
            );
        }
    }

    #[test]
    fn unchanged_directory_tree_can_be_deleted() {
        let before = BTreeMap::from([
            ("folder".into(), pair(Some(directory()), Some(directory()))),
            ("folder/old".into(), pair(Some(file("a")), Some(file("a")))),
        ]);
        let current = BTreeMap::from([
            ("folder".into(), pair(None, Some(directory()))),
            ("folder/old".into(), pair(None, Some(file("a")))),
        ]);
        assert_eq!(
            plan(Mode::TwoWay, &before, &current),
            vec![
                Operation::DeleteRemote("folder".into()),
                Operation::DeleteRemote("folder/old".into())
            ],
        );
    }

    #[test]
    fn similarly_named_sibling_is_not_a_directory_descendant() {
        let before = BTreeMap::from([
            ("folder".into(), pair(Some(directory()), Some(directory()))),
            (
                "folder-other".into(),
                pair(Some(file("a")), Some(file("a"))),
            ),
        ]);
        let current = BTreeMap::from([
            ("folder".into(), pair(None, Some(directory()))),
            (
                "folder-other".into(),
                pair(Some(file("a")), Some(file("b"))),
            ),
        ]);
        assert_eq!(
            plan(Mode::TwoWay, &before, &current),
            vec![
                Operation::DeleteRemote("folder".into()),
                Operation::Download("folder-other".into())
            ],
        );
    }
}
