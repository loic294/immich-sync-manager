//! Desired-state reconciliation. Missing observations are never deletion evidence.

use serde::{Deserialize, Serialize};

use crate::paths::RelPath;
use crate::version::{Causality, VersionVector};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    File,
    Directory,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub path: String,
    pub kind: Kind,
    pub sha256: Option<String>,
    pub size: u64,
    pub mtime_ns: i64,
    pub deleted: bool,
    pub vv: VersionVector,
    pub move_from: Option<String>,
    pub move_to: Option<String>,
    pub move_vv: Option<VersionVector>,
}

impl Entry {
    pub fn validate(&self) -> Result<(), &'static str> {
        if RelPath::parse(&self.path).is_err() || self.path.is_empty() {
            return Err("invalid inventory path");
        }
        for path in [&self.move_from, &self.move_to].into_iter().flatten() {
            if RelPath::parse(path).is_err() || path.is_empty() || *path == self.path {
                return Err("invalid move lineage");
            }
        }
        if self.size > i64::MAX as u64
            || self.vv.0.is_empty()
            || self.vv.0.len() > 128
            || self.vv.0.iter().any(|(id, counter)| {
                id.is_empty() || id.len() > 200 || *counter == 0 || *counter == u64::MAX
            })
        {
            return Err("invalid inventory version or size");
        }
        match (&self.sha256, self.kind, self.deleted) {
            (Some(hash), Kind::File, _)
                if hash.len() == 64
                    && hash.bytes().all(|c| c.is_ascii_hexdigit())
                    && *hash == hash.to_ascii_lowercase() => {}
            (None, Kind::Directory, _) | (None, Kind::File, true) => {}
            _ => return Err("invalid inventory content"),
        }
        Ok(())
    }

    pub fn same_content(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.deleted == other.deleted
            && (self.deleted
                || self.kind == Kind::Directory
                || (self.sha256 == other.sha256 && self.size == other.size))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Plan {
    Unchanged,
    Adopt(Entry),
    Materialize(Entry),
    PreserveBoth { canonical: Entry, preserved: Entry },
    Decision(&'static str),
}

pub fn compare(
    local: Option<&Entry>,
    remote: &Entry,
    name_limit: usize,
) -> Result<Plan, &'static str> {
    remote.validate()?;
    let Some(local) = local else {
        return Ok(if remote.deleted {
            Plan::Adopt(remote.clone())
        } else {
            Plan::Materialize(remote.clone())
        });
    };
    local.validate()?;
    if local.path != remote.path {
        return Err("inventory paths do not match");
    }
    let causality = remote.vv.compare(&local.vv);
    if local.same_content(remote) {
        let mut merged = local.clone();
        merged.vv.merge(&remote.vv);
        return Ok(if merged.vv == local.vv {
            Plan::Unchanged
        } else {
            Plan::Adopt(merged)
        });
    }
    match causality {
        Causality::DominatedBy => Ok(Plan::Unchanged),
        Causality::Equal => Err("equal versions contain different content"),
        Causality::Dominates => {
            if !local.deleted && !remote.deleted && local.kind != remote.kind {
                Ok(Plan::Decision("file and directory types disagree"))
            } else {
                Ok(Plan::Materialize(remote.clone()))
            }
        }
        Causality::Concurrent if local.deleted || remote.deleted => Ok(Plan::Decision(
            "a deletion conflicts with an independent edit",
        )),
        Causality::Concurrent if local.kind != Kind::File || remote.kind != Kind::File => {
            Ok(Plan::Decision("directory layout requires a decision"))
        }
        Causality::Concurrent => {
            let (winner, loser) = if local.sha256 < remote.sha256 {
                (local, remote)
            } else {
                (remote, local)
            };
            let mut canonical = winner.clone();
            canonical.vv.merge(&loser.vv);
            canonical.move_from = None;
            canonical.move_to = None;
            canonical.move_vv = None;
            let mut preserved = loser.clone();
            preserved.path = conflict_path(
                &loser.path,
                loser.sha256.as_deref().ok_or("missing checksum")?,
                name_limit,
            )?;
            preserved.vv = canonical.vv.clone();
            preserved.move_from = None;
            preserved.move_to = None;
            preserved.move_vv = None;
            Ok(Plan::PreserveBoth {
                canonical,
                preserved,
            })
        }
    }
}

pub fn conflict_path(path: &str, hash: &str, name_limit: usize) -> Result<String, &'static str> {
    if hash.len() != 64 || !hash.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err("invalid conflict checksum");
    }
    let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
    let (stem, extension) = match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => (stem, format!(".{ext}")),
        _ => (name, String::new()),
    };
    let suffix = format!(" (conflict {hash}){extension}");
    let budget = name_limit
        .min(255)
        .checked_sub(suffix.len())
        .filter(|budget| *budget > 0)
        .ok_or("configured name limit cannot preserve this conflict")?;
    let mut end = stem.len().min(budget);
    while !stem.is_char_boundary(end) {
        end -= 1;
    }
    let name = format!("{}{suffix}", &stem[..end]);
    Ok(if parent.is_empty() {
        name
    } else {
        format!("{parent}/{name}")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(instance: &str, hash: char) -> Entry {
        Entry {
            path: "photos/image.jpg".into(),
            kind: Kind::File,
            sha256: Some(hash.to_string().repeat(64)),
            size: 12,
            mtime_ns: 0,
            deleted: false,
            vv: VersionVector([(instance.into(), 1)].into()),
            move_from: None,
            move_to: None,
            move_vv: None,
        }
    }

    #[test]
    fn a_deleted_layout_does_not_block_a_causally_new_recreation() {
        let mut old = file("alpha", 'a');
        old.deleted = true;
        let mut directory = old.clone();
        directory.deleted = false;
        directory.kind = Kind::Directory;
        directory.sha256 = None;
        directory.size = 0;
        directory.vv.increment("beta");
        assert_eq!(
            compare(Some(&old), &directory, 255),
            Ok(Plan::Materialize(directory))
        );
    }

    #[test]
    fn fresh_baseline_copies_missing_files_without_inventing_deletions() {
        let incoming = file("alpha", 'a');
        assert_eq!(
            compare(None, &incoming, 255),
            Ok(Plan::Materialize(incoming))
        );
    }

    #[test]
    fn independently_discovered_identical_bytes_merge_without_copying() {
        let a = file("alpha", 'a');
        let b = file("beta", 'a');
        let Ok(Plan::Adopt(merged)) = compare(Some(&a), &b, 255) else {
            panic!("expected adoption")
        };
        assert_eq!(merged.vv.get("alpha"), 1);
        assert_eq!(merged.vv.get("beta"), 1);
        assert_eq!(compare(Some(&merged), &a, 255), Ok(Plan::Unchanged));
    }

    #[test]
    fn both_peers_choose_the_same_two_names_and_versions() {
        let a = file("alpha", 'a');
        let b = file("beta", 'b');
        assert_eq!(compare(Some(&a), &b, 255), compare(Some(&b), &a, 255));
        let Ok(Plan::PreserveBoth {
            canonical,
            preserved,
        }) = compare(Some(&a), &b, 255)
        else {
            panic!("expected preservation")
        };
        assert_eq!(canonical.sha256, a.sha256);
        assert_eq!(preserved.sha256, b.sha256);
        assert!(preserved.path.ends_with(".jpg"));
        assert_eq!(compare(Some(&canonical), &b, 255), Ok(Plan::Unchanged));
    }

    #[test]
    fn deletion_never_wins_over_a_concurrent_edit() {
        let a = file("alpha", 'a');
        let mut deleted = file("beta", 'a');
        deleted.deleted = true;
        assert!(matches!(
            compare(Some(&a), &deleted, 255),
            Ok(Plan::Decision(_))
        ));
    }

    #[test]
    fn equal_versions_with_different_bytes_are_rejected() {
        assert!(compare(Some(&file("alpha", 'a')), &file("alpha", 'b'), 255).is_err());
    }

    #[test]
    fn conflict_names_respect_utf8_and_fail_closed_when_the_limit_is_too_small() {
        let path = format!("folder/{}.jpg", "é".repeat(120));
        let name = conflict_path(&path, &"a".repeat(64), 100).unwrap();
        assert!(name.rsplit('/').next().unwrap().len() <= 100);
        assert!(conflict_path("photo.jpg", &"a".repeat(64), 16).is_err());
    }
}
