//! Inspect the entire table before applying display filters. A directory's
//! identity includes its parents, even when its short name is unique.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet};

pub const COLLISION_CODE: &str = "deployment_name_collision";

#[derive(Debug)]
pub struct Candidates {
    /// One-based directory levels common to all paths, excluding the root and filename.
    pub levels: Vec<Level>,
    pub suggested: Option<usize>,
}

#[derive(Debug)]
pub struct Level {
    pub index: usize,
    pub example: String,
    pub name_count: usize,
    /// Short name to distinct directory labels, only for ambiguous names.
    pub collisions: BTreeMap<String, Vec<String>>,
    directories: BTreeSet<String>,
    root_len: usize,
}

impl Level {
    fn new(index: usize, dirs: BTreeSet<String>) -> Self {
        let first = dirs.first().unwrap();
        let last = dirs.last().unwrap();
        // Trim only whole components shared by all candidates. In particular
        // 2025Q1 and 2025Q2 must not lose their shared "2025Q" prefix.
        let root = first
            .match_indices('/')
            .take_while(|(i, _)| last.starts_with(&first[..=*i]))
            .last()
            .map_or(0, |(i, _)| i + 1);
        let mut names = BTreeMap::<&str, Vec<&str>>::new();
        for dir in &dirs {
            names.entry(short_name(dir)).or_default().push(&dir[root..]);
        }
        let name_count = names.len();
        let collisions: BTreeMap<_, _> = names
            .into_iter()
            .filter(|(_, paths)| paths.len() > 1)
            .map(|(name, paths)| {
                (
                    name.to_owned(),
                    paths.into_iter().map(str::to_owned).collect(),
                )
            })
            .collect();
        let example = short_name(first).to_owned();
        Self {
            index,
            example,
            name_count,
            collisions,
            directories: dirs,
            root_len: root,
        }
    }

    pub fn directory_count(&self) -> usize {
        self.directories.len()
    }

    /// Return (relative directory key, display label). The label is the short
    /// name unless it repeats. Both are unique within the analyzed table.
    pub fn resolve(&self, path: &str) -> Option<(&str, &str)> {
        let path = normalize(path);
        let (end, _) = path.match_indices('/').nth(self.index)?;
        let directory = self.directories.get(&path[..end])?;
        let key = &directory[self.root_len..];
        let name = short_name(directory);
        let label = if self.collisions.contains_key(name) {
            key
        } else {
            name
        };
        Some((key, label))
    }
}

fn normalize(path: &str) -> Cow<'_, str> {
    if path.contains('\\') {
        Cow::Owned(path.replace('\\', "/"))
    } else {
        Cow::Borrowed(path)
    }
}

fn short_name(directory: &str) -> &str {
    directory.rsplit('/').next().unwrap_or_default()
}

// Never infer a deployment from a camera's storage layout. Manual selection
// still works when a project deliberately uses these names.
fn camera_folder(name: &str) -> bool {
    let bytes = name.as_bytes();
    name.eq_ignore_ascii_case("DCIM")
        || (bytes.len() == 8
            && bytes[..3].iter().all(u8::is_ascii_digit)
            && bytes[3..].eq_ignore_ascii_case(b"MEDIA"))
}

/// Level 1 in both `data/D1/a.jpg` and `C:\D1\a.jpg` is D1. Infer a
/// level only for uniform depths. Mixed depths can still be selected manually.
pub fn analyze<I, S>(paths: I) -> Candidates
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut seen = HashSet::new();
    let mut directories = Vec::<BTreeSet<String>>::new();
    let mut min_depth = usize::MAX;
    for path in paths {
        let path = normalize(path.as_ref());
        let Some((parent, _)) = path.rsplit_once('/') else {
            min_depth = 0;
            break;
        };
        if seen.contains(parent) {
            continue;
        }
        seen.insert(parent.to_owned());
        let mut depth = 0;
        for (end, _) in path.match_indices('/').skip(1) {
            if depth == directories.len() {
                directories.push(BTreeSet::new());
            }
            directories[depth].insert(path[..end].to_owned());
            depth += 1;
        }
        min_depth = min_depth.min(depth);
    }

    let uniform = min_depth == directories.len();
    let mut levels = Vec::new();
    let mut camera_level = None;
    for (offset, dirs) in directories.into_iter().take(min_depth).enumerate() {
        let index = offset + 1;
        if dirs.iter().all(|dir| camera_folder(short_name(dir))) {
            camera_level.get_or_insert(index);
        }
        levels.push(Level::new(index, dirs));
    }

    // The first split may be a collection. Prefer its child when there are
    // more directories there, including repeated camera names across batches.
    let candidates = &levels[..camera_level.map_or(levels.len(), |i| i - 1)];
    let suggested = if uniform {
        let mut splits = candidates
            .iter()
            .skip_while(|level| level.directory_count() == 1);
        splits.next().map(|first| {
            if let Some(next) = splits.next()
                && next.name_count > 1
                && next.directory_count() > first.directory_count()
            {
                return next.index;
            }
            first.index
        })
    } else {
        None
    };
    Candidates { levels, suggested }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_repeated_names_need_their_parent_paths_for_display() {
        let paths = [
            "data/2025Q1/A001/DCIM/a.jpg",
            r"data\2025Q1\A001\DCIM\b.jpg",
            "data/2025Q1/A002/DCIM/c.jpg",
            "data/2025Q2/A001/DCIM/d.jpg",
        ];
        let preview = analyze(paths);
        assert_eq!(preview.suggested, Some(2));
        let level = &preview.levels[1];
        assert_eq!((level.directory_count(), level.name_count), (3, 2));
        assert_eq!(level.collisions["A001"], ["2025Q1/A001", "2025Q2/A001"]);
        assert_eq!(level.resolve(paths[0]), level.resolve(paths[1]));
        assert_eq!(level.resolve(paths[2]), Some(("2025Q1/A002", "A002")));
        assert_eq!(
            level.resolve(paths[3]),
            Some(("2025Q2/A001", "2025Q2/A001"))
        );
    }

    #[test]
    fn camera_volumes_do_not_split_deployments() {
        let paths = [
            "data/A001/100MEDIA/a.jpg",
            "data/A001/101MEDIA/b.jpg",
            "data/A002/100MEDIA/c.jpg",
        ];
        let preview = analyze(paths);
        assert_eq!(preview.suggested, Some(1));
        let level = &preview.levels[0];
        assert_eq!(level.resolve(paths[0]), level.resolve(paths[1]));
    }
}
