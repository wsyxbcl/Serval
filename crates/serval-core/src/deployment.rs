//! Inspect the entire table before applying display filters. A directory's
//! identity includes its parents, even when its short name is unique.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

pub const COLLISION_CODE: &str = "deployment_name_collision";

#[derive(Debug)]
pub struct Candidates {
    /// All available directory levels, numbered from one after the root or prefix.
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
    labels: HashMap<String, String>,
    root_len: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Resolved<'a> {
    /// Relative directory prefix through the selected level.
    pub key: &'a str,
    /// The short name when unique, otherwise the relative prefix.
    pub label: &'a str,
}

impl Level {
    fn new(index: usize, dirs: BTreeSet<String>) -> Option<Self> {
        let first = dirs.first()?;
        let last = dirs.last()?;
        // Trim whole common components only. Keep both 2025Q1 and 2025Q2 intact.
        let root_len = first
            .match_indices('/')
            .take_while(|(i, _)| last.starts_with(&first[..=*i]))
            .last()
            .map_or(0, |(i, _)| i + 1);
        let example = short_name(first).to_owned();
        let mut collisions = BTreeMap::<String, Vec<String>>::new();
        for dir in &dirs {
            collisions
                .entry(short_name(dir).to_owned())
                .or_default()
                .push(dir[root_len..].to_owned());
        }
        let name_count = collisions.len();
        collisions.retain(|_, paths| paths.len() > 1);
        let labels = dirs
            .into_iter()
            .map(|dir| {
                let name = short_name(&dir);
                let label = if collisions.contains_key(name) {
                    &dir[root_len..]
                } else {
                    name
                }
                .to_owned();
                (dir, label)
            })
            .collect();
        Some(Self {
            index,
            example,
            name_count,
            collisions,
            labels,
            root_len,
        })
    }

    pub fn directory_count(&self) -> usize {
        self.labels.len()
    }

    /// A path without this directory level has no deployment.
    pub fn resolve(&self, path: &str) -> Option<Resolved<'_>> {
        let prefix = directory_prefixes(path).nth(self.index - 1)?;
        let (dir, label) = self.labels.get_key_value(normalize(prefix).as_ref())?;
        Some(Resolved {
            key: &dir[self.root_len..],
            label,
        })
    }
}

// Each separator ends a directory prefix. Skip the root or drive/collection
// prefix, and never include the filename, even on a shorter row.
fn directory_prefixes(path: &str) -> impl Iterator<Item = &str> {
    path.match_indices(['/', '\\'])
        .skip(1)
        .map(|(end, _)| &path[..end])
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

// The first split may be a collection. Prefer its child when there are
// more directories there, including repeated camera names across batches.
fn suggest_level(levels: &[Level]) -> Option<usize> {
    let mut splits = levels
        .iter()
        .take_while(|level| {
            !level
                .labels
                .keys()
                .all(|dir| camera_folder(short_name(dir)))
        })
        .skip_while(|level| level.directory_count() == 1);
    let first = splits.next()?;
    if let Some(next) = splits.next()
        && next.name_count > 1
        && next.directory_count() > first.directory_count()
    {
        return Some(next.index);
    }
    Some(first.index)
}

/// Level 1 in both 'data/D1/a.jpg' and 'C:\D1\a.jpg' is D1. Mixed depths
/// require manual selection, but every available level remains selectable.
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
        let parent = path.rsplit_once('/').map_or("", |(parent, _)| parent);
        if seen.contains(parent) {
            continue;
        }
        seen.insert(parent.to_owned());
        let mut depth = 0;
        for prefix in directory_prefixes(&path) {
            if depth == directories.len() {
                directories.push(BTreeSet::new());
            }
            directories[depth].insert(prefix.to_owned());
            depth += 1;
        }
        min_depth = min_depth.min(depth);
    }

    let levels: Vec<_> = directories
        .into_iter()
        .enumerate()
        .filter_map(|(offset, dirs)| Level::new(offset + 1, dirs))
        .collect();
    let suggested = if min_depth == levels.len() {
        suggest_level(&levels)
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
        assert_eq!(
            level.resolve(paths[2]),
            Some(Resolved {
                key: "2025Q1/A002",
                label: "A002"
            })
        );
        assert_eq!(
            level.resolve(paths[3]),
            Some(Resolved {
                key: "2025Q2/A001",
                label: "2025Q2/A001"
            })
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

    #[test]
    fn suggestions_require_consistent_depth_and_a_split() {
        assert_eq!(
            analyze(["data/D1/a.jpg", "data/D2/b.jpg"]).suggested,
            Some(1)
        );
        assert_eq!(
            analyze([r"data\Q1\D1\a.jpg", r"data\Q1\D2\b.jpg"]).suggested,
            Some(2)
        );
        assert_eq!(
            analyze(["data/Q1/D1/a.jpg", "data/Q1/D1/b.jpg"]).suggested,
            None
        );
        assert_eq!(
            analyze(["data/D1/a.jpg", "data/D2/DCIM/b.jpg"]).suggested,
            None
        );
        assert!(analyze(["D1/a.jpg"]).levels.is_empty());
        assert!(analyze(Vec::<String>::new()).levels.is_empty());
    }
}
