//! Inventory and manage only Serval's timestamped sidecar backups.
use super::{parse_xmp, write_with_backup};
use crate::{ui, utils};
use anyhow::{Context, Result, ensure};
use chrono::{Local, NaiveDateTime};
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

#[derive(Debug, Clone, Copy, PartialEq, clap::ValueEnum)]
pub enum Action {
    /// List available batches without reading file contents
    List,
    /// Remove backups in one batch or all batches
    Clean,
    /// Restore one batch, backing up current sidecars first
    Restore,
}

/// One timestamp per command, including parallel writes. Preserve the old
/// second-resolution prefix and reserve _N for create_new_sibling collisions.
pub(super) fn batch_id() -> String {
    Local::now().format("%Y%m%d_%H%M%S-%9f").to_string()
}

fn valid_batch(id: &str) -> bool {
    static FORMAT: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^[0-9]{8}_[0-9]{6}(?:-[0-9]{9})?(?:_[1-9][0-9]*)?$").unwrap()
    });
    FORMAT.is_match(id) && NaiveDateTime::parse_from_str(&id[..15], "%Y%m%d_%H%M%S").is_ok()
}

/// Strip only the two generated extensions. Never reconstruct paths from
/// user-supplied batch IDs or a lossy conversion of the filename.
fn parts(path: &Path) -> Option<(&Path, &str)> {
    if path.extension()? != "backup" {
        return None;
    }
    let stamped = Path::new(path.file_stem()?);
    let id = stamped.extension()?.to_str()?;
    let sidecar = Path::new(stamped.file_stem()?);
    if !sidecar.extension()?.eq_ignore_ascii_case("xmp") {
        return None;
    }
    valid_batch(id).then_some((sidecar, id))
}

pub(super) fn original_name(path: &Path) -> Option<&Path> {
    parts(path).map(|(name, _)| name)
}

#[derive(Default)]
struct Inventory {
    batches: BTreeMap<String, Vec<PathBuf>>,
    snapshot: String,
}

fn scan(dir: &Path) -> Result<Inventory> {
    ensure!(dir.is_dir(), "Not a folder: {}", dir.display());
    let mut inventory = Inventory::default();
    // This detects stale previews. It is not a content digest.
    let mut stamp = DefaultHasher::new();
    dir.hash(&mut stamp);
    for entry in WalkDir::new(dir)
        .sort_by_file_name()
        .into_iter()
        .filter_entry(|e| e.depth() == 0 || !utils::is_ignored(e))
    {
        let entry = entry?;
        if !entry.file_type().is_file() {
            continue;
        }
        let Some((_, id)) = parts(entry.path()) else {
            continue;
        };
        let metadata = entry.metadata()?;
        entry.path().hash(&mut stamp);
        metadata.len().hash(&mut stamp);
        metadata.modified()?.hash(&mut stamp);
        inventory
            .batches
            .entry(id.to_owned())
            .or_default()
            .push(entry.into_path());
    }
    inventory.snapshot = format!("{:016x}", stamp.finish());
    Ok(inventory)
}

fn restore(path: &Path, undo: &str) -> Result<bool> {
    let name = original_name(path).context("Invalid backup name")?;
    let target = path.with_file_name(name);
    let bytes = fs::read(path)?;
    // Validate the packet but preserve every byte, including UTF-16 and
    // properties that the label editing API does not expose.
    parse_xmp(&bytes)?;
    match fs::symlink_metadata(&target) {
        Ok(meta) => {
            ensure!(meta.is_file(), "Target is not a regular file");
            if fs::read(&target)? == bytes {
                return Ok(false);
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            for ext in ["xmp", "XMP"] {
                ensure!(
                    !target.with_extension(ext).try_exists()?,
                    "Another spelling of the sidecar already exists"
                );
            }
        }
        Err(err) => return Err(err.into()),
    }
    write_with_backup(&target, &bytes, undo, true)?;
    Ok(true)
}

pub fn run(
    dir: &Path,
    action: Action,
    batch: Option<&str>,
    apply: bool,
    snapshot: Option<&str>,
) -> Result<()> {
    ensure!(
        action != Action::Restore || batch.is_some(),
        "Restore requires --batch ID"
    );
    ensure!(
        !apply || action != Action::List,
        "List does not accept --apply"
    );
    let mut inventory = scan(dir)?;
    if let Some(expected) = snapshot {
        ensure!(
            inventory.snapshot == expected,
            "Backup list changed. Refresh and confirm again."
        );
    }
    if let Some(id) = batch {
        ensure!(
            inventory.batches.contains_key(id),
            "Unknown backup batch: {id}"
        );
        inventory.batches.retain(|key, _| key == id);
    }
    let total: usize = inventory.batches.values().map(Vec::len).sum();
    if !apply {
        let mut batches = Vec::new();
        for (id, paths) in inventory.batches.iter().rev() {
            println!("{id}  {} backup(s)", paths.len());
            batches.push(json!({"id": id, "count": paths.len()}));
        }
        println!("{total} backup(s). No files changed.");
        if action != Action::List {
            println!("Add --apply to perform this operation.");
        }
        ui::event(
            json!({"serval":"backup_inventory", "snapshot":inventory.snapshot, "batches":batches}),
        );
        return Ok(());
    }

    utils::init_run_log("xmp_backup", None);
    let clean = action == Action::Clean;
    let pb = ui::progress_bar(total as u64, if clean { "remove" } else { "write" });
    let undo = batch_id();
    let (mut done, mut already, mut failed) = (0, 0, 0);
    for path in inventory.batches.values().flatten() {
        let result = if clean {
            fs::remove_file(path).map(|()| true).map_err(Into::into)
        } else {
            restore(path, &undo)
        };
        match result {
            Ok(true) => {
                done += 1;
                let verb = if clean { "Removed" } else { "Restored from" };
                utils::log_line(&format!("{verb} {}", path.display()));
            }
            Ok(false) => already += 1,
            Err(error) => {
                failed += 1;
                ui::warning(&format!("{}: {error}", path.display()));
            }
        }
        pb.inc(1);
    }
    pb.finish_and_clear();
    println!("{done} completed, {already} unchanged, {failed} failed");
    ui::summary(json!({"done":done, "already":already, "failed":failed}));
    ensure!(failed == 0, "{failed} backup operation(s) failed");
    Ok(())
}
