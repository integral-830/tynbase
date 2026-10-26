//! Writable branch datasets. S003 uses the `zfs` command for clone and destroy.
//!
//! The clone stores `tynbase:attempt_id` as a local dataset property. Destruction
//! checks that property against the recorded attempt ID and matches the dataset name.

use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use tyn_core::manifest::SeedMismatch;

use crate::{Attempt, Branch, CellError, Manifest, Result};

const ATTEMPT_PROPERTY: &str = "tynbase:attempt_id";

pub(crate) fn unfinished(reason: impl Into<String>) -> CellError {
    CellError::Unfinished(reason.into())
}

pub(crate) fn output(command: &mut Command) -> Result<String> {
    let program = command.get_program().to_string_lossy().into_owned();
    let output = command
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .output()
        .map_err(|e| unfinished(format!("{program}: {e}")))?;
    if !output.status.success() {
        return Err(unfinished(format!(
            "{program}: {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    String::from_utf8(output.stdout).map_err(|e| unfinished(format!("{program}: {e}")))
}

fn zfs(args: &[&str]) -> Result<String> {
    output(Command::new("sudo").args(["-n", "zfs"]).args(args))
}

pub(crate) fn absent(path: &Path) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(true),
        Err(e) => Err(unfinished(format!("{}: {e}", path.display()))),
    }
}

pub(crate) fn lock(data: &Path) -> Result<PathBuf> {
    let path = data.join(".tynbase-worker.lock");
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| unfinished(format!("cannot lock the attempt: {e}")))?;
    Ok(path)
}

fn dataset_name(name: &str) -> bool {
    name.split('/').all(|part| {
        part.starts_with(|c: char| c.is_ascii_alphanumeric())
            && part
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
    })
}

fn parent(attempt: &Attempt) -> Result<&str> {
    match attempt.dataset.rsplit_once('/') {
        Some((parent, name)) if dataset_name(&attempt.dataset) && name == attempt.id => Ok(parent),
        _ => Err(unfinished(
            "the dataset must end with the recorded attempt ID",
        )),
    }
}

fn mountpoint(properties: &str) -> Result<PathBuf> {
    let Some((value, "yes")) = properties.trim_end_matches('\n').split_once('\t') else {
        return Err(unfinished("the ZFS dataset is not mounted"));
    };
    let path = Path::new(value);
    if !path.is_absolute() || !path.is_dir() || path.canonicalize().ok().as_deref() != Some(path) {
        return Err(unfinished(
            "the ZFS mountpoint is not an absolute mounted directory",
        ));
    }
    Ok(path.to_path_buf())
}

fn mount_properties(dataset: &str) -> Result<String> {
    zfs(&["list", "-H", "-o", "mountpoint,mounted", dataset])
}

fn clone_mount(parent: &str, attempt: &Attempt) -> Result<PathBuf> {
    Ok(mountpoint(&mount_properties(parent)?)?.join(&attempt.id))
}

pub(crate) fn clone(seed: &Manifest, attempt: &Attempt) -> Result<Branch> {
    let parent = parent(attempt)?;
    if !dataset_name(&seed.dataset)
        || seed.snapshot != format!("{}@seed", seed.dataset)
        || parent.split('/').next() != seed.dataset.split('/').next()
        || seed.dataset == attempt.dataset
        || seed.dataset.starts_with(&format!("{}/", attempt.dataset))
        || attempt.dataset.starts_with(&format!("{}/", seed.dataset))
    {
        return Err(CellError::SeedMismatch(SeedMismatch(
            "invalid seed or clone dataset",
        )));
    }
    if zfs(&["get", "-H", "-o", "value", "readonly", &seed.dataset])?.trim() != "on" {
        return Err(CellError::SeedMismatch(SeedMismatch(
            "the seed dataset is writable",
        )));
    }
    let policy = zfs(&["list", "-H", "-o", "sync,compression,atime", parent])?;
    if policy.trim_end_matches('\n') != "disabled\tlz4\toff" {
        return Err(unfinished(
            "the trial parent needs sync=disabled, compression=lz4 and atime=off",
        ));
    }
    let uid = output(Command::new("id").arg("-u"))?;
    let uid = uid
        .trim()
        .parse::<u32>()
        .map_err(|_| unfinished("cannot determine the current UID"))?;
    if uid == 0 {
        return Err(unfinished("run the cell as the non-root seed owner"));
    }

    let mount = clone_mount(parent, attempt)?;
    if !absent(&mount)? {
        return Err(unfinished("the attempt mountpoint already exists"));
    }
    let mount_option = format!("mountpoint={}", mount.display());
    let property = format!("{ATTEMPT_PROPERTY}={}", attempt.id);
    zfs(&[
        "clone",
        "-o",
        &mount_option,
        "-o",
        "readonly=off",
        "-o",
        &property,
        &seed.snapshot,
        &attempt.dataset,
    ])?;
    if mountpoint(&mount_properties(&attempt.dataset)?)? != mount
        || zfs(&["get", "-H", "-o", "value", "origin", &attempt.dataset])?.trim() != seed.snapshot
    {
        return Err(unfinished(
            "the clone mountpoint or origin differs from the attempt",
        ));
    }
    let data_dir = mount.join("data");
    let metadata = data_dir
        .symlink_metadata()
        .map_err(|e| unfinished(format!("{}: {e}", data_dir.display())))?;
    if !metadata.is_dir() || metadata.uid() != uid {
        return Err(unfinished(
            "the clone data directory must belong to the current seed owner",
        ));
    }
    output(
        Command::new("sudo")
            .args(["-n", "chown", "--", &uid.to_string()])
            .arg(&mount)
            .arg(&data_dir),
    )?;
    Ok(Branch {
        attempt: attempt.clone(),
        data_dir,
    })
}

fn owned_clone(property: &str, origin: &str, id: &str) -> bool {
    property.trim_end_matches('\n').split_once('\t') == Some((id, "local"))
        && origin
            .trim()
            .strip_suffix("@seed")
            .is_some_and(dataset_name)
}

pub(crate) fn destroy(attempt: &Attempt) -> Result<()> {
    let parent = parent(attempt)?;
    let listed = zfs(&[
        "list",
        "-H",
        "-d",
        "1",
        "-t",
        "filesystem,volume",
        "-o",
        "name",
        parent,
    ])?;
    if !listed.lines().any(|name| name == attempt.dataset) {
        return Ok(());
    }
    let property = zfs(&[
        "get",
        "-H",
        "-o",
        "value,source",
        ATTEMPT_PROPERTY,
        &attempt.dataset,
    ])?;
    let origin = zfs(&["get", "-H", "-o", "value", "origin", &attempt.dataset])?;
    if !owned_clone(&property, &origin, &attempt.id) {
        return Err(unfinished(
            "the dataset is not owned by the exact recorded attempt",
        ));
    }
    let mount = mountpoint(&mount_properties(&attempt.dataset)?)?;
    if mount != clone_mount(parent, attempt)? {
        return Err(unfinished(
            "the attempt mountpoint does not match the record",
        ));
    }
    let data = mount.join("data");
    if !data.symlink_metadata().is_ok_and(|meta| meta.is_dir()) {
        return Err(unfinished(
            "the attempt data directory is missing or is not a directory",
        ));
    }
    let guard = lock(&data)?;
    let result = (|| {
        if !absent(&data.join("postmaster.pid"))? {
            return Err(unfinished("the attempt's postmaster may still be live"));
        }
        zfs(&["destroy", &attempt.dataset])?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(guard);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_attempt_names_one_exact_clone() {
        let attempt = Attempt {
            id: "run-1".into(),
            dataset: "tyn/workers/run-1".into(),
        };
        assert!(matches!(parent(&attempt), Ok("tyn/workers")));
        for name in [
            "tyn/workers/other",
            "tyn/workers/../run-1",
            "tyn/workers/run-1@snap",
            "tyn//run-1",
        ] {
            assert!(
                parent(&Attempt {
                    dataset: name.into(),
                    ..attempt.clone()
                })
                .is_err()
            );
        }
        assert!(owned_clone(
            "run-1\tlocal\n",
            "tyn/seeds/one@seed\n",
            "run-1"
        ));
        assert!(!owned_clone(
            "run-1\tinherited from tyn/workers\n",
            "tyn/seeds/one@seed",
            "run-1"
        ));
        assert!(!owned_clone("run-1\tlocal", "-", "run-1"));
        assert!(!owned_clone("other\tlocal", "tyn/seeds/one@seed", "run-1"));
    }

    #[test]
    fn launch_and_destruction_cannot_hold_the_same_lock() -> std::io::Result<()> {
        let data = std::env::temp_dir().join(format!("tyn-cell-lock-{}", std::process::id()));
        fs::create_dir(&data)?;
        assert!(lock(&data).is_ok());
        assert!(lock(&data).is_err());
        fs::remove_file(data.join(".tynbase-worker.lock"))?;
        assert!(lock(&data).is_ok());
        fs::remove_dir_all(data)
    }
}
