//! Writable branch datasets. S003 uses the `zfs` command for clone and destroy.
//!
//! The clone stores `tynbase:attempt_id` as a local dataset property. Destruction
//! checks that property against the recorded attempt ID and matches the dataset name.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::os::unix::fs::{MetadataExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use tyn_core::manifest::SeedMismatch;

use crate::{Attempt, Branch, CellError, Manifest, Result};

const ATTEMPT_PROPERTY: &str = "tynbase:attempt_id";
const ORIGIN_PROPERTY: &str = "tynbase:seed_snapshot";
const QUOTA: u64 = 20 * 1024 * 1024 * 1024;
const GUARD: &str = ".tynbase-worker.lock";
const TRIAL_PROPERTIES: &str = "sync,compression,atime,recordsize,direct";
const TRIAL_POLICY: &str = "disabled\tlz4\toff\t16384\tdisabled";

pub(crate) fn unfinished(reason: impl Into<String>) -> CellError {
    CellError::Unfinished(reason.into())
}

pub(crate) fn output(command: &mut Command) -> Result<String> {
    let program = command.get_program().to_string_lossy().into_owned();
    let output = command
        .env("LC_ALL", "C")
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

fn zfs_locked(args: &[&str], lock: &File) -> Result<String> {
    output(&mut locked_zfs_command(args, lock)?)
}

fn locked_zfs_command(args: &[&str], lock: &File) -> Result<Command> {
    let lock = lock
        .try_clone()
        .map_err(|e| unfinished(format!("cannot pass the trial parent lock: {e}")))?;
    // The waiting shell keeps the descriptor even if sudo replaces the command's stdin.
    let mut command = Command::new("/bin/sh");
    command
        .args(["-c", "sudo -n zfs \"$@\"; exit $?", "zfs"])
        .args(args)
        .stdin(Stdio::from(lock));
    Ok(command)
}

pub(crate) fn absent(path: &Path) -> Result<bool> {
    match path.symlink_metadata() {
        Ok(_) => Ok(false),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(true),
        Err(e) => Err(unfinished(format!("{}: {e}", path.display()))),
    }
}

fn directory(path: &Path) -> Result<File> {
    File::open(path).map_err(|e| unfinished(format!("{}: {e}", path.display())))
}

fn exclusive(path: &Path) -> Result<File> {
    let file = directory(path)?;
    file.try_lock()
        .map_err(|e| unfinished(format!("cannot lock {}: {e}", path.display())))?;
    Ok(file)
}

pub(crate) fn shared(path: &Path) -> Result<File> {
    let file = directory(path)?;
    file.try_lock_shared()
        .map_err(|e| unfinished(format!("cannot lock {}: {e}", path.display())))?;
    Ok(file)
}

pub(crate) fn lock(data: &Path, socket: &Path) -> Result<File> {
    let lock = exclusive(data)?;
    let path = data.join(GUARD);
    let mut marker = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|e| unfinished(format!("cannot lock the attempt: {e}")))?;
    writeln!(marker, "{}", socket.display())
        .map_err(|e| unfinished(format!("cannot record the attempt socket: {e}")))?;
    Ok(lock)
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
    if !canonical_directory(path) {
        return Err(unfinished(
            "the ZFS mountpoint is not an absolute mounted directory",
        ));
    }
    Ok(path.to_path_buf())
}

fn canonical_directory(path: &Path) -> bool {
    path.is_absolute() && path.is_dir() && path.canonicalize().ok().as_deref() == Some(path)
}

fn mount_properties(dataset: &str) -> Result<String> {
    zfs(&["list", "-H", "-o", "mountpoint,mounted", dataset])
}

fn branch_policy(properties: &str) -> bool {
    let expected = format!("{TRIAL_POLICY}\t{QUOTA}\toff");
    properties.trim_end_matches('\n') == expected
}

fn split_guid(values: &str) -> Result<(u64, &str)> {
    values
        .split_once('\t')
        .and_then(|(guid, values)| Some((guid.parse::<u64>().ok()?, values)))
        .ok_or_else(|| unfinished("cannot read the clone GUID"))
}

fn independent_seed(dataset: &str, seed: &str) -> bool {
    dataset_name(seed)
        && seed.split('/').next() == dataset.split('/').next()
        && seed != dataset
        && !seed.starts_with(&format!("{dataset}/"))
        && !dataset.starts_with(&format!("{seed}/"))
}

pub(crate) fn clone(seed: &Manifest, attempt: &Attempt) -> Result<(Branch, u64)> {
    let parent = parent(attempt)?;
    let parent_mount = mountpoint(&mount_properties(parent)?)?;
    let parent_lock = shared(&parent_mount)?;
    if seed.snapshot != format!("{}@seed", seed.dataset)
        || !independent_seed(&attempt.dataset, &seed.dataset)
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
    let policy = zfs(&["list", "-Hp", "-o", TRIAL_PROPERTIES, parent])?;
    if policy.trim_end_matches('\n') != TRIAL_POLICY {
        return Err(unfinished(
            "the trial parent needs sync=disabled, compression=lz4, atime=off, recordsize=16K and direct=disabled",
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

    let mount = parent_mount.join(&attempt.id);
    if !absent(&mount)? {
        return Err(unfinished("the attempt mountpoint already exists"));
    }
    let mount_option = format!("mountpoint={}", mount.display());
    let property = format!("{ATTEMPT_PROPERTY}={}", attempt.id);
    let origin_property = format!("{ORIGIN_PROPERTY}={}", seed.snapshot);
    let quota = format!("quota={QUOTA}");
    zfs_locked(
        &[
            "clone",
            "-o",
            &mount_option,
            "-o",
            "readonly=off",
            "-o",
            &quota,
            "-o",
            &property,
            "-o",
            &origin_property,
            &seed.snapshot,
            &attempt.dataset,
        ],
        &parent_lock,
    )?;
    let properties = format!("guid,mountpoint,mounted,origin,{TRIAL_PROPERTIES},quota,readonly");
    let values = zfs(&["list", "-Hp", "-o", &properties, &attempt.dataset])?;
    let (guid, values) = split_guid(&values)?;
    let expected = format!("{}\tyes\t{}\t", mount.display(), seed.snapshot);
    if !canonical_directory(&mount) || !values.strip_prefix(&expected).is_some_and(branch_policy) {
        return Err(unfinished(
            "the clone mount, origin or trial properties differ from the attempt",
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
    Ok((
        Branch {
            attempt: attempt.clone(),
            data_dir,
        },
        guid,
    ))
}

fn mounted_clone(values: &str, mount: &Path, origin: &str, guid: u64) -> bool {
    values.trim_end_matches('\n') == format!("{guid}\t{}\tyes\t{origin}", mount.display())
}

pub(crate) fn lock_branch(attempt: &Attempt, data: &Path, origin: &str, guid: u64) -> Result<File> {
    let parent_mount = mountpoint(&mount_properties(parent(attempt)?)?)?;
    let lock = shared(&parent_mount)?;
    let mount = parent_mount.join(&attempt.id);
    let values = zfs(&[
        "list",
        "-Hp",
        "-o",
        "guid,mountpoint,mounted,origin",
        &attempt.dataset,
    ])?;
    if data != mount.join("data")
        || !canonical_directory(data)
        || !mounted_clone(&values, &mount, origin, guid)
    {
        return Err(unfinished(
            "the mounted clone differs from the recorded branch",
        ));
    }
    Ok(lock)
}

fn owned_clone(property: &str, origin: &str, recorded_origin: &str, attempt: &Attempt) -> bool {
    let origin = origin.trim_end_matches('\n');
    let Some(seed) = origin.strip_suffix("@seed") else {
        return false;
    };
    property.trim_end_matches('\n').split_once('\t') == Some((attempt.id.as_str(), "local"))
        && independent_seed(&attempt.dataset, seed)
        && recorded_origin.trim_end_matches('\n').split_once('\t') == Some((origin, "local"))
}

fn require_no_socket(socket: &Path) -> Result<()> {
    let mut lock = socket.as_os_str().to_owned();
    lock.push(".lock");
    if !socket.is_absolute() || !absent(socket)? || !absent(Path::new(&lock))? {
        return Err(unfinished(
            "the attempt's socket or socket lock may still be live",
        ));
    }
    Ok(())
}

fn read_marker(path: &Path) -> Result<Option<String>> {
    match path.symlink_metadata() {
        Ok(meta) if meta.is_file() && meta.len() <= 4096 => fs::read_to_string(path)
            .map(Some)
            .map_err(|e| unfinished(format!("{}: {e}", path.display()))),
        Ok(_) => Err(unfinished(format!(
            "invalid attempt marker: {}",
            path.display()
        ))),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(unfinished(format!("{}: {e}", path.display()))),
    }
}

fn recorded_socket(guard: Option<&str>) -> Result<&Path> {
    let socket = guard
        .and_then(|text| text.strip_suffix('\n'))
        .filter(|text| !text.contains(['\r', '\n', '\0']))
        .map(Path::new)
        .filter(|path| {
            path.is_absolute()
                && !path
                    .components()
                    .any(|part| part == std::path::Component::ParentDir)
        })
        .ok_or_else(|| {
            unfinished("the attempt has no valid recorded socket; manual recovery required")
        })?;
    let port = socket
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(".s.PGSQL."));
    if !port.is_some_and(|port| {
        port.parse::<u16>()
            .is_ok_and(|number| number > 0 && port == number.to_string())
    }) {
        return Err(unfinished(
            "invalid attempt socket; manual recovery required",
        ));
    }
    Ok(socket)
}

fn require_inactive(data: &Path, socket: &Path, processes: &Path) -> Result<()> {
    require_no_socket(socket)?;
    if let Some(pid_file) = read_marker(&data.join("postmaster.pid"))? {
        let mut lines = pid_file.lines();
        let pid = lines
            .next()
            .and_then(|pid| pid.parse::<u32>().ok())
            .filter(|pid| *pid > 0);
        let Some(pid) = pid.filter(|_| lines.next().map(Path::new) == Some(data)) else {
            return Err(unfinished("invalid attempt postmaster PID file"));
        };
        if !processes.join("self").is_dir() {
            return Err(unfinished("cannot verify the attempt PID without procfs"));
        }
        if !absent(&processes.join(pid.to_string()))? {
            return Err(unfinished("the attempt's postmaster may still be live"));
        }
        let port = lines.nth(1).and_then(|port| port.parse::<u16>().ok());
        let pid_socket = port
            .zip(lines.next())
            .map(|(port, dir)| Path::new(dir).join(format!(".s.PGSQL.{port}")));
        if pid_socket.as_deref() != Some(socket) {
            return Err(unfinished(
                "the attempt's PID file names a different socket; manual recovery required",
            ));
        }
    }
    Ok(())
}

fn prepare_destroy(data: &Path, processes: &Path) -> Result<()> {
    if !canonical_directory(data) {
        return Err(unfinished(
            "the attempt has no verified data directory; manual recovery required",
        ));
    }
    let _lock = exclusive(data)?;
    let guard = read_marker(&data.join(GUARD))?;
    require_inactive(data, recorded_socket(guard.as_deref())?, processes)
}

pub(crate) fn destroy(attempt: &Attempt, expected_guid: Option<u64>) -> Result<()> {
    let parent = parent(attempt)?;
    let parent_mount = mountpoint(&mount_properties(parent)?)?;
    // Keep starts and clones out while the child is verified and unmounted.
    let parent_lock = exclusive(&parent_mount)?;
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
    let recorded_origin = zfs(&[
        "get",
        "-H",
        "-o",
        "value,source",
        ORIGIN_PROPERTY,
        &attempt.dataset,
    ])?;
    if !owned_clone(&property, &origin, &recorded_origin, attempt) {
        return Err(unfinished(
            "the dataset is not owned by the exact recorded attempt",
        ));
    }
    let mount = parent_mount.join(&attempt.id);
    let mounted = zfs(&[
        "list",
        "-Hp",
        "-o",
        "guid,mountpoint,mounted,origin",
        &attempt.dataset,
    ])?;
    let (guid, _) = split_guid(&mounted)?;
    if expected_guid.is_some_and(|expected| expected != guid)
        || !mounted_clone(&mounted, &mount, origin.trim_end_matches('\n'), guid)
    {
        return Err(unfinished(
            "the attempt has no verified mounted clone; manual recovery required",
        ));
    }
    prepare_destroy(&mount.join("data"), Path::new("/proc"))?;
    zfs_locked(&["destroy", &attempt.dataset], &parent_lock)?;
    Ok(())
}

/// A spawn briefly copies every open descriptor, so a parallel test can keep another's flock held
/// until its child execs. Tests that spawn or lock hold this.
#[cfg(test)]
pub(crate) static SPAWN_OR_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::os::unix::fs::PermissionsExt as _;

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
        let origin = "tyn/seeds/one@seed\n";
        let recorded = "tyn/seeds/one@seed\tlocal\n";
        assert!(owned_clone("run-1\tlocal\n", origin, recorded, &attempt));
        assert!(!owned_clone(
            "run-1\tinherited from tyn/workers\n",
            origin,
            recorded,
            &attempt,
        ));
        assert!(!owned_clone("run-1\tlocal", "-", recorded, &attempt));
        assert!(!owned_clone("other\tlocal", origin, recorded, &attempt));
        assert!(!owned_clone(
            "run-1\tlocal",
            "tyn/seeds/two@seed",
            recorded,
            &attempt
        ));
        assert!(!owned_clone(
            "run-1\tlocal",
            "other/seeds/one@seed",
            "-\t-",
            &attempt
        ));
        assert!(!owned_clone("run-1\tlocal", origin, "-\t-", &attempt));
        assert!(!owned_clone(
            "run-1\tlocal",
            origin,
            "tyn/seeds/one@seed\tinherited from tyn/workers",
            &attempt
        ));
    }

    #[test]
    fn a_branch_handle_matches_only_its_original_mounted_clone() {
        let values = "42\t/tyn/workers/one\tyes\ttyn/seeds/one@seed\n";
        let mount = Path::new("/tyn/workers/one");
        let origin = "tyn/seeds/one@seed";
        assert!(mounted_clone(values, mount, origin, 42));
        assert!(!mounted_clone(values, mount, origin, 43));
        assert!(!mounted_clone(
            &values.replace("\tyes\t", "\tno\t"),
            mount,
            origin,
            42
        ));
        assert!(!mounted_clone(values, Path::new("/wrong"), origin, 42));
    }

    #[test]
    fn clone_policy_requires_the_effective_quota_and_inherited_values() {
        let properties = "disabled\tlz4\toff\t16384\tdisabled\t21474836480\toff\n";
        assert!(branch_policy(properties));
        assert!(!branch_policy(&properties.replace("16384", "131072")));
        assert!(!branch_policy(
            &properties.replace("16384\tdisabled", "16384\tstandard")
        ));
        assert!(!branch_policy(&properties.replace("21474836480", "0")));
    }

    #[test]
    fn clone_command_retains_the_parent_lock_when_sudo_replaces_stdin() -> std::io::Result<()> {
        let _serial = SPAWN_OR_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let root = std::env::temp_dir().join(format!("tyn-clone-lock-{}", std::process::id()));
        fs::create_dir(&root)?;
        let sudo = root.join("sudo");
        fs::write(
            &sudo,
            b"#!/bin/sh\nexec </dev/null\nprintf '%s\\n' \"$*\"\ni=0\nwhile [ ! -e \"$RELEASE\" ] && [ \"$i\" -lt 400 ]; do\n\
              /bin/sleep 0.05\n  i=$((i+1))\ndone\ntest -e \"$RELEASE\"\n",
        )?;
        fs::set_permissions(&sudo, fs::Permissions::from_mode(0o700))?;
        let release = root.join("release");
        let parent_lock = shared(&root).expect("trial parent lock");
        let mut command = locked_zfs_command(&["clone", "seed@seed", "worker"], &parent_lock)
            .expect("locked clone command");
        let mut child = command
            .env("PATH", &root)
            .env("RELEASE", &release)
            .stdout(Stdio::piped())
            .spawn()?;
        drop(command);
        drop(parent_lock);
        let mut ready = String::new();
        BufReader::new(child.stdout.take().expect("clone readiness pipe")).read_line(&mut ready)?;
        let locked = exclusive(&root);
        fs::write(release, b"")?;
        let exit = child.wait()?;
        assert_eq!(ready, "-n zfs clone seed@seed worker\n");
        assert!(locked.is_err(), "the command still owns the parent lock");
        assert!(exit.success());
        assert!(exclusive(&root).is_ok());
        fs::remove_dir_all(root)
    }

    #[test]
    fn reclaim_refuses_live_workers_and_requires_the_exact_socket() -> std::io::Result<()> {
        let _serial = SPAWN_OR_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mount = std::env::temp_dir().join(format!("tyn-cell-lock-{}", std::process::id()));
        fs::create_dir(&mount)?;
        let mount = mount.canonicalize()?;
        let destroying = exclusive(&mount).expect("parent destroy lock");
        assert!(
            shared(&mount).is_err(),
            "a destroy excludes new launches and clones"
        );
        drop(destroying);
        let processes = mount.join("proc");
        fs::create_dir(&processes)?;
        fs::create_dir(processes.join("self"))?;
        let data = mount.join("data");
        let prepare = || prepare_destroy(&data, &processes);
        assert!(prepare().is_err(), "no data directory yet");
        fs::create_dir(&data)?;
        assert!(prepare().is_err(), "no guard");
        let socket = mount.join(".s.PGSQL.5433");
        let guard = data.join(GUARD);
        let lock_file = lock(&data, &socket).expect("launch guard");
        let mut child = Command::new("/bin/sleep")
            .arg("10")
            .stdin(Stdio::from(lock_file))
            .spawn()?;
        let locked = prepare();
        child.kill()?;
        child.wait()?;
        assert!(locked.is_err(), "the launch lock survives in the child");
        let pid = data.join("postmaster.pid");
        let contents = |pid| {
            format!(
                "{pid}\n{}\n1234\n5433\n{}\n",
                data.display(),
                mount.display()
            )
        };
        fs::write(&pid, contents(child.id()))?;
        let process_path = processes.join(child.id().to_string());
        fs::create_dir(&process_path)?;
        assert!(prepare().is_err(), "the PID is live");
        fs::remove_dir(process_path)?;
        fs::write(socket.with_extension("5433.lock"), b"socket lock")?;
        assert!(prepare().is_err(), "the socket lock is present");
        fs::remove_file(socket.with_extension("5433.lock"))?;
        fs::write(&pid, contents(child.id()).replace("\n5433\n", "\n5434\n"))?;
        assert!(
            prepare().is_err(),
            "the recorded socket and PID socket disagree"
        );
        fs::write(&pid, contents(child.id()))?;
        assert!(
            prepare().is_ok(),
            "the stale PID and guard can be reclaimed"
        );
        assert!(
            lock(&data, &socket).is_err(),
            "a stale attempt cannot be restarted"
        );
        fs::remove_file(pid)?;
        fs::write(&guard, b"")?;
        assert!(
            prepare().is_err(),
            "an empty guard requires manual recovery"
        );
        fs::write(&guard, b"/tmp/wrong-marker\n")?;
        assert!(
            prepare().is_err(),
            "a malformed socket requires manual recovery"
        );
        fs::write(guard, format!("{}\n", socket.display()))?;
        assert!(
            prepare().is_ok(),
            "a recorded socket needs no surviving PID file"
        );
        fs::remove_dir_all(mount)
    }
}
