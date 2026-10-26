//! Local PostgreSQL process lifecycle.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{ErrorKind, Read, Write as _};
use std::os::unix::fs::{
    DirBuilderExt as _, FileTypeExt as _, MetadataExt as _, OpenOptionsExt as _,
};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use sha2::{Digest as _, Sha256};
use tyn_core::manifest::{Capture, SeedMismatch};

use crate::zfs::{self, absent, output, unfinished};
use crate::{Attempt, Branch, Cell, CellError, Manifest, Result, StartOptions, StartupTimings};

const POLL: Duration = Duration::from_millis(3);
const SHUTDOWN: Duration = Duration::from_secs(10);
const ROLES: &str = include_str!("../../../sql/worker/roles.sql");
const AGENT_CONNECT: &str = "\n\\connect -reuse-previous=on - tyn_agent\n";
const SEED_QUERIES: [(&str, &str); 3] = [
    (
        "catalog_digest",
        include_str!("../../../sql/seed/catalog_state.sql"),
    ),
    (
        "role_digest",
        include_str!("../../../sql/seed/role_state.sql"),
    ),
    (
        "publication_digest",
        include_str!("../../../sql/seed/publication_state.sql"),
    ),
];

/// Construct the local backend with `LocalCell::default()`.
#[derive(Debug, Default)]
pub struct LocalCell {
    branch: Option<OwnedBranch>,
    started: BTreeSet<String>,
}

#[derive(Debug)]
struct OwnedBranch {
    attempt: Attempt,
    data_dir: PathBuf,
    seed: Manifest,
}

/// The owned process of one attempt. Only the local backend creates this handle.
#[derive(Debug)]
pub struct Postmaster {
    child: Child,
    data_dir: PathBuf,
    options: StartOptions,
    seed: Manifest,
    log: PathBuf,
    guard: PathBuf,
    launched: Instant,
    launch_wall: Duration,
    ready: Option<StartupTimings>,
    stopped: bool,
}

impl Cell for LocalCell {
    type Postmaster = Postmaster;

    fn clone(&mut self, seed: &Manifest, attempt: &Attempt) -> Result<Branch> {
        if self.branch.is_some() || self.started.contains(&attempt.id) {
            return Err(unfinished(
                "the local cell already owns a clone or has started this attempt",
            ));
        }
        if seed.capture != Capture::Log {
            return Err(mismatch("unsupported capture kind"));
        }
        let branch = zfs::clone(seed, attempt)?;
        self.branch = Some(OwnedBranch {
            attempt: attempt.clone(),
            data_dir: branch.data_dir.clone(),
            seed: seed.clone(),
        });
        Ok(branch)
    }

    fn start(&mut self, branch: &Branch, options: &StartOptions) -> Result<Postmaster> {
        let owned = self
            .branch
            .as_ref()
            .filter(|owned| {
                owned.attempt.id == branch.attempt.id
                    && owned.attempt.dataset == branch.attempt.dataset
                    && owned.data_dir == branch.data_dir
            })
            .ok_or_else(|| unfinished("the branch does not match the cell's recorded clone"))?;
        if !self.started.insert(branch.attempt.id.clone()) {
            return Err(CellError::ServerRestarted);
        }
        launch(owned, options)
    }

    fn ready(&mut self, postmaster: &mut Postmaster, seed: &Manifest) -> Result<StartupTimings> {
        let result = postmaster.verify(seed);
        if result.is_err() {
            // Keep the startup failure. Destroy also checks the PID file if stopping fails.
            let _ = postmaster.stop();
        }
        result
    }

    fn stop(&mut self, postmaster: &mut Postmaster) -> Result<()> {
        postmaster.stop()
    }

    fn destroy(&mut self, attempt: &Attempt) -> Result<()> {
        if self.branch.as_ref().is_some_and(|owned| {
            owned.attempt.id != attempt.id || owned.attempt.dataset != attempt.dataset
        }) {
            return Err(unfinished(
                "the attempt does not match the cell's recorded clone",
            ));
        }
        zfs::destroy(attempt)?;
        self.branch = None;
        Ok(())
    }
}

fn mismatch(reason: &'static str) -> CellError {
    CellError::SeedMismatch(SeedMismatch(reason))
}

fn io_error(path: &Path, error: std::io::Error) -> CellError {
    unfinished(format!("{}: {error}", path.display()))
}

fn read(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).map_err(|e| io_error(path, e))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

fn new_file(path: &Path) -> Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| io_error(path, e))
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    new_file(path)?
        .write_all(bytes)
        .map_err(|e| io_error(path, e))
}

fn private_dir(path: &Path, uid: u32) -> Result<PathBuf> {
    let actual = path.canonicalize().map_err(|e| io_error(path, e))?;
    let meta = path.symlink_metadata().map_err(|e| io_error(path, e))?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 || meta.uid() != uid {
        return Err(unfinished(
            "the runtime directory must be private and owned by the seed owner",
        ));
    }
    Ok(actual)
}

fn path_setting(name: &str, path: &Path) -> OsString {
    let mut setting = OsString::from(name);
    setting.push("=");
    setting.push(path);
    setting
}

fn launch(branch: &OwnedBranch, options: &StartOptions) -> Result<Postmaster> {
    if options.port == 0 || options.database.is_empty() || options.deadline <= Instant::now() {
        return Err(unfinished(
            "the worker needs a port, a database and an unexpired start deadline",
        ));
    }
    let data = &branch.data_dir;
    if !absent(&data.join("postmaster.pid"))? {
        return Err(unfinished("the branch already has a postmaster PID file"));
    }
    let postgres = options.pg_bin.join("postgres");
    if hex(&Sha256::digest(read(&postgres)?)) != branch.seed.pg_build_digest {
        return Err(mismatch("the postgres binary differs from the seed"));
    }
    let names = ["postgresql.conf", "pg_hba.conf", "pg_ident.conf"];
    let mut config_digest = Sha256::new();
    for name in names {
        config_digest.update(read(&data.join(name))?);
    }
    if hex(&config_digest.finalize()) != branch.seed.config_digest {
        return Err(mismatch("the seed configuration differs from the manifest"));
    }
    let auto = data.join("postgresql.auto.conf");
    let auto =
        String::from_utf8(read(&auto)?).map_err(|_| mismatch("invalid postgresql.auto.conf"))?;
    if auto
        .lines()
        .any(|line| !line.trim().is_empty() && !line.trim_start().starts_with('#'))
    {
        return Err(mismatch(
            "the seed has active postgresql.auto.conf settings",
        ));
    }

    let uid = fs::metadata(data).map_err(|e| io_error(data, e))?.uid();
    let config_parent = options
        .config_file
        .parent()
        .filter(|p| p.is_absolute())
        .ok_or_else(|| unfinished("the runtime configuration needs an absolute path"))?;
    let config_parent = private_dir(config_parent, uid)?;
    let config_name = options
        .config_file
        .file_name()
        .ok_or_else(|| unfinished("no configuration filename"))?;
    let config = config_parent.join(config_name);
    if !options.socket_dir.is_absolute() || config.starts_with(data) {
        return Err(unfinished(
            "the private socket and configuration must be outside the branch data",
        ));
    }
    let socket_parent = options
        .socket_dir
        .parent()
        .ok_or_else(|| unfinished("no socket directory parent"))?;
    let socket_parent = socket_parent
        .canonicalize()
        .map_err(|e| io_error(socket_parent, e))?;
    let socket_name = options
        .socket_dir
        .file_name()
        .ok_or_else(|| unfinished("no socket directory name"))?;
    let socket_dir = socket_parent.join(socket_name);
    if socket_dir.starts_with(data) {
        return Err(unfinished(
            "the private socket must be outside the branch data",
        ));
    }
    if absent(&socket_dir)? {
        DirBuilder::new()
            .mode(0o700)
            .create(&socket_dir)
            .map_err(|e| io_error(&socket_dir, e))?;
    }
    let socket_dir = private_dir(&socket_dir, uid)?;
    if socket_dir
        .read_dir()
        .map_err(|e| io_error(&socket_dir, e))?
        .next()
        .is_some()
    {
        return Err(unfinished("the private socket directory must be empty"));
    }
    let socket_text = socket_dir
        .to_str()
        .filter(|s| !s.contains([',', '"', '\n', '\r']))
        .ok_or_else(|| {
            unfinished(
                "the socket directory cannot be represented as a single PostgreSQL socket path",
            )
        })?;

    let user = output(Command::new("id").arg("-un"))?;
    let user = user.trim();
    if user.is_empty()
        || !user
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
    {
        return Err(unfinished(
            "the operating-system user cannot be represented in a peer map",
        ));
    }
    let hba = config.with_extension("worker-hba.conf");
    let ident = config.with_extension("worker-ident.conf");
    let log = config.with_extension("worker.log");
    let original = data.join("postgresql.conf");
    let original = original
        .to_str()
        .ok_or_else(|| unfinished("the seed configuration path is not UTF-8"))?;
    let include = original.replace('\\', "\\\\").replace('\'', "''");
    write_new(&config, format!("include = '{include}'\n").as_bytes())?;
    write_new(
        &hba,
        b"local all tyn_control peer map=tyn\nlocal all tyn_agent peer map=tyn\n",
    )?;
    write_new(
        &ident,
        format!("tyn {user} tyn_control\ntyn {user} tyn_agent\n").as_bytes(),
    )?;
    let file = new_file(&log)?;
    let mut options = options.clone();
    options.socket_dir = PathBuf::from(socket_text);
    options.config_file = config;
    let guard = zfs::lock(data)?;
    let launch_wall = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|_| unfinished("clock is before the Unix epoch"));
    let launched = Instant::now();
    let spawn = (|| {
        let launch_wall = launch_wall?;
        if launched >= options.deadline || !absent(&data.join("postmaster.pid"))? {
            return Err(unfinished(
                "the start deadline expired or the branch already has a postmaster",
            ));
        }
        let mut command = Command::new(&postgres);
        command.env_clear().env("LC_ALL", "C").arg("-D").arg(data);
        for (name, path) in [
            ("config_file", options.config_file.as_path()),
            ("data_directory", data.as_path()),
            ("hba_file", hba.as_path()),
            ("ident_file", ident.as_path()),
            ("unix_socket_directories", options.socket_dir.as_path()),
        ] {
            command.arg("-c").arg(path_setting(name, path));
        }
        let child = command
            .args([
                "-p",
                &options.port.to_string(),
                "-c",
                "listen_addresses=",
                "-c",
                "shared_buffers=128MB",
                "-c",
                "external_pid_file=",
            ])
            .args([
                "-c",
                "restart_after_crash=off",
                "-c",
                "logging_collector=off",
                "-c",
                "log_destination=stderr",
            ])
            .args(["-c", "log_line_prefix=%n ", "-c", "lc_messages=C"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(file)
            .spawn()
            .map_err(|e| io_error(&postgres, e))?;
        Ok((child, launch_wall))
    })();
    let (child, launch_wall) = match spawn {
        Ok(started) => started,
        Err(error) => {
            let _ = fs::remove_file(&guard);
            return Err(error);
        }
    };
    Ok(Postmaster {
        child,
        data_dir: data.clone(),
        options,
        seed: branch.seed.clone(),
        log,
        guard,
        launched,
        launch_wall,
        ready: None,
        stopped: false,
    })
}

fn pid_file_ready(text: &str, pid: u32, port: u16) -> bool {
    let mut lines = text.lines();
    lines.next().and_then(|value| value.parse().ok()) == Some(pid)
        && lines.nth(2).and_then(|value| value.parse().ok()) == Some(port)
        && lines.nth(3).map(str::trim) == Some("ready")
}

fn log_stamp(line: &str) -> Option<Duration> {
    let (stamp, _) = line.split_once(' ')?;
    let (seconds, millis) = stamp.split_once('.')?;
    if millis.len() != 3 {
        return None;
    }
    Some(Duration::new(
        seconds.parse().ok()?,
        millis.parse::<u32>().ok()? * 1_000_000,
    ))
}

fn log_events(path: &Path) -> Result<Option<(Duration, Duration)>> {
    let mut bytes = Vec::new();
    // shortcut: startup reads the first 64 KiB of the log, increase the cap if pinned workers exceed it before ready.
    File::open(path)
        .and_then(|file| file.take(64 * 1024).read_to_end(&mut bytes))
        .map_err(|e| io_error(path, e))?;
    let log = String::from_utf8_lossy(&bytes);
    let first = log.lines().find_map(log_stamp);
    let ready = log
        .lines()
        .find(|line| line.ends_with("database system is ready to accept connections"))
        .and_then(log_stamp);
    Ok(first.zip(ready))
}

fn scoped_digest(name: &str, query: &str) -> String {
    let query = query.trim_end().trim_end_matches(';');
    format!(
        "(SELECT encode(sha256(convert_to(coalesce(string_agg(line || chr(10), '' ORDER BY line COLLATE \"C\"), ''), 'UTF8')), 'hex') \
             FROM ({query}) AS state) = :'{name}'"
    )
}

fn preflight(controller: &str) -> String {
    let checks = SEED_QUERIES
        .map(|(name, query)| scoped_digest(name, query))
        .join("\nAND ");
    format!(
        "\\set ON_ERROR_STOP on\nSELECT {checks} AS digests_ok\n\\gset\n\\if :digests_ok\n\\else\nDO $$ BEGIN RAISE EXCEPTION 'seed_mismatch'; END $$;\n\\endif\n{controller}\n"
    )
}

fn wait(child: &mut Child, deadline: Instant) -> std::io::Result<Option<ExitStatus>> {
    loop {
        let status = child.try_wait()?;
        if status.is_some() || Instant::now() >= deadline {
            return Ok(status);
        }
        thread::sleep(POLL);
    }
}

fn dbname(name: &str) -> String {
    format!(
        "dbname='{}'",
        name.replace('\\', "\\\\").replace('\'', "\\'")
    )
}

impl Postmaster {
    fn socket(&self) -> PathBuf {
        self.options
            .socket_dir
            .join(format!(".s.PGSQL.{}", self.options.port))
    }

    fn observe(&mut self) -> Result<(Duration, Duration, Duration)> {
        let pid_path = self.data_dir.join("postmaster.pid");
        loop {
            if self
                .child
                .try_wait()
                .map_err(|e| unfinished(e.to_string()))?
                .is_some()
            {
                return Err(unfinished("the postmaster exited before becoming ready"));
            }
            if Instant::now() >= self.options.deadline {
                return Err(unfinished(
                    "the postmaster did not become ready before the deadline",
                ));
            }
            let ready = match fs::read_to_string(&pid_path) {
                Ok(text) => pid_file_ready(&text, self.child.id(), self.options.port),
                Err(e) if e.kind() == ErrorKind::NotFound => false,
                Err(e) => return Err(io_error(&pid_path, e)),
            };
            if ready
                && self
                    .socket()
                    .symlink_metadata()
                    .is_ok_and(|m| m.file_type().is_socket())
                && let Some((first, ready)) = log_events(&self.log)?
            {
                let noticed = self.launched.elapsed();
                let first = first.saturating_sub(self.launch_wall);
                let ready = ready.saturating_sub(self.launch_wall);
                if first > ready || ready > noticed + Duration::from_millis(1) {
                    return Err(unfinished(
                        "postmaster log timestamps disagree with the observed startup",
                    ));
                }
                return Ok((first, ready - first, noticed.saturating_sub(ready)));
            }
            thread::sleep(POLL);
        }
    }

    fn psql(&self, role: &str, name: &str, script: &str, variables: &[String]) -> Result<()> {
        if Instant::now() >= self.options.deadline {
            return Err(unfinished(
                "the startup deadline expired before SQL verification",
            ));
        }
        let input = self
            .options
            .config_file
            .with_extension(format!("{name}.sql"));
        let log = self
            .options
            .config_file
            .with_extension(format!("{name}.stderr"));
        write_new(&input, script.as_bytes())?;
        let input_file = File::open(&input).map_err(|e| io_error(&input, e))?;
        let log_file = new_file(&log)?;
        let psql = self.options.pg_bin.join("psql");
        let mut command = Command::new(&psql);
        command
            .env_clear()
            .env("LC_ALL", "C")
            .env("PGCLIENTENCODING", "UTF8")
            .args([
                "-XqAtw",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                role,
                "-p",
                &self.options.port.to_string(),
                "-h",
            ])
            .arg(&self.options.socket_dir)
            .args(["-d", &dbname(&self.options.database), "-f", "-"]);
        for var in variables {
            command.args(["-v", var]);
        }
        let mut child = command
            .stdin(input_file)
            .stdout(Stdio::null())
            .stderr(log_file)
            .spawn()
            .map_err(|e| io_error(&psql, e))?;
        match wait(&mut child, self.options.deadline) {
            Ok(Some(status)) if status.success() => Ok(()),
            Ok(Some(_)) => {
                let error = fs::read_to_string(&log).unwrap_or_default();
                if error.contains("seed_mismatch") {
                    Err(mismatch("the worker failed seed or role verification"))
                } else {
                    Err(unfinished(format!("{name} failed; see {}", log.display())))
                }
            }
            timed => {
                let _ = child.kill();
                child.wait().map_err(|e| io_error(&psql, e))?;
                let why = timed.err().map_or_else(
                    || format!("{name} exceeded the startup deadline"),
                    |e| e.to_string(),
                );
                Err(unfinished(why))
            }
        }
    }

    fn verify(&mut self, seed: &Manifest) -> Result<StartupTimings> {
        if &self.seed != seed {
            return Err(mismatch(
                "readiness was requested with a different seed manifest",
            ));
        }
        if let Some(timings) = &self.ready {
            if self
                .child
                .try_wait()
                .map_err(|e| unfinished(e.to_string()))?
                .is_some()
            {
                return Err(CellError::ServerRestarted);
            }
            return Ok(copy_timings(timings));
        }
        let (launch_to_first_log, first_log_to_ready, ready_to_noticed) = self.observe()?;
        let (controller, agent) = ROLES
            .split_once(AGENT_CONNECT)
            .ok_or_else(|| unfinished("the worker role script lacks the agent session boundary"))?;
        let start_position = seed
            .start_position
            .as_deref()
            .ok_or_else(|| mismatch("missing C0"))?;
        let variables = [
            format!("system_identifier={}", seed.system_identifier),
            format!("start_position={start_position}"),
            "capture_kind=log".into(),
            format!("catalog_digest={}", seed.catalog_digest),
            format!("role_digest={}", seed.role_digest),
            format!(
                "publication_digest={}",
                seed.publication_digest
                    .as_deref()
                    .ok_or_else(|| mismatch("missing publication digest"))?
            ),
        ];
        let verified = (|| {
            let first = Instant::now();
            self.psql(
                "tyn_control",
                "seed-check",
                &preflight(controller),
                &variables,
            )?;
            let first_session = first.elapsed();
            let write = Instant::now();
            self.psql("tyn_agent", "control-write", agent, &[])?;
            Ok(StartupTimings {
                launch_to_first_log,
                first_log_to_ready,
                ready_to_noticed,
                first_session,
                control_write: write.elapsed(),
            })
        })();
        if self
            .child
            .try_wait()
            .map_err(|e| unfinished(e.to_string()))?
            .is_some()
        {
            return Err(CellError::ServerRestarted);
        }
        let timings = verified?;
        self.ready = Some(copy_timings(&timings));
        Ok(timings)
    }

    fn stop(&mut self) -> Result<()> {
        if self.stopped {
            return if absent(&self.guard)? {
                Ok(())
            } else {
                Err(unfinished(
                    "shutdown was not confirmed; the clone remains guarded",
                ))
            };
        }
        let before = self
            .child
            .try_wait()
            .map_err(|e| unfinished(e.to_string()))?;
        let (status, signaled) = if let Some(status) = before {
            (status, false)
        } else {
            let signaled = output(Command::new("/bin/kill").args([
                "-s",
                "QUIT",
                &self.child.id().to_string(),
            ]))
            .is_ok();
            let Some(status) = wait(&mut self.child, Instant::now() + SHUTDOWN)
                .map_err(|e| unfinished(e.to_string()))?
            else {
                // An unconfirmed shutdown leaves the attempt locked against destruction.
                let _ = self.child.kill();
                self.stopped = wait(&mut self.child, Instant::now() + SHUTDOWN)
                    .map_err(|e| unfinished(e.to_string()))?
                    .is_some();
                return Err(unfinished(
                    "immediate shutdown timed out; the clone remains guarded",
                ));
            };
            (status, signaled)
        };
        self.stopped = true;
        let crashed = self.ready.is_some() && (!signaled || !status.success());
        let socket = self.socket();
        let clean = absent(&socket)?
            && absent(&socket.with_extension(format!("{}.lock", self.options.port)))?
            && absent(&self.data_dir.join("postmaster.pid"))?;
        if clean {
            fs::remove_file(&self.guard).map_err(|e| io_error(&self.guard, e))?;
        }
        if crashed {
            return Err(CellError::ServerRestarted);
        }
        if clean {
            Ok(())
        } else {
            Err(unfinished(
                "the postmaster left its PID file or socket; the clone remains guarded",
            ))
        }
    }
}

fn copy_timings(value: &StartupTimings) -> StartupTimings {
    StartupTimings {
        launch_to_first_log: value.launch_to_first_log,
        first_log_to_ready: value.first_log_to_ready,
        ready_to_noticed: value.ready_to_noticed,
        first_session: value.first_session,
        control_write: value.control_write,
    }
}

impl Drop for Postmaster {
    fn drop(&mut self) {
        if !self.stopped {
            let _ = self.stop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readiness_requires_the_owning_pid_port_and_primary_status() {
        let pid = "42\n/mnt/worker/data\n1710000000\n5433\n/tmp/worker\n\n123\nready \n";
        assert!(pid_file_ready(pid, 42, 5433));
        assert!(!pid_file_ready(pid, 43, 5433));
        assert!(!pid_file_ready(pid, 42, 5432));
        assert!(!pid_file_ready(&pid.replace("ready", "standby"), 42, 5433));
        assert_eq!(
            log_stamp("1710000000.001 LOG:  startup"),
            Some(Duration::new(1710000000, 1_000_000))
        );
    }

    #[test]
    fn the_sql_keeps_verification_ahead_of_the_two_agent_sessions() {
        let (controller, agent) = ROLES
            .split_once(AGENT_CONNECT)
            .expect("role session boundary");
        let sql = preflight(controller);
        for (name, _) in SEED_QUERIES {
            assert!(sql.find(&format!(":'{name}'")) < sql.find("ALTER ROLE tyn_agent LOGIN"));
        }
        assert!(agent.find("COMMIT;") < agent.find(AGENT_CONNECT.trim()));
        assert_eq!(dbname("a' b=\\c"), "dbname='a\\' b=\\\\c'");
    }

    #[test]
    fn an_exited_start_is_reaped_and_cannot_be_retried() {
        let root = std::env::temp_dir().join(format!("tyn-fake-start-{}", std::process::id()));
        DirBuilder::new()
            .mode(0o700)
            .create(&root)
            .expect("test directory");
        let root = root.canonicalize().expect("absolute test directory");
        let data = root.join("data");
        fs::create_dir(&data).expect("data directory");
        for name in [
            "postgresql.conf",
            "pg_hba.conf",
            "pg_ident.conf",
            "postgresql.auto.conf",
        ] {
            fs::write(data.join(name), b"").expect("empty seed configuration");
        }
        let fake = b"#!/bin/sh\nexit 17\n";
        OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o700)
            .open(root.join("postgres"))
            .expect("fake executable")
            .write_all(fake)
            .expect("fake body");
        let seed: Manifest = serde_json::from_value(serde_json::json!({
            "format": "tyn-seed/1", "seed_id": "seed", "tenant_id": "tenant", "project_id": "project",
            "version": 1, "source": null, "dataset": "tyn/seeds/seed", "snapshot": "tyn/seeds/seed@seed",
            "pg_version": "18.7", "pg_build_digest": hex(&Sha256::digest(fake)), "extensions": [],
            "head_parent": null, "role_profiles": ["standard"], "capture": {"kind": "log"},
            "system_identifier": 1, "slot_name": "tyn_ev", "start_position": "0/1",
            "publication_digest": "pub", "catalog_digest": "catalog", "role_digest": "roles",
            "config_digest": hex(&Sha256::digest(b"")), "tables": [], "sanitization": null,
            "bytes": 0, "created_at": 0, "manifest_digest": "mock"
        })).expect("test manifest");
        let attempt = Attempt {
            id: "run".into(),
            dataset: "tyn/workers/run".into(),
        };
        let mut cell = LocalCell {
            branch: Some(OwnedBranch {
                attempt: attempt.clone(),
                data_dir: data.clone(),
                seed: seed.clone(),
            }),
            ..LocalCell::default()
        };
        let branch = Branch {
            attempt,
            data_dir: data,
        };
        let options = StartOptions {
            pg_bin: root.clone(),
            database: "orders".into(),
            socket_dir: root.join("socket"),
            port: 5433,
            config_file: root.join("worker.conf"),
            deadline: Instant::now() + Duration::from_secs(2),
        };
        let mut postmaster = cell.start(&branch, &options).expect("spawn fake child");
        assert!(matches!(
            cell.ready(&mut postmaster, &seed),
            Err(CellError::Unfinished(_))
        ));
        assert_eq!(
            postmaster
                .child
                .try_wait()
                .expect("reaped child")
                .and_then(|status| status.code()),
            Some(17)
        );
        assert!(absent(&postmaster.guard).expect("clean attempt guard"));
        assert!(matches!(
            cell.start(&branch, &options),
            Err(CellError::ServerRestarted)
        ));
        fs::remove_dir_all(root).expect("test cleanup");
    }
}
