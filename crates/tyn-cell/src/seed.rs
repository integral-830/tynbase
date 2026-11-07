//! Builds a stopped PostgreSQL seed, one read-only snapshot and the manifest `tyn-seed/1`.
//! The manifest is written last,
//! so a build that stops anywhere leaves no manifest and nothing can use what it left.

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};
use tyn_core::manifest::{
    Capture, CatalogRow, Extension, FORMAT, Identity, Manifest, RoleProfile, SLOT, Table,
};

/// Block size of the seed dataset. A clone keeps the block size of its seed.
pub const RECORD_SIZE: u64 = 16 * 1024;

const SETTINGS: &str = "
listen_addresses = ''
max_prepared_transactions = 0
max_replication_slots = 2
restart_after_crash = off
log_connections = 'authorization'
wal_init_zero = off
wal_recycle = off
logical_decoding_work_mem = 64MB
full_page_writes = on
";

pub type Result<T> = std::result::Result<T, String>;

pub const CAPTURE_CATALOG: &str = include_str!("../../../sql/controls/catalog.sql");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Log,
    Off,
    Key,
    Append,
    Summary,
}

impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Log => "log",
            Self::Off => "off",
            Self::Key => "key",
            Self::Append => "append",
            Self::Summary => "summary",
        }
    }
}

impl std::str::FromStr for Mode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "log" => Ok(Self::Log),
            "off" => Ok(Self::Off),
            "key" => Ok(Self::Key),
            "append" => Ok(Self::Append),
            "summary" => Ok(Self::Summary),
            _ => Err("capture mode must be off, log, key, append or summary".into()),
        }
    }
}

/// The record `tyn-s004-seed-record/1`: the row version of every capture trigger, ledger function,
/// ledger table and ledger sequence as the seed was built, bound to its manifest.
fn seed_record(catalog: &str, manifest_digest: &str) -> Result<String> {
    let value: serde_json::Value =
        serde_json::from_str(catalog).map_err(|_| "invalid protected capture catalog")?;
    let mut versions = serde_json::Map::new();
    for row in value["catalog_versions"]
        .as_array()
        .ok_or("missing protected capture versions")?
    {
        let kind = match (row["kind"].as_str(), row["definition"]["kind"].as_str()) {
            (Some(kind @ ("trigger" | "function")), _) => kind,
            (Some("relation"), Some("r" | "p" | "S")) => "table",
            _ => continue,
        };
        let oid = row["object_oid"]
            .as_u64()
            .ok_or("missing capture object OID")?;
        let xmin = row["row_xmin"]
            .as_str()
            .ok_or("missing capture row version")?;
        versions.insert(format!("{kind}:{oid}"), xmin.into());
    }
    Ok(serde_json::json!({"format": "tyn-s004-seed-record/1",
        "manifest_digest": manifest_digest, "catalog_versions": versions})
    .to_string())
}

pub(crate) fn capture_catalog(text: &str) -> Result<(Mode, Vec<CatalogRow>)> {
    let value: serde_json::Value =
        serde_json::from_str(text).map_err(|_| "invalid protected capture catalog")?;
    let mode: Mode = value["installation"]["mode"]
        .as_str()
        .ok_or("missing protected capture mode")?
        .parse()?;
    let versions = value["catalog_versions"]
        .as_array()
        .filter(|rows| !rows.is_empty())
        .ok_or("missing protected capture versions")?;
    if matches!(mode, Mode::Log | Mode::Off) {
        return Err("invalid trigger capture mode".into());
    }
    let rows = versions
        .iter()
        .map(|row| {
            let kind = row["kind"].as_str().ok_or("missing capture object kind")?;
            let oid = row["object_oid"]
                .as_u64()
                .ok_or("missing capture object OID")?;
            let xmin = row["row_xmin"]
                .as_str()
                .and_then(|value| value.parse().ok())
                .ok_or("missing capture row version")?;
            let position = row["row_position"]
                .as_str()
                .ok_or("missing capture row position")?;
            Ok(CatalogRow {
                object: format!("{kind}:{oid}"),
                xmin,
                position: position.into(),
            })
        })
        .collect::<Result<_>>()?;
    Ok((mode, rows))
}

/// Where the seed lives. ZFS on a host, a plain folder in tests.
pub trait Storage {
    fn dataset(&self) -> &str;
    /// Makes the empty dataset and returns its folder.
    fn create(&self) -> Result<PathBuf>;
    /// Block size of one file as the file system reports it.
    fn block_size(&self, file: &Path) -> Result<u64>;
    /// Takes the one snapshot, makes the dataset read-only and returns the snapshot name.
    fn publish(&self) -> Result<String>;
    fn bytes(&self) -> Result<u64>;
}

pub struct Zfs {
    dataset: String,
    sudo: bool,
}

impl Zfs {
    /// `sudo` runs `zfs` and `chown` through `sudo -n`, because Linux mounts only for root.
    pub fn new(dataset: &str, sudo: bool) -> Result<Self> {
        let part = |p: &str| {
            p.starts_with(|c: char| c.is_ascii_alphanumeric())
                && p.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "_-.".contains(c))
        };
        if !dataset.contains('/') || !dataset.split('/').all(part) {
            return Err(format!("not a dataset name: {dataset}"));
        }
        Ok(Self {
            dataset: dataset.into(),
            sudo,
        })
    }

    fn run(&self, program: &str, args: &[&str]) -> Result<String> {
        let mut command = Command::new(if self.sudo { "sudo" } else { program });
        if self.sudo {
            command.args(["-n", program]);
        }
        output(command.args(args))
    }

    fn mount_path(&self, properties: &str) -> Result<PathBuf> {
        if let Some((mountpoint, "yes")) = properties.trim_end_matches('\n').split_once('\t') {
            let path = Path::new(mountpoint);
            if path.is_absolute() && path.is_dir() {
                return Ok(path.to_path_buf());
            }
        }
        Err(format!(
            "{} has no mounted directory (mountpoint,mounted: {:?})",
            self.dataset,
            properties.trim_end()
        ))
    }
}

impl Storage for Zfs {
    fn dataset(&self) -> &str {
        &self.dataset
    }

    fn create(&self) -> Result<PathBuf> {
        let size = format!("recordsize={RECORD_SIZE}");
        self.run("zfs", &["create", "-o", &size, &self.dataset])?;
        let properties = self.run(
            "zfs",
            &["list", "-H", "-o", "mountpoint,mounted", &self.dataset],
        )?;
        let folder = self.mount_path(&properties)?;
        if self.sudo {
            // The server runs as the current user, who must own the folder.
            let user = current_user()?;
            self.run("chown", &[&user, &folder.to_string_lossy()])?;
        }
        Ok(folder)
    }

    fn block_size(&self, file: &Path) -> Result<u64> {
        std::fs::metadata(file)
            .map(|m| m.blksize())
            .map_err(|e| format!("{}: {e}", file.display()))
    }

    fn publish(&self) -> Result<String> {
        let snapshot = format!("{}@seed", self.dataset);
        self.run("zfs", &["snapshot", &snapshot])?;
        self.run("zfs", &["set", "readonly=on", &self.dataset])?;
        Ok(snapshot)
    }

    fn bytes(&self) -> Result<u64> {
        let text = self.run(
            "zfs",
            &["get", "-Hp", "-o", "value", "referenced", &self.dataset],
        )?;
        text.trim().parse().map_err(|_| "zfs gave no size".into())
    }
}

/// Failures that tests inject (S002 card and expected results).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    UnfrozenPage,
    StopAfterSlot,
}

pub struct Build {
    pub pg_bin: PathBuf,
    /// Database that the loader creates and fills.
    pub database: String,
    /// Program and arguments that load the data. It gets `PGHOST`, `PGPORT` and `PGUSER`.
    pub load: Vec<String>,
    pub tenant_id: String,
    pub project_id: String,
    pub manifest: PathBuf,
    pub fault: Option<Fault>,
}

/// Stops the server when the build leaves early.
struct Server {
    pg_ctl: PathBuf,
    data: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.data.join("postmaster.pid").exists() {
            let mut stop = Command::new(&self.pg_ctl);
            let _ = output(
                stop.arg("-D")
                    .arg(&self.data)
                    .args(["-w", "-m", "immediate", "stop"]),
            );
        }
    }
}

/// A private folder for the socket and the server log, outside the seed.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Result<Self> {
        // A socket path must stay short, so this is in /tmp and not in TMPDIR.
        let path = PathBuf::from(format!("/tmp/tynseed-{}", hex(&random::<8>()?)));
        let mut builder = std::fs::DirBuilder::new();
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder
            .create(&path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Build {
    pub fn run(&self, storage: &dyn Storage) -> Result<Manifest> {
        self.run_with_capture(storage, Mode::Log)
    }

    pub fn run_with_capture(&self, storage: &dyn Storage, mode: Mode) -> Result<Manifest> {
        // A published seed is never changed.
        if self.manifest.exists() {
            return Err(format!("{} already exists", self.manifest.display()));
        }
        // Found now, not after the manifest is published.
        let record = self.manifest.with_extension("record.json");
        if record.exists() {
            return Err(format!("{} already exists", record.display()));
        }
        if !is_uuid(&self.tenant_id) || !is_uuid(&self.project_id) {
            return Err("tenant and project must be UUIDs".into());
        }
        let scratch = Scratch::new()?;
        let data = storage.create()?.join("data");
        let user = current_user()?;
        output(
            Command::new(self.pg_bin.join("initdb"))
                .arg("-D")
                .arg(&data)
                .args([
                    "-U",
                    "tyn_control",
                    "-E",
                    "UTF8",
                    "--locale=C",
                    "--data-checksums",
                ])
                .args(["--auth=reject"]),
        )?;
        let log_capture = mode == Mode::Log;
        let wal_level = if log_capture { "logical" } else { "replica" };
        append(
            &data.join("postgresql.conf"),
            &format!("{SETTINGS}\nwal_level = '{wal_level}'\n"),
        )?;
        // Only tyn_control, only over the local socket, only as this system user.
        write(
            &data.join("pg_hba.conf"),
            "local all tyn_control peer map=tyn\n",
        )?;
        write(
            &data.join("pg_ident.conf"),
            &format!("tyn {user} tyn_control\n"),
        )?;

        let pg_ctl = self.pg_bin.join("pg_ctl");
        let server = Server {
            pg_ctl: pg_ctl.clone(),
            data: data.clone(),
        };
        let log = scratch.0.join("server.log");
        let socket = format!("-k {} -p 5432", scratch.0.display());
        output(
            Command::new(&pg_ctl)
                .arg("-D")
                .arg(&data)
                .args(["-w", "-o", &socket, "-l"])
                .arg(&log)
                .arg("start"),
        )
        .map_err(|e| format!("{e}\n{}", std::fs::read_to_string(&log).unwrap_or_default()))?;

        let (program, arguments) = self.load.split_first().ok_or("no load command")?;
        output(
            Command::new(program)
                .args(arguments)
                .env("PGHOST", &scratch.0)
                .env("PGPORT", "5432")
                .env("PGUSER", "tyn_control")
                // The only database for sure before the load.
                .env("PGDATABASE", "postgres")
                .env_remove("PGPASSWORD")
                .env_remove("PGSERVICE")
                .env("PATH", path_with(&self.pg_bin)),
        )?;

        // ALTER SYSTEM would override the seed settings where config_digest does not look.
        let auto = read(&data.join("postgresql.auto.conf"))?;
        if String::from_utf8_lossy(&auto)
            .lines()
            .any(|l| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
        {
            return Err("the load left settings in postgresql.auto.conf".into());
        }
        let sql = |text: &str| self.sql(&scratch.0, text);
        sql(&format!(
            "\\set capture_log {log_capture}\n{}",
            include_str!("../../../sql/seed/setup.sql")
        ))?;
        if self.fault == Some(Fault::UnfrozenPage) {
            sql("UPDATE public.orders SET status = status WHERE id = 1")?;
        }
        let unfrozen = sql(include_str!("../../../sql/seed/unfrozen.sql"))?;
        if unfrozen.trim() != "0" {
            return Err(format!(
                "{} tables have pages that are not frozen",
                unfrozen.trim()
            ));
        }
        if sql("SELECT count(*) FROM pg_database WHERE encoding <> pg_char_to_encoding('UTF8')")?
            .trim()
            != "0"
        {
            return Err("every database must use UTF8".into());
        }
        let largest = sql("SELECT pg_relation_filepath(oid) FROM pg_class \
                           WHERE relkind = 'r' AND relnamespace::regnamespace::text NOT IN \
                           ('pg_catalog', 'information_schema') ORDER BY pg_relation_size(oid) DESC LIMIT 1")?;
        let block = storage.block_size(&data.join(largest.trim()))?;
        if block != RECORD_SIZE {
            return Err(format!(
                "block size of a table file is {block}, not {RECORD_SIZE}"
            ));
        }

        let tables = tables(&sql(include_str!("../../../sql/seed/tables.sql"))?)?;
        let mut ledger_catalog = None;
        let (capture, start) = match mode {
            Mode::Log => {
                sql(&format!(
                    "SELECT pg_create_logical_replication_slot('{SLOT}', 'pgoutput')"
                ))?;
                let start = sql(&format!(
                    "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '{SLOT}'"
                ))?;
                (Capture::Log, Some(start.trim().to_owned()))
            }
            Mode::Off => {
                if sql("SELECT NOT EXISTS (SELECT FROM pg_replication_slots) AND NOT EXISTS (SELECT FROM pg_publication) AND to_regnamespace('tyn_capture') IS NULL")?
                    .trim() != "t"
                {
                    return Err("capture-off seed contains capture objects".into());
                }
                (Capture::Off, None)
            }
            mode => {
                let scratch_oid: u32 = sql("SELECT 'tyn_scratch'::regnamespace::oid")?
                    .trim()
                    .parse()
                    .map_err(|_| "missing scratch namespace OID")?;
                sql(&format!(
                    "\\set capture_mode {}\n\\set scratch_schema_oid {scratch_oid}\n{}",
                    mode.name(),
                    include_str!("../../../sql/controls/install.sql")
                ))?;
                let catalog = sql(CAPTURE_CATALOG)?;
                let (observed_mode, rows) = capture_catalog(&catalog)?;
                if observed_mode != mode {
                    return Err("installed capture mode differs".into());
                }
                ledger_catalog = Some(catalog);
                (Capture::Trigger { rows }, None)
            }
        };
        let extensions =
            sql("SELECT extname || ' ' || extversion FROM pg_extension ORDER BY extname")?
                .lines()
                .filter_map(|l| l.split_once(' '))
                .map(|(name, version)| Extension {
                    name: name.into(),
                    version: version.into(),
                })
                .collect();
        let catalog_digest =
            digest(sql(include_str!("../../../sql/seed/catalog_state.sql"))?.as_bytes());
        let role_digest = digest(sql(include_str!("../../../sql/seed/role_state.sql"))?.as_bytes());
        let publication_digest = match capture {
            Capture::Log => Some(digest(
                sql(include_str!("../../../sql/seed/publication_state.sql"))?.as_bytes(),
            )),
            _ => None,
        };
        let pg_version = sql("SHOW server_version")?;
        if log_capture && self.fault == Some(Fault::StopAfterSlot) {
            return Err("stopped after the slot was created (injected)".into());
        }

        output(
            Command::new(&pg_ctl)
                .arg("-D")
                .arg(&data)
                .args(["-w", "-m", "fast", "stop"]),
        )?;
        drop(server);
        let control = output(Command::new(self.pg_bin.join("pg_controldata")).arg(&data))?;
        let control_value = |name: &str| {
            control
                .lines()
                .find_map(|l| l.strip_prefix(name)?.strip_prefix(':'))
                .map(str::trim)
                .ok_or(format!("pg_controldata has no {name}"))
        };
        let state = control_value("Database cluster state")?;
        if state != "shut down" {
            return Err(format!("cluster state is {state}, not shut down"));
        }
        let system_identifier = control_value("Database system identifier")?
            .parse()
            .map_err(|_| "bad system identifier")?;
        let mut config = Vec::new();
        for name in ["postgresql.conf", "pg_hba.conf", "pg_ident.conf"] {
            config.extend(read(&data.join(name))?);
        }

        let now = now()?;
        let snapshot = storage.publish()?;
        let manifest = Manifest {
            format: FORMAT.into(),
            seed_id: uuid_v7(now / 1000, random()?),
            tenant_id: self.tenant_id.clone(),
            project_id: self.project_id.clone(),
            version: 1,
            source: None,
            dataset: storage.dataset().into(),
            snapshot,
            pg_version: pg_version
                .split_whitespace()
                .next()
                .unwrap_or_default()
                .into(),
            pg_build_digest: digest(&read(&self.pg_bin.join("postgres"))?),
            extensions,
            head_parent: None,
            role_profiles: vec![RoleProfile::Standard],
            capture,
            system_identifier,
            slot_name: log_capture.then(|| SLOT.into()),
            start_position: start,
            publication_digest,
            catalog_digest,
            role_digest,
            config_digest: digest(&config),
            tables,
            sanitization: None,
            bytes: storage.bytes()?,
            created_at: now,
            manifest_digest: String::new(),
        };
        let bytes = manifest.write().map_err(|e| e.to_string())?;
        publish_file(&self.manifest, &bytes)?;
        let published = Manifest::read(&bytes).map_err(|e| e.to_string())?;
        if let Some(catalog) = ledger_catalog {
            let record = seed_record(&catalog, &published.manifest_digest)?;
            publish_file(
                &self.manifest.with_extension("record.json"),
                record.as_bytes(),
            )?;
        }
        Ok(published)
    }

    fn sql(&self, socket: &Path, text: &str) -> Result<String> {
        let mut child = Command::new(self.pg_bin.join("psql"))
            .args([
                "-XqAtw",
                "-v",
                "ON_ERROR_STOP=1",
                "-p",
                "5432",
                "-U",
                "tyn_control",
                "-h",
            ])
            .arg(socket)
            .args(["-d", &self.database, "-f", "-"])
            .env_remove("PGSERVICE")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("psql: {e}"))?;
        // Each script is far smaller than a pipe buffer or psql reads it all before it answers.
        if let Some(mut input) = child.stdin.take() {
            input
                .write_all(text.as_bytes())
                .map_err(|e| format!("psql: {e}"))?;
        }
        let done = child.wait_with_output().map_err(|e| format!("psql: {e}"))?;
        if !done.status.success() {
            return Err(format!(
                "psql: {}",
                String::from_utf8_lossy(&done.stderr).trim()
            ));
        }
        Ok(String::from_utf8_lossy(&done.stdout).into_owned())
    }
}

fn tables(json: &str) -> Result<Vec<Table>> {
    let rows: serde_json::Value =
        serde_json::from_str(json).map_err(|e| format!("table list: {e}"))?;
    let text = |v: &serde_json::Value| v.as_str().map(str::to_owned);
    rows.as_array()
        .ok_or("no covered table")?
        .iter()
        .map(|row| {
            let keys: Vec<String> = row["key_columns"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(text)
                .collect();
            let keys_missing = keys.is_empty();
            Ok(Table {
                schema: text(&row["schema"]).ok_or("table without schema")?,
                name: text(&row["name"]).ok_or("table without name")?,
                object_id: row["object_id"]
                    .as_u64()
                    .and_then(|v| v.try_into().ok())
                    .ok_or("table without object id")?,
                eligible: !keys.is_empty(),
                reason: keys.is_empty().then(|| "no primary key".into()),
                key_columns: keys,
                identity: if keys_missing {
                    Identity::FullNoKey
                } else {
                    Identity::Full
                },
                partition_root: text(&row["partition_root"]),
                widest_row_bytes: row["widest_row_bytes"]
                    .as_u64()
                    .ok_or("table without width")?,
                converted_from_unlogged: false,
            })
        })
        .collect()
}

fn output(command: &mut Command) -> Result<String> {
    let name = command.get_program().to_string_lossy().into_owned();
    // The server inherits no pipe of ours, or waiting for pg_ctl would never end.
    let done = command
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .output()
        .map_err(|e| format!("{name}: {e}"))?;
    if !done.status.success() {
        return Err(format!(
            "{name}: {}",
            String::from_utf8_lossy(&done.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&done.stdout).into_owned())
}

fn current_user() -> Result<String> {
    Ok(output(Command::new("id").arg("-un"))?.trim().into())
}

fn path_with(first: &Path) -> std::ffi::OsString {
    let rest = std::env::var_os("PATH").unwrap_or_default();
    let all = std::iter::once(first.to_path_buf()).chain(std::env::split_paths(&rest));
    std::env::join_paths(all).unwrap_or(rest)
}

fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| format!("{}: {e}", path.display()))
}

fn write(path: &Path, text: &str) -> Result<()> {
    std::fs::write(path, text).map_err(|e| format!("{}: {e}", path.display()))
}

fn append(path: &Path, text: &str) -> Result<()> {
    std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .and_then(|mut f| f.write_all(text.as_bytes()))
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// Writes the whole file or nothing, and never replaces one.
fn publish_file(path: &Path, bytes: &[u8]) -> Result<()> {
    // A name of its own, or two builds could mix their bytes.
    let mut partial = path.as_os_str().to_owned();
    partial.push(format!(".{}.partial", hex(&random::<8>()?)));
    let partial = PathBuf::from(partial);
    let fail = |e: std::io::Error| format!("{}: {e}", path.display());
    let written = std::fs::File::create_new(&partial)
        .and_then(|mut f| f.write_all(bytes).and_then(|()| f.sync_all()))
        // A hard link fails when the target exists. A rename would replace it.
        .and_then(|()| std::fs::hard_link(&partial, path));
    let _ = std::fs::remove_file(&partial);
    written.map_err(fail)
}

fn digest(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(|e| format!("/dev/urandom: {e}"))?;
    Ok(bytes)
}

fn now() -> Result<u64> {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "clock before 1970")?;
    u64::try_from(since.as_micros()).map_err(|_| "clock out of range".into())
}

/// RFC 9562: 48 bits of Unix milliseconds, version 7, variant 10, the rest random.
fn uuid_v7(milliseconds: u64, mut bytes: [u8; 16]) -> String {
    bytes[..6].copy_from_slice(&milliseconds.to_be_bytes()[2..]);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    let h = hex(&bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &h[..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..]
    )
}

fn is_uuid(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit() && !b.is_ascii_uppercase(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Untouched;

    impl Storage for Untouched {
        fn dataset(&self) -> &str {
            "untouched"
        }
        fn create(&self) -> Result<PathBuf> {
            Err("the build started".into())
        }
        fn block_size(&self, _: &Path) -> Result<u64> {
            Err("unused".into())
        }
        fn publish(&self) -> Result<String> {
            Err("unused".into())
        }
        fn bytes(&self) -> Result<u64> {
            Err("unused".into())
        }
    }

    #[test]
    fn a_leftover_seed_record_stops_a_build_before_it_starts() -> Result<()> {
        let folder = std::env::temp_dir().join(format!("tyn-seed-record-{}", std::process::id()));
        std::fs::create_dir_all(&folder).map_err(|e| e.to_string())?;
        let manifest = folder.join("seed.json");
        std::fs::write(manifest.with_extension("record.json"), "{}").map_err(|e| e.to_string())?;
        let build = Build {
            pg_bin: folder.clone(),
            database: "d".into(),
            load: Vec::new(),
            tenant_id: "t".into(),
            project_id: "p".into(),
            manifest,
            fault: None,
        };
        let refused = build.run_with_capture(&Untouched, Mode::Log).err();
        std::fs::remove_dir_all(&folder).map_err(|e| e.to_string())?;
        assert!(
            refused
                .as_ref()
                .is_some_and(|why| why.ends_with("seed.record.json already exists")),
            "{refused:?}"
        );
        Ok(())
    }

    #[test]
    fn the_seed_record_holds_triggers_functions_tables_and_sequences() -> Result<()> {
        let row = |kind: &str, relkind: &str, oid: u32| {
            format!(
                r#"{{"kind":"{kind}","object_oid":{oid},"row_xmin":"804","definition":{{"kind":"{relkind}"}}}}"#
            )
        };
        let rows = [
            row("schema", "", 1),
            row("relation", "r", 2),
            row("relation", "i", 3),
            row("relation", "S", 4),
            row("function", "", 5),
            row("trigger", "", 6),
            row("owner", "", 7),
        ];
        let catalog = format!(r#"{{"catalog_versions":[{}]}}"#, rows.join(","));
        assert_eq!(
            seed_record(&catalog, "d")?,
            r#"{"catalog_versions":{"function:5":"804","table:2":"804","table:4":"804","trigger:6":"804"},"format":"tyn-s004-seed-record/1","manifest_digest":"d"}"#
        );
        Ok(())
    }

    #[test]
    fn ids_and_names_are_checked() {
        let id = uuid_v7(0x0123_4567_89ab, [0xff; 16]);
        assert_eq!(id, "01234567-89ab-7fff-bfff-ffffffffffff");
        assert!(is_uuid(&id) && !is_uuid("7") && !is_uuid(&id.to_uppercase()));
        assert!(Zfs::new("tank/seed/a1", false).is_ok());
        for bad in ["tank", "-r/x", "tank/x@y", "tank//x", "tank/-x", "tank/x y"] {
            assert!(Zfs::new(bad, false).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_seed_requires_a_mounted_absolute_path() {
        let storage = Zfs::new("tank/seeds/a1", false).unwrap();
        assert_eq!(storage.mount_path("/\tyes\n").unwrap(), Path::new("/"));
        for invalid in [
            "none\tno\n",
            "legacy\tyes\n",
            "relative\tyes\n",
            "/dev/null\tyes\n",
            "/\tno\n",
            "/\t-\n",
            "/\n",
            "/\tyes\n/\tyes\n",
        ] {
            assert!(storage.mount_path(invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn a_manifest_is_never_replaced() {
        let path = std::env::temp_dir().join(format!("tyn-manifest-{}", std::process::id()));
        publish_file(&path, b"first").unwrap();
        assert!(publish_file(&path, b"second").is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"first");
        std::fs::remove_file(path).unwrap();
    }
}
