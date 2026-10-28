//! Capture one sealed PostgreSQL log window over the private controller socket.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Read, Write as _};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use tyn_core::manifest::{Capture, SLOT};
use tyn_core::pgoutput::{DecodeLimits, Frame, FrameError, Lsn, decode_copy};

use crate::evidence::{Evidence, EvidenceCapture, EvidenceError};
use crate::{Branch, CellError, Manifest, StartOptions};

const OPEN: &str = include_str!("../../../sql/worker/open.sql");
const SEAL: &str = include_str!("../../../sql/worker/seal.sql");
const READ: &str = "\
SET DateStyle = 'ISO';
SET IntervalStyle = 'postgres';
SET extra_float_digits = 1;
SET bytea_output = 'hex';
SET TimeZone = 'UTC';
COPY (
    SELECT data FROM pg_catalog.pg_logical_slot_peek_binary_changes(
        'tyn_ev', :'tyn_end'::pg_lsn, NULL::integer, 'proto_version', '1',
        'publication_names', 'tyn_all', 'messages', 'true', 'binary', 'false'
    )
) TO STDOUT (FORMAT binary);
";
const CHECK_TARGET: &str = r"
SET client_min_messages = warning;
-- A failed marker statement holds the private nonce; keep its text out of the server log.
SET log_min_error_statement = panic;
SET search_path = pg_catalog;
SELECT session_user = 'tyn_control' AND current_user = 'tyn_control'
       AND coalesce(system_user LIKE 'peer:%', false)
       AND inet_client_addr() IS NULL AND NOT pg_is_in_recovery()
       AND current_setting('data_directory') = convert_from(decode(:'tyn_data', 'hex'), 'UTF8')
       AND current_setting('server_encoding') = 'UTF8'
       AND current_setting('restart_after_crash') = 'off'
       AND (SELECT system_identifier::text FROM pg_control_system()) = :'tyn_system'
       AND EXISTS (
           SELECT FROM pg_replication_slots
           WHERE slot_name = 'tyn_ev' AND database = current_database()
             AND slot_type = 'logical' AND plugin = 'pgoutput'
             AND NOT temporary AND NOT two_phase AND NOT active
             AND restart_lsn IS NOT NULL AND invalidation_reason IS NULL
             AND confirmed_flush_lsn = :'tyn_c0'::pg_lsn
       ) AS tyn_target_ok,
       (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint AS tyn_epoch
\gset
\if :tyn_target_ok
\else
\echo tyn_evidence_incomplete
\quit
\endif
SELECT :'tyn_expected_epoch' = '0' OR :'tyn_epoch' = :'tyn_expected_epoch' AS tyn_epoch_ok
\gset
\if :tyn_epoch_ok
\else
\echo tyn_evidence_server_restarted
\quit
\endif
";
const META_BYTES: usize = 128;
const POLL: Duration = Duration::from_millis(3);

/// Local capture over a ready branch's private controller connection.
pub struct LocalEvidence;

/// A committed OPEN and its private attempt binding.
pub struct Opened {
    endpoint: Endpoint,
    binding: Binding,
    epoch: i64,
    record: Lsn,
}

/// The committed SEAL and the upper limit for repeatable peeks.
pub struct Sealed {
    opened: Opened,
    record: Lsn,
    upper: Lsn,
}

type Result<T> = std::result::Result<T, EvidenceError>;

struct Endpoint {
    options: StartOptions,
    data_dir: String,
    pool: String,
    system: u64,
    c0: Lsn,
}

impl Endpoint {
    fn new(branch: &Branch, seed: &Manifest, options: &StartOptions) -> Result<Self> {
        if seed.capture != Capture::Log
            || seed.slot_name.as_deref() != Some(SLOT)
            || options.port == 0
            || options.database.is_empty()
        {
            return Err(EvidenceError::Incomplete);
        }
        let pool = branch
            .attempt
            .dataset
            .split_once('/')
            .map(|(pool, _)| pool)
            .filter(|pool| safe_name(pool) && seed.dataset.split('/').next() == Some(*pool))
            .ok_or(EvidenceError::Incomplete)?;
        if !safe_name(&branch.attempt.id)
            || branch.attempt.dataset.rsplit('/').next() != Some(branch.attempt.id.as_str())
        {
            return Err(EvidenceError::Incomplete);
        }
        if !branch.data_dir.is_absolute() || !options.socket_dir.is_absolute() {
            return Err(EvidenceError::Incomplete);
        }
        let data = branch
            .data_dir
            .canonicalize()
            .map_err(|_| unfinished("cannot resolve trial data directory"))?;
        if data != branch.data_dir
            || data.file_name() != Some(OsStr::new("data"))
            || data.parent().and_then(Path::file_name) != Some(OsStr::new(&branch.attempt.id))
        {
            return Err(EvidenceError::Incomplete);
        }
        let socket = options
            .socket_dir
            .canonicalize()
            .map_err(|_| unfinished("cannot resolve private controller socket"))?;
        let data_dir = data.to_str().ok_or(EvidenceError::Incomplete)?.to_owned();
        if !socket
            .to_str()
            .is_some_and(|path| !path.contains([',', '\n', '\r']))
        {
            return Err(EvidenceError::Incomplete);
        }
        let mut options = options.clone();
        options.socket_dir = socket;
        Ok(Self {
            options,
            data_dir,
            pool: pool.into(),
            system: seed.system_identifier,
            c0: parse_lsn(
                seed.start_position
                    .as_deref()
                    .ok_or(EvidenceError::Incomplete)?,
            )?,
        })
    }

    fn controller(&self, script: String, limit: usize, deadline: Instant) -> Result<Vec<u8>> {
        let mut command = Command::new(self.options.pg_bin.join("psql"));
        let db = format!(
            "dbname='{}'",
            self.options
                .database
                .replace('\\', "\\\\")
                .replace('\'', "\\'")
        );
        command
            .env_clear()
            .env("LC_ALL", "C")
            .env("PGCLIENTENCODING", "UTF8")
            .args([
                "-XqAtw",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "tyn_control",
                "-p",
                &self.options.port.to_string(),
                "-h",
            ])
            .arg(&self.options.socket_dir)
            .args(["-d", &db, "-f", "-"]);
        let bytes = run_command(command, script, limit, deadline)?;
        // The check after the peek prints its status after the COPY bytes.
        if bytes.ends_with(b"tyn_evidence_incomplete\n") {
            return Err(EvidenceError::Incomplete);
        }
        if bytes.ends_with(b"tyn_evidence_server_restarted\n") {
            return Err(EvidenceError::Cell(CellError::ServerRestarted));
        }
        Ok(bytes)
    }

    fn start_sql(&self, epoch: i64) -> String {
        // pg_control_system exposes the manifest's unsigned identifier as a signed bigint.
        let pg_system = i64::from_be_bytes(self.system.to_be_bytes());
        format!(
            "\\set tyn_data {}\n\\set tyn_system {pg_system}\n\\set tyn_c0 {}\n\\set tyn_expected_epoch {epoch}\n",
            hex(self.data_dir.as_bytes()),
            lsn_text(self.c0)
        )
    }
}

#[derive(PartialEq, Eq)]
struct HostSession {
    boot_id: String,
    load_guid: u64,
}

impl HostSession {
    fn read(pool: &str, deadline: Instant) -> Result<Self> {
        let boot_id = fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .map_err(|_| unfinished("cannot read the kernel boot ID"))?;
        let boot_id = boot_id.trim_end_matches('\n');
        if boot_id.len() != 36
            || !boot_id.bytes().enumerate().all(|(i, byte)| {
                if [8, 13, 18, 23].contains(&i) {
                    byte == b'-'
                } else {
                    byte.is_ascii_hexdigit()
                }
            })
        {
            return Err(EvidenceError::Incomplete);
        }
        let mut command = Command::new("sudo");
        command.args([
            "-n",
            "zpool",
            "get",
            "-Hp",
            "-o",
            "value",
            "load_guid",
            pool,
        ]);
        let guid = run_command(command, String::new(), META_BYTES, deadline)?;
        let load_guid = line(&guid)?
            .parse::<u64>()
            .map_err(|_| EvidenceError::Incomplete)?;
        if load_guid == 0 {
            return Err(EvidenceError::Incomplete);
        }
        Ok(Self {
            boot_id: boot_id.into(),
            load_guid,
        })
    }

    fn verify(&self, pool: &str, deadline: Instant) -> Result<()> {
        if *self != Self::read(pool, deadline)? {
            return Err(EvidenceError::Incomplete);
        }
        Ok(())
    }
}

struct Binding {
    host: HostSession,
    attempt: String,
    nonce: [u8; 32],
}

impl Binding {
    fn prefix(&self, kind: &str) -> String {
        // SQL appends the start time from this connection. The reader compares the full bytes.
        format!(
            "tyn-marker/1\n{kind}\n{}\n1\n{}\n{}\n{}\n",
            self.attempt,
            hex(&self.nonce),
            self.host.boot_id,
            self.host.load_guid
        )
    }

    fn marker_sql(&self, endpoint: &Endpoint, epoch: i64, kind: &str, action: &str) -> String {
        let mut sql = endpoint.start_sql(epoch);
        sql.push_str(&format!(
            "\\set tyn_marker {}\n",
            hex(self.prefix(kind).as_bytes())
        ));
        sql.push_str(CHECK_TARGET);
        sql.push_str(action);
        sql
    }
}

impl EvidenceCapture for LocalEvidence {
    type Opened = Opened;
    type Sealed = Sealed;

    fn open(
        &mut self,
        branch: &Branch,
        seed: &Manifest,
        options: &StartOptions,
        deadline: Instant,
    ) -> Result<Opened> {
        let endpoint = Endpoint::new(branch, seed, options)?;
        let host = HostSession::read(&endpoint.pool, deadline)?;
        let mut nonce = [0; 32];
        File::open("/dev/urandom")
            .and_then(|mut file| file.read_exact(&mut nonce))
            .map_err(|_| unfinished("cannot obtain the private OPEN nonce"))?;
        let binding = Binding {
            host,
            attempt: branch.attempt.id.clone(),
            nonce,
        };
        let output = endpoint.controller(
            binding.marker_sql(&endpoint, 0, "OPEN", OPEN),
            META_BYTES,
            deadline,
        )?;
        let (epoch, record) = fields(&output)?;
        let epoch = epoch
            .parse::<i64>()
            .ok()
            .filter(|epoch| *epoch > 0)
            .ok_or(EvidenceError::Incomplete)?;
        let record = parse_lsn(record)?;
        if record < endpoint.c0 {
            return Err(EvidenceError::Incomplete);
        }
        binding.host.verify(&endpoint.pool, deadline)?;
        Ok(Opened {
            endpoint,
            binding,
            epoch,
            record,
        })
    }

    fn seal(&mut self, opened: Opened, deadline: Instant) -> Result<Sealed> {
        let endpoint = &opened.endpoint;
        opened.binding.host.verify(&endpoint.pool, deadline)?;
        let sql = opened
            .binding
            .marker_sql(endpoint, opened.epoch, "SEAL", SEAL);
        let output = endpoint.controller(sql, META_BYTES, deadline)?;
        let (record, upper) = fields(&output)?;
        let (record, upper) = (parse_lsn(record)?, parse_lsn(upper)?);
        if record <= opened.record || upper <= record {
            return Err(EvidenceError::Incomplete);
        }
        opened.binding.host.verify(&endpoint.pool, deadline)?;
        Ok(Sealed {
            opened,
            record,
            upper,
        })
    }

    fn read(
        &mut self,
        sealed: &Sealed,
        limits: DecodeLimits,
        deadline: Instant,
    ) -> Result<Evidence> {
        let opened = &sealed.opened;
        let endpoint = &opened.endpoint;
        opened.binding.host.verify(&endpoint.pool, deadline)?;
        let mut sql = endpoint.start_sql(opened.epoch);
        sql.push_str(&format!("\\set tyn_end {}\n", lsn_text(sealed.upper)));
        sql.push_str(CHECK_TARGET);
        sql.push_str(READ);
        // Check the slot again after the peek in the same fresh connection.
        sql.push_str(CHECK_TARGET);
        let copy = endpoint.controller(sql, limits.max_copy_bytes, deadline)?;
        let frames = decode_copy(&copy, limits).map_err(EvidenceError::Frame)?;
        drop(copy);
        let open = format!("{}{}", opened.binding.prefix("OPEN"), opened.epoch);
        let seal = format!("{}{}", opened.binding.prefix("SEAL"), opened.epoch);
        let evidence = verify_frames(
            frames,
            endpoint.c0,
            Boundary {
                emitted: opened.record,
                payload: open.as_bytes(),
            },
            Boundary {
                emitted: sealed.record,
                payload: seal.as_bytes(),
            },
            sealed.upper,
        )?;
        opened.binding.host.verify(&endpoint.pool, deadline)?;
        Ok(evidence)
    }
}

fn safe_name(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                char::from(DIGITS[usize::from(byte >> 4)]),
                char::from(DIGITS[usize::from(byte & 15)]),
            ]
        })
        .collect()
}

fn parse_lsn(text: &str) -> Result<Lsn> {
    let (high, low) = text.split_once('/').ok_or(EvidenceError::Incomplete)?;
    let part = |part: &str| {
        if part.len() <= 8 && part.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return u32::from_str_radix(part, 16).ok();
        }
        None
    };
    let (hi, lo) = part(high).zip(part(low)).ok_or(EvidenceError::Incomplete)?;
    let lsn = Lsn((u64::from(hi) << 32) | u64::from(lo));
    if lsn == Lsn(0) {
        return Err(EvidenceError::Incomplete);
    }
    Ok(lsn)
}

fn lsn_text(lsn: Lsn) -> String {
    format!("{:X}/{:X}", lsn.0 >> 32, lsn.0 & u64::from(u32::MAX))
}

fn line(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|line| line.strip_suffix('\n'))
        .filter(|line| !line.is_empty() && !line.contains(['\n', '\r']))
        .ok_or(EvidenceError::Incomplete)
}

fn fields(bytes: &[u8]) -> Result<(&str, &str)> {
    line(bytes)?
        .split_once('|')
        .ok_or(EvidenceError::Incomplete)
}

fn unfinished(reason: &str) -> EvidenceError {
    EvidenceError::Cell(CellError::Unfinished(reason.into()))
}

struct Boundary<'a> {
    emitted: Lsn,
    payload: &'a [u8],
}

fn verify_frames(
    frames: Vec<Frame>,
    c0: Lsn,
    open: Boundary<'_>,
    seal: Boundary<'_>,
    upper: Lsn,
) -> Result<Evidence> {
    let first_commit = frames
        .iter()
        .position(|frame| matches!(frame, Frame::Commit { .. }))
        .ok_or(EvidenceError::Incomplete)?;
    let last_begin = frames
        .iter()
        .rposition(|frame| matches!(frame, Frame::Begin { .. }))
        .ok_or(EvidenceError::Incomplete)?;
    if first_commit >= last_begin
        || frames[first_commit + 1..last_begin]
            .iter()
            .any(|frame| matches!(frame, Frame::Message { prefix, .. } if prefix == "tyn"))
    {
        return Err(EvidenceError::Incomplete);
    }
    let open_end = boundary_end(&frames[..=first_commit], c0, &open)?;
    let seal_end = boundary_end(&frames[last_begin..], open_end, &seal)?;
    if seal_end > upper {
        return Err(EvidenceError::Incomplete);
    }
    Ok(Evidence {
        c0,
        seal_end,
        frames,
    })
}

fn boundary_end(frames: &[Frame], lower: Lsn, marker: &Boundary<'_>) -> Result<Lsn> {
    match frames {
        [
            Frame::Begin { final_lsn, .. },
            Frame::Message {
                transactional: true,
                lsn,
                prefix,
                content,
            },
            Frame::Commit {
                commit_lsn,
                end_lsn,
                ..
            },
        ] if prefix == "tyn"
            && content == marker.payload
            && lower <= *lsn
            && *lsn <= *commit_lsn
            && lower <= marker.emitted
            && marker.emitted <= *commit_lsn
            && final_lsn == commit_lsn
            && *commit_lsn < *end_lsn =>
        {
            Ok(*end_lsn)
        }
        _ => Err(EvidenceError::Incomplete),
    }
}

enum CommandEvent {
    Input(io::Result<()>),
    Output(io::Result<Vec<u8>>),
    Diagnostics(io::Result<u64>),
}

fn run_command(
    mut command: Command,
    script: String,
    limit: usize,
    deadline: Instant,
) -> Result<Vec<u8>> {
    if Instant::now() >= deadline {
        return Err(unfinished("capture deadline expired"));
    }
    let mut child = command
        .env("LC_ALL", "C")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|_| unfinished("cannot start a capture command"))?;
    let result = (|| {
        let mut input = child
            .stdin
            .take()
            .ok_or_else(|| unfinished("capture command has no input pipe"))?;
        let output = child
            .stdout
            .take()
            .ok_or_else(|| unfinished("capture command has no output pipe"))?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or_else(|| unfinished("capture command has no diagnostic pipe"))?;
        let (events, receiver) = mpsc::channel();
        let sent = events.clone();
        thread::Builder::new()
            .spawn(move || {
                let result = input.write_all(script.as_bytes());
                drop(input);
                let _ = sent.send(CommandEvent::Input(result));
            })
            .map_err(|_| unfinished("cannot start the capture input writer"))?;
        let collected = events.clone();
        thread::Builder::new()
            .spawn(move || {
                let mut bytes = Vec::new();
                let result = output
                    .take(limit.saturating_add(1) as u64)
                    .read_to_end(&mut bytes);
                let _ = collected.send(CommandEvent::Output(result.map(|_| bytes)));
            })
            .map_err(|_| unfinished("cannot start the capture output reader"))?;
        thread::Builder::new()
            .spawn(move || {
                let result = io::copy(&mut stderr, &mut io::sink());
                let _ = events.send(CommandEvent::Diagnostics(result));
            })
            .map_err(|_| unfinished("cannot start the capture diagnostic reader"))?;

        let mut input_done = false;
        let mut output = None;
        let mut diagnostics = None;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(unfinished("capture deadline expired"));
            }
            if input_done
                && output.is_some()
                && diagnostics.is_some()
                && let Some(status) = child
                    .try_wait()
                    .map_err(|_| unfinished("cannot wait for the capture command"))?
            {
                if !status.success() {
                    return Err(unfinished("capture command failed"));
                }
                if diagnostics != Some(0) {
                    return Err(EvidenceError::DecoderWarning);
                }
                return output.ok_or_else(|| unfinished("capture command lost its output"));
            }
            let wait = remaining.min(POLL);
            match receiver.recv_timeout(wait) {
                Ok(CommandEvent::Input(result)) => {
                    result.map_err(|_| unfinished("cannot send the capture command"))?;
                    input_done = true;
                }
                Ok(CommandEvent::Output(result)) => {
                    let bytes = result.map_err(|_| unfinished("cannot read the capture output"))?;
                    if bytes.len() > limit {
                        return Err(EvidenceError::Frame(FrameError::LimitExceeded));
                    }
                    output = Some(bytes);
                }
                Ok(CommandEvent::Diagnostics(result)) => {
                    diagnostics = Some(
                        result.map_err(|_| unfinished("cannot read the capture diagnostics"))?,
                    );
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => thread::sleep(wait),
            }
        }
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use tyn_core::pgoutput::FrameError;

    fn marker(position: u64, payload: &[u8]) -> Vec<Frame> {
        vec![
            Frame::Begin {
                xid: 7,
                final_lsn: Lsn(position + 10),
                commit_time: 1,
            },
            Frame::Message {
                transactional: true,
                lsn: Lsn(position),
                prefix: "tyn".into(),
                content: payload.to_vec(),
            },
            Frame::Commit {
                commit_lsn: Lsn(position + 10),
                end_lsn: Lsn(position + 20),
                commit_time: 1,
            },
        ]
    }

    fn verify(frames: Vec<Frame>, bound: u64) -> Result<Evidence> {
        verify_frames(
            frames,
            Lsn(80),
            Boundary {
                emitted: Lsn(100),
                payload: b"open",
            },
            Boundary {
                emitted: Lsn(200),
                payload: b"seal",
            },
            Lsn(bound),
        )
    }

    fn frames() -> Vec<Frame> {
        let mut frames = marker(100, b"open");
        frames.extend(marker(200, b"seal"));
        frames
    }

    #[test]
    fn requires_both_committed_markers_and_uses_the_decoded_seal_end() {
        let evidence = verify(frames(), 225).expect("complete capture");
        assert_eq!(evidence.c0, Lsn(80));
        assert_eq!(evidence.seal_end, Lsn(220));
        for end in 0..evidence.frames.len() {
            let mut cut = frames();
            cut.truncate(end);
            assert!(verify(cut, 225).is_err(), "proper prefix of {end} frames");
        }
        assert!(
            verify(frames(), 219).is_err(),
            "SEAL commit ends beyond the peek bound"
        );
        let mut reordered = marker(100, b"seal");
        reordered.extend(marker(200, b"open"));
        assert!(verify(reordered, 225).is_err());
        let mut altered = marker(100, b"open");
        altered.extend(marker(200, b"other nonce"));
        assert!(verify(altered, 225).is_err());
        let mut later = frames();
        later.extend(marker(230, b"later application transaction"));
        assert!(verify(later, 260).is_err());
        let mut extra = marker(100, b"open");
        extra.extend(marker(150, b"extra tyn marker"));
        extra.extend(marker(200, b"seal"));
        assert!(verify(extra, 225).is_err());

        let mut wrong_kind = frames();
        if let Frame::Message { transactional, .. } = &mut wrong_kind[4] {
            *transactional = false;
        }
        assert!(verify(wrong_kind, 225).is_err());
        let mut invalid_position = frames();
        if let Frame::Commit { end_lsn, .. } = &mut invalid_position[5] {
            *end_lsn = Lsn(200);
        }
        assert!(
            verify(invalid_position, 225).is_err(),
            "a message LSN cannot stand in for commit end"
        );
    }

    #[test]
    fn sql_binds_the_marker_and_reads_the_limit_after_synchronous_commit() {
        let binding = Binding {
            host: HostSession {
                boot_id: "the-boot-id".into(),
                load_guid: 17,
            },
            attempt: "run-1".into(),
            nonce: [0x42; 32],
        };
        assert_eq!(
            binding.prefix("SEAL"),
            format!(
                "tyn-marker/1\nSEAL\nrun-1\n1\n{}\nthe-boot-id\n17\n",
                "42".repeat(32)
            )
        );
        let sync = SEAL
            .find("SET LOCAL synchronous_commit = on;")
            .expect("synchronous SEAL");
        let message = SEAL.find("pg_logical_emit_message").expect("SEAL marker");
        let commit = SEAL.find("COMMIT;").expect("SEAL commit");
        let upper = SEAL.find("pg_current_wal_flush_lsn").expect("peek bound");
        assert!(sync < message && message < commit && commit < upper);
        assert!(CHECK_TARGET.contains("SET log_min_error_statement = panic;"));
        assert!(READ.contains("pg_logical_slot_peek_binary_changes"));
        assert!(READ.contains("TO STDOUT (FORMAT binary)"));
    }

    #[test]
    fn sends_the_system_identifier_as_postgres_bigint() {
        let endpoint = Endpoint {
            options: StartOptions {
                pg_bin: "/postgres/bin".into(),
                database: "tyn_orders".into(),
                socket_dir: "/private/socket".into(),
                port: 5433,
                config_file: "/private/postgres.conf".into(),
                deadline: Instant::now(),
            },
            data_dir: "/trial/data".into(),
            pool: "tyn".into(),
            system: u64::MAX,
            c0: Lsn(9),
        };
        assert!(endpoint.start_sql(0).contains("\\set tyn_system -1\n"));
    }

    #[test]
    fn command_warning_and_overflow_withhold_output() {
        let _serial = crate::zfs::SPAWN_OR_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut warning = Command::new("/bin/sh");
        warning.args(["-c", "printf data; printf warning >&2"]);
        assert!(matches!(
            run_command(warning, String::new(), 20, deadline),
            Err(EvidenceError::DecoderWarning)
        ));
        let mut limited = Command::new("/bin/sh");
        limited.args(["-c", "printf 123456"]);
        assert!(matches!(
            run_command(limited, String::new(), 5, deadline),
            Err(EvidenceError::Frame(FrameError::LimitExceeded))
        ));
        let mut copy = Command::new("/bin/cat");
        copy.env_clear();
        assert_eq!(
            run_command(copy, "abc".into(), 3, deadline).expect("captured copy"),
            b"abc"
        );

        let mut stalled = Command::new("/bin/sleep");
        stalled.arg("10");
        let started = Instant::now();
        assert!(matches!(
            run_command(
                stalled,
                String::new(),
                20,
                started + Duration::from_millis(30)
            ),
            Err(EvidenceError::Cell(CellError::Unfinished(_)))
        ));
        assert!(started.elapsed() < Duration::from_secs(3));
    }
}
