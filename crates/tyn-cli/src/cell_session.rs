//! A bounded controller session for the measured workload driver.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, BufRead, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tyn_cell::evidence::{EvidenceCapture, LocalEvidence};
use tyn_cell::postmaster::LocalCell;
use tyn_cell::seed::Mode;
use tyn_cell::{Attempt, Branch, Cell, Manifest, StartOptions};
use tyn_core::manifest::Capture;

use crate::cell::{
    CaptureMode, capture_report, cell_error, control, control_timeout, read_capture, valid_database,
};

/// Covers a 900 s workload, the seal and the longest verifier wait. ci/s006_driver.py matches it.
const SESSION_LIMIT_S: u64 = 3600;

pub const USAGE: &str =
    "usage: tynbase cell session --seed <id> --mode <mode> --attempt <32-digit hex>";

struct Request {
    manifest: PathBuf,
    mode: Mode,
    id: String,
}

fn parse(args: &[&str]) -> Result<Request, String> {
    let ["--seed", seed, "--mode", mode, "--attempt", id] = args else {
        return Err(USAGE.into());
    };
    if !seed.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !seed
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        || id.len() != 32
        || !id
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return Err("invalid seed or attempt identity".into());
    }
    Ok(Request {
        manifest: Path::new("seeds").join(format!("{seed}.json")),
        mode: mode.parse()?,
        id: (*id).into(),
    })
}

pub fn session(args: &[&str]) -> Result<String, (u8, String)> {
    let request = parse(args).map_err(|error| (2, error))?;
    execute(request).map_err(|error| (4, error))?;
    Ok("{\"event\":\"clean\"}".into())
}

#[derive(Debug, PartialEq)]
enum Seal {
    /// Commit the SEAL marker and read the capture. `timed`: the driver's client gave up.
    Read { timed: bool },
    /// Commit the SEAL marker and read nothing, for the commit-before-result case.
    Hold,
}

fn seal_command(command: &str) -> Option<Seal> {
    match command {
        "seal" | "seal client_timeout" => Some(Seal::Read {
            timed: command != "seal",
        }),
        "seal hold" => Some(Seal::Hold),
        _ => None,
    }
}

/// End the agent's logins and refuse the seal while anything can still commit.
fn fence(options: &StartOptions) -> Result<(), String> {
    control(options, "ALTER ROLE tyn_agent NOLOGIN")?;
    if control(
        options,
        "SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()) AND NOT EXISTS (SELECT FROM pg_prepared_xacts)",
    )? != "t"
    {
        return Err("writers or prepared transactions remain at seal".into());
    }
    Ok(())
}

fn emit(value: &Value) -> Result<(), String> {
    let mut out = io::stdout().lock();
    writeln!(out, "{value}")
        .and_then(|()| out.flush())
        .map_err(|e| e.to_string())
}

fn durable(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .mode(0o600)
        .write(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|e| e.to_string())?;
    File::open(path.parent().ok_or("report has no directory")?)
        .and_then(|dir| dir.sync_all())
        .map_err(|e| e.to_string())
}

fn cpu_usage(statistics: &str) -> Result<u64, String> {
    statistics
        .lines()
        .find_map(|line| line.strip_prefix("usage_usec "))
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(|value| value.checked_mul(1000))
        .ok_or("missing cgroup CPU usage".into())
}

fn cpu_path(id: &str, groups: &str) -> Result<PathBuf, String> {
    let path = groups
        .lines()
        .find_map(|line| line.strip_prefix("0::/"))
        .ok_or("the session needs a cgroup v2 scope")?;
    if !path
        .split('/')
        .all(|part| !part.is_empty() && !matches!(part, "." | ".."))
        || !path.ends_with(&format!("/tyn-s006-{id}.scope"))
    {
        return Err("the session is outside its dedicated measurement scope".into());
    }
    Ok(Path::new("/sys/fs/cgroup").join(path).join("cpu.stat"))
}

fn combine(first: Result<(), String>, cleanup: Result<(), String>) -> Result<(), String> {
    match (first, cleanup) {
        (Err(error), Err(cleanup)) => Err(format!("{error}; cleanup: {cleanup}")),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

fn live_identity(
    options: &StartOptions,
    branch: &Branch,
    seed: &Manifest,
) -> Result<Value, String> {
    let raw = control(
        options,
        "SELECT json_build_object(\
         'system_identifier', system_identifier::numeric + CASE WHEN system_identifier < 0 \
         THEN 18446744073709551616 ELSE 0 END, \
         'database', current_database(), 'data_directory', current_setting('data_directory'), \
         'server_start_us', (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint) \
         FROM pg_control_system()",
    )?;
    let observed: Value = serde_json::from_str(&raw).map_err(|_| "invalid live trial identity")?;
    if observed["system_identifier"].as_u64() != Some(seed.system_identifier)
        || observed["database"].as_str() != Some(options.database.as_str())
        || observed["data_directory"].as_str() != branch.data_dir.to_str()
        || !observed["server_start_us"]
            .as_u64()
            .is_some_and(|epoch| epoch > 0)
    {
        return Err("the ready cell does not identify its owned clone and database".into());
    }
    Ok(observed)
}

fn execute(request: Request) -> Result<(), String> {
    let origin = Instant::now();
    let seed = crate::sign::read_manifest(
        &request.manifest,
        std::env::var_os(crate::sign::TRUSTED_KEYS),
    )?;
    if !matches!(
        (&seed.capture, request.mode),
        (Capture::Log, Mode::Log)
            | (Capture::Off, Mode::Off)
            | (
                Capture::Trigger { .. },
                Mode::Key | Mode::Append | Mode::Summary
            )
    ) {
        return Err("seed capture mode differs from the workload mode".into());
    }
    let pool = seed
        .dataset
        .split('/')
        .next()
        .ok_or("seed pool is missing")?;
    let id = request.id;
    let attempt = Attempt {
        dataset: format!("{pool}/workers/{id}"),
        id,
    };
    let directory = Path::new("/tmp").join(format!("tyn-cell-{}", attempt.id));
    DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .map_err(|e| e.to_string())?;
    durable(
        &directory.join("attempt"),
        format!("{}\n{}\n", attempt.id, attempt.dataset).as_bytes(),
    )?;
    let groups = fs::read_to_string("/proc/self/cgroup").map_err(|e| e.to_string())?;
    let cpu = cpu_path(&attempt.id, &groups)?;
    let clock = fs::read_to_string("/proc/sys/kernel/random/boot_id").map_err(|e| e.to_string())?;
    let port =
        49152 + (u16::from_str_radix(&attempt.id[..4], 16).map_err(|e| e.to_string())? & 0x3fff);
    let database = std::env::var("PGDATABASE").unwrap_or_else(|_| "tyn_orders".into());
    if !valid_database(&database) {
        return Err("PGDATABASE must be a database name".into());
    }
    let options = StartOptions {
        pg_bin: std::env::var_os("TYN_PG_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| "/usr/lib/postgresql/18/bin".into()),
        database,
        socket_dir: directory.join("socket"),
        port,
        config_file: directory.join("postgresql.conf"),
        deadline: Instant::now() + Duration::from_secs(30),
    };
    let mut cell = LocalCell::default();
    let result = (|| {
        let branch = Cell::clone(&mut cell, &seed, &attempt).map_err(|e| cell_error("clone", e))?;
        let mut postmaster = cell
            .start(&branch, &options)
            .map_err(|e| cell_error("start", e))?;
        let result = (|| {
            cell.ready(&mut postmaster, &seed)
                .map_err(|e| cell_error("ready", e))?;
            let mut capture = LocalEvidence;
            let mut opened = if request.mode == Mode::Log {
                Some(
                    capture
                        .open(
                            &branch,
                            &seed,
                            &options,
                            Instant::now() + Duration::from_secs(90),
                        )
                        .map_err(|_| "evidence OPEN incomplete")?,
                )
            } else {
                if request.mode != Mode::Off
                    && control(&options, "SELECT mode FROM tyn_capture.installation")?
                        != request.mode.name()
                {
                    return Err("protected seed ledger mode differs".into());
                }
                None
            };
            let ready = json!({"format":"tyn-s006-provision/1","event":"ready","attempt":attempt.id,"dataset":attempt.dataset,
                               "port":port,"socket":options.socket_dir,"clock":clock.trim(),
                               "mode":request.mode.name(),"seed_manifest_digest":seed.manifest_digest,
                               "identity":live_identity(&options, &branch, &seed)?});
            durable(
                &directory.join("measurement.json"),
                ready.to_string().as_bytes(),
            )?;
            emit(&ready)?;
            let (send, recv) = mpsc::sync_channel(1);
            std::thread::spawn(move || {
                for line in io::stdin().lock().lines() {
                    if send.send(line).is_err() {
                        break;
                    }
                }
            });
            let until = Instant::now() + Duration::from_secs(SESSION_LIMIT_S);
            loop {
                let command =
                    match recv.recv_timeout(until.saturating_duration_since(Instant::now())) {
                        Ok(line) => line.map_err(|e| e.to_string())?,
                        Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(()),
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            return Err("measurement session expired".into());
                        }
                    };
                let seal = seal_command(&command).filter(|_| request.mode == Mode::Log);
                match command.as_str() {
                    "stats" => {
                        let cpu_ns =
                            cpu_usage(&fs::read_to_string(&cpu).map_err(|e| e.to_string())?)?;
                        let wal = control(
                            &options,
                            "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')",
                        )?
                        .parse::<u64>()
                        .map_err(|_| "invalid live WAL position")?;
                        emit(&json!({"event":"stats","cpu_ns":cpu_ns,"wal_bytes":wal}))?;
                    }
                    "checkpoint" => {
                        control_timeout(&options, "CHECKPOINT", 60_000)?;
                        emit(&json!({"event":"checkpoint"}))?;
                    }
                    // The case runner kills this process once it has the event.
                    _ if seal == Some(Seal::Hold) => {
                        fence(&options)?;
                        capture
                            .seal(
                                opened.take().ok_or("this attempt already sealed")?,
                                Instant::now() + Duration::from_secs(90),
                            )
                            .map_err(|_| "evidence SEAL incomplete")?;
                        emit(&json!({"event":"held","pid":std::process::id()}))?;
                    }
                    _ if seal.is_some() => {
                        let start = origin.elapsed().as_nanos();
                        fence(&options)?;
                        // The load ran before SEAL, so decoding is timed from the SEAL request.
                        let mode = CaptureMode {
                            // Only the driver knows that its client gave up.
                            timed: seal == Some(Seal::Read { timed: true }),
                            reduce: true,
                            submitted: Instant::now(),
                        };
                        let evidence = read_capture(
                            &mut capture,
                            opened.take().ok_or("this attempt already sealed")?,
                        )?;
                        let report = capture_report(
                            evidence, &branch, &seed, &options, None, &directory, &mode,
                        )?;
                        OpenOptions::new()
                            .create_new(true)
                            .mode(0o600)
                            .write(true)
                            .open(directory.join("capture.json"))
                            .and_then(|mut file| file.write_all(report.to_string().as_bytes()))
                            .map_err(|e| e.to_string())?;
                        emit(
                            &json!({"event":"sealed","seal_ns":start,"capture_written_ns":origin.elapsed().as_nanos(),
                                     "clock":clock.trim()}),
                        )?;
                    }
                    "stop" => return Ok(()),
                    _ => return Err("unknown measurement session operation".into()),
                }
            }
        })();
        combine(
            result,
            cell.stop(&mut postmaster)
                .map_err(|e| cell_error("stop", e)),
        )
    })();
    combine(
        result,
        cell.destroy(&attempt).map_err(|e| cell_error("destroy", e)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_seal_hold_commits_without_reading() {
        assert_eq!(seal_command("seal"), Some(Seal::Read { timed: false }));
        assert_eq!(
            seal_command("seal client_timeout"),
            Some(Seal::Read { timed: true })
        );
        assert_eq!(seal_command("seal hold"), Some(Seal::Hold));
        assert_eq!(seal_command("seal hold "), None);
        assert_eq!(seal_command("stop"), None);
    }

    #[test]
    fn scope_and_attempt_are_exact() -> Result<(), String> {
        let id = "00112233445566778899aabbccddeeff";
        let request = parse(&["--seed", "nightly_key", "--mode", "key", "--attempt", id])?;
        assert_eq!(request.mode, Mode::Key);
        assert!(parse(&["--seed", "../key", "--mode", "key", "--attempt", id]).is_err());
        assert!(cpu_path(id, "0::/user.slice/other.scope").is_err());
        assert!(cpu_path(id, &format!("0::/../tyn-s006-{id}.scope")).is_err());
        assert!(
            cpu_path(id, &format!("0::/user.slice/tyn-s006-{id}.scope"))?.ends_with("cpu.stat")
        );
        assert_eq!(cpu_usage("usage_usec 77\nuser_usec 0\n")?, 77_000);
        assert!(cpu_usage("usage_usec 18446744073709551615\n").is_err());
        Ok(())
    }
}
