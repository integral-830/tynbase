//! `tynbase cell run` uses `tyn_cell::postmaster::LocalCell::default()`.
//!
//! The seed ID is a local name, such as `dev`. It starts with an ASCII letter
//! or digit and continues with ASCII letters, digits, hyphens or underscores.
//! Resolve it to `seeds/<id>.json` in the operator's working directory. The
//! file holds the manifest produced by `tynbase seed build --manifest`. Read it
//! with `tyn_cell::Manifest::read` before creating an attempt. The verified
//! manifest supplies the canonical seed UUID and the exact snapshot to clone.
//! The seed's pool needs a mounted `workers` dataset. Set `PGDATABASE` for
//! seeds whose database differs from `tyn_orders`, or `TYN_PG_BIN` to select
//! another installation of the pinned PostgreSQL version.
//!
//! A flushed JSON ready event precedes the script. The final JSON line records
//! timings in microseconds, `null` where a phase did not finish. The private
//! `/tmp/tyn-cell-<attempt>` directory keeps the attempt record, server logs
//! and the bounded beginning and end of the script's output. Optional
//! `--verify` runs an operator SQL file in a fresh read-only agent session and
//! writes `verify.log`.

use std::collections::VecDeque;
use std::fs::{self, DirBuilder, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tyn_cell::postmaster::LocalCell;
use tyn_cell::{Attempt, Cell, CellError, Manifest, StartOptions, StartupTimings};

const KEPT_BYTES: u64 = 64 * 1024;
pub const USAGE: &str = "usage: tynbase cell run --seed <id> --script <file> [--verify <file>]";

pub fn run(args: &[&str]) -> Result<String, (u8, String)> {
    let submitted = Instant::now();
    let (manifest, script, verify) = parse(args).map_err(|why| (2, format!("{why}\n{USAGE}")))?;
    execute(&manifest, script, verify, submitted).map_err(|why| (4, why))
}

fn parse<'a>(args: &[&'a str]) -> Result<(PathBuf, &'a Path, Option<&'a Path>), &'static str> {
    let (mut seed, mut script, mut verify) = (None, None, None);
    let (pairs, remainder) = args.as_chunks::<2>();
    if !remainder.is_empty() {
        return Err("each option needs a value");
    }
    for pair in pairs {
        let field = match pair[0] {
            "--seed" => &mut seed,
            "--script" => &mut script,
            "--verify" => &mut verify,
            _ => return Err("unknown option"),
        };
        if pair[1].is_empty() || field.replace(pair[1]).is_some() {
            return Err("each option needs one nonempty value");
        }
    }
    let seed = seed.ok_or("--seed is required")?;
    let script = script.ok_or("--script is required")?;
    if !seed.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !seed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err("invalid local seed ID");
    }
    Ok((
        Path::new("seeds").join(format!("{seed}.json")),
        Path::new(script),
        verify.map(Path::new),
    ))
}

fn sql_file(path: &Path) -> Result<PathBuf, String> {
    let script = path
        .canonicalize()
        .map_err(|e| format!("{}: {e}", path.display()))?;
    if !script.is_file() {
        return Err(format!("{} is not a SQL file", script.display()));
    }
    Ok(script)
}

fn execute(
    manifest: &Path,
    script: &Path,
    verify: Option<&Path>,
    submitted: Instant,
) -> Result<String, String> {
    let seed =
        Manifest::read(&fs::read(manifest).map_err(|e| format!("{}: {e}", manifest.display()))?)
            .map_err(|e| e.to_string())?;
    let script = sql_file(script)?;
    let verify = verify.map(sql_file).transpose()?;
    let pg_bin = std::env::var_os("TYN_PG_BIN").map_or_else(
        || PathBuf::from("/usr/lib/postgresql/18/bin"),
        PathBuf::from,
    );
    let database = std::env::var_os("PGDATABASE")
        .unwrap_or_else(|| "tyn_orders".into())
        .into_string()
        .map_err(|_| "PGDATABASE must be UTF-8")?;
    if !valid_database(&database) {
        return Err("PGDATABASE must be a database name".into());
    }
    let pool = seed
        .dataset
        .split_once('/')
        .map(|(pool, _)| pool)
        .filter(|pool| {
            !pool.is_empty()
                && pool
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        })
        .ok_or("seed_mismatch: invalid seed pool")?;

    let nonce = random_bytes().map_err(|e| format!("attempt ID: {e}"))?;
    let port = 49152 + (u16::from_be_bytes([nonce[0], nonce[1]]) & 0x3fff);
    let id = hex(&nonce);
    let attempt = Attempt {
        dataset: format!("{pool}/workers/{id}"),
        id,
    };
    let work_dir = Path::new("/tmp").join(format!("tyn-cell-{}", attempt.id));
    DirBuilder::new()
        .mode(0o700)
        .create(&work_dir)
        .map_err(|e| format!("{}: {e}", work_dir.display()))?;
    let record = work_dir.join("attempt");
    if let Err(error) = fs::write(&record, format!("{}\n{}\n", attempt.id, attempt.dataset)) {
        return Err(format!("{}: {error}", record.display()));
    }
    eprintln!(
        "attempt {} dataset {} ({})",
        attempt.id,
        attempt.dataset,
        record.display()
    );

    let mut cell = LocalCell::default();
    let script_log = work_dir.join("script.log");
    let (mut clone, mut to_ready, mut phases, mut removal_from) = (None, None, None, None);
    let result = (|| {
        let clone_from = Instant::now();
        let branch = Cell::clone(&mut cell, &seed, &attempt).map_err(|e| cell_error("clone", e))?;
        clone = Some(clone_from.elapsed());
        let options = StartOptions {
            pg_bin,
            database,
            socket_dir: work_dir.join("socket"),
            port,
            config_file: work_dir.join("postgresql.conf"),
            deadline: Instant::now() + Duration::from_secs(30),
        };
        let mut postmaster = cell
            .start(&branch, &options)
            .map_err(|e| cell_error("start", e))?;
        let trial = cell
            .ready(&mut postmaster, &seed)
            .map_err(|e| cell_error("ready", e))
            .and_then(|timings| {
                (to_ready, phases) = (Some(submitted.elapsed()), Some(timings));
                write_ready(io::stdout().lock(), &attempt.id, port)
                    .map_err(|e| format!("write ready event: {e}"))?;
                run_script(&options, &script, &script_log, false)?;
                if let Some(verify) = &verify {
                    run_script(&options, verify, &work_dir.join("verify.log"), true)?;
                }
                Ok(())
            });
        removal_from = Some(Instant::now());
        let stopped = cell
            .stop(&mut postmaster)
            .map_err(|e| cell_error("stop", e));
        with_cleanup(trial, stopped)
    })();
    let removal_from = removal_from.unwrap_or_else(Instant::now);
    let cleanup = cell.destroy(&attempt).map_err(|e| cell_error("destroy", e));
    let removal = cleanup.is_ok().then(|| removal_from.elapsed());
    println!(
        "{}",
        timing_line(&attempt.id, clone, to_ready, phases.as_ref(), removal)
    );
    let kept = keep_tails(&work_dir, KEPT_BYTES)
        .map_err(|e| format!("cut diagnostics in {}: {e}", work_dir.display()));
    with_cleanup(with_cleanup(result, cleanup), kept)
        .map_err(|why| format!("{why}; diagnostics in {}", work_dir.display()))?;
    Ok(format!(
        "attempt {} seed {} completed, output in {}",
        attempt.id,
        seed.seed_id,
        script_log.display()
    ))
}

fn write_ready(mut out: impl Write, attempt: &str, port: u16) -> io::Result<()> {
    writeln!(
        out,
        "{{\"event\":\"ready\",\"attempt\":\"{attempt}\",\"port\":{port}}}"
    )?;
    out.flush()
}

fn timing_line(
    attempt: &str,
    clone: Option<Duration>,
    to_ready: Option<Duration>,
    phases: Option<&StartupTimings>,
    removal: Option<Duration>,
) -> String {
    let us = |d: Option<Duration>| d.map_or_else(|| "null".into(), |d| d.as_micros().to_string());
    let phase = |f: fn(&StartupTimings) -> Duration| us(phases.map(f));
    format!(
        "{{\"attempt\":\"{attempt}\",\"clone_us\":{},\"submission_to_ready_us\":{},\
         \"launch_to_first_log_us\":{},\"first_log_to_ready_us\":{},\"ready_to_noticed_us\":{},\
         \"first_session_us\":{},\"control_write_us\":{},\"removal_us\":{}}}",
        us(clone),
        us(to_ready),
        phase(|t| t.launch_to_first_log),
        phase(|t| t.first_log_to_ready),
        phase(|t| t.ready_to_noticed),
        phase(|t| t.first_session),
        phase(|t| t.control_write),
        us(removal),
    )
}

/// Cut every file in `dir` to its last `limit` bytes.
// shortcut: server logs are trimmed after the run; cap them during startup if they grow too large.
fn keep_tails(dir: &Path, limit: u64) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() || entry.metadata()?.len() <= limit {
            continue;
        }
        let mut file = File::open(entry.path())?;
        file.seek(SeekFrom::End(-(limit as i64)))?;
        let mut tail = Vec::new();
        file.read_to_end(&mut tail)?;
        fs::write(entry.path(), tail)?;
    }
    Ok(())
}

fn valid_database(name: &str) -> bool {
    !name.trim().is_empty() && !name.contains('=') && !name.contains("://")
}

fn run_script(
    options: &StartOptions,
    script: &Path,
    log: &Path,
    verify: bool,
) -> Result<(), String> {
    // Keep client-side commands such as changing the connection out of SQL files.
    let key = hex(&random_bytes().map_err(|e| format!("SQL script restriction key: {e}"))?);
    let mut out = File::create(log).map_err(|e| format!("{}: {e}", log.display()))?;
    let (reader, writer) = io::pipe().map_err(|e| format!("create psql output pipe: {e}"))?;
    let err = writer
        .try_clone()
        .map_err(|e| format!("duplicate psql output pipe: {e}"))?;
    let mut command = Command::new(options.pg_bin.join("psql"));
    command
        .env_clear()
        .args(["-X", "-w", "-v", "ON_ERROR_STOP=1", "-h"])
        .arg(&options.socket_dir)
        .args([
            "-p",
            &options.port.to_string(),
            "-U",
            "tyn_agent",
            "-d",
            &options.database,
        ]);
    if verify {
        command
            .env("PGOPTIONS", "-c default_transaction_read_only=on")
            .args([
                "-qAt",
                "--single-transaction",
                "-c",
                "SET TRANSACTION READ ONLY",
            ]);
    }
    let mut child = command
        .args(["-c", &format!("\\restrict {key}"), "-f"])
        .arg(script)
        .stdin(Stdio::null())
        .stdout(writer)
        .stderr(err)
        .spawn()
        .map_err(|e| format!("start psql: {e}"))?;
    drop(command);
    let copied = keep_head_and_tail(reader, &mut out, KEPT_BYTES as usize);
    if copied.is_err() {
        let _ = child.kill();
    }
    let status = child.wait().map_err(|e| format!("wait for psql: {e}"))?;
    copied.map_err(|e| format!("capture {}: {e}", log.display()))?;
    if !status.success() {
        return Err(format!("SQL script did not finish successfully ({status})"));
    }
    Ok(())
}

fn keep_head_and_tail(
    mut input: impl Read,
    mut output: impl Write,
    limit: usize,
) -> io::Result<()> {
    let mut head = limit / 2;
    let tail_limit = limit - head;
    let mut tail = VecDeque::with_capacity(tail_limit);
    let mut buffer = [0; 8192];
    loop {
        let read = input.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        let first = read.min(head);
        output.write_all(&buffer[..first])?;
        head -= first;
        tail.extend(&buffer[first..read]);
        tail.drain(..tail.len().saturating_sub(tail_limit));
    }
    let (first, second) = tail.as_slices();
    output.write_all(first)?;
    output.write_all(second)
}

fn random_bytes() -> io::Result<[u8; 16]> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn cell_error(phase: &str, error: CellError) -> String {
    match error {
        CellError::SeedMismatch(error) => format!("{phase}: {error}"),
        CellError::ServerRestarted => format!("{phase}: server_restarted"),
        CellError::Unfinished(why) => format!("{phase}: {why}"),
    }
}

fn with_cleanup<T>(work: Result<T, String>, cleanup: Result<(), String>) -> Result<T, String> {
    match (work, cleanup) {
        (Err(work), Err(cleanup)) => Err(format!("{work}; {cleanup}")),
        (work, cleanup) => work.and_then(|value| cleanup.map(|()| value)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn seed_ids_select_one_local_manifest() {
        assert_eq!(
            parse(&["--script", "case.sql", "--seed", "dev-01_a"]),
            Ok((
                PathBuf::from("seeds/dev-01_a.json"),
                Path::new("case.sql"),
                None
            ))
        );
        assert_eq!(
            parse(&[
                "--verify",
                "check.sql",
                "--seed",
                "dev",
                "--script",
                "case.sql"
            ])
            .map(|(_, _, verify)| verify),
            Ok(Some(Path::new("check.sql")))
        );
        for seed in ["", "..", "../dev", "/dev", "-x", "dev.json", "é"] {
            assert_eq!(
                run(&["--seed", seed, "--script", "case.sql"])
                    .err()
                    .map(|e| e.0),
                Some(2)
            );
        }
        assert!(parse(&["--seed", "dev", "--seed", "other"]).is_err());
        assert!(
            parse(&[
                "--seed", "dev", "--script", "a", "--verify", "x", "--verify", "y"
            ])
            .is_err()
        );
    }

    #[test]
    fn timings_are_one_json_line_and_diagnostics_keep_their_end() {
        let mut ready = Vec::new();
        write_ready(&mut ready, "a1", 5432).expect("ready event");
        assert_eq!(
            ready,
            b"{\"event\":\"ready\",\"attempt\":\"a1\",\"port\":5432}\n"
        );
        let mut log = Vec::new();
        keep_head_and_tail(&b"abcdefghij"[..], &mut log, 6).expect("bounded log");
        assert_eq!(log, b"abchij");
        let ms = Duration::from_millis;
        let phases = StartupTimings {
            launch_to_first_log: ms(1),
            first_log_to_ready: ms(2),
            ready_to_noticed: ms(3),
            first_session: ms(4),
            control_write: ms(5),
        };
        assert_eq!(
            timing_line("a1", Some(ms(9)), Some(ms(30)), Some(&phases), None),
            "{\"attempt\":\"a1\",\"clone_us\":9000,\"submission_to_ready_us\":30000,\
             \"launch_to_first_log_us\":1000,\"first_log_to_ready_us\":2000,\
             \"ready_to_noticed_us\":3000,\"first_session_us\":4000,\
             \"control_write_us\":5000,\"removal_us\":null}"
        );

        let dir = std::env::temp_dir().join(format!("tyn-tails-{}", std::process::id()));
        fs::create_dir_all(&dir).expect("test directory");
        fs::write(dir.join("long"), "0123456789").expect("long file");
        fs::write(dir.join("short"), "ab").expect("short file");
        keep_tails(&dir, 4).expect("cut");
        assert_eq!(fs::read(dir.join("long")).expect("long"), b"6789");
        assert_eq!(fs::read(dir.join("short")).expect("short"), b"ab");
        fs::remove_dir_all(dir).expect("test cleanup");
    }

    #[test]
    fn client_target_and_cleanup_failures_are_preserved() {
        assert!(valid_database("tyn_orders"));
        assert!(!valid_database("dbname=postgres host=remote"));
        assert!(!valid_database("postgresql://remote/example"));
        assert_eq!(
            with_cleanup(Ok(()), Err("stop failed".into())),
            Err("stop failed".into())
        );
        assert_eq!(
            with_cleanup::<()>(
                Err("script failed".into()),
                Err("stop: server_restarted".into())
            ),
            Err("script failed; stop: server_restarted".into())
        );
    }

    #[test]
    fn verification_uses_a_separate_read_only_agent_command() {
        let directory = std::env::temp_dir().join(format!("tyn-verify-{}", std::process::id()));
        fs::create_dir(&directory).expect("test directory");
        let psql = directory.join("psql");
        fs::write(&psql, b"#!/bin/sh\nprintf '%s\\n' \"$PGOPTIONS\" \"$@\"\n")
            .expect("fake client");
        fs::set_permissions(&psql, fs::Permissions::from_mode(0o700)).expect("executable client");
        let options = StartOptions {
            pg_bin: directory.clone(),
            database: "test".into(),
            socket_dir: directory.join("socket"),
            port: 5432,
            config_file: directory.join("config"),
            deadline: Instant::now(),
        };
        let log = directory.join("verify.log");
        let script_log = directory.join("script.log");
        run_script(&options, Path::new("script.sql"), &script_log, false).expect("agent client");
        run_script(&options, Path::new("checks.sql"), &log, true).expect("verification client");
        let script = fs::read_to_string(script_log).expect("script arguments");
        let output = fs::read_to_string(log).expect("client arguments");
        assert!(script.contains("-U\ntyn_agent\n"));
        assert!(script.ends_with("-f\nscript.sql\n"));
        assert!(output.starts_with("-c default_transaction_read_only=on\n"));
        assert!(output.contains("-U\ntyn_agent\n"));
        assert!(output.ends_with("-f\nchecks.sql\n"));
        assert!(output.contains("--single-transaction\n-c\nSET TRANSACTION READ ONLY\n"));
        fs::remove_dir_all(directory).expect("test cleanup");
    }
}
