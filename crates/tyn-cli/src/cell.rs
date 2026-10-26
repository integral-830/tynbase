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
//! Each run prints one JSON line of timings in microseconds, `null` where a
//! phase did not finish. The private `/tmp/tyn-cell-<attempt>` directory stays
//! after the run: the attempt record, the server logs and `script.log` with the
//! script's output, each cut to its last 64 KiB. The clone itself is destroyed.

use std::fs::{self, DirBuilder, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tyn_cell::postmaster::LocalCell;
use tyn_cell::{Attempt, Cell, CellError, Manifest, StartOptions, StartupTimings};

const KEPT_BYTES: u64 = 64 * 1024;
pub const USAGE: &str = "usage: tynbase cell run --seed <id> --script <file>";

pub fn run(args: &[&str]) -> Result<String, (u8, String)> {
    let (manifest, script) = parse(args).map_err(|why| (2, format!("{why}\n{USAGE}")))?;
    execute(&manifest, script).map_err(|why| (4, why))
}

fn parse<'a>(args: &[&'a str]) -> Result<(PathBuf, &'a Path), &'static str> {
    let (seed, script) = match args {
        ["--seed", seed, "--script", script] | ["--script", script, "--seed", seed] => {
            (*seed, *script)
        }
        _ => return Err("expected one --seed and one --script"),
    };
    if !seed.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !seed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err("invalid local seed ID");
    }
    if script.is_empty() {
        return Err("--script needs a file");
    }
    Ok((
        Path::new("seeds").join(format!("{seed}.json")),
        Path::new(script),
    ))
}

fn execute(manifest: &Path, script: &Path) -> Result<String, String> {
    let seed =
        Manifest::read(&fs::read(manifest).map_err(|e| format!("{}: {e}", manifest.display()))?)
            .map_err(|e| e.to_string())?;
    let script = script
        .canonicalize()
        .map_err(|e| format!("{}: {e}", script.display()))?;
    if !script.is_file() {
        return Err(format!("{} is not a SQL file", script.display()));
    }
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
    let submitted = Instant::now();
    let result = (|| {
        let branch = Cell::clone(&mut cell, &seed, &attempt).map_err(|e| cell_error("clone", e))?;
        clone = Some(submitted.elapsed());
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
                run_script(&options, &script, &script_log)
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
// shortcut: cut after the run, so a noisy script can fill /tmp while it runs; cap while writing if that happens.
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

fn run_script(options: &StartOptions, script: &Path, log: &Path) -> Result<(), String> {
    // Keep client-side commands such as changing the connection out of SQL files.
    let key = hex(&random_bytes().map_err(|e| format!("SQL script restriction key: {e}"))?);
    let out = File::create(log).map_err(|e| format!("{}: {e}", log.display()))?;
    let err = out
        .try_clone()
        .map_err(|e| format!("{}: {e}", log.display()))?;
    let status = Command::new(options.pg_bin.join("psql"))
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
        ])
        .args(["-c", &format!("\\restrict {key}"), "-f"])
        .arg(script)
        .stdin(Stdio::null())
        .stdout(out)
        .stderr(err)
        .status()
        .map_err(|e| format!("start psql: {e}"))?;
    if !status.success() {
        return Err(format!("SQL script did not finish successfully ({status})"));
    }
    Ok(())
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

    #[test]
    fn seed_ids_select_one_local_manifest() {
        assert_eq!(
            parse(&["--script", "case.sql", "--seed", "dev-01_a"]),
            Ok((PathBuf::from("seeds/dev-01_a.json"), Path::new("case.sql")))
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
    }

    #[test]
    fn timings_are_one_json_line_and_diagnostics_keep_their_end() {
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
}
