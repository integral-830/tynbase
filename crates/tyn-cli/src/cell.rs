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

use std::fs::{self, DirBuilder, File};
use std::io::{self, Read};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tyn_cell::postmaster::LocalCell;
use tyn_cell::{Attempt, Cell, CellError, Manifest, StartOptions};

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
        return with_cleanup(
            Err(format!("{}: {error}", record.display())),
            remove_work_dir(&work_dir),
        );
    }
    eprintln!(
        "attempt {} dataset {} ({})",
        attempt.id,
        attempt.dataset,
        record.display()
    );

    let mut cell = LocalCell::default();
    let result = (|| {
        let branch = Cell::clone(&mut cell, &seed, &attempt).map_err(|e| cell_error("clone", e))?;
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
            .and_then(|_| run_script(&options, &script));
        let stopped = cell
            .stop(&mut postmaster)
            .map_err(|e| cell_error("stop", e));
        with_cleanup(trial, stopped)
    })();
    let cleanup = cell
        .destroy(&attempt)
        .map_err(|e| cell_error("destroy", e))
        .and_then(|()| remove_work_dir(&work_dir));
    with_cleanup(result, cleanup)?;
    Ok(format!(
        "attempt {} seed {} completed",
        attempt.id, seed.seed_id
    ))
}

fn valid_database(name: &str) -> bool {
    !name.trim().is_empty() && !name.contains('=') && !name.contains("://")
}

fn run_script(options: &StartOptions, script: &Path) -> Result<(), String> {
    // Keep client-side commands such as changing the connection out of SQL files.
    let key = hex(&random_bytes().map_err(|e| format!("SQL script restriction key: {e}"))?);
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
        .stdout(Stdio::null())
        .stderr(Stdio::null())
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

fn remove_work_dir(path: &Path) -> Result<(), String> {
    fs::remove_dir_all(path).map_err(|e| format!("remove {}: {e}", path.display()))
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
