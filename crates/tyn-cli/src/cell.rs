//! `tynbase cell run` uses `tyn_cell::postmaster::LocalCell::default()`.
//!
//! The seed ID is a local name, such as `dev`. It starts with an ASCII letter
//! or digit and continues with ASCII letters, digits, hyphens or underscores.
//! Resolve it to `seeds/<id>.json` in the operator's working directory. The
//! file holds the manifest produced by `tynbase seed build --manifest`. Read it
//! with `sign::read_manifest`, which checks its signature, before creating an attempt. The verified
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

use crate::sign;
use serde_json::{Value as Json, json};
use tyn_cell::evidence::{Evidence, EvidenceCapture, LocalEvidence, Opened};
use tyn_cell::postmaster::LocalCell;
use tyn_cell::{Attempt, Branch, Cell, CellError, Manifest, StartOptions, StartupTimings};
use tyn_core::pgoutput::{DecodeLimits, Frame, Lsn, OldTuple, Value};
use tyn_core::reduce::{self, ReduceLimits};

const KEPT_BYTES: u64 = 64 * 1024;
pub const USAGE: &str = "usage: tynbase cell run --seed <id> --script <file> [--verify <file>]";

pub fn run(args: &[&str]) -> Result<String, (u8, String)> {
    let submitted = Instant::now();
    let (manifest, script, verify) = parse(args).map_err(|why| (2, format!("{why}\n{USAGE}")))?;
    execute(&manifest, script, verify, submitted, None, None).map_err(|why| (4, why))
}

pub const CAPTURE_USAGE: &str =
    "usage: tynbase cell capture --seed <id> --script <file> [--verify <file>] [--timeout-ms 5000]";
const EVIDENCE_LIMIT: usize = 64 * 1024 * 1024;

pub fn capture(args: &[&str]) -> Result<String, (u8, String)> {
    let submitted = Instant::now();
    let mut run_args: Vec<&str> = Vec::new();
    let mut timed = false;
    let (pairs, remainder) = args.as_chunks::<2>();
    let invalid = || (2, CAPTURE_USAGE.to_string());
    if !remainder.is_empty() {
        return Err(invalid());
    }
    for pair in pairs {
        if pair[0] == "--timeout-ms" {
            if timed || pair[1] != "5000" {
                return Err(invalid());
            }
            timed = true;
        } else {
            run_args.extend(pair);
        }
    }
    let (manifest, script, verify) =
        parse(&run_args).map_err(|why| (2, format!("{why}\n{CAPTURE_USAGE}")))?;
    execute(&manifest, script, verify, submitted, Some(timed), None).map_err(|why| (4, why))
}

#[cfg(feature = "acceptance-drills")]
pub fn drill(args: &[&str]) -> Result<String, (u8, String)> {
    if let ["decode-capture", copy, tables] = args {
        return decode_capture(Path::new(copy), tables).map_err(|why| (4, why));
    }
    if let ["reduce-ledger", ledger, tables] = args {
        return reduce_ledger(Path::new(ledger), Path::new(tables)).map_err(|why| (4, why));
    }
    if let ["decode-recovery", directory] = args {
        return decode_recovery(Path::new(directory)).map_err(|why| (4, why));
    }
    let usage = "usage: tynbase cell drill <before-start|sync-crash|capture-crash|capture-only|wrong-position|wrong-identifier|wrong-role> --seed <id> --script <file> [--verify <file>]";
    let Some((
        fault @ ("before-start" | "sync-crash" | "capture-crash" | "capture-only"
        | "wrong-position" | "wrong-identifier" | "wrong-role"),
        args,
    )) = args.split_first().map(|(fault, args)| (*fault, args))
    else {
        return Err((2, usage.into()));
    };
    let (manifest, script, verify) = parse(args).map_err(|why| (2, format!("{why}\n{usage}")))?;
    if verify.is_some() && fault != "capture-only" {
        return Err((2, usage.into()));
    }
    execute(&manifest, script, verify, Instant::now(), None, Some(fault)).map_err(|why| (4, why))
}

/// A slot read saved by a test on a plain server, in the form a capture reports it.
/// `-` in place of the tables file leaves the reducer out.
#[cfg(feature = "acceptance-drills")]
fn decode_capture(copy: &Path, tables: &str) -> Result<String, String> {
    let input = fs::read(copy).map_err(|_| "read COPY")?;
    let frames = tyn_core::pgoutput::decode_copy(
        &input,
        DecodeLimits {
            max_copy_bytes: EVIDENCE_LIMIT,
            max_frames: 1_000_000,
        },
    )
    .map_err(|_| "decode incomplete")?;
    let mut result = json!({"frames": frames.iter().map(frame).collect::<Vec<_>>()});
    if tables == "-" {
        result["reducer_status"] = json!("not_run");
    } else {
        let tables: Vec<tyn_core::manifest::Table> =
            serde_json::from_slice(&fs::read(tables).map_err(|_| "read tables")?)
                .map_err(|_| "invalid tables")?;
        let reduced = reduce::reduce(
            &frames,
            &tables,
            &|_| None,
            ReduceLimits {
                max_state_bytes: reduce::MAX_STATE_BYTES,
            },
        )
        .map_err(|_| "evidence reduction incomplete")?;
        add_facts(&mut result, &reduced);
    }
    Ok(result.to_string())
}

/// The rows an append trigger ledger kept, in its order, through the reducer the log goes through.
/// An old image is a delete and a new image an insert, so no two rows have to be paired.
#[cfg(feature = "acceptance-drills")]
fn reduce_ledger(ledger: &Path, tables: &Path) -> Result<String, String> {
    use tyn_core::pgoutput::{Column, Frame, Lsn, OldTuple, ReplicaIdentity, Value};
    let input = fs::read(ledger).map_err(|_| "read ledger")?;
    if input.len() > EVIDENCE_LIMIT {
        return Err("ledger too large".into());
    }
    let mut ledger: Json = serde_json::from_slice(&input).map_err(|_| "invalid ledger")?;
    let columns: Vec<(String, u32)> =
        serde_json::from_value(ledger["columns"].take()).map_err(|_| "invalid columns")?;
    let records: Vec<(String, Vec<Option<String>>)> =
        serde_json::from_value(ledger["records"].take()).map_err(|_| "invalid records")?;
    let tables: Vec<tyn_core::manifest::Table> =
        serde_json::from_slice(&fs::read(tables).map_err(|_| "read tables")?)
            .map_err(|_| "invalid tables")?;
    let relation = ledger["relation"]
        .as_u64()
        .and_then(|oid| u32::try_from(oid).ok())
        .ok_or("invalid relation")?;
    let table = tables.iter().find(|table| table.object_id == relation);
    let Some(table) = table.filter(|_| ledger["format"] == "tyn-append-ledger/1") else {
        return Err("unknown ledger format or relation".into());
    };
    let mut frames = vec![
        Frame::Begin {
            xid: 1,
            final_lsn: Lsn(1),
            commit_time: 0,
        },
        Frame::Relation {
            oid: relation,
            schema: table.schema.clone(),
            name: table.name.clone(),
            identity: ReplicaIdentity::Full,
            columns: columns
                .into_iter()
                .map(|(name, type_oid)| Column {
                    name,
                    type_oid,
                    type_modifier: -1,
                    key: true,
                })
                .collect(),
        },
    ];
    for (kind, row) in records {
        let row = row
            .into_iter()
            .map(|text| text.map_or(Value::Null, Value::Text))
            .collect();
        frames.push(match kind.as_str() {
            "old" => Frame::Delete {
                relation,
                old: OldTuple::Row(row),
            },
            "new" => Frame::Insert { relation, new: row },
            _ => return Err("the ledger holds a record that is not a row image".into()),
        });
    }
    frames.push(Frame::Commit {
        commit_lsn: Lsn(1),
        end_lsn: Lsn(2),
        commit_time: 0,
    });
    let reduced = reduce::reduce(
        &frames,
        &tables,
        &|_| None,
        ReduceLimits {
            max_state_bytes: reduce::MAX_STATE_BYTES,
        },
    )
    .map_err(|_| "ledger reduction incomplete")?;
    let mut result = json!({});
    add_facts(&mut result, &reduced);
    Ok(result.to_string())
}

#[cfg(feature = "acceptance-drills")]
fn decode_recovery(directory: &Path) -> Result<String, String> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let metadata = directory
        .symlink_metadata()
        .map_err(|_| "missing diagnostic directory")?;
    if !metadata.is_dir() || metadata.mode() & 0o077 != 0 {
        return Err("diagnostic directory is not private".into());
    }
    let source = directory.join("recovery.copy");
    let metadata = source
        .symlink_metadata()
        .map_err(|_| "missing recovery COPY")?;
    if !metadata.is_file() || metadata.len() > EVIDENCE_LIMIT as u64 {
        return Err("invalid recovery COPY".into());
    }
    let input = fs::read(source).map_err(|_| "read recovery COPY")?;
    let frames = tyn_core::pgoutput::decode_copy(
        &input,
        DecodeLimits {
            max_copy_bytes: EVIDENCE_LIMIT,
            max_frames: 1_000_000,
        },
    )
    .map_err(|_| "diagnostic decode incomplete")?;
    let output = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.join("diagnostic-frames.json"))
        .map_err(|_| "create diagnostic frame file")?;
    serde_json::to_writer(output, &frames.iter().map(frame).collect::<Vec<_>>())
        .map_err(|_| "write diagnostic frames")?;
    Ok("diagnostic frames written; capture coverage remains incomplete".into())
}

// Change one expected value after the signature check, so the unchanged clone must be refused.
#[cfg(feature = "acceptance-drills")]
fn substitute(fault: &str, position: &mut Option<String>, identifier: &mut u64, role: &mut String) {
    let other = |text: &mut String| {
        let last = text.pop();
        text.push(if last == Some('0') { '8' } else { '0' });
    };
    match fault {
        "wrong-position" => position.iter_mut().for_each(other),
        "wrong-identifier" => *identifier ^= 1,
        "wrong-role" => other(role),
        _ => {}
    }
}

// The host supervisor drives these test-only checkpoints, with a bounded wait.
fn drill_checkpoint(event: &str, attempt: &str) -> Result<(), String> {
    let mut out = io::stdout().lock();
    writeln!(out, "{{\"event\":\"{event}\",\"attempt\":\"{attempt}\"}}")
        .and_then(|()| out.flush())
        .map_err(|_| "write drill checkpoint")?;
    drop(out);
    let (sender, receiver) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        if io::stdin().read_line(&mut line).is_ok() {
            let _ = sender.send(line);
        }
    });
    if receiver.recv_timeout(Duration::from_secs(30)).as_deref() == Ok("crashed\n")
        && event == "commit_ack"
    {
        Ok(())
    } else {
        Err("drill checkpoint was not driven".into())
    }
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
    capture: Option<bool>,
    drill: Option<&str>,
) -> Result<String, String> {
    let seed = sign::read_manifest(manifest, std::env::var_os(sign::TRUSTED_KEYS))?;
    #[cfg(feature = "acceptance-drills")]
    let seed = {
        let mut seed = seed;
        substitute(
            drill.unwrap_or_default(),
            &mut seed.start_position,
            &mut seed.system_identifier,
            &mut seed.role_digest,
        );
        seed
    };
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
    let mut retained_for_recovery = false;
    let result = (|| {
        let clone_from = Instant::now();
        let branch = Cell::clone(&mut cell, &seed, &attempt).map_err(|e| cell_error("clone", e))?;
        clone = Some(clone_from.elapsed());
        if drill == Some("before-start") {
            return drill_checkpoint("cloned", &attempt.id);
        }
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
        let mut captured = None;
        let trial = cell
            .ready(&mut postmaster, &seed)
            .map_err(|e| cell_error("ready", e))
            .and_then(|timings| {
                (to_ready, phases) = (Some(submitted.elapsed()), Some(timings));
                write_ready(io::stdout().lock(), &attempt.id, port)
                    .map_err(|e| format!("write ready event: {e}"))?;
                if drill == Some("capture-crash") {
                    let mut evidence = LocalEvidence;
                    let opened = evidence
                        .open(
                            &branch,
                            &seed,
                            &options,
                            Instant::now() + Duration::from_secs(30),
                        )
                        .map_err(|_| "evidence OPEN incomplete")?;
                    run_script(&options, &script, &script_log, false)?;
                    drill_checkpoint("commit_ack", &attempt.id)?;
                    if evidence
                        .seal(opened, Instant::now() + Duration::from_secs(10))
                        .is_ok()
                    {
                        return Err("crash drill unexpectedly sealed".into());
                    }
                    return Err("evidence SEAL incomplete after crash".into());
                } else if let Some(timed) =
                    capture.or((drill == Some("capture-only")).then_some(false))
                {
                    captured = Some(capture_trial(
                        &branch,
                        &seed,
                        &options,
                        &script,
                        verify.as_deref(),
                        &work_dir,
                        CaptureMode {
                            timed,
                            reduce: drill != Some("capture-only"),
                            submitted,
                        },
                    )?);
                } else {
                    run_script(&options, &script, &script_log, false)?;
                    if drill == Some("sync-crash") {
                        drill_checkpoint("commit_ack", &attempt.id)?;
                    }
                    if let Some(verify) = &verify {
                        run_script(&options, verify, &work_dir.join("verify.log"), true)?;
                    }
                }
                Ok(())
            });
        if trial.is_err() {
            postmaster.settle();
        }
        removal_from = Some(Instant::now());
        let stopped = cell
            .stop(&mut postmaster)
            .map_err(|e| cell_error("stop", e));
        retained_for_recovery = ((drill == Some("sync-crash") && trial.is_ok())
            || (drill == Some("capture-crash")
                && trial
                    .as_ref()
                    .is_err_and(|error| error == "evidence SEAL incomplete after crash")))
            && stopped
                .as_ref()
                .is_err_and(|error| error == "stop: server_restarted");
        with_cleanup(trial, stopped)?;
        if let Some(mut result) = captured {
            let directory = work_dir.join("evidence");
            result["wal_status"] = json!(if export_wal(&branch, &options, &directory, &result)
                .is_ok()
            {
                "captured"
            } else {
                "pending"
            });
            let bytes = serde_json::to_vec(&result).map_err(|_| "encode capture evidence")?;
            if bytes.len() > EVIDENCE_LIMIT {
                return Err("capture artifact too large".into());
            }
            fs::write(directory.join("capture.json"), bytes)
                .map_err(|_| "write capture evidence")?;
        }
        Ok(())
    })();
    let removal_from = removal_from.unwrap_or_else(Instant::now);
    let cleanup = if retained_for_recovery {
        Ok(())
    } else {
        cell.destroy(&attempt).map_err(|e| cell_error("destroy", e))
    };
    let removal = (cleanup.is_ok() && !retained_for_recovery).then(|| removal_from.elapsed());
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

pub(crate) fn control(options: &StartOptions, sql: &str) -> Result<String, String> {
    control_timeout(options, sql, 5000)
}

pub(crate) fn control_timeout(
    options: &StartOptions,
    sql: &str,
    timeout_ms: u32,
) -> Result<String, String> {
    let output = Command::new(options.pg_bin.join("psql"))
        .env_clear()
        .env("LC_ALL", "C")
        .env("PGCONNECT_TIMEOUT", "5")
        .env("PGOPTIONS", format!("-c statement_timeout={timeout_ms}"))
        .args(["-XqAtw", "-v", "ON_ERROR_STOP=1", "-h"])
        .arg(&options.socket_dir)
        .args([
            "-p",
            &options.port.to_string(),
            "-U",
            "tyn_control",
            "-d",
            &options.database,
            "-c",
            sql,
        ])
        .output()
        .map_err(|_| "start controller query")?;
    if !output.status.success() || !output.stderr.is_empty() || output.stdout.len() > 65536 {
        return Err("controller query incomplete".into());
    }
    String::from_utf8(output.stdout)
        .map(|text| text.trim().into())
        .map_err(|_| "invalid controller output".into())
}

fn lsn(value: Lsn) -> String {
    format!("{:X}/{:X}", value.0 >> 32, value.0 as u32)
}

fn value(v: &Value) -> Json {
    match v {
        Value::Text(text) => json!(text),
        Value::Null => Json::Null,
        Value::UnchangedLarge => json!({"unchanged_large": true}),
    }
}

fn old(tuple: &OldTuple) -> Json {
    match tuple {
        OldTuple::Key(row) => json!({"key": row.iter().map(value).collect::<Vec<_>>()}),
        OldTuple::Row(row) => json!({"row": row.iter().map(value).collect::<Vec<_>>()}),
    }
}

fn frame(frame: &Frame) -> Json {
    match frame {
        Frame::Begin {
            xid,
            final_lsn,
            commit_time,
        } => {
            json!({"kind":"begin","xid":xid,"final_lsn":lsn(*final_lsn),"commit_time":commit_time})
        }
        Frame::Commit {
            commit_lsn,
            end_lsn,
            commit_time,
        } => {
            json!({"kind":"commit","commit_lsn":lsn(*commit_lsn),"end_lsn":lsn(*end_lsn),"commit_time":commit_time})
        }
        Frame::Relation {
            oid,
            schema,
            name,
            identity,
            columns,
        } => {
            json!({"kind":"relation","oid":oid,"schema":schema,"name":name,"identity":format!("{identity:?}"),"columns":columns.iter().map(|column| json!({"name":column.name,"type_oid":column.type_oid,"type_modifier":column.type_modifier,"key":column.key})).collect::<Vec<_>>()})
        }
        Frame::Insert { relation, new } => {
            json!({"kind":"insert","relation":relation,"new":new.iter().map(value).collect::<Vec<_>>()})
        }
        Frame::Update {
            relation,
            old: prior,
            new,
        } => {
            json!({"kind":"update","relation":relation,"old":prior.as_ref().map(old),"new":new.iter().map(value).collect::<Vec<_>>()})
        }
        Frame::Delete {
            relation,
            old: prior,
        } => json!({"kind":"delete","relation":relation,"old":old(prior)}),
        Frame::Truncate {
            relations,
            cascade,
            restart_identity,
        } => {
            json!({"kind":"truncate","relations":relations,"cascade":cascade,"restart_identity":restart_identity})
        }
        // The verified boundary nonce stays private to EvidenceCapture.
        Frame::Message {
            transactional,
            lsn: position,
            prefix,
            ..
        } => {
            json!({"kind":"message","transactional":transactional,"lsn":lsn(*position),"prefix":prefix})
        }
    }
}

pub(crate) struct CaptureMode {
    pub(crate) timed: bool,
    pub(crate) reduce: bool,
    /// When the work whose decoding is timed was submitted.
    pub(crate) submitted: Instant,
}

fn capture_trial(
    branch: &Branch,
    seed: &Manifest,
    options: &StartOptions,
    script: &Path,
    verify: Option<&Path>,
    directory: &Path,
    mode: CaptureMode,
) -> Result<Json, String> {
    DirBuilder::new()
        .mode(0o700)
        .create(directory.join("evidence"))
        .map_err(|_| "create private evidence directory")?;
    let mut capture = LocalEvidence;
    let deadline = || Instant::now() + Duration::from_secs(90);
    let opened = capture
        .open(branch, seed, options, deadline())
        .map_err(|_| "evidence OPEN incomplete")?;
    script_client(
        options,
        script,
        &directory.join("script.log"),
        false,
        mode.timed,
    )?;
    let inactive = || {
        control(
            options,
            "SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND usename='tyn_agent') AND NOT EXISTS(SELECT FROM pg_prepared_xacts WHERE database=current_database())",
        )
    };
    let until = Instant::now() + Duration::from_secs(5);
    while inactive()? != "t" {
        if Instant::now() >= until {
            return Err("agent writer or prepared transaction remains at SEAL".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let evidence = read_capture(&mut capture, opened)?;
    capture_report(evidence, branch, seed, options, verify, directory, &mode)
}

pub(crate) fn read_capture(
    capture: &mut LocalEvidence,
    opened: Opened,
) -> Result<Evidence, String> {
    let sealed = capture
        .seal(opened, Instant::now() + Duration::from_secs(90))
        .map_err(|_| "evidence SEAL incomplete")?;
    capture
        .read(
            &sealed,
            DecodeLimits {
                max_copy_bytes: EVIDENCE_LIMIT,
                max_frames: 1_000_000,
            },
            Instant::now() + Duration::from_secs(90),
        )
        .map_err(|error| read_failure(&error))
}

/// A refusal at the reader's own limit says so, because a size run accepts no other failed read.
fn read_failure(error: &tyn_cell::evidence::EvidenceError) -> String {
    use tyn_cell::evidence::EvidenceError;
    use tyn_core::pgoutput::FrameError;
    match error {
        EvidenceError::Frame(FrameError::LimitExceeded) => {
            "evidence read incomplete: over the reader's limit".into()
        }
        _ => "evidence read incomplete".into(),
    }
}

pub(crate) fn capture_report(
    evidence: Evidence,
    branch: &Branch,
    seed: &Manifest,
    options: &StartOptions,
    verify: Option<&Path>,
    directory: &Path,
    mode: &CaptureMode,
) -> Result<Json, String> {
    let submission_to_decoded_us = mode.submitted.elapsed().as_micros();
    // The hosted K fixtures use FULL images; missing seed images fail closed.
    let reduced = if mode.reduce {
        Some(
            reduce::reduce(
                &evidence.frames,
                &seed.tables,
                &|_| None,
                ReduceLimits {
                    max_state_bytes: reduce::MAX_STATE_BYTES,
                },
            )
            .map_err(|_| "evidence reduction incomplete")?,
        )
    } else {
        None
    };
    if let Some(verify) = verify {
        run_script(options, verify, &directory.join("verify.log"), true)?;
    }
    let relation_ids = seed
        .tables
        .iter()
        .map(|table| table.object_id.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let locator = if relation_ids.is_empty() {
        None
    } else {
        control(options, &format!("SELECT json_agg(json_build_object('oid',c.oid,'locator',concat_ws('/',COALESCE(NULLIF(c.reltablespace,0),d.dattablespace),d.oid,pg_relation_filenode(c.oid)))) FROM pg_class c CROSS JOIN pg_database d WHERE d.datname=current_database() AND c.oid IN ({relation_ids})"))
            .ok().and_then(|text| serde_json::from_str::<Json>(&text).ok())
    };
    let timeline = control(
        options,
        "SELECT left(pg_walfile_name(pg_current_wal_lsn()),8)",
    )
    .ok()
    .and_then(|text| u32::from_str_radix(&text, 16).ok());
    let mut result = json!({"format":"tyn-capture/1","attempt":branch.attempt.id,"seed_id":seed.seed_id,"manifest_digest":seed.manifest_digest,
        "c0":lsn(evidence.c0),"seal_end":lsn(evidence.seal_end),"script_status":if mode.timed {"client_timeout"} else {"completed"},
        "frames":evidence.frames.iter().map(frame).collect::<Vec<_>>(),
        "submission_to_decoded_us":submission_to_decoded_us,
        "agent_sessions_gone_at_seal":true,"prepared_empty_at_seal":true,
        "wal_relations":locator,"timeline":timeline});
    if let Some(reduced) = reduced {
        add_facts(&mut result, &reduced);
    } else {
        result["reducer_status"] = json!("not_run");
    }
    Ok(result)
}

fn add_facts(result: &mut Json, reduced: &reduce::Reduction<'_>) {
    let key = |key: &reduce::RowKey| json!({"relation": key.relation, "key": hex(&key.encoded)});
    result["keys"] = json!(reduced.keys.iter().map(|state| {
        let image = |row: &reduce::Row<'_>| row.iter().map(|v| value(v)).collect::<Vec<_>>();
        json!({"relation":state.key.relation,"key":hex(&state.key.encoded),"first":state.first.as_ref().map(image),"last":state.last.as_ref().map(image)})
    }).collect::<Vec<_>>());
    result["differences"] = json!(
        reduced
            .differences()
            .map(|state| key(&state.key))
            .collect::<Vec<_>>()
    );
    result["touched"] = json!(reduced.touched().map(key).collect::<Vec<_>>());
    result["unchanged_touched"] = json!(reduced.unchanged_touched().map(key).collect::<Vec<_>>());
}

fn export_wal(
    branch: &Branch,
    options: &StartOptions,
    directory: &Path,
    capture: &Json,
) -> Result<(), String> {
    let timeline = capture["timeline"]
        .as_u64()
        .ok_or("missing WAL timeline")?
        .to_string();
    let start = capture["c0"].as_str().ok_or("missing C0")?;
    let end = capture["seal_end"].as_str().ok_or("missing SEAL")?;
    let mut output = File::create(directory.join("wal.txt")).map_err(|_| "create WAL evidence")?;
    let mut child = Command::new(options.pg_bin.join("pg_waldump"))
        .env_clear()
        .env("LC_ALL", "C")
        .args(["-p"])
        .arg(branch.data_dir.join("pg_wal"))
        .args(["-s", start, "-e", end, "-t", &timeline, "--bkp-details"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(File::create(directory.join("wal.err")).map_err(|_| "create WAL diagnostics")?)
        .spawn()
        .map_err(|_| "start pg_waldump")?;
    let copied = io::copy(
        &mut child
            .stdout
            .take()
            .ok_or("missing WAL stdout")?
            .take(EVIDENCE_LIMIT as u64 + 1),
        &mut output,
    );
    if !matches!(copied, Ok(size) if size <= EVIDENCE_LIMIT as u64) {
        let _ = child.kill();
        let _ = child.wait();
        return Err("WAL output incomplete".into());
    }
    if !child.wait().map_err(|_| "wait for pg_waldump")?.success()
        || fs::metadata(directory.join("wal.err"))
            .map_err(|_| "read pg_waldump diagnostics")?
            .len()
            != 0
    {
        return Err("pg_waldump incomplete".into());
    }
    Ok(())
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

pub(crate) fn valid_database(name: &str) -> bool {
    !name.trim().is_empty() && !name.contains('=') && !name.contains("://")
}

fn run_script(
    options: &StartOptions,
    script: &Path,
    log: &Path,
    verify: bool,
) -> Result<(), String> {
    script_client(options, script, log, verify, false)
}

fn script_client(
    options: &StartOptions,
    script: &Path,
    log: &Path,
    verify: bool,
    timed: bool,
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
    if timed {
        let drain =
            std::thread::spawn(move || keep_head_and_tail(reader, &mut out, KEPT_BYTES as usize));
        let fault: Result<(), String> = (|| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if child.try_wait().map_err(|_| "poll timed client")?.is_some() {
                    return Err("timed script ended before its client timeout".into());
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            if control(
                options,
                "SELECT count(*) = 1 AND bool_and(wait_event = 'PgSleep') FROM pg_stat_activity WHERE datname = current_database() AND usename = 'tyn_agent'",
            )? != "t"
            {
                return Err("timed script did not reach its expected sleep".into());
            }
            Ok(())
        })();
        let killed = child
            .kill()
            .and_then(|()| child.wait())
            .map_err(|_| "kill/reap timed client".to_string());
        let drained = drain
            .join()
            .map_err(|_| "timed client output thread failed".to_string())
            .and_then(|result| result.map_err(|_| "timed client output failed".into()));
        fault?;
        killed?;
        drained?;
        control(
            options,
            "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND usename = 'tyn_agent'",
        )?;
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if control(
                options,
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND usename = 'tyn_agent'",
            )? == "0"
            {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        return Err("timed client backend did not end".into());
    }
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

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub(crate) fn cell_error(phase: &str, error: CellError) -> String {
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

    #[cfg(feature = "acceptance-drills")]
    #[test]
    fn drill_cli_requires_an_explicit_known_fault() {
        let before = (Some("0/1A2B3C8".to_owned()), 7u64, "40".to_owned());
        for (fault, changed) in [
            ("before-start", [false, false, false]),
            ("wrong-position", [true, false, false]),
            ("wrong-identifier", [false, true, false]),
            ("wrong-role", [false, false, true]),
        ] {
            let mut after = before.clone();
            substitute(fault, &mut after.0, &mut after.1, &mut after.2);
            let found = [
                after.0 != before.0,
                after.1 != before.1,
                after.2 != before.2,
            ];
            assert_eq!(found, changed, "{fault}");
        }
        for args in [
            vec![],
            vec!["unknown", "--seed", "dev", "--script", "case.sql"],
            vec![
                "sync-crash",
                "--seed",
                "dev",
                "--script",
                "case.sql",
                "--verify",
                "other.sql",
            ],
        ] {
            assert_eq!(drill(&args).err().map(|error| error.0), Some(2));
        }
    }

    #[cfg(feature = "acceptance-drills")]
    #[test]
    fn ledger_images_reduce_to_the_three_facts() {
        let folder = std::env::temp_dir().join(format!("tyn-reduce-ledger-{}", std::process::id()));
        fs::create_dir_all(&folder).expect("test folder");
        let (ledger, tables) = (folder.join("ledger.json"), folder.join("tables.json"));
        fs::write(
            &tables,
            r#"[{"schema":"public","name":"orders","object_id":5,"key_columns":["id"],"identity":"full",
                "eligible":true,"reason":null,"partition_root":null,"widest_row_bytes":0,
                "converted_from_unlogged":false}]"#,
        )
        .expect("test tables");
        // Key 7 changes, key 8 is written and restored, key 9 is inserted and deleted.
        let records = r#"[["old",["7","0"]],["new",["7","1"]],["old",["8","0"]],["new",["8","1"]],
            ["old",["8","1"]],["new",["8","0"]],["new",["9",null]],["old",["9",null]]]"#;
        let reduced = |records: &str| {
            let text = format!(
                r#"{{"format":"tyn-append-ledger/1","relation":5,"columns":[["id",20],["status",23]],"records":{records}}}"#
            );
            fs::write(&ledger, text).expect("test ledger");
            drill(&[
                "reduce-ledger",
                ledger.to_str().expect("path"),
                tables.to_str().expect("path"),
            ])
        };
        let facts: Json = serde_json::from_str(&reduced(records).expect("reduced")).expect("facts");
        let count = |name: &str| facts[name].as_array().expect("list").len();
        assert_eq!(
            (
                count("differences"),
                count("touched"),
                count("unchanged_touched")
            ),
            (1, 3, 2)
        );
        assert!(reduced(r#"[["truncate",[]]]"#).is_err());
        fs::remove_dir_all(folder).expect("test cleanup");
    }

    #[test]
    fn only_a_refusal_at_the_limit_names_the_limit() {
        use tyn_cell::evidence::EvidenceError;
        use tyn_core::pgoutput::FrameError;
        let limit = read_failure(&EvidenceError::Frame(FrameError::LimitExceeded));
        assert_eq!(limit, "evidence read incomplete: over the reader's limit");
        let other = read_failure(&EvidenceError::Frame(FrameError::Incomplete { offset: 0 }));
        assert_eq!(other, "evidence read incomplete");
    }

    #[cfg(feature = "acceptance-drills")]
    #[test]
    fn capture_decode_refuses_non_copy() {
        let path = std::env::temp_dir().join(format!("tyn-decode-capture-{}", std::process::id()));
        fs::write(&path, b"not a binary COPY").expect("test COPY");
        assert_eq!(
            drill(&["decode-capture", path.to_str().expect("path"), "-"])
                .err()
                .map(|error| error.0),
            Some(4)
        );
        fs::remove_file(path).expect("test cleanup");
    }

    #[cfg(feature = "acceptance-drills")]
    #[test]
    fn diagnostic_decode_refuses_non_copy_without_a_frame_file() {
        let base = std::env::temp_dir().join(format!("tyn-diag-decode-{}", std::process::id()));
        DirBuilder::new()
            .mode(0o700)
            .create(&base)
            .expect("private test directory");
        fs::write(base.join("recovery.copy"), b"not a binary COPY").expect("test COPY");
        assert!(decode_recovery(&base).is_err());
        assert!(!base.join("diagnostic-frames.json").exists());
        fs::remove_dir_all(base).expect("test cleanup");
    }

    #[test]
    fn capture_cli_refuses_unknown_faults_and_keeps_tuple_shape() {
        for args in [
            vec!["--seed", "dev", "--script", "case.sql", "--timeout-ms", "0"],
            vec![
                "--seed",
                "dev",
                "--script",
                "case.sql",
                "--timeout-ms",
                "5000",
                "--timeout-ms",
                "5000",
            ],
        ] {
            assert_eq!(capture(&args).err().map(|error| error.0), Some(2));
        }
        let decoded = frame(&Frame::Update {
            relation: 17,
            old: Some(OldTuple::Row(vec![Value::Text("7".into()), Value::Null])),
            new: vec![Value::Text("7".into()), Value::UnchangedLarge],
        });
        assert_eq!(decoded["old"], json!({"row":["7",null]}));
        assert_eq!(decoded["new"], json!(["7",{"unchanged_large":true}]));
        let marker = frame(&Frame::Message {
            transactional: true,
            lsn: Lsn(1),
            prefix: "tyn".into(),
            content: b"private".to_vec(),
        });
        assert!(marker.get("content").is_none());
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
