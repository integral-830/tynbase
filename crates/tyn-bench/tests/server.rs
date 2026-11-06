//! Smoke test against a real server, on a small table and shortened runs:
//! python3 ci/with_postgres.py cargo test -p tyn-bench --locked -- --ignored

use std::error::Error;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Compare the two run records of a paired run.
fn compare(dir: &Path) -> Result<Value, Box<dyn Error>> {
    let done = Command::new(env!("CARGO_BIN_EXE_tynbase-bench"))
        .arg("compare")
        .args([dir.join("record-a.json"), dir.join("record-b.json")])
        .output()?;
    let text = String::from_utf8(done.stdout)?;
    let line: Value = serde_json::from_str(text.lines().last().ok_or("no output")?)?;
    Ok(serde_json::json!({"code": done.status.code(), "line": line}))
}

/// Exit code and last line. The run folder is removed after its record is read.
/// For a paired run the record also holds both run records and their comparison.
fn bench(args: &str) -> Result<(Option<i32>, Value, Value), Box<dyn Error>> {
    let done = Command::new(env!("CARGO_BIN_EXE_tynbase-bench"))
        .args(args.split(' '))
        .current_dir(root())
        .output()?;
    let text = String::from_utf8(done.stdout)?;
    let line: Value = serde_json::from_str(text.lines().last().ok_or("no output")?)?;
    let mut record = Value::Null;
    if let Some(dir) = line["run_dir"].as_str() {
        let dir = root().join(dir);
        let read = |name: &str| -> Result<Value, Box<dyn Error>> {
            Ok(serde_json::from_str(&std::fs::read_to_string(
                dir.join(name),
            )?)?)
        };
        record = read("run.json")?;
        if dir.join("record-a.json").is_file() {
            record["compare"] = compare(&dir)?;
            record["a"] = read("record-a.json")?;
            record["b"] = read("record-b.json")?;
        }
        std::fs::remove_dir_all(dir)?;
    }
    Ok((done.status.code(), line, record))
}

type Vacuum = std::thread::JoinHandle<Result<(), tokio_postgres::Error>>;

/// A vacuum of about 20 seconds, running by the time this returns.
fn slow_vacuum() -> Result<Vacuum, Box<dyn Error>> {
    let (started, running) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut config = tokio_postgres::Config::new();
    config
        .host(std::env::var("PGHOST")?)
        .port(std::env::var("PGPORT").map_or(Ok(5432), |p| p.parse())?)
        .user(std::env::var("PGUSER").or_else(|_| std::env::var("USER"))?)
        .dbname("tyn_bench_smoke");
    let thread = std::thread::spawn(move || {
        runtime.block_on(async {
            let (client, connection) = config.connect(tokio_postgres::NoTls).await?;
            tokio::spawn(connection);
            // About 200 pages, one sleep of 100 ms for each.
            client
                .batch_execute(
                    "DROP TABLE IF EXISTS slow;
                     CREATE TABLE slow (pad text) WITH (autovacuum_enabled = off, fillfactor = 10);
                     INSERT INTO slow SELECT repeat('x', 700) FROM generate_series(1, 200);
                     SET vacuum_cost_delay = 100;
                     SET vacuum_cost_limit = 1",
                )
                .await?;
            let _ = started.send(());
            client
                .batch_execute("VACUUM (DISABLE_PAGE_SKIPPING) slow")
                .await
        })
    });
    running.recv_timeout(std::time::Duration::from_secs(30))?;
    std::thread::sleep(std::time::Duration::from_secs(1));
    Ok(thread)
}

#[test]
#[ignore = "needs a PostgreSQL server"]
fn smoke() -> Result<(), Box<dyn Error>> {
    const DB: &str = "--profile P0 --host smoke --database tyn_bench_smoke";

    let (code, line, record) = bench(&format!("run fixture-load {DB} --pairs 2 --seconds 1"))?;
    assert_eq!(
        (code, line["shortened"].as_bool()),
        (Some(3), Some(true)),
        "{line}"
    );
    assert!(record["checksum"].is_string(), "{record}");
    // The test cluster runs with fsync off, so nothing here may pass a limit.
    let why = record["not_evidence"].to_string();
    assert!(why.contains("fsync") && why.contains("debug"), "{record}");

    let (code, line, record) = bench(&format!(
        "run BM-00 {DB} --pairs 3 --seconds 1 --inject delay:0.10"
    ))?;
    // Short runs on a shared machine may or may not find the delay, but they
    // never pass and never name anything else. That the delay goes to side B
    // only is checked by the fake-clock test in bench.rs: the raw samples of a
    // real server cannot show it for certain.
    let detected = &line["detected"];
    assert!(
        (code == Some(1) && *detected == serde_json::json!(["delay"]))
            || (code == Some(3) && *detected == serde_json::json!([])),
        "{line}"
    );
    // The throwaway test server shares the runner's cgroup, so CPU time is unavailable.
    let why = record["not_evidence"].to_string();
    assert!(why.contains("CPU"), "{record}");
    assert_eq!(
        record["server_kernel"].is_string(),
        cfg!(target_os = "linux"),
        "{record}"
    );
    let sides = record["sides"].as_array().ok_or("no sides")?;
    assert_eq!(sides.len(), 6, "{record}");
    for side in ["a", "b"] {
        let run = &record[side];
        assert_eq!(run["host"]["kernel"], record["server_kernel"], "{run}");
        assert_eq!(run["state"], "finished", "{run}");
        assert_eq!(run["pairs"].as_array().map(Vec::len), Some(3), "{run}");
        assert_eq!(
            run["raw_samples"].as_array().map(Vec::len),
            Some(3),
            "{run}"
        );
        assert!(run["log_bytes"].as_u64().is_some_and(|b| b > 0), "{run}");
        assert!(run["failures"]["skipped"].is_u64(), "{run}");
    }
    // Three pairs decide nothing.
    let compared = &record["compare"];
    assert_eq!(compared["code"], 3, "{compared}");
    assert_eq!(compared["line"]["verdict"], "inconclusive", "{compared}");
    assert!(
        sides.iter().all(|s| s["cpu_ns_per_commit"].is_null()),
        "{record}"
    );

    // A vacuum that outlasts the run must be waited for before the first side.
    let vacuum = slow_vacuum()?;
    let (code, line, record) = bench(&format!("run BM-00 {DB} --pairs 2 --seconds 1"))?;
    assert!(vacuum.is_finished(), "the load ran beside a vacuum");
    vacuum.join().map_err(|_| "the vacuum thread panicked")??;
    assert_eq!(code, Some(3), "{line}");
    assert_eq!(line["detected"], serde_json::json!([]));
    assert!(
        record["not_evidence"].to_string().contains("fsync"),
        "{record}"
    );

    // The one test server stands in for both, so the cores are never separate.
    let port = std::env::var("PGPORT").unwrap_or_else(|_| "5432".into());
    let (code, line, record) = bench(&format!(
        "run BM-00 {DB} --pairs 2 --seconds 1 --beside {port}"
    ))?;
    assert_eq!(code, Some(3), "{line}");
    assert!(
        record["a"]["not_evidence"].to_string().contains("pinned"),
        "{record}"
    );
    assert_eq!(
        record["sides"].as_array().map(Vec::len),
        Some(4),
        "{record}"
    );
    assert_eq!(record["b"]["state"], "finished", "{record}");
    assert_eq!(record["compare"]["code"], 3, "{record}");
    // A query that fails would leave null and look like any unpinned server.
    assert_eq!(
        record["cores"][0].is_array(),
        cfg!(target_os = "linux"),
        "{record}"
    );

    let (code, line, _) = bench("run BM-00 --profile P0 --host smoke --database tyn_absent")?;
    assert_eq!(
        (code, line["status"].as_str()),
        (Some(2), Some("usage")),
        "{line}"
    );
    Ok(())
}
