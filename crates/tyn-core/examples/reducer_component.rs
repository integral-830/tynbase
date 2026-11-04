//! Measured-host BM-07 replay. Generate narrow frames before the stopwatch.
use std::fs;
use std::time::Instant;

use serde_json::json;
use tyn_core::manifest::{Identity, Table};
use tyn_core::pgoutput::{Column, Frame, Lsn, OldTuple, ReplicaIdentity, Value};
use tyn_core::reduce::{MAX_STATE_BYTES, ReduceLimits, Reduction, reduce};

const OID: u32 = 16384;

fn table() -> Table {
    Table {
        schema: "public".into(),
        name: "orders".into(),
        object_id: OID,
        key_columns: vec!["id".into()],
        identity: Identity::Full,
        eligible: true,
        reason: None,
        partition_root: None,
        widest_row_bytes: 16,
        converted_from_unlogged: false,
    }
}

fn row(key: usize, status: usize) -> Vec<Value> {
    vec![
        Value::Text(key.to_string()),
        Value::Text(status.to_string()),
    ]
}

fn frames(count: usize, repeated: bool) -> Vec<Frame> {
    let mut frames = Vec::with_capacity(count + 3);
    frames.push(Frame::Begin {
        xid: 1,
        final_lsn: Lsn(100),
        commit_time: 0,
    });
    frames.push(Frame::Relation {
        oid: OID,
        schema: "public".into(),
        name: "orders".into(),
        identity: ReplicaIdentity::Full,
        columns: [("id", 20), ("status", 23)]
            .into_iter()
            .map(|(name, type_oid)| Column {
                name: name.into(),
                type_oid,
                type_modifier: -1,
                key: true,
            })
            .collect(),
    });
    for index in 0..count {
        let (key, before) = if repeated {
            (1, index % 2)
        } else {
            (index + 1, 0)
        };
        frames.push(Frame::Update {
            relation: OID,
            old: Some(OldTuple::Row(row(key, before))),
            new: row(key, 1 - before),
        });
    }
    frames.push(Frame::Commit {
        commit_lsn: Lsn(100),
        end_lsn: Lsn(101),
        commit_time: 0,
    });
    frames
}

fn facts_match(result: &Reduction<'_>, count: usize, repeated: bool) -> bool {
    let touched = if repeated { 1 } else { count };
    let last_status = if repeated { count % 2 } else { 1 };
    let unchanged = if last_status == 0 { touched } else { 0 };
    result.touched().count() == touched
        && result.differences().count() == touched - unchanged
        && result.unchanged_touched().count() == unchanged
        && result.keys.iter().enumerate().all(|(index, state)| {
            let key = (index + 1).to_string();
            let mut encoded = 20_u32.to_be_bytes().to_vec();
            encoded.extend((key.len() as u32).to_be_bytes());
            encoded.extend(key.as_bytes());
            let first = row(index + 1, 0);
            let last = row(index + 1, last_status);
            state.key.relation == OID
                && state.key.encoded == encoded
                && state
                    .first
                    .as_ref()
                    .is_some_and(|image| image.iter().copied().eq(first.iter()))
                && state
                    .last
                    .as_ref()
                    .is_some_and(|image| image.iter().copied().eq(last.iter()))
        })
}

fn status_field(name: &str) -> Result<String, String> {
    let status = fs::read_to_string("/proc/self/status").map_err(|_| "Linux procfs unavailable")?;
    status
        .lines()
        .find_map(|line| line.strip_prefix(name))
        .map(|line| line.trim().into())
        .ok_or_else(|| format!("missing {name}"))
}

fn memory(name: &str) -> Result<u64, String> {
    let field = status_field(name)?;
    let Some((value, "kB")) = field
        .split_once(char::is_whitespace)
        .map(|(n, unit)| (n, unit.trim()))
    else {
        return Err("unrecognized procfs memory unit".into());
    };
    value
        .parse::<u64>()
        .map(|kb| kb * 1024)
        .map_err(|_| "invalid procfs memory value".into())
}

fn replay(label: &str) -> Result<(), String> {
    let (count, repeated) = match label {
        "100" => (100, false),
        "10000" => (10_000, false),
        "1000000" => (1_000_000, false),
        "repeat" => (1_000_000, true),
        _ => return Err("expected 100, 10000, 1000000 or repeat".into()),
    };
    let cpu = status_field("Cpus_allowed_list:")?;
    let cpu: u32 = cpu
        .parse()
        .map_err(|_| "BM-07 requires affinity to exactly one core")?;
    let input = frames(count, repeated);
    let tables = [table()];
    let before = memory("VmRSS:")?;
    // Linux reset of peak RSS, so allocation of the prepared input is outside the measured peak.
    fs::write("/proc/self/clear_refs", "5").map_err(|_| "cannot reset process peak RSS")?;
    let start = Instant::now();
    let reduced = reduce(
        &input,
        &tables,
        &|_| None,
        ReduceLimits {
            max_state_bytes: MAX_STATE_BYTES,
        },
    )
    .map_err(|error| format!("reducer incomplete: {error:?}"))?;
    let elapsed = start.elapsed().as_nanos();
    let peak = memory("VmHWM:")?;
    if !facts_match(&reduced, count, repeated) {
        return Err("component facts did not match".into());
    }
    if elapsed == 0 {
        return Err("component duration was zero".into());
    }
    println!(
        "{}",
        json!({"workload":label,"cpu":cpu,"changes":count,"touched":reduced.touched().count(),
        "differences":reduced.differences().count(),"unchanged_touched":reduced.unchanged_touched().count(),
        "elapsed_ns":elapsed,"input_rss_bytes":before,"peak_rss_bytes":peak,
        "incremental_peak_bytes":peak.saturating_sub(before),"facts_verified":true})
    );
    Ok(())
}

fn main() -> std::process::ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let result = match args.as_slice() {
        [label] => replay(label),
        _ => Err("expected one component workload".into()),
    };
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("reducer_component: {error}");
            std::process::ExitCode::from(4)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_shapes_match_the_independent_key_and_image_counts() {
        for (count, repeated) in [(4, false), (4, true), (3, true)] {
            let input = frames(count, repeated);
            let tables = [table()];
            let result = reduce(
                &input,
                &tables,
                &|_| None,
                ReduceLimits {
                    max_state_bytes: MAX_STATE_BYTES,
                },
            );
            assert!(result.is_ok_and(|facts| facts_match(&facts, count, repeated)));
        }
    }
}
