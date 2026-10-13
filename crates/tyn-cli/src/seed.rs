//! `tynbase seed build`. Exit 2 is a wrong call, exit 4 a build that did not finish
//! (docs/testing.md).

use tyn_cell::seed::{Build, Storage, Zfs};

pub const USAGE: &str = "usage: tynbase seed build --pg-bin <folder> --dataset <pool/name> \
--database <name> --tenant <uuid> --project <uuid> --manifest <file> [--sudo] -- <load command>...";

pub fn build(args: &[&str]) -> Result<String, (u8, String)> {
    let (build, storage) = parse(args).map_err(|why| (2, format!("{why}\n{USAGE}")))?;
    let manifest = build.run(&storage).map_err(|why| (4, why))?;
    Ok(format!(
        "seed {} snapshot {} start {}",
        manifest.seed_id,
        storage.dataset(),
        manifest.start_position.unwrap_or_default()
    ))
}

fn parse(args: &[&str]) -> Result<(Build, Zfs), String> {
    let split = args
        .iter()
        .position(|a| *a == "--")
        .ok_or("no load command")?;
    let (mut options, load) = (args[..split].iter(), &args[split + 1..]);
    let names = [
        "--pg-bin",
        "--dataset",
        "--database",
        "--tenant",
        "--project",
        "--manifest",
    ];
    let mut values: [Option<&str>; 6] = [None; 6];
    let mut sudo = false;
    while let Some(name) = options.next() {
        if *name == "--sudo" {
            sudo = true;
            continue;
        }
        let at = names
            .iter()
            .position(|n| n == name)
            .ok_or(format!("unknown option {name}"))?;
        let value = options.next().ok_or(format!("{name} needs a value"))?;
        if values[at].replace(value).is_some() {
            return Err(format!("{name} given twice"));
        }
    }
    let value = |at: usize| values[at].ok_or(format!("{} is missing", names[at]));
    if load.is_empty() {
        return Err("no load command".into());
    }
    let build = Build {
        pg_bin: value(0)?.into(),
        database: value(2)?.into(),
        load: load.iter().map(|s| (*s).into()).collect(),
        tenant_id: value(3)?.into(),
        project_id: value(4)?.into(),
        manifest: value(5)?.into(),
        fault: None,
    };
    Ok((build, Zfs::new(value(1)?, sudo)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wrong_call_exits_with_2() {
        for args in [
            &[][..],
            &["--dataset", "t/x", "--"],
            &["--what", "--", "true"],
        ] {
            assert_eq!(build(args).unwrap_err().0, 2);
        }
    }
}
