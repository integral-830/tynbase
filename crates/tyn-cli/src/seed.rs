//! `tynbase seed build`, `verify` and `public-key`. Exit 2 is a wrong call, exit 4 a build that did not finish
//! (docs/testing.md).

use std::io::Write;
use std::path::Path;

use tyn_cell::seed::{Build, Mode, Zfs};

use crate::sign;

pub const USAGE: &str = "usage: tynbase seed build --pg-bin <folder> --dataset <pool/name> \
--database <name> --tenant <uuid> --project <uuid> --manifest <file> \
[--capture off|log|key|append|summary] [--sudo] -- <load command>...";

pub fn build(args: &[&str]) -> Result<String, (u8, String)> {
    let (build, storage, mode) = parse(args).map_err(|why| (2, format!("{why}\n{USAGE}")))?;
    // Before anything is created: no key, no seed.
    let dataset = args
        .iter()
        .skip_while(|a| **a != "--dataset")
        .nth(1)
        .copied();
    let key =
        sign::signing_key(std::env::var_os(sign::SIGNING_KEY), dataset).map_err(|why| (4, why))?;
    let signature = sign::signature_path(&build.manifest);
    if signature.exists() {
        return Err((4, format!("{} already exists", signature.display())));
    }
    let manifest = build
        .run_with_capture(&storage, mode)
        .map_err(|why| (4, why))?;
    write_signature(&build.manifest, &signature, &key).map_err(|why| (4, why))?;
    Ok(format!(
        "seed {} snapshot {} start {}",
        manifest.seed_id,
        manifest.snapshot,
        manifest.start_position.unwrap_or_default()
    ))
}

/// Signs the manifest as it is on disk. An existing signature file is never replaced.
fn write_signature(
    manifest: &Path,
    signature: &Path,
    key: &ed25519_dalek::SigningKey,
) -> Result<(), String> {
    let bytes = std::fs::read(manifest).map_err(|e| format!("{}: {e}", manifest.display()))?;
    std::fs::File::create_new(signature)
        .and_then(|mut file| {
            file.write_all(sign::sign(key, &bytes).as_bytes())?;
            file.sync_all()
        })
        .map_err(|e| format!("{}: {e}", signature.display()))
}

pub fn verify(args: &[&str]) -> Result<String, (u8, String)> {
    let ["--manifest", manifest] = args else {
        return Err((2, sign::VERIFY_USAGE.into()));
    };
    let seed = sign::read_manifest(Path::new(manifest), std::env::var_os(sign::TRUSTED_KEYS))
        .map_err(|why| (4, why))?;
    Ok(format!("seed {} is signed by a trusted key", seed.seed_id))
}

pub fn public_key() -> Result<String, (u8, String)> {
    let key =
        sign::signing_key(std::env::var_os(sign::SIGNING_KEY), None).map_err(|why| (4, why))?;
    Ok(sign::public_key(&key))
}

fn parse(args: &[&str]) -> Result<(Build, Zfs, Mode), String> {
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
        "--capture",
    ];
    let mut values: [Option<&str>; 7] = [None; 7];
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
    Ok((
        build,
        Zfs::new(value(1)?, sudo)?,
        values[6].unwrap_or("log").parse()?,
    ))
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

    #[test]
    fn capture_modes_are_explicit_and_default_to_log() -> Result<(), String> {
        let base = [
            "--pg-bin",
            "/pg",
            "--dataset",
            "tyn/seeds/one",
            "--database",
            "orders",
            "--tenant",
            "a",
            "--project",
            "b",
            "--manifest",
            "seed.json",
        ];
        for mode in [Mode::Off, Mode::Log, Mode::Key, Mode::Append, Mode::Summary] {
            let args = [base.as_slice(), &["--capture", mode.name(), "--", "true"]].concat();
            assert_eq!(parse(&args)?.2, mode);
        }
        assert_eq!(
            parse(&[base.as_slice(), &["--", "true"]].concat())?.2,
            Mode::Log
        );
        Ok(())
    }
}
