//! Seed manifest signatures. A manifest is used only after a signature by a trusted key over its
//! exact bytes has been checked. There is no default key path and no unsigned mode.

use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};
use tyn_cell::Manifest;
use tyn_core::manifest::SeedMismatch;

pub const SIGNING_KEY: &str = "TYN_SEED_SIGNING_KEY";
pub const TRUSTED_KEYS: &str = "TYN_SEED_TRUSTED_KEYS";
pub const VERIFY_USAGE: &str = "usage: tynbase seed verify --manifest <file>";
const FORMAT: &str = "tyn-seed-signature/1";

fn refuse(why: &'static str) -> String {
    SeedMismatch(why).to_string()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Lower-case hex of exactly `N` bytes.
fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.as_bytes();
    if digits.len() != 2 * N
        || !digits
            .iter()
            .all(|d| matches!(d, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    let mut bytes = [0; N];
    for (byte, pair) in bytes.iter_mut().zip(digits.chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(bytes)
}

pub fn signature_path(manifest: &Path) -> PathBuf {
    let mut path = OsString::from(manifest);
    path.push(".sig");
    path.into()
}

/// Whether `path` lies under the folder where `dataset` is mounted. A dataset that does not exist
/// here holds nothing.
fn under_dataset(path: &Path, dataset: &str) -> bool {
    let Ok(done) = Command::new("zfs")
        .args(["list", "-H", "-o", "mountpoint", "--", dataset])
        .output()
    else {
        return false;
    };
    let mount = String::from_utf8_lossy(&done.stdout);
    let mount = Path::new(mount.trim_end_matches('\n'));
    done.status.success() && mount.is_absolute() && path.starts_with(mount)
}

pub fn signing_key(path: Option<OsString>, dataset: Option<&str>) -> Result<SigningKey, String> {
    let path = path
        .filter(|path| !path.is_empty())
        .ok_or_else(|| refuse("no signing key"))?;
    let unreadable = |_| refuse("signing key cannot be read");
    let path = fs::canonicalize(path).map_err(unreadable)?;
    let about = fs::metadata(&path).map_err(unreadable)?;
    if about.permissions().mode() & 0o077 != 0 {
        return Err(refuse("signing key is open to other users"));
    }
    if path.ancestors().any(|folder| folder.join(".git").exists())
        || dataset.is_some_and(|dataset| under_dataset(&path, dataset))
    {
        return Err(refuse("signing key is in a repository or the seed dataset"));
    }
    let text = fs::read_to_string(&path).map_err(unreadable)?;
    let secret = unhex::<32>(text.strip_suffix('\n').unwrap_or(&text))
        .ok_or_else(|| refuse("signing key is not 64 hex characters"))?;
    Ok(SigningKey::from_bytes(&secret))
}

/// The public key line that goes in the trusted file.
pub fn public_key(key: &SigningKey) -> String {
    hex(key.verifying_key().as_bytes())
}

/// The contents of the signature file for these manifest bytes.
pub fn sign(key: &SigningKey, manifest: &[u8]) -> String {
    let id = hex(&Sha256::digest(key.verifying_key().as_bytes()));
    let signature = hex(&key.sign(manifest).to_bytes());
    format!(r#"{{"format":"{FORMAT}","key":"{id}","signature":"{signature}"}}"#)
}

fn trusted_keys(path: &Path) -> Option<Vec<VerifyingKey>> {
    fs::read_to_string(path)
        .ok()?
        .lines()
        .filter(|line| !line.trim().is_empty() && !line.starts_with('#'))
        .map(|line| VerifyingKey::from_bytes(&unhex::<32>(line)?).ok())
        .collect()
}

fn signature(bytes: &[u8]) -> Option<(String, Signature)> {
    let value: serde_json::Value = serde_json::from_slice(bytes).ok()?;
    let field = |name| value.get(name)?.as_str();
    if value.as_object()?.len() != 3 || field("format")? != FORMAT {
        return None;
    }
    let id = field("key")?;
    unhex::<32>(id)?;
    Some((
        id.into(),
        Signature::from_bytes(&unhex::<64>(field("signature")?)?),
    ))
}

/// Reads the manifest once, checks its signature over those bytes and parses the same bytes.
pub fn read_manifest(path: &Path, trusted: Option<OsString>) -> Result<Manifest, String> {
    let trusted = trusted
        .filter(|path| !path.is_empty())
        .ok_or_else(|| refuse("no trusted keys"))?;
    let unreadable = || refuse("trusted keys cannot be read");
    let trusted = fs::canonicalize(trusted).map_err(|_| unreadable())?;
    let keys = trusted_keys(&trusted).ok_or_else(unreadable)?;
    let detached = fs::read(signature_path(path)).map_err(|_| refuse("no signature"))?;
    let (id, signature) = signature(&detached).ok_or_else(|| refuse("not a signature file"))?;
    let key = keys
        .iter()
        .find(|key| hex(&Sha256::digest(key.as_bytes())) == id)
        .ok_or_else(|| refuse("unknown signing key"))?;
    let bytes = fs::read(path).map_err(|e| format!("{}: {e}", path.display()))?;
    if key.verify_strict(&bytes, &signature).is_err() {
        // The digest only chooses the refusal text. No field of this manifest is used.
        return Err(refuse(if Manifest::read(&bytes).is_err() {
            "manifest bytes changed"
        } else {
            "signature does not match the manifest"
        }));
    }
    let manifest = Manifest::read(&bytes).map_err(|e| e.to_string())?;
    if under_dataset(&trusted, &manifest.dataset) {
        return Err(refuse("trusted keys are inside the seed dataset"));
    }
    Ok(manifest)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANIFEST: &str = r#"{"format":"tyn-seed/1"}"#;

    #[test]
    fn a_manifest_is_read_only_with_a_trusted_signature() -> Result<(), Box<dyn std::error::Error>>
    {
        let folder = std::env::temp_dir().join(format!("tyn-sign-{}", std::process::id()));
        let _ = fs::remove_dir_all(&folder);
        fs::create_dir(&folder)?;
        let file = |name: &str| folder.join(name);
        let text = |key: Result<SigningKey, String>| key.map(|_| ()).err().unwrap_or_default();
        fs::write(file("key"), format!("{}\n", "07".repeat(32)))?;
        fs::set_permissions(file("key"), fs::Permissions::from_mode(0o644))?;
        let load = || signing_key(Some(file("key").into()), None);
        assert_eq!(text(signing_key(None, None)), refuse("no signing key"));
        assert_eq!(text(load()), refuse("signing key is open to other users"));
        fs::set_permissions(file("key"), fs::Permissions::from_mode(0o600))?;
        let key = load()?;
        fs::create_dir(file(".git"))?;
        assert_eq!(
            text(load()),
            refuse("signing key is in a repository or the seed dataset")
        );

        fs::write(file("seed.json"), MANIFEST)?;
        fs::write(file("trusted"), format!("# now\n\n{}\n", public_key(&key)))?;
        let read = || {
            read_manifest(&file("seed.json"), Some(file("trusted").into()))
                .err()
                .unwrap_or_default()
        };
        assert_eq!(
            read_manifest(&file("seed.json"), None).err(),
            Some(refuse("no trusted keys"))
        );
        assert_eq!(read(), refuse("no signature"));
        fs::write(file("seed.json.sig"), "{}")?;
        assert_eq!(read(), refuse("not a signature file"));
        fs::write(file("seed.json.sig"), sign(&key, MANIFEST.as_bytes()))?;
        // A good signature reaches the manifest's own checks.
        assert_eq!(read(), refuse("not a tyn-seed/1 manifest"));
        fs::write(file("seed.json"), "{}")?;
        assert_eq!(read(), refuse("manifest bytes changed"));
        let other = SigningKey::from_bytes(&[9; 32]);
        fs::write(file("seed.json.sig"), sign(&other, b"{}"))?;
        assert_eq!(read(), refuse("unknown signing key"));
        fs::write(file("trusted"), "not a key\n")?;
        assert_eq!(read(), refuse("trusted keys cannot be read"));
        fs::remove_dir_all(folder)?;
        Ok(())
    }
}
