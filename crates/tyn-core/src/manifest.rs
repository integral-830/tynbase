//! Seed manifest `tyn-seed/1`. Written once after a clean stop, never edited.
//!
//! The file is UTF-8 JSON with sorted keys, no spaces and no final newline. Absent values are
//! `null`. `manifest_digest` is the SHA-256, in lower-case hex, of the same JSON without that key.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const FORMAT: &str = "tyn-seed/1";
/// The evidence slot of every log seed.
pub const SLOT: &str = "tyn_ev";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: String,
    pub seed_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub version: u64,
    pub source: Option<Source>,
    pub dataset: String,
    pub snapshot: String,
    pub pg_version: String,
    pub pg_build_digest: String,
    pub extensions: Vec<Extension>,
    pub head_parent: Option<HeadParent>,
    pub role_profiles: Vec<RoleProfile>,
    pub capture: Capture,
    pub system_identifier: u64,
    pub slot_name: Option<String>,
    /// C0, in PostgreSQL position text such as `0/1A2B3C8`.
    pub start_position: Option<String>,
    pub publication_digest: Option<String>,
    pub catalog_digest: String,
    pub role_digest: String,
    pub config_digest: String,
    pub tables: Vec<Table>,
    pub sanitization: Option<Sanitization>,
    pub bytes: u64,
    /// Microseconds since the Unix epoch, UTC.
    pub created_at: u64,
    /// Set by [`Manifest::write`], which ignores the value held here.
    pub manifest_digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    pub backup_name: String,
    /// Microseconds since the Unix epoch, UTC.
    pub restored_at: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Extension {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadParent {
    pub attempt_id: String,
    pub report_digest: String,
    pub seed_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoleProfile {
    Standard,
    Strict,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Capture {
    Log,
    Off,
    /// The row version of every trigger, its function and the ledger.
    Trigger {
        rows: Vec<CatalogRow>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRow {
    pub object: String,
    pub xmin: u32,
    pub position: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Table {
    pub schema: String,
    pub name: String,
    pub object_id: u32,
    pub key_columns: Vec<String>,
    pub identity: Identity,
    pub eligible: bool,
    pub reason: Option<String>,
    pub partition_root: Option<String>,
    pub widest_row_bytes: u64,
    pub converted_from_unlogged: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Identity {
    Full,
    Key,
    FullNoKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sanitization {
    pub script_digest: String,
    pub scan_result: String,
    pub approver: String,
}

/// The seed is refused. The stable error name is `seed_mismatch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SeedMismatch(pub &'static str);

impl std::fmt::Display for SeedMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "seed_mismatch: {}", self.0)
    }
}

impl std::error::Error for SeedMismatch {}

impl Manifest {
    /// The bytes of the manifest file, with a fresh digest.
    pub fn write(&self) -> Result<Vec<u8>, SeedMismatch> {
        self.check()?;
        let unwritable = |_| SeedMismatch("cannot encode the manifest");
        let mut value = serde_json::to_value(self).map_err(unwritable)?;
        if let Some(fields) = value.as_object_mut() {
            fields.remove("manifest_digest");
        }
        let digest: String = Sha256::digest(serde_json::to_vec(&value).map_err(unwritable)?)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        value["manifest_digest"] = digest.into();
        serde_json::to_vec(&value).map_err(unwritable)
    }

    /// Accepts only the exact bytes that [`Manifest::write`] gives, so any changed byte is refused.
    pub fn read(bytes: &[u8]) -> Result<Self, SeedMismatch> {
        let manifest: Self =
            serde_json::from_slice(bytes).map_err(|_| SeedMismatch("not a tyn-seed/1 manifest"))?;
        if manifest.write()? != bytes {
            return Err(SeedMismatch("digest or bytes differ"));
        }
        Ok(manifest)
    }

    fn check(&self) -> Result<(), SeedMismatch> {
        let refuse = |bad: bool, why| if bad { Err(SeedMismatch(why)) } else { Ok(()) };
        refuse(self.format != FORMAT, "unknown format")?;
        refuse(self.dataset.is_empty(), "no dataset name")?;
        refuse(self.snapshot.is_empty(), "no snapshot name")?;
        refuse(self.role_profiles.is_empty(), "no role profile")?;
        match self.capture {
            Capture::Log => {
                refuse(self.slot_name.as_deref() != Some(SLOT), "wrong slot name")?;
                let start = self.start_position.as_deref();
                refuse(!start.is_some_and(nonzero_position), "no start position")?;
                refuse(self.publication_digest.is_none(), "no publication digest")
            }
            Capture::Off | Capture::Trigger { .. } => refuse(
                self.slot_name.is_some()
                    || self.start_position.is_some()
                    || self.publication_digest.is_some(),
                "a non-log seed has no slot or publication",
            ),
        }
    }
}

fn nonzero_position(text: &str) -> bool {
    let hex = |part| u32::from_str_radix(part, 16).ok();
    text.split_once('/')
        .and_then(|(high, low)| Some((hex(high)?, hex(low)?)))
        .is_some_and(|position| position != (0, 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log_seed() -> Manifest {
        Manifest {
            format: FORMAT.into(),
            seed_id: "01980000-0000-7000-8000-0000000000a1".into(),
            tenant_id: "01980000-0000-7000-8000-0000000000b1".into(),
            project_id: "01980000-0000-7000-8000-0000000000c1".into(),
            version: 1,
            source: None,
            dataset: "tank/seed/a1".into(),
            snapshot: "tank/seed/a1@seed".into(),
            pg_version: "18.7".into(),
            pg_build_digest: "1".repeat(64),
            extensions: vec![],
            head_parent: None,
            role_profiles: vec![RoleProfile::Standard],
            capture: Capture::Log,
            system_identifier: u64::MAX,
            slot_name: Some(SLOT.into()),
            start_position: Some("0/1A2B3C8".into()),
            publication_digest: Some("2".repeat(64)),
            catalog_digest: "3".repeat(64),
            role_digest: "4".repeat(64),
            config_digest: "5".repeat(64),
            tables: vec![Table {
                schema: "public".into(),
                name: "orders".into(),
                object_id: 16384,
                key_columns: vec!["id".into()],
                identity: Identity::Full,
                eligible: true,
                reason: None,
                partition_root: None,
                widest_row_bytes: 128,
                converted_from_unlogged: false,
            }],
            sanitization: None,
            bytes: 1 << 30,
            created_at: 1_791_786_600_000_000,
            manifest_digest: String::new(),
        }
    }

    fn trigger_seed() -> Manifest {
        Manifest {
            source: Some(Source {
                backup_name: "nightly \"é\"".into(),
                restored_at: 1,
            }),
            extensions: vec![Extension {
                name: "plpgsql".into(),
                version: "1.0".into(),
            }],
            head_parent: Some(HeadParent {
                attempt_id: "a".into(),
                report_digest: "6".repeat(64),
                seed_id: "s".into(),
            }),
            role_profiles: vec![RoleProfile::Standard, RoleProfile::Strict],
            capture: Capture::Trigger {
                rows: vec![CatalogRow {
                    object: "ledger".into(),
                    xmin: 731,
                    position: "(0,1)".into(),
                }],
            },
            slot_name: None,
            start_position: None,
            publication_digest: None,
            sanitization: Some(Sanitization {
                script_digest: "7".repeat(64),
                scan_result: "clean".into(),
                approver: "owner".into(),
            }),
            ..log_seed()
        }
    }

    #[test]
    fn round_trip() -> Result<(), SeedMismatch> {
        let off = Manifest {
            capture: Capture::Off,
            ..trigger_seed()
        };
        for seed in [log_seed(), trigger_seed(), off] {
            let bytes = seed.write()?;
            let read = Manifest::read(&bytes)?;
            assert_eq!(read.manifest_digest.len(), 64);
            assert_eq!(read.write()?, bytes);
            assert_eq!(
                Manifest {
                    manifest_digest: String::new(),
                    ..read
                },
                seed
            );
        }
        Ok(())
    }

    #[test]
    fn one_changed_byte_is_refused() -> Result<(), SeedMismatch> {
        for seed in [log_seed(), trigger_seed()] {
            let bytes = seed.write()?;
            for at in 0..bytes.len() {
                // The second mask flips letter case, which keeps a hex digit a hex digit.
                for mask in [0x01, 0x20] {
                    let mut changed = bytes.clone();
                    changed[at] ^= mask;
                    assert!(Manifest::read(&changed).is_err(), "byte {at} mask {mask}");
                }
                let mut shorter = bytes.clone();
                shorter.remove(at);
                assert!(Manifest::read(&shorter).is_err(), "byte {at} removed");
            }
            assert!(Manifest::read(&[bytes.as_slice(), b"\n"].concat()).is_err());
        }
        Ok(())
    }

    #[test]
    fn a_seed_that_breaks_the_format_is_refused() {
        let broken: [fn(&mut Manifest); 7] = [
            |m| m.format = "tyn-seed/2".into(),
            |m| m.snapshot.clear(),
            |m| m.slot_name = Some("other".into()),
            |m| m.start_position = Some("0/0".into()),
            |m| m.start_position = None,
            |m| m.publication_digest = None,
            |m| m.capture = Capture::Trigger { rows: vec![] },
        ];
        for breaks in broken {
            let mut seed = log_seed();
            breaks(&mut seed);
            assert!(seed.write().is_err(), "{seed:?}");
        }
    }
}
