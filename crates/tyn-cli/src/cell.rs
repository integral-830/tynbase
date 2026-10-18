//! `tynbase cell run` uses `tyn_cell::postmaster::LocalCell::default()`.
//!
//! The seed ID is a local name, such as `dev`. It starts with an ASCII letter
//! or digit and continues with ASCII letters, digits, hyphens or underscores.
//! Resolve it to `seeds/<id>.json` in the operator's working directory. The
//! file holds the manifest produced by `tynbase seed build --manifest`. Read it
//! with `tyn_cell::Manifest::read` before creating an attempt. The verified
//! manifest supplies the canonical seed UUID and the exact snapshot to clone.

pub const USAGE: &str = "usage: tynbase cell run --seed <id> --script <file>";

pub fn run(_args: &[&str]) -> Result<String, (u8, String)> {
    Err((4, "cell run is not implemented yet".into()))
}
