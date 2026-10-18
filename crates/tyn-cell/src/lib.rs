//! Host agent.

use std::path::PathBuf;
use std::time::{Duration, Instant};

pub use tyn_core::manifest::Manifest;
use tyn_core::manifest::SeedMismatch;

pub mod postmaster;
pub mod seed;
pub mod zfs;

/// The attempt identity and exact clone name, recorded before issuing a clone.
#[derive(Clone, Debug)]
pub struct Attempt {
    pub id: String,
    pub dataset: String,
}

/// The writable clone and its PostgreSQL data directory.
#[derive(Debug)]
pub struct Branch {
    pub attempt: Attempt,
    pub data_dir: PathBuf,
}

/// The private local endpoint and launch settings of one attempt.
#[derive(Clone, Debug)]
pub struct StartOptions {
    pub pg_bin: PathBuf,
    pub database: String,
    pub socket_dir: PathBuf,
    pub port: u16,
    pub config_file: PathBuf,
    pub deadline: Instant,
}

/// Disjoint startup phases. The caller times cloning separately.
#[derive(Debug)]
pub struct StartupTimings {
    pub launch_to_first_log: Duration,
    pub first_log_to_ready: Duration,
    pub ready_to_noticed: Duration,
    pub first_session: Duration,
    pub control_write: Duration,
}

#[derive(Debug)]
pub enum CellError {
    SeedMismatch(SeedMismatch),
    /// `server_restarted` ends the attempt after a crash without a second start.
    ServerRestarted,
    Unfinished(String),
}

pub type Result<T> = std::result::Result<T, CellError>;

/// The lifecycle of one local PostgreSQL branch.
pub trait Cell {
    type Postmaster;

    /// Clone the verified seed snapshot into the exact recorded attempt dataset.
    fn clone(&mut self, seed: &Manifest, attempt: &Attempt) -> Result<Branch>;

    /// Launch the branch once, keeping its configuration outside the data directory.
    /// If a postmaster was spawned before an error, stop and reap it and remove its socket
    /// before returning the error. The caller retains the recorded attempt for clone cleanup.
    fn start(&mut self, branch: &Branch, options: &StartOptions) -> Result<Self::Postmaster>;

    /// Wait through the startup deadline, verify the seed and agent role, and read
    /// the committed control write in a fresh agent session before declaring readiness.
    fn ready(
        &mut self,
        postmaster: &mut Self::Postmaster,
        seed: &Manifest,
    ) -> Result<StartupTimings>;

    /// Shut down immediately and confirm that the owned postmaster and socket are gone.
    fn stop(&mut self, postmaster: &mut Self::Postmaster) -> Result<()>;

    /// Remove the exact recorded clone or confirm it is already absent.
    /// Before destroying a present dataset, require both its exact name and its local
    /// attempt ID to match the record. Refuse a live branch.
    fn destroy(&mut self, attempt: &Attempt) -> Result<()>;
}
