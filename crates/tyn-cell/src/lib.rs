//! Host agent.

use std::path::PathBuf;
use std::time::{Duration, Instant};

pub use tyn_core::manifest::Manifest;
use tyn_core::manifest::SeedMismatch;

#[path = "evidence.rs"]
mod evidence_reader;
pub mod postmaster;
pub mod seed;
pub mod zfs;

/// Capture from the inherited logical slot of one live trial branch.
pub mod evidence {
    use std::time::Instant;

    use tyn_core::pgoutput::{DecodeLimits, Frame, FrameError, Lsn};

    pub use crate::evidence_reader::{LocalEvidence, Opened, Sealed};
    use crate::{Branch, CellError, Manifest, StartOptions};

    /// An ordered capture with committed boundary markers. It contains no grading verdict.
    pub struct Evidence {
        /// The inherited slot position verified at OPEN.
        pub c0: Lsn,
        /// The end position decoded from the commit that contains SEAL.
        pub seal_end: Lsn,
        pub frames: Vec<Frame>,
    }

    #[derive(Debug)]
    pub enum EvidenceError {
        Cell(CellError),
        Frame(FrameError),
        /// A warning from the decoder withholds the entire capture.
        DecoderWarning,
        /// The inherited slot or the committed boundaries could not be verified.
        Incomplete,
    }

    /// OPEN comes before the script, SEAL after it. The state handles belong to the controller
    /// and retain the attempt ID, private 32-byte nonce, boot ID, pool load GUID and server start
    /// time. OPEN and SEAL must be in the first and last decoded transactions, respectively,
    /// and both transactions must commit. Only transactional messages with prefix `tyn`
    /// can supply these markers.
    pub trait EvidenceCapture {
        type Opened;
        type Sealed;

        /// Verify the branch at C0 and commit OPEN before the caller submits application SQL.
        /// Connect to the private endpoint from `options` and check the live branch identity.
        fn open(
            &mut self,
            branch: &Branch,
            seed: &Manifest,
            options: &StartOptions,
            deadline: Instant,
        ) -> Result<Self::Opened, EvidenceError>;

        /// Commit SEAL after the caller has finished its SQL and record the bounded end position.
        fn seal(
            &mut self,
            opened: Self::Opened,
            deadline: Instant,
        ) -> Result<Self::Sealed, EvidenceError>;

        /// Peek at `tyn_ev` from a fresh controller connection using binary COPY, protocol 1,
        /// `tyn_all`, and messages enabled. Request text tuple values with `DateStyle=ISO`,
        /// `IntervalStyle=postgres`, `extra_float_digits=1`, `bytea_output=hex` and `TimeZone=UTC`.
        /// Leave the slot at its original position.
        /// Treat a warning, malformed or truncated COPY, or unmatched markers as incomplete.
        /// Successful reads may be repeated for the same sealed window in the same server epoch.
        fn read(
            &mut self,
            sealed: &Self::Sealed,
            limits: DecodeLimits,
            deadline: Instant,
        ) -> Result<Evidence, EvidenceError>;
    }
}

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
