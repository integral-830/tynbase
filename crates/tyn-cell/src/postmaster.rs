//! Local PostgreSQL process lifecycle.

use crate::{Attempt, Branch, Cell, CellError, Manifest, Result, StartOptions, StartupTimings};

/// Construct the local backend with `LocalCell::default()`.
#[derive(Debug, Default)]
pub struct LocalCell {
    _private: (),
}

/// The owned process of one attempt. Only the local backend creates this handle.
#[derive(Debug)]
pub struct Postmaster {
    _private: (),
}

impl Cell for LocalCell {
    type Postmaster = Postmaster;

    fn clone(&mut self, _seed: &Manifest, _attempt: &Attempt) -> Result<Branch> {
        unavailable()
    }

    fn start(&mut self, _branch: &Branch, _options: &StartOptions) -> Result<Postmaster> {
        unavailable()
    }

    fn ready(&mut self, _postmaster: &mut Postmaster, _seed: &Manifest) -> Result<StartupTimings> {
        unavailable()
    }

    fn stop(&mut self, _postmaster: &mut Postmaster) -> Result<()> {
        unavailable()
    }

    fn destroy(&mut self, _attempt: &Attempt) -> Result<()> {
        unavailable()
    }
}

fn unavailable<T>() -> Result<T> {
    Err(CellError::Unfinished("local cell is unavailable".into()))
}
