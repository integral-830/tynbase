//! Writable branch datasets. S003 uses the `zfs` command for clone and destroy.
//!
//! The clone stores `tynbase:attempt_id` as a local dataset property. Destruction
//! checks that property against the recorded attempt ID and matches the dataset name.
