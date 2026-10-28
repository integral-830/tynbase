//! Pure logic shared by the other crates. No input or output.

pub mod manifest;
#[path = "pgoutput.rs"]
mod pgoutput_decode;

/// The ordered frames produced by PostgreSQL `pgoutput` protocol version 1.
pub mod pgoutput {
    pub use crate::pgoutput_decode::decode_copy;
    pub const FORMAT: &str = "tyn-frames/1";

    /// A PostgreSQL WAL position, ordered by its unsigned byte offset.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Lsn(pub u64);

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum ReplicaIdentity {
        Default,
        Nothing,
        Full,
        Index,
    }

    #[derive(PartialEq, Eq)]
    pub struct Column {
        pub name: String,
        pub type_oid: u32,
        pub type_modifier: i32,
        pub key: bool,
    }

    /// Values in publication column order. Resolve omitted TOAST values before using a row image.
    #[derive(PartialEq, Eq)]
    pub enum Value {
        Null,
        UnchangedLarge,
        Text(String),
    }

    #[derive(PartialEq, Eq)]
    pub enum OldTuple {
        Key(Vec<Value>),
        Row(Vec<Value>),
    }

    /// A decoded record in source order. Row images and logical message contents are sensitive.
    #[derive(PartialEq, Eq)]
    pub enum Frame {
        Begin {
            xid: u32,
            final_lsn: Lsn,
            /// Microseconds since the PostgreSQL epoch, 2000-01-01 UTC.
            commit_time: i64,
        },
        Relation {
            oid: u32,
            schema: String,
            name: String,
            identity: ReplicaIdentity,
            columns: Vec<Column>,
        },
        Insert {
            relation: u32,
            new: Vec<Value>,
        },
        Update {
            relation: u32,
            /// An absent old tuple means the key did not change.
            old: Option<OldTuple>,
            new: Vec<Value>,
        },
        Delete {
            relation: u32,
            old: OldTuple,
        },
        Truncate {
            relations: Vec<u32>,
            cascade: bool,
            restart_identity: bool,
        },
        Message {
            transactional: bool,
            lsn: Lsn,
            prefix: String,
            content: Vec<u8>,
        },
        Commit {
            commit_lsn: Lsn,
            end_lsn: Lsn,
            /// Microseconds since the PostgreSQL epoch, 2000-01-01 UTC.
            commit_time: i64,
        },
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct DecodeLimits {
        /// The caller also caps collected COPY output at this size before invoking the parser.
        pub max_copy_bytes: usize,
        pub max_frames: usize,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum FrameError {
        Incomplete { offset: usize },
        Malformed { offset: usize },
        UnknownRecord { offset: usize, tag: u8 },
        LimitExceeded,
    }

    /// Signature of `decode_copy`. Its input is a complete PostgreSQL binary COPY stream
    /// selecting one `bytea` column, `data`, with one protocol message per row. Require its
    /// trailer and exact lengths. Check lengths and counts against the remaining bytes before
    /// allocating. Reject an unsupported message, tuple value or option and any
    /// unfinished transaction. Return the frames in order only after the whole input passes.
    /// Offsets in errors refer to the original COPY bytes. The caller checks OPEN and SEAL.
    pub type DecodeCopy = fn(copy: &[u8], limits: DecodeLimits) -> Result<Vec<Frame>, FrameError>;
}
