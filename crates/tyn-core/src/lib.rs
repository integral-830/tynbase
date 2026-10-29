//! Pure logic shared by the other crates. No input or output.

pub mod manifest;
#[path = "pgoutput.rs"]
mod pgoutput_decode;
#[path = "reduce.rs"]
mod reduce_impl;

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

/// Pure reduction of an ordered, committed evidence window to strict key facts.
pub mod reduce {
    pub use crate::reduce_impl::reduce_frames as reduce;
    use crate::{
        manifest::Table,
        pgoutput::{Column, Frame, Value},
    };

    /// The reducer's accounted state limit. The actual process peak is measured separately.
    pub const MAX_STATE_BYTES: usize = 512 * 1024 * 1024;

    /// A key under the manifest's primary-key column order, not pgoutput's replica identity flags.
    /// Each component is its type OID (u32 big endian), UTF-8 byte length (u32 big endian),
    /// and canonical text bytes, in that order. Primary-key values must be present and non-NULL.
    /// The relation ID makes equal encodings in distinct tables distinct keys.
    #[derive(Clone, PartialEq, Eq, Hash)]
    pub struct RowKey {
        pub relation: u32,
        pub encoded: Vec<u8>,
    }

    /// Relation metadata shared by all of its rows. Column types apply to both images.
    #[derive(PartialEq, Eq)]
    pub struct Relation<'a> {
        pub oid: u32,
        pub schema: &'a str,
        pub name: &'a str,
        pub columns: &'a [Column],
    }

    /// A present row in publication column order, borrowing its fully resolved values.
    /// NULL is a value inside the row, while None in an image is an absent row.
    /// UnchangedLarge is never present in a successful image.
    pub type Row<'a> = Vec<&'a Value>;

    #[derive(PartialEq, Eq)]
    pub struct KeyState<'a> {
        pub key: RowKey,
        pub first: Option<Row<'a>>,
        pub last: Option<Row<'a>>,
    }

    /// Stores each touched key and its images once. The views below do not copy rows or keys.
    pub struct Reduction<'a> {
        pub relations: Vec<Relation<'a>>,
        /// Sorted by schema, table name, then encoded key bytes.
        pub keys: Vec<KeyState<'a>>,
    }

    impl<'a> Reduction<'a> {
        pub fn differences(&self) -> impl Iterator<Item = &KeyState<'a>> {
            self.keys.iter().filter(|state| state.first != state.last)
        }

        pub fn touched(&self) -> impl Iterator<Item = &RowKey> {
            self.keys.iter().map(|state| &state.key)
        }

        pub fn unchanged_touched(&self) -> impl Iterator<Item = &RowKey> {
            self.keys
                .iter()
                .filter(|state| state.first == state.last)
                .map(|state| &state.key)
        }
    }

    /// The caller supplies already available seed rows, in publication column order.
    /// None means the key was not found. A needed seed image must contain every value.
    /// The reducer calls this only for a key that has not yet been touched.
    /// The lookup is pure; obtaining seed rows from PostgreSQL is outside this step.
    pub type SeedLookup<'a> = dyn Fn(&RowKey) -> Option<&'a [Value]> + 'a;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct ReduceLimits {
        /// Bound accountably allocated key, image and table state, including output construction.
        /// Values are borrowed from frames and seed rows instead of copied.
        pub max_state_bytes: usize,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum ReduceError {
        InvalidTransaction { frame: usize },
        IncompleteTransaction,
        CommitOrder { frame: usize },
        UnknownRelation { relation: u32 },
        SchemaChanged { relation: u32 },
        NoKeyTable { relation: u32 },
        MalformedTuple { relation: u32 },
        UnresolvedImage { relation: u32 },
        ImageConflict { relation: u32 },
        TruncateUnresolved,
        LimitExceeded,
    }

    /// Caller verifies OPEN/SEAL and the seed's catalog before calling. The reducer checks
    /// transaction boundaries, strictly ordered commits, relation/tuple shape and manifest keys.
    /// Resolve missing old images or unchanged large fields before splitting key moves.
    /// A missing prior image of an already touched key cannot be replaced with a seed lookup.
    /// Return all three facts together or an error with no partial result.
    pub type ReduceFrames = for<'a> fn(
        frames: &'a [Frame],
        tables: &[Table],
        seed: &SeedLookup<'a>,
        limits: ReduceLimits,
    ) -> Result<Reduction<'a>, ReduceError>;
}
