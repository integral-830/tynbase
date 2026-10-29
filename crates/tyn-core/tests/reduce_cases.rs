//! Cases taken from the S005 card, and generated histories checked against a full table model.

#![allow(clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};

use tyn_core::manifest::{Identity, Table};
use tyn_core::pgoutput::{Column, Frame, Lsn, OldTuple, ReplicaIdentity, Value};
use tyn_core::reduce::{MAX_STATE_BYTES, ReduceError, ReduceLimits, RowKey, reduce};

const OID: u32 = 16384;
const LIMITS: ReduceLimits = ReduceLimits {
    max_state_bytes: MAX_STATE_BYTES,
};

/// id (key), a nullable status, and a list column holding the token of every write.
type Model = BTreeMap<u32, Vec<Option<String>>>;

fn table() -> Table {
    Table {
        schema: "public".into(),
        name: "orders".into(),
        object_id: OID,
        key_columns: vec!["id".into()],
        identity: Identity::Key,
        eligible: true,
        reason: None,
        partition_root: None,
        widest_row_bytes: 64,
        converted_from_unlogged: false,
    }
}

fn relation() -> Frame {
    Frame::Relation {
        oid: OID,
        schema: "public".into(),
        name: "orders".into(),
        identity: ReplicaIdentity::Default,
        columns: ["id", "status", "tokens"]
            .into_iter()
            .map(|name| Column {
                name: name.into(),
                type_oid: 25,
                type_modifier: -1,
                key: name == "id",
            })
            .collect(),
    }
}

fn values(row: &[Option<String>]) -> Vec<Value> {
    row.iter()
        .map(|value| value.clone().map_or(Value::Null, Value::Text))
        .collect()
}

fn row(id: u32, status: Option<&str>, tokens: &str) -> Vec<Option<String>> {
    vec![
        Some(id.to_string()),
        status.map(str::to_owned),
        Some(tokens.to_owned()),
    ]
}

fn key_only(id: u32) -> OldTuple {
    OldTuple::Key(vec![Value::Text(id.to_string()), Value::Null, Value::Null])
}

fn transaction(number: u64, changes: Vec<Frame>) -> Vec<Frame> {
    let commit_lsn = Lsn(number * 10);
    let mut frames = vec![Frame::Begin {
        xid: 1,
        final_lsn: commit_lsn,
        commit_time: 0,
    }];
    frames.extend(changes);
    frames.push(Frame::Commit {
        commit_lsn,
        end_lsn: Lsn(number * 10 + 1),
        commit_time: 0,
    });
    frames
}

/// The seed in the form the reducer takes it: rows found by their encoded key.
fn lookup(seed: &Model) -> Vec<(u32, Vec<Value>)> {
    seed.iter().map(|(id, row)| (*id, values(row))).collect()
}

fn id_of(key: &RowKey) -> u32 {
    // Type OID, then length, then the text.
    std::str::from_utf8(&key.encoded[8..])
        .unwrap()
        .parse()
        .unwrap()
}

fn owned(image: Option<&Vec<&Value>>) -> Option<Vec<Option<String>>> {
    image.map(|row| {
        row.iter()
            .map(|value| match value {
                Value::Null => None,
                Value::Text(text) => Some(text.clone()),
                Value::UnchangedLarge => panic!("unresolved value in an image"),
            })
            .collect()
    })
}

type Facts = (
    BTreeMap<u32, (Option<Vec<Option<String>>>, Option<Vec<Option<String>>>)>,
    BTreeSet<u32>,
);

fn facts(frames: &[Frame], seed: &Model) -> Result<Facts, ReduceError> {
    let rows = lookup(seed);
    let find = |key: &RowKey| {
        rows.binary_search_by_key(&id_of(key), |(id, _)| *id)
            .ok()
            .map(|at| rows[at].1.as_slice())
    };
    let tables = [table()];
    let reduction = reduce(frames, &tables, &find, LIMITS)?;
    let differences = reduction
        .differences()
        .map(|state| {
            let images = (owned(state.first.as_ref()), owned(state.last.as_ref()));
            (id_of(&state.key), images)
        })
        .collect();
    let touched: BTreeSet<u32> = reduction.touched().map(id_of).collect();
    assert_eq!(
        reduction.unchanged_touched().count(),
        touched.len() - reduction.differences().count()
    );
    Ok((differences, touched))
}

fn update(old: Option<OldTuple>, new: Vec<Value>) -> Frame {
    Frame::Update {
        relation: OID,
        old,
        new,
    }
}

#[test]
fn a_reverted_write_stays_touched() {
    let seed: Model = [(7, row(7, Some("0"), "")), (8, row(8, Some("0"), ""))].into();
    let step = |id, status| update(None, values(&row(id, Some(status), "")));
    let mut frames = vec![];
    frames.extend(transaction(
        1,
        vec![relation(), step(7, "1"), step(8, "1"), step(8, "0")],
    ));
    let (differences, touched) = facts(&frames, &seed).unwrap();
    let expected = (Some(row(7, Some("0"), "")), Some(row(7, Some("1"), "")));
    assert_eq!(differences, [(7, expected)].into());
    assert_eq!(touched, [7, 8].into());
}

#[test]
fn a_large_value_follows_a_moved_key() {
    let seed: Model = [(1, row(1, Some("new"), "large"))].into();
    let mut moved = values(&row(2, Some("new"), ""));
    moved[2] = Value::UnchangedLarge;
    let frames = transaction(1, vec![relation(), update(Some(key_only(1)), moved)]);
    let (differences, _) = facts(&frames, &seed).unwrap();
    assert_eq!(differences[&1], (Some(row(1, Some("new"), "large")), None));
    assert_eq!(differences[&2], (None, Some(row(2, Some("new"), "large"))));
}

#[test]
fn bad_streams_return_no_facts() {
    let seed: Model = [(1, row(1, None, ""))].into();
    let write = || update(None, values(&row(1, Some("x"), "")));
    let delete = || Frame::Delete {
        relation: OID,
        old: key_only(1),
    };

    let mut cut = transaction(1, vec![relation(), write()]);
    cut.pop();
    assert_eq!(facts(&cut, &seed), Err(ReduceError::IncompleteTransaction));

    let mut shuffled = transaction(2, vec![relation(), write()]);
    shuffled.extend(transaction(1, vec![write()]));
    assert!(matches!(
        facts(&shuffled, &seed),
        Err(ReduceError::CommitOrder { .. })
    ));

    let dead = transaction(1, vec![relation(), delete(), write()]);
    assert!(matches!(
        facts(&dead, &seed),
        Err(ReduceError::ImageConflict { .. })
    ));

    let unknown = transaction(1, vec![relation(), write()]);
    assert!(matches!(
        facts(&unknown, &Model::new()),
        Err(ReduceError::UnresolvedImage { .. })
    ));

    let truncate = Frame::Truncate {
        relations: vec![OID],
        cascade: false,
        restart_identity: false,
    };
    let truncated = transaction(1, vec![relation(), truncate]);
    assert_eq!(
        facts(&truncated, &seed),
        Err(ReduceError::TruncateUnresolved)
    );

    let frames = transaction(1, vec![relation(), write()]);
    let none = |_: &RowKey| None;
    let tables = [table()];
    let small = ReduceLimits { max_state_bytes: 1 };
    assert!(matches!(
        reduce(&frames, &tables, &none, small),
        Err(ReduceError::LimitExceeded)
    ));
}

struct Random(u64);

impl Random {
    fn below(&mut self, bound: u32) -> u32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        u32::try_from(self.0 % u64::from(bound)).unwrap()
    }
}

/// One generated write applied to the model, returned as the record pgoutput would send.
fn write(random: &mut Random, model: &mut Model, token: u32, full: bool) -> (Frame, Vec<u32>) {
    let id = random.below(6);
    let status = [None, Some("a"), Some("b")][random.below(3) as usize].map(str::to_owned);
    let Some(before) = model.get(&id).cloned() else {
        let new = vec![Some(id.to_string()), status, Some(format!("t{token}"))];
        model.insert(id, new.clone());
        let frame = Frame::Insert {
            relation: OID,
            new: values(&new),
        };
        return (frame, vec![id]);
    };
    let old = |moved: bool| {
        if full {
            Some(OldTuple::Row(values(&before)))
        } else {
            moved.then(|| key_only(id))
        }
    };
    let choice = random.below(4);
    if choice == 0 {
        model.remove(&id);
        let old = if full {
            OldTuple::Row(values(&before))
        } else {
            key_only(id)
        };
        let frame = Frame::Delete { relation: OID, old };
        return (frame, vec![id]);
    }
    let target = random.below(6);
    let target = if choice == 1 && !model.contains_key(&target) {
        target
    } else {
        id
    };
    let mut new = before.clone();
    new[0] = Some(target.to_string());
    new[1] = status;
    // The list keeps every token, unless this write leaves the large value alone.
    let large = random.below(3) == 0;
    if !large {
        new[2] = Some(format!(
            "{} t{token}",
            new[2].as_deref().unwrap_or_default()
        ));
    }
    let mut sent = values(&new);
    if large {
        sent[2] = Value::UnchangedLarge;
    }
    model.remove(&id);
    model.insert(target, new);
    (update(old(target != id), sent), vec![id, target])
}

#[test]
fn generated_histories_match_a_full_table_model() {
    let mut random = Random(0x5eed);
    for history in 0..100_000 {
        let seed: Model = (0..6)
            .filter(|_| random.below(2) == 0)
            .map(|id| (id, row(id, Some("a"), "seed")))
            .collect();
        let mut model = seed.clone();
        let mut written = BTreeSet::new();
        let mut frames = Vec::new();
        let mut token = 0;
        for number in 1..=u64::from(1 + random.below(3)) {
            let mut changes = if number == 1 {
                vec![relation()]
            } else {
                vec![]
            };
            for _ in 0..1 + random.below(4) {
                token += 1;
                let (frame, ids) = write(&mut random, &mut model, token, history % 2 == 0);
                changes.push(frame);
                written.extend(ids);
            }
            frames.extend(transaction(number, changes));
        }
        let expected = written
            .iter()
            .filter(|id| seed.get(id) != model.get(id))
            .map(|id| (*id, (seed.get(id).cloned(), model.get(id).cloned())))
            .collect();
        assert_eq!(
            facts(&frames, &seed),
            Ok((expected, written)),
            "history {history}"
        );
    }
}
