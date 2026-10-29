//! Folds committed frames into one first and last image per touched key. No input or output.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::mem::size_of;

use crate::manifest::Table;
use crate::pgoutput::{Column, Frame, Lsn, OldTuple, Value};
use crate::reduce::{
    KeyState, MAX_STATE_BYTES, ReduceError, ReduceLimits, Reduction, Relation, Row, RowKey,
    SeedLookup,
};

type Images<'a> = (Option<Row<'a>>, Option<Row<'a>>);

/// Reduce a verified window. Any error withholds all three facts.
pub fn reduce_frames<'a>(
    frames: &'a [Frame],
    tables: &[Table],
    seed: &SeedLookup<'a>,
    limits: ReduceLimits,
) -> Result<Reduction<'a>, ReduceError> {
    let mut state = State {
        tables,
        seed,
        relations: HashMap::new(),
        keys: HashMap::new(),
        used: 0,
        max: limits.max_state_bytes.min(MAX_STATE_BYTES),
    };
    let mut open: Option<(Lsn, i64)> = None;
    let mut previous_end = Lsn(0);
    for (index, frame) in frames.iter().enumerate() {
        let invalid = ReduceError::InvalidTransaction { frame: index };
        match frame {
            Frame::Begin {
                final_lsn,
                commit_time,
                ..
            } => {
                if open.replace((*final_lsn, *commit_time)).is_some() {
                    return Err(invalid);
                }
            }
            Frame::Commit {
                commit_lsn,
                end_lsn,
                commit_time,
            } => {
                let begun = open.take().ok_or(invalid)?;
                if begun != (*commit_lsn, *commit_time)
                    || *commit_lsn < previous_end
                    || end_lsn <= commit_lsn
                {
                    return Err(ReduceError::CommitOrder { frame: index });
                }
                previous_end = *end_lsn;
            }
            Frame::Message {
                transactional: false,
                ..
            } => {}
            _ if open.is_none() => return Err(invalid),
            Frame::Message { .. } => {}
            Frame::Relation {
                oid,
                schema,
                name,
                columns,
                ..
            } => state.relation(*oid, schema, name, columns)?,
            Frame::Insert { relation, new } => state.insert(*relation, new)?,
            Frame::Update { relation, old, new } => state.update(*relation, old.as_ref(), new)?,
            Frame::Delete { relation, old } => state.delete(*relation, old)?,
            Frame::Truncate { .. } => return Err(ReduceError::TruncateUnresolved),
        }
    }
    if open.is_some() {
        return Err(ReduceError::IncompleteTransaction);
    }
    Ok(state.finish())
}

struct Known<'a> {
    relation: Relation<'a>,
    /// Positions of the manifest key columns in publication order, in key order.
    key: Vec<usize>,
}

struct State<'a, 's> {
    tables: &'s [Table],
    seed: &'s SeedLookup<'a>,
    relations: HashMap<u32, Known<'a>>,
    keys: HashMap<RowKey, Images<'a>>,
    used: usize,
    max: usize,
}

impl<'a> State<'a, '_> {
    fn charge(&mut self, bytes: usize) -> Result<(), ReduceError> {
        self.used = self.used.saturating_add(bytes);
        if self.used > self.max {
            return Err(ReduceError::LimitExceeded);
        }
        Ok(())
    }

    fn relation(
        &mut self,
        oid: u32,
        schema: &'a str,
        name: &'a str,
        columns: &'a [Column],
    ) -> Result<(), ReduceError> {
        // A relation outside the manifest only matters if a row of it changes.
        let Some(table) = self.tables.iter().find(|table| table.object_id == oid) else {
            return Ok(());
        };
        let changed = ReduceError::SchemaChanged { relation: oid };
        if table.schema != schema || table.name != name {
            return Err(changed);
        }
        if let Some(known) = self.relations.get(&oid) {
            return if known.relation.columns == columns {
                Ok(())
            } else {
                Err(changed)
            };
        }
        if !table.eligible || table.key_columns.is_empty() {
            return Err(ReduceError::NoKeyTable { relation: oid });
        }
        let key = table
            .key_columns
            .iter()
            .map(|wanted| columns.iter().position(|column| &column.name == wanted))
            .collect::<Option<Vec<_>>>()
            .ok_or(changed)?;
        self.charge(size_of::<(u32, Known)>() * 2 + key.len() * size_of::<usize>())?;
        let relation = Relation {
            oid,
            schema,
            name,
            columns,
        };
        self.relations.insert(oid, Known { relation, key });
        Ok(())
    }

    fn known(&self, relation: u32) -> Result<&Known<'a>, ReduceError> {
        self.relations
            .get(&relation)
            .ok_or(ReduceError::UnknownRelation { relation })
    }

    fn row_key(
        &self,
        relation: u32,
        row: impl Fn(usize) -> Option<&'a Value>,
    ) -> Result<RowKey, ReduceError> {
        let known = self.known(relation)?;
        let mut encoded = Vec::new();
        for &position in &known.key {
            let text = match row(position) {
                Some(Value::Text(text)) => text,
                Some(Value::UnchangedLarge) => {
                    return Err(ReduceError::UnresolvedImage { relation });
                }
                _ => return Err(ReduceError::MalformedTuple { relation }),
            };
            let length =
                u32::try_from(text.len()).map_err(|_| ReduceError::MalformedTuple { relation })?;
            encoded.extend(known.relation.columns[position].type_oid.to_be_bytes());
            encoded.extend(length.to_be_bytes());
            encoded.extend(text.as_bytes());
        }
        Ok(RowKey { relation, encoded })
    }

    fn check(&self, relation: u32, values: &[Value]) -> Result<(), ReduceError> {
        if self.known(relation)?.relation.columns.len() != values.len() {
            return Err(ReduceError::MalformedTuple { relation });
        }
        Ok(())
    }

    /// The images of a key, charged once when the key is first touched.
    fn entry(&mut self, key: RowKey) -> Result<Entry<'_, RowKey, Images<'a>>, ReduceError> {
        if !self.keys.contains_key(&key) {
            let columns = self.known(key.relation)?.relation.columns.len();
            // Both images, table growth and the output element, which coexist at the end.
            self.charge(
                key.encoded.capacity()
                    + size_of::<(RowKey, Images)>() * 2
                    + size_of::<KeyState>()
                    + columns * size_of::<&Value>() * 2,
            )?;
        }
        Ok(self.keys.entry(key))
    }

    fn insert(&mut self, relation: u32, new: &'a [Value]) -> Result<(), ReduceError> {
        self.check(relation, new)?;
        if new.contains(&Value::UnchangedLarge) {
            return Err(ReduceError::UnresolvedImage { relation });
        }
        let key = self.row_key(relation, |at| new.get(at))?;
        self.place(key, new.iter().collect())
    }

    /// Put a row at a key that must be free: an insert, or the new side of a key move.
    fn place(&mut self, key: RowKey, row: Row<'a>) -> Result<(), ReduceError> {
        let relation = key.relation;
        match self.entry(key)? {
            Entry::Vacant(slot) => {
                slot.insert((None, Some(row)));
            }
            Entry::Occupied(mut slot) => {
                if slot.get().1.is_some() {
                    return Err(ReduceError::ImageConflict { relation });
                }
                slot.get_mut().1 = Some(row);
            }
        }
        Ok(())
    }

    /// The row at `key` before this change. `full` is the old row of a FULL identity record.
    /// The seed is read only for a key this trial has not written.
    fn prior(&self, key: &RowKey, full: Option<&'a [Value]>) -> Result<Images<'a>, ReduceError> {
        let relation = key.relation;
        let conflict = ReduceError::ImageConflict { relation };
        let unresolved = ReduceError::UnresolvedImage { relation };
        let touched = self.keys.get(key);
        let stored = match touched {
            Some((_, last)) => Some(last.as_ref().ok_or(conflict)?),
            None => None,
        };
        let complete = full.filter(|row| !row.contains(&Value::UnchangedLarge));
        let before: Row<'a> = if let Some(row) = complete {
            row.iter().collect()
        } else if let Some(row) = stored {
            row.clone()
        } else {
            let row = (self.seed)(key).ok_or(unresolved)?;
            self.check(relation, row)?;
            if row.contains(&Value::UnchangedLarge) {
                return Err(unresolved);
            }
            row.iter().collect()
        };
        // Whatever the record says about the old row must agree with what is already known.
        if let Some(row) = full {
            let differs = row
                .iter()
                .zip(&before)
                .any(|(value, known)| *value != Value::UnchangedLarge && value != *known);
            if differs || stored.is_some_and(|stored| *stored != before) {
                return Err(conflict);
            }
        }
        let first = match touched {
            Some(_) => None,
            None => Some(before.clone()),
        };
        Ok((first, Some(before)))
    }

    fn old_side(
        &self,
        relation: u32,
        old: &'a OldTuple,
    ) -> Result<(RowKey, Option<&'a [Value]>), ReduceError> {
        let (values, full) = match old {
            OldTuple::Key(values) => (values, None),
            OldTuple::Row(values) => (values, Some(values.as_slice())),
        };
        self.check(relation, values)?;
        Ok((self.row_key(relation, |at| values.get(at))?, full))
    }

    fn update(
        &mut self,
        relation: u32,
        old: Option<&'a OldTuple>,
        new: &'a [Value],
    ) -> Result<(), ReduceError> {
        self.check(relation, new)?;
        let (old_key, full) = match old {
            Some(old) => self.old_side(relation, old)?,
            None => (self.row_key(relation, |at| new.get(at))?, None),
        };
        let (first, before) = self.prior(&old_key, full)?;
        let before = before.ok_or(ReduceError::UnresolvedImage { relation })?;
        // Resolve large values from the row at the old key, before a key move is split.
        let after: Row<'a> = new
            .iter()
            .zip(&before)
            .map(|(value, &known)| match value {
                Value::UnchangedLarge => known,
                _ => value,
            })
            .collect();
        let new_key = self.row_key(relation, |at| after.get(at).copied())?;
        if new_key == old_key {
            self.replace(old_key, first, Some(after))
        } else {
            self.replace(old_key, first, None)?;
            self.place(new_key, after)
        }
    }

    fn delete(&mut self, relation: u32, old: &'a OldTuple) -> Result<(), ReduceError> {
        let (key, full) = self.old_side(relation, old)?;
        let (first, _) = self.prior(&key, full)?;
        self.replace(key, first, None)
    }

    /// Set the last image of an existing row, keeping the first image of the first touch.
    fn replace(
        &mut self,
        key: RowKey,
        first: Option<Row<'a>>,
        last: Option<Row<'a>>,
    ) -> Result<(), ReduceError> {
        match self.entry(key)? {
            Entry::Vacant(slot) => {
                slot.insert((first, last));
            }
            Entry::Occupied(mut slot) => slot.get_mut().1 = last,
        }
        Ok(())
    }

    fn finish(self) -> Reduction<'a> {
        let mut relations: Vec<_> = self
            .relations
            .into_values()
            .map(|known| known.relation)
            .collect();
        relations.sort_by_key(|relation| (relation.schema, relation.name));
        let ranks: HashMap<u32, usize> = relations
            .iter()
            .enumerate()
            .map(|(rank, relation)| (relation.oid, rank))
            .collect();
        let mut keys: Vec<_> = self
            .keys
            .into_iter()
            .map(|(key, (first, last))| KeyState { key, first, last })
            .collect();
        keys.sort_unstable_by(|a, b| {
            (ranks.get(&a.key.relation), &a.key.encoded)
                .cmp(&(ranks.get(&b.key.relation), &b.key.encoded))
        });
        Reduction { relations, keys }
    }
}
