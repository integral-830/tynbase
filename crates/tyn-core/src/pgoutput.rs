//! Bounded decoder for a binary COPY of pgoutput v1 data.

use crate::pgoutput::{
    Column, DecodeLimits, Frame, FrameError, Lsn, OldTuple, ReplicaIdentity, Value,
};

const COPY_MAGIC: &[u8] = b"PGCOPY\n\xff\r\n\0";

type Result<T> = std::result::Result<T, FrameError>;

/// Decode the complete single-column COPY envelope and preserve source record order.
pub fn decode_copy(copy: &[u8], limits: DecodeLimits) -> Result<Vec<Frame>> {
    if copy.len() > limits.max_copy_bytes {
        return Err(FrameError::LimitExceeded);
    }
    let mut input = Input {
        rest: copy,
        offset: 0,
    };
    if input.take(COPY_MAGIC.len())? != COPY_MAGIC {
        return Err(FrameError::Malformed { offset: 0 });
    }
    // The high bits change the COPY layout. The low bits and extension are compatible.
    if input.u32()? & 0xffff_0000 != 0 {
        return Err(input.malformed());
    }
    input.length_prefixed()?;
    let mut frames = Vec::new();
    let mut transaction = None;
    let mut previous_end = Lsn(0);
    loop {
        let fields = input.u16()?;
        if fields == u16::MAX {
            break;
        }
        if fields != 1 {
            return Err(input.malformed());
        }
        if frames.len() == limits.max_frames {
            return Err(FrameError::LimitExceeded);
        }
        let payload = input.length_prefixed()?;
        let offset = input.offset - payload.len();
        let mut record = Input {
            rest: payload,
            offset,
        };
        let frame = record.frame()?;
        if !record.rest.is_empty() {
            return Err(record.malformed());
        }
        match &frame {
            Frame::Begin {
                final_lsn,
                commit_time,
                ..
            } if transaction.is_none() => {
                transaction = Some((*final_lsn, *commit_time));
            }
            Frame::Commit {
                commit_lsn,
                end_lsn,
                commit_time,
            } if transaction == Some((*commit_lsn, *commit_time))
                && *commit_lsn >= previous_end
                && *end_lsn > *commit_lsn =>
            {
                transaction = None;
                previous_end = *end_lsn;
            }
            Frame::Begin { .. } | Frame::Commit { .. } => {
                return Err(FrameError::Malformed { offset });
            }
            Frame::Message {
                transactional: false,
                ..
            } => {}
            _ if transaction.is_none() => return Err(FrameError::Malformed { offset }),
            _ => {}
        }
        frames.push(frame);
    }
    if transaction.is_some() {
        return Err(input.incomplete());
    }
    if !input.rest.is_empty() {
        return Err(input.malformed());
    }
    Ok(frames)
}

struct Input<'a> {
    rest: &'a [u8],
    offset: usize,
}

impl<'a> Input<'a> {
    fn incomplete(&self) -> FrameError {
        FrameError::Incomplete {
            offset: self.offset,
        }
    }

    fn malformed(&self) -> FrameError {
        FrameError::Malformed {
            offset: self.offset,
        }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8]> {
        let (head, rest) = self
            .rest
            .split_at_checked(len)
            .ok_or_else(|| self.incomplete())?;
        self.rest = rest;
        self.offset += len;
        Ok(head)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (head, rest) = self
            .rest
            .split_first_chunk()
            .ok_or_else(|| self.incomplete())?;
        self.rest = rest;
        self.offset += N;
        Ok(*head)
    }

    fn byte(&mut self) -> Result<u8> {
        let [byte] = self.fixed()?;
        Ok(byte)
    }

    fn expect(&mut self, expected: u8) -> Result<()> {
        if self.byte()? != expected {
            return Err(self.malformed());
        }
        Ok(())
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.fixed()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.fixed()?))
    }

    fn lsn(&mut self) -> Result<Lsn> {
        Ok(Lsn(u64::from_be_bytes(self.fixed()?)))
    }

    fn time(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.fixed()?))
    }

    fn length(&mut self) -> Result<usize> {
        usize::try_from(i32::from_be_bytes(self.fixed()?)).map_err(|_| self.malformed())
    }

    fn length_prefixed(&mut self) -> Result<&'a [u8]> {
        let len = self.length()?;
        self.take(len)
    }

    fn text(&self, bytes: &[u8]) -> Result<String> {
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| self.malformed())
    }

    fn cstring(&mut self) -> Result<String> {
        let len = self
            .rest
            .iter()
            .position(|byte| *byte == 0)
            .ok_or_else(|| self.incomplete())?;
        let bytes = self.take(len)?;
        self.expect(0)?;
        self.text(bytes)
    }

    fn elements<T>(
        &mut self,
        count: usize,
        minimum_size: usize,
        mut read: impl FnMut(&mut Self) -> Result<T>,
    ) -> Result<Vec<T>> {
        if count > self.rest.len() / minimum_size {
            return Err(self.incomplete());
        }
        (0..count).map(|_| read(self)).collect()
    }

    fn tuple(&mut self) -> Result<Vec<Value>> {
        let count = usize::from(self.u16()?);
        self.elements(count, 1, |input| match input.byte()? {
            b'n' => Ok(Value::Null),
            b'u' => Ok(Value::UnchangedLarge),
            b't' => {
                let bytes = input.length_prefixed()?;
                Ok(Value::Text(input.text(bytes)?))
            }
            _ => Err(input.malformed()),
        })
    }

    fn old_tuple(&mut self, tag: u8) -> Result<OldTuple> {
        match tag {
            b'K' => Ok(OldTuple::Key(self.tuple()?)),
            b'O' => Ok(OldTuple::Row(self.tuple()?)),
            _ => Err(self.malformed()),
        }
    }

    fn relation(&mut self) -> Result<Frame> {
        let oid = self.u32()?;
        let mut schema = self.cstring()?;
        if schema.is_empty() {
            schema = "pg_catalog".into();
        }
        let name = self.cstring()?;
        let identity = match self.byte()? {
            b'd' => ReplicaIdentity::Default,
            b'n' => ReplicaIdentity::Nothing,
            b'f' => ReplicaIdentity::Full,
            b'i' => ReplicaIdentity::Index,
            _ => return Err(self.malformed()),
        };
        let columns = usize::from(self.u16()?);
        let columns = self.elements(columns, 10, |input| {
            let key = input.bit()?;
            Ok(Column {
                key,
                name: input.cstring()?,
                type_oid: input.u32()?,
                type_modifier: i32::from_be_bytes(input.fixed()?),
            })
        })?;
        Ok(Frame::Relation {
            oid,
            schema,
            name,
            identity,
            columns,
        })
    }

    fn bit(&mut self) -> Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(self.malformed()),
        }
    }

    fn frame(&mut self) -> Result<Frame> {
        let offset = self.offset;
        Ok(match self.byte()? {
            b'B' => {
                let final_lsn = self.lsn()?;
                let commit_time = self.time()?;
                Frame::Begin {
                    xid: self.u32()?,
                    final_lsn,
                    commit_time,
                }
            }
            b'R' => return self.relation(),
            b'I' => {
                let relation = self.u32()?;
                self.expect(b'N')?;
                Frame::Insert {
                    relation,
                    new: self.tuple()?,
                }
            }
            b'U' => {
                let relation = self.u32()?;
                let tag = self.byte()?;
                let old = if tag == b'N' {
                    None
                } else {
                    let old = self.old_tuple(tag)?;
                    self.expect(b'N')?;
                    Some(old)
                };
                Frame::Update {
                    relation,
                    old,
                    new: self.tuple()?,
                }
            }
            b'D' => {
                let relation = self.u32()?;
                let tag = self.byte()?;
                Frame::Delete {
                    relation,
                    old: self.old_tuple(tag)?,
                }
            }
            b'T' => {
                let count = self.length()?;
                let flags = self.byte()?;
                if flags & !3 != 0 {
                    return Err(self.malformed());
                }
                Frame::Truncate {
                    relations: self.elements(count, 4, Self::u32)?,
                    cascade: flags & 1 != 0,
                    restart_identity: flags & 2 != 0,
                }
            }
            b'M' => Frame::Message {
                transactional: self.bit()?,
                lsn: self.lsn()?,
                prefix: self.cstring()?,
                content: self.length_prefixed()?.to_vec(),
            },
            b'C' => {
                self.expect(0)?;
                Frame::Commit {
                    commit_lsn: self.lsn()?,
                    end_lsn: self.lsn()?,
                    commit_time: self.time()?,
                }
            }
            tag => return Err(FrameError::UnknownRecord { offset, tag }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::decode_copy;
    use crate::pgoutput::{
        DecodeCopy, DecodeLimits, Frame, FrameError, Lsn, OldTuple, ReplicaIdentity, Value,
    };

    const LIMITS: DecodeLimits = DecodeLimits {
        max_copy_bytes: 4096,
        max_frames: 20,
    };

    fn copy(rows: &[&[u8]]) -> Vec<u8> {
        let mut bytes = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec();
        for row in rows {
            bytes.extend(1_i16.to_be_bytes());
            bytes.extend(
                i32::try_from(row.len())
                    .expect("fixture length")
                    .to_be_bytes(),
            );
            bytes.extend_from_slice(row);
        }
        bytes.extend((-1_i16).to_be_bytes());
        bytes
    }

    fn begin() -> Vec<u8> {
        [
            b"B".as_slice(),
            &100_u64.to_be_bytes(),
            &4_i64.to_be_bytes(),
            &7_u32.to_be_bytes(),
        ]
        .concat()
    }

    fn commit() -> Vec<u8> {
        [
            b"C\0".as_slice(),
            &100_u64.to_be_bytes(),
            &120_u64.to_be_bytes(),
            &4_i64.to_be_bytes(),
        ]
        .concat()
    }

    #[test]
    fn decodes_all_eight_records_in_source_order() {
        let decode: DecodeCopy = decode_copy;
        let relation = b"R\0\0\0\x09public\0orders\0f\0\x01\x01id\0\0\0\0\x17\xff\xff\xff\xff";
        let insert = b"I\0\0\0\x09N\0\x01t\0\0\0\x017";
        let update = b"U\0\0\0\x09O\0\x01nN\0\x01u";
        let delete = b"D\0\0\0\x09K\0\x01t\0\0\0\x017";
        let truncate = b"T\0\0\0\x01\x03\0\0\0\x09";
        let message = b"M\x01\0\0\0\0\0\0\0\x60tyn\0\0\0\0\x02\0\xff";
        let rows = copy(&[
            &begin(),
            relation,
            insert,
            update,
            delete,
            truncate,
            message,
            &commit(),
        ]);
        let frames = decode(&rows, LIMITS).expect("valid binary stream");
        assert!(matches!(frames.as_slice(), [
            Frame::Begin { xid: 7, final_lsn: Lsn(100), commit_time: 4 },
            Frame::Relation { oid: 9, schema, name, identity: ReplicaIdentity::Full, columns },
            Frame::Insert { relation: 9, new },
            Frame::Update { relation: 9, old: Some(OldTuple::Row(old)), new: updated },
            Frame::Delete { relation: 9, old: OldTuple::Key(key) },
            Frame::Truncate { relations, cascade: true, restart_identity: true },
            Frame::Message { transactional: true, lsn: Lsn(96), prefix, content },
            Frame::Commit { commit_lsn: Lsn(100), end_lsn: Lsn(120), commit_time: 4 },
        ] if schema == "public" && name == "orders" && columns.len() == 1
            && columns[0].name == "id" && columns[0].type_oid == 23
            && columns[0].type_modifier == -1 && columns[0].key
            && matches!(new.as_slice(), [Value::Text(text)] if text == "7")
            && matches!(old.as_slice(), [Value::Null])
            && matches!(updated.as_slice(), [Value::UnchangedLarge])
            && matches!(key.as_slice(), [Value::Text(text)] if text == "7")
            && relations == &[9] && prefix == "tyn" && content == &[0, 255]));
    }

    #[test]
    fn rejects_every_truncated_copy_and_an_uncommitted_transaction() {
        let bytes = copy(&[
            &begin(),
            b"M\x01\0\0\0\0\0\0\0\x60tyn\0\0\0\0\x01x",
            &commit(),
        ]);
        for end in 0..bytes.len() {
            assert!(
                decode_copy(&bytes[..end], LIMITS).is_err(),
                "prefix ended at {end}"
            );
        }
        assert!(decode_copy(&bytes, LIMITS).is_ok());
        assert!(matches!(
            decode_copy(&copy(&[&begin()]), LIMITS),
            Err(FrameError::Incomplete { .. })
        ));
        assert!(decode_copy(&copy(&[&commit()]), LIMITS).is_err());
        assert!(decode_copy(&copy(&[&begin(), &begin(), &commit()]), LIMITS).is_err());
    }

    #[test]
    fn preserves_an_update_without_an_old_tuple_and_the_implicit_catalog_schema() {
        let rows = copy(&[
            &begin(),
            b"R\0\0\0\x09\0relation\0d\0\0",
            b"U\0\0\0\x09N\0\0",
            &commit(),
        ]);
        let frames = decode_copy(&rows, LIMITS).expect("valid protocol stream");
        assert!(matches!(&frames[1], Frame::Relation { schema, .. } if schema == "pg_catalog"));
        assert!(matches!(&frames[2], Frame::Update { old: None, new, .. } if new.is_empty()));
    }

    #[test]
    fn rejects_bad_copy_fields_unknown_tags_and_untrusted_lengths() {
        let valid = copy(&[&begin(), &commit()]);
        for (index, value) in [(0, b'X'), (12, 1), (15, 255), (20, 2), (21, 255), (53, 1)] {
            let mut malformed = valid.clone();
            malformed[index] = value;
            assert!(
                decode_copy(&malformed, LIMITS).is_err(),
                "invalid byte at {index}"
            );
        }
        let mut trailing = valid.clone();
        trailing.push(0);
        assert!(decode_copy(&trailing, LIMITS).is_err());
        assert!(matches!(
            decode_copy(&copy(&[&begin(), b"Y", &commit()]), LIMITS),
            Err(FrameError::UnknownRecord { tag: b'Y', .. })
        ));
        for message in [
            b"I\0\0\0\x09N\xff\xff".as_slice(),
            b"I\0\0\0\x09N\0\x01t\x7f\xff\xff\xff",
            b"I\0\0\0\x09N\0\x01b\0\0\0\x01x",
            b"I\0\0\0\x09N\0\x01t\0\0\0\x01\xff",
            b"T\0\0\0\x01\x04\0\0\0\x09",
            b"M\x02\0\0\0\0\0\0\0\x60tyn\0\0\0\0\0",
        ] {
            assert!(decode_copy(&copy(&[&begin(), message, &commit()]), LIMITS).is_err());
        }
        for limits in [
            DecodeLimits {
                max_copy_bytes: valid.len() - 1,
                ..LIMITS
            },
            DecodeLimits {
                max_frames: 1,
                ..LIMITS
            },
        ] {
            assert!(matches!(
                decode_copy(&valid, limits),
                Err(FrameError::LimitExceeded)
            ));
        }
    }
}
