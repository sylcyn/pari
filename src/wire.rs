//! What a device and a relay say to each other inside a [`Channel`](crate::channel::Channel).

use crate::error::Error;
use crate::sync::{Answer, BATCH_RECORDS, Checkpoint, Download, Page, Receipt, Upload};
use crate::value::{Reader, write_bytes, write_len};

const PULL: u8 = 1;
const PUSH: u8 = 2;

const DONE: u8 = 0;
const START_OVER: u8 = 1;
const NOT_ALLOWED: u8 = 2;
const FAILED: u8 = 3;

const STORED: u8 = 0;
const OUTDATED: u8 = 1;
const REFUSED: u8 = 2;

pub enum Request {
    Pull(Checkpoint, u64),
    Push(Checkpoint, Vec<Upload>),
}

impl Request {
    pub fn read(bytes: &[u8]) -> Result<Self, Error> {
        let mut from = Reader(bytes);
        let request = match from.byte()? {
            PULL => Self::Pull(read_checkpoint(&mut from)?, from.number()?),
            PUSH => {
                let known = read_checkpoint(&mut from)?;
                let records = read_list(&mut from, |from| {
                    Ok(Upload {
                        row: from.array()?,
                        replaces: from.number()?,
                        data: from.bytes()?.to_vec(),
                    })
                })?;
                Self::Push(known, records)
            }
            _ => return Err(Error::Damaged),
        };
        end(&from)?;
        Ok(request)
    }
}

pub fn pull(known: &Checkpoint, since: u64) -> Vec<u8> {
    let mut out = vec![PULL];
    write_checkpoint(&mut out, known);
    out.extend_from_slice(&since.to_be_bytes());
    out
}

pub fn push(known: &Checkpoint, records: &[Upload]) -> Result<Vec<u8>, Error> {
    let mut out = vec![PUSH];
    write_checkpoint(&mut out, known);
    write_len(&mut out, records.len())?;
    for record in records {
        out.extend_from_slice(&record.row);
        out.extend_from_slice(&record.replaces.to_be_bytes());
        write_bytes(&mut out, &record.data)?;
    }
    Ok(out)
}

/// Something that a relay answers with.
pub trait Reply: Sized {
    fn write(&self, out: &mut Vec<u8>) -> Result<(), Error>;
    fn read(from: &mut Reader<'_>) -> Result<Self, Error>;
}

impl Reply for Page {
    fn write(&self, out: &mut Vec<u8>) -> Result<(), Error> {
        write_checkpoint(out, &self.newest);
        out.push(self.more.into());
        write_len(out, self.records.len())?;
        for record in &self.records {
            out.extend_from_slice(&record.row);
            out.extend_from_slice(&record.version.to_be_bytes());
            write_bytes(out, &record.data)?;
        }
        Ok(())
    }

    fn read(from: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            newest: read_checkpoint(from)?,
            more: from.bool()?,
            records: read_list(from, |from| {
                Ok(Download {
                    row: from.array()?,
                    version: from.number()?,
                    data: from.bytes()?.to_vec(),
                })
            })?,
        })
    }
}

impl Reply for Receipt {
    fn write(&self, out: &mut Vec<u8>) -> Result<(), Error> {
        write_checkpoint(out, &self.newest);
        write_len(out, self.answers.len())?;
        for answer in &self.answers {
            match answer {
                Answer::Stored(version) => {
                    out.push(STORED);
                    out.extend_from_slice(&version.to_be_bytes());
                }
                Answer::Outdated => out.push(OUTDATED),
                Answer::Refused => out.push(REFUSED),
            }
        }
        Ok(())
    }

    fn read(from: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(Self {
            newest: read_checkpoint(from)?,
            answers: read_list(from, |from| match from.byte()? {
                STORED => from.number().map(Answer::Stored),
                OUTDATED => Ok(Answer::Outdated),
                REFUSED => Ok(Answer::Refused),
                _ => Err(Error::Damaged),
            })?,
        })
    }
}

/// Only what the device can act on goes out. The relay reports other errors on its own side.
pub fn write_reply(result: &Result<Option<impl Reply>, Error>) -> Result<Vec<u8>, Error> {
    Ok(match result {
        Ok(Some(reply)) => {
            let mut out = vec![DONE];
            reply.write(&mut out)?;
            out
        }
        Ok(None) => vec![START_OVER],
        Err(Error::NotAllowed) => vec![NOT_ALLOWED],
        Err(_) => vec![FAILED],
    })
}

pub fn read_reply<T: Reply>(bytes: &[u8]) -> Result<Option<T>, Error> {
    let mut from = Reader(bytes);
    let reply = match from.byte()? {
        DONE => Some(T::read(&mut from)?),
        START_OVER => None,
        NOT_ALLOWED => return Err(Error::NotAllowed),
        FAILED => return Err(Error::relay("the relay has a problem with its storage")),
        _ => return Err(Error::Damaged),
    };
    end(&from)?;
    Ok(reply)
}

/// The relay's first message, once it knows who called: its clock, in milliseconds since 1970.
pub fn write_welcome(time: Option<u64>) -> Vec<u8> {
    time.map_or_else(
        || vec![NOT_ALLOWED],
        |time| [&[DONE][..], &time.to_be_bytes()].concat(),
    )
}

pub fn read_welcome(bytes: &[u8]) -> Result<u64, Error> {
    let mut from = Reader(bytes);
    match from.byte()? {
        DONE => {
            let time = from.number()?;
            end(&from)?;
            Ok(time)
        }
        NOT_ALLOWED => Err(Error::NotAllowed),
        _ => Err(Error::Damaged),
    }
}

fn write_checkpoint(out: &mut Vec<u8>, checkpoint: &Checkpoint) {
    out.extend_from_slice(&checkpoint.run);
    out.extend_from_slice(&checkpoint.version.to_be_bytes());
}

fn read_checkpoint(from: &mut Reader<'_>) -> Result<Checkpoint, Error> {
    Ok(Checkpoint {
        run: from.array()?,
        version: from.number()?,
    })
}

fn read_list<T>(
    from: &mut Reader<'_>,
    mut read: impl FnMut(&mut Reader<'_>) -> Result<T, Error>,
) -> Result<Vec<T>, Error> {
    let len = from.len()?;
    if len > BATCH_RECORDS {
        return Err(Error::Damaged);
    }
    (0..len).map(|_| read(from)).collect()
}

const fn end(from: &Reader<'_>) -> Result<(), Error> {
    if from.0.is_empty() {
        Ok(())
    } else {
        Err(Error::Damaged)
    }
}
