//! What a device and a relay say to each other inside a [`Channel`](crate::channel::Channel).

use crate::channel::PublicKey;
use crate::error::Error;
use crate::sync::{Answer, BATCH_RECORDS, Checkpoint, Download, Page, Receipt, Upload};
use crate::value::{Reader, write_bytes, write_len};

const PULL: u8 = 1;
const PUSH: u8 = 2;
const DEVICES: u8 = 3;
const REMOVE: u8 = 4;
const REPLACE: u8 = 5;
const INVITE: u8 = 6;
const REQUEST: u8 = 7;
const ADMIT: u8 = 8;
const DENY: u8 = 9;
const HAS_RECOVERY: u8 = 10;
const SET_RECOVERY: u8 = 11;
const ASK: u8 = 12;
const ANSWER: u8 = 13;
const SEALED: u8 = 14;
const RECOVER: u8 = 15;
const ALONE: u8 = 16;

const DONE: u8 = 0;
const START_OVER: u8 = 1;
const NOT_ALLOWED: u8 = 2;
const FAILED: u8 = 3;
const NAME_TAKEN: u8 = 4;
const EXPIRED: u8 = 5;
const INVALID_CODE: u8 = 6;
const TOO_MANY_DEVICES: u8 = 7;
const UNKNOWN: u8 = 8;

const STORED: u8 = 0;
const OUTDATED: u8 = 1;
const REFUSED: u8 = 2;

pub enum Request {
    Pull(Checkpoint, u64),
    Push(Checkpoint, Vec<Upload>),
    Order(Order),
}

/// Everything that is not about records. The answer is a [`List`].
pub enum Order {
    // From a device that may manage others.
    /// The names of all devices, with the caller's first.
    Devices,
    /// Answers with one item if there was a device with that name.
    Remove(String),
    /// Shuts out every device but the caller.
    Alone,
    /// Gives the caller a new, empty space and deletes the old one with everyone in it. Once the caller
    /// uses this key, its present one ends.
    Replace(PublicKey),
    /// Lets a new device ask to join. It calls with this key.
    Invite(PublicKey),
    /// Answers with what the new device asked, once it has.
    Request(PublicKey),
    Admit {
        guest: PublicKey,
        device: PublicKey,
        name: String,
        answer: Vec<u8>,
    },
    Deny(PublicKey),
    /// Answers with one item if there is a recovery code.
    HasRecovery,
    /// Whoever calls with this key gets what is sealed, and may let one device in.
    SetRecovery(PublicKey, Vec<u8>),

    // From a new device.
    Ask(Vec<u8>),
    /// Answers with what the other device said, once it has.
    Answer,

    // From someone with the recovery code.
    Sealed,
    Recover(PublicKey, String),
}

impl Order {
    pub fn write(&self) -> Result<Vec<u8>, Error> {
        let mut out = Vec::new();
        match self {
            Self::Devices => out.push(DEVICES),
            Self::Remove(name) => {
                out.push(REMOVE);
                write_bytes(&mut out, name.as_bytes())?;
            }
            Self::Alone => out.push(ALONE),
            Self::Replace(key) => out.extend([&[REPLACE][..], key].concat()),
            Self::Invite(guest) => out.extend([&[INVITE][..], guest].concat()),
            Self::Request(guest) => out.extend([&[REQUEST][..], guest].concat()),
            Self::Admit {
                guest,
                device,
                name,
                answer,
            } => {
                out.extend([&[ADMIT][..], guest, device].concat());
                write_bytes(&mut out, name.as_bytes())?;
                write_bytes(&mut out, answer)?;
            }
            Self::Deny(guest) => out.extend([&[DENY][..], guest].concat()),
            Self::HasRecovery => out.push(HAS_RECOVERY),
            Self::SetRecovery(key, sealed) => {
                out.extend([&[SET_RECOVERY][..], key].concat());
                write_bytes(&mut out, sealed)?;
            }
            Self::Ask(request) => {
                out.push(ASK);
                write_bytes(&mut out, request)?;
            }
            Self::Answer => out.push(ANSWER),
            Self::Sealed => out.push(SEALED),
            Self::Recover(device, name) => {
                out.extend([&[RECOVER][..], device].concat());
                write_bytes(&mut out, name.as_bytes())?;
            }
        }
        Ok(out)
    }

    fn read(kind: u8, from: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(match kind {
            DEVICES => Self::Devices,
            REMOVE => Self::Remove(from.text()?),
            ALONE => Self::Alone,
            REPLACE => Self::Replace(from.array()?),
            INVITE => Self::Invite(from.array()?),
            REQUEST => Self::Request(from.array()?),
            ADMIT => Self::Admit {
                guest: from.array()?,
                device: from.array()?,
                name: from.text()?,
                answer: from.bytes()?.to_vec(),
            },
            DENY => Self::Deny(from.array()?),
            HAS_RECOVERY => Self::HasRecovery,
            SET_RECOVERY => Self::SetRecovery(from.array()?, from.bytes()?.to_vec()),
            ASK => Self::Ask(from.bytes()?.to_vec()),
            ANSWER => Self::Answer,
            SEALED => Self::Sealed,
            RECOVER => Self::Recover(from.array()?, from.text()?),
            _ => return Err(Error::UnknownFormat),
        })
    }
}

/// The answer to an [`Order`], often empty.
pub struct List(pub Vec<Vec<u8>>);

impl Reply for List {
    fn write(&self, out: &mut Vec<u8>) -> Result<(), Error> {
        write_len(out, self.0.len())?;
        self.0.iter().try_for_each(|item| write_bytes(out, item))
    }

    fn read(from: &mut Reader<'_>) -> Result<Self, Error> {
        read_list(from, |from| Ok(from.bytes()?.to_vec())).map(Self)
    }
}

impl Request {
    /// [`Error::UnknownFormat`] is one that only a newer version knows. Answer it with [`UNKNOWN_REQUEST`].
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
            kind => Self::Order(Order::read(kind, &mut from)?),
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

pub const UNKNOWN_REQUEST: &[u8] = &[UNKNOWN];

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
        Err(Error::NameTaken) => vec![NAME_TAKEN],
        Err(Error::Expired) => vec![EXPIRED],
        Err(Error::InvalidCode) => vec![INVALID_CODE],
        Err(Error::TooManyDevices) => vec![TOO_MANY_DEVICES],
        Err(_) => vec![FAILED],
    })
}

pub fn read_reply<T: Reply>(bytes: &[u8]) -> Result<Option<T>, Error> {
    let mut from = Reader(bytes);
    let reply = match from.byte()? {
        DONE => Some(T::read(&mut from)?),
        START_OVER => None,
        NOT_ALLOWED => return Err(Error::NotAllowed),
        NAME_TAKEN => return Err(Error::NameTaken),
        EXPIRED => return Err(Error::Expired),
        INVALID_CODE => return Err(Error::InvalidCode),
        TOO_MANY_DEVICES => return Err(Error::TooManyDevices),
        UNKNOWN => {
            return Err(Error::relay(
                "the relay is too old for this app, so update it",
            ));
        }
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

/// A newer relay may say more after that.
pub fn read_welcome(bytes: &[u8]) -> Result<u64, Error> {
    let mut from = Reader(bytes);
    match from.byte()? {
        DONE => from.number(),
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
