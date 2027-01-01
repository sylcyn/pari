use core::convert::Infallible;
use core::fmt;
use std::io::ErrorKind;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use zeroize::Zeroizing;

use crate::channel::{Channel, MAX_MESSAGE, PublicKey, SecretKey, new_keys};
use crate::error::Error;
use crate::id::now_ms;
use crate::key::{Key, Secrets, random};
use crate::relay::{Link, MAX_UPLOAD};
use crate::sqlite::{Kind, new_file, open};
use crate::sync::{
    Answer, BATCH_BYTES, BATCH_RECORDS, Checkpoint, Download, MAX_PAGES, Page, Receipt, Upload,
};
use crate::wire::{List, Order, Request, UNKNOWN_REQUEST, write_reply, write_welcome};

/// `records` has row IDs because SQLite would otherwise use a whole page for each record above 1,000
/// bytes. `last` is the newest version, and `runs` holds every start with the first version that it could
/// give out. `replaces` is the key that a device had until now, see [`settle`]. `setter` is the device that
/// set the recovery code, or empty once the code was used.
const FILE: Kind = Kind {
    // "SynR" in ASCII.
    application_id: 0x5379_6e52,
    format: 2,
    schema: "
CREATE TABLE relay (secret BLOB NOT NULL, public BLOB NOT NULL, last INTEGER NOT NULL);
CREATE TABLE runs (first INTEGER NOT NULL PRIMARY KEY, run BLOB NOT NULL);
CREATE TABLE spaces (id INTEGER NOT NULL PRIMARY KEY, name TEXT NOT NULL UNIQUE,
    bytes INTEGER NOT NULL DEFAULT 0);
CREATE TABLE devices (key BLOB NOT NULL PRIMARY KEY, space INTEGER NOT NULL REFERENCES spaces (id),
    name TEXT NOT NULL, manages INTEGER NOT NULL, replaces BLOB, UNIQUE (space, name)) WITHOUT ROWID;
CREATE TABLE recovery (space INTEGER NOT NULL PRIMARY KEY REFERENCES spaces (id),
    key BLOB NOT NULL UNIQUE, sealed BLOB NOT NULL, setter BLOB NOT NULL);
CREATE TABLE records (space INTEGER NOT NULL REFERENCES spaces (id), row BLOB NOT NULL,
    version INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY (space, row));
CREATE UNIQUE INDEX record_versions ON records (space, version);",
};
/// Keeps a device from filling the disk. Every record counts for more than its size, so that a space full
/// of empty ones still fits in one sync.
const MAX_SPACE_BYTES: usize = 1024 * 1024 * 1024;
const RECORD_COST: usize = 1100;
const _: () = assert!(MAX_SPACE_BYTES / RECORD_COST / BATCH_RECORDS < MAX_PAGES / 2);
/// How long a device may stay connected without asking for anything.
const IDLE: Duration = Duration::from_secs(60);
/// Callers that have not proved who they are, and connections of one device. When a new caller is one
/// too many, the oldest stranger has to go, so silent ones cannot keep devices out.
const MAX_STRANGERS: usize = 64;
const MAX_CONNECTIONS: usize = 8;
const MAX_DEVICES: usize = 100;
const MAX_NAME: usize = 100;
/// How long a new device may take, and how many a space may wait for. After that, the oldest goes.
const INVITE_TIME: Duration = Duration::from_mins(10);
const MAX_INVITES: usize = 8;
/// What devices tell each other through the relay when one joins or is recovered.
const MAX_NOTE: usize = 1024;
/// The largest message of a caller that is not a device yet.
const MAX_GUEST_MESSAGE: usize = 4096;

/// A relay that keeps its records in one file and serves devices over the network. The program
/// `pari-relay` is made of it.
///
/// Every device belongs to a space and sees only the records in it. Clones are the same relay.
#[derive(Clone)]
pub struct RelayServer(Arc<Shared>);

struct Shared {
    /// Lock it before `invites`.
    conn: Mutex<Connection>,
    /// Oldest first. A restart forgets them.
    invites: Mutex<Vec<Invite>>,
}

/// Lets a new device ask to join.
struct Invite {
    guest: PublicKey,
    space: i64,
    until: Instant,
    request: Vec<u8>,
    answer: Vec<u8>,
}

/// What a device may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Rights {
    /// Sync, add and remove devices of its space, replace the key and set the recovery code.
    Manage,
    /// Receive records, and send unencrypted ones. For a program that you trust less, such as a server
    /// that has no key. The relay refuses encrypted records from it, and keeps those that it has.
    SyncOnly,
}

/// A device that may use a relay.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RelayDevice {
    /// Devices in the same space sync with each other.
    pub space: String,
    /// What it was called when it was added.
    pub name: String,
    /// What it may do.
    pub rights: Rights,
}

impl RelayServer {
    /// Opens the file at `path`, or creates a new relay in it.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::new(open(path.as_ref(), &FILE)?)
    }

    fn new(conn: Connection) -> Result<Self, Error> {
        let server = Self(Arc::new(Shared {
            conn: Mutex::new(conn),
            invites: Mutex::default(),
        }));
        server.write(|tx| {
            if tx.query_row("SELECT count(*) FROM relay", [], |row| row.get(0)) == Ok(0) {
                let (secret, public) = new_keys()?;
                tx.execute(
                    "INSERT INTO relay (secret, public, last) VALUES (?1, ?2, 0)",
                    params![&secret[..], public],
                )?;
            }
            Ok(())
        })?;
        Ok(server)
    }

    #[cfg(test)]
    pub(crate) fn in_memory() -> Result<Self, Error> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(FILE.schema)?;
        Self::new(conn)
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        lock(&self.0.conn)
    }

    fn write<R>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let mut conn = self.lock();
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = work(&tx)?;
        tx.commit()?;
        Ok(result)
    }

    /// Lets a new device in and returns the [`Link`] for it, which the relay does not keep.
    ///
    /// The first device of a space creates it, and can add others with
    /// [`Pari::invite`](crate::Pari::invite). `address` is where devices reach the relay, such as
    /// `home.example.net:7700`. It works while the relay is serving, also from another program.
    pub fn add_device(
        &self,
        space: &str,
        name: &str,
        address: &str,
        rights: Rights,
    ) -> Result<Link, Error> {
        for name in [space, name] {
            check_name(name)?;
        }
        let (secret, public) = new_keys()?;
        self.write(|tx| {
            let relay = tx.query_row("SELECT public FROM relay", [], |row| row.get(0))?;
            let link = Link::new(&relay, &secret, address)
                .map_err(|_| Error::relay("the address must look like home.example.net:7700"))?;
            tx.execute("INSERT OR IGNORE INTO spaces (name) VALUES (?1)", [space])?;
            let sql = "SELECT id FROM spaces WHERE name = ?1";
            let space = tx.query_row(sql, [space], |row| row.get(0))?;
            admit(tx, space, &public, name, rights)?;
            Ok(link)
        })
    }

    /// Shuts a device out at once, also if it is connected. Returns false if there is none with that
    /// name.
    ///
    /// If it has set the recovery code, that ends too. Devices that it let in stay. It keeps what it has,
    /// including the key. The records stay on the relay, even if this was the last device of its space.
    pub fn remove_device(&self, space: &str, name: &str) -> Result<bool, Error> {
        self.write(|tx| {
            let sql = "SELECT id FROM spaces WHERE name = ?1";
            let space = tx.query_row(sql, [space], |row| row.get(0)).optional()?;
            space.map_or(Ok(false), |space| remove(tx, space, name))
        })
    }

    /// Copies the whole relay to a new file, also while it is serving. A file that exists is an error
    /// and stays as it is.
    pub fn backup(&self, path: impl AsRef<Path>) -> Result<(), Error> {
        let path = std::path::absolute(path).map_err(Error::store)?;
        let name = path
            .to_str()
            .ok_or_else(|| Error::store("the path must be Unicode"))?;
        // SQLite fills an empty file. Made here, it is private.
        let file = new_file(&path).map_err(Error::store)?;
        let copied = self.lock().execute("VACUUM INTO ?1", [name]);
        let done = copied.map_err(Error::from);
        let done = done.and_then(|_| file.sync_all().map_err(Error::store));
        done.inspect_err(|_| drop(std::fs::remove_file(&path)))
    }

    /// Everyone who may use the relay.
    pub fn devices(&self) -> Result<Vec<RelayDevice>, Error> {
        let conn = self.lock();
        let mut devices = conn.prepare(
            "SELECT spaces.name, devices.name, manages FROM devices JOIN spaces ON spaces.id = space
             WHERE devices.name <> '' ORDER BY spaces.name, devices.name",
        )?;
        let devices = devices.query_map([], |row| {
            Ok(RelayDevice {
                space: row.get(0)?,
                name: row.get(1)?,
                rights: if row.get(2)? {
                    Rights::Manage
                } else {
                    Rights::SyncOnly
                },
            })
        })?;
        Ok(devices.collect::<Result<_, _>>()?)
    }

    /// Serves devices until the program ends, each on a thread of its own.
    ///
    /// `on_error` hears about problems with the storage or the system. What strangers send is not
    /// reported, because there is no end to it.
    pub fn serve(
        &self,
        listener: &TcpListener,
        on_error: impl Fn(&Error) + Send + Sync + 'static,
    ) -> Result<Infallible, Error> {
        self.start()?;
        let keys = {
            let conn = self.lock();
            conn.query_row("SELECT secret, public FROM relay", [], |row| {
                Ok((Zeroizing::new(row.get(0)?), row.get(1)?))
            })?
        };
        let shared = Arc::new((self.clone(), keys, Seats::default(), on_error));
        loop {
            let stream = match listener.accept() {
                Ok((stream, _)) => stream,
                Err(e) if gone(e.kind()) => continue,
                Err(e) => {
                    shared.3(&Error::relay(e));
                    // Such as too many open files, which passes when others hang up.
                    thread::sleep(Duration::from_millis(100));
                    continue;
                }
            };
            let stream = Arc::new(stream);
            // Before there is a thread for it, so that callers cannot start more than there are seats.
            shared.2.welcome(&stream);
            let (own, caller) = (shared.clone(), stream.clone());
            let talk = move || {
                let (server, keys, seats, on_error) = &*own;
                let stream = caller;
                // Also after a panic, or the seats would run out.
                let _gone = Stranger(seats, &stream);
                // An error here ends the connection. The device tries again.
                drop(server.talk(&stream, keys, seats, on_error));
            };
            if let Err(e) = thread::Builder::new().spawn(talk) {
                shared.2.forget(&stream);
                shared.3(&Error::relay(e));
            }
        }
    }

    /// Begins a new run. If the file was restored from a backup, this is what gives it away.
    fn start(&self) -> Result<(), Error> {
        let run = random::<16>()?;
        self.write(|tx| {
            // One that never gave out a version is replaced.
            tx.execute(
                "INSERT OR REPLACE INTO runs (first, run) SELECT last + 1, ?1 FROM relay",
                [run],
            )?;
            Ok(())
        })
    }

    fn talk(
        &self,
        stream: &Arc<TcpStream>,
        (secret, public): &(SecretKey, PublicKey),
        seats: &Seats,
        on_error: &impl Fn(&Error),
    ) -> Result<(), Error> {
        let (mut channel, device) = Channel::accept(stream.clone(), secret, public)?;
        if !self.knows(&device).inspect_err(on_error)? {
            return channel.send(&write_welcome(None));
        }
        self.write(|tx| settle(tx, &device)).inspect_err(on_error)?;
        let Some(_seat) = seats.take(device) else {
            return Ok(());
        };
        seats.forget(stream);
        channel.send(&write_welcome(Some(now_ms())))?;
        let report = |error: &Error| {
            if !matches!(
                error,
                Error::NotAllowed
                    | Error::NameTaken
                    | Error::Expired
                    | Error::InvalidCode
                    | Error::InvalidName(_)
                    | Error::TooLarge
                    | Error::TooManyDevices
            ) {
                on_error(error);
            }
        };
        let max = match space_of(&self.lock(), &device) {
            Ok(_) => MAX_MESSAGE,
            Err(_) => MAX_GUEST_MESSAGE,
        };
        loop {
            let request = match Request::read(&channel.receive(IDLE, max)?) {
                Err(Error::UnknownFormat) => {
                    channel.send(UNKNOWN_REQUEST)?;
                    continue;
                }
                request => request?,
            };
            let (reply, removed) = match request {
                Request::Pull(known, since) => {
                    let page = self.pull(&device, &known, since).inspect_err(report);
                    (write_reply(&page), matches!(page, Err(Error::NotAllowed)))
                }
                Request::Push(known, records) => {
                    let receipt = self.push(&device, &known, &records).inspect_err(report);
                    let removed = matches!(receipt, Err(Error::NotAllowed));
                    (write_reply(&receipt), removed)
                }
                Request::Order(order) => {
                    let list = self.obey(&device, order).inspect_err(report);
                    let removed = matches!(list, Err(Error::NotAllowed));
                    (write_reply(&list.map(|list| Some(List(list)))), removed)
                }
            };
            channel.send(&reply?)?;
            if removed {
                return Ok(());
            }
        }
    }

    /// Whether the caller may say anything at all. Every request checks for itself what it needs.
    fn knows(&self, caller: &PublicKey) -> Result<bool, Error> {
        let conn = self.lock();
        let sql = "SELECT EXISTS (SELECT 1 FROM devices WHERE key = ?1)
             OR EXISTS (SELECT 1 FROM recovery WHERE key = ?1)";
        let known = conn.query_row(sql, [caller], |row| row.get(0))?;
        Ok(known
            || self
                .invite(|invite| invite.guest == *caller, |_| ())
                .is_ok())
    }

    /// Finds an invite that has not expired.
    fn invite<R>(
        &self,
        which: impl Fn(&Invite) -> bool,
        f: impl FnOnce(&mut Invite) -> R,
    ) -> Result<R, Error> {
        let mut invites = lock(&self.0.invites);
        invites.retain(|invite| invite.until > Instant::now());
        let invite = invites.iter_mut().find(|invite| which(invite));
        invite.map(f).ok_or(Error::Expired)
    }

    #[allow(clippy::too_many_lines)]
    fn obey(&self, caller: &PublicKey, order: Order) -> Result<Vec<Vec<u8>>, Error> {
        let some = |bytes: &mut Vec<u8>| (!bytes.is_empty()).then(|| bytes.clone());
        let list = |item: Option<Vec<u8>>| item.into_iter().collect();
        match order {
            Order::Ask(request) => {
                let taken = self.invite(
                    |invite| invite.guest == *caller,
                    |invite| {
                        if invite.request.is_empty() && request.len() <= MAX_NOTE {
                            invite.request.clone_from(&request);
                        }
                        // The same one again means that the answer got lost.
                        invite.request == request
                    },
                )?;
                return taken.then(Vec::new).ok_or(Error::Expired);
            }
            Order::Answer => {
                let mine = |invite: &Invite| invite.guest == *caller;
                return self.invite(mine, |i| some(&mut i.answer)).map(list);
            }
            _ => {}
        }
        self.write(|tx| {
            if matches!(order, Order::Sealed | Order::Recover(..)) {
                return recover(tx, caller, &order);
            }
            let space = manager(tx, caller)?;
            let from =
                |guest| move |invite: &Invite| invite.guest == guest && invite.space == space;
            match order {
                Order::Devices => {
                    let sql = "SELECT name FROM devices WHERE space = ?1 AND name <> ''
                         ORDER BY key <> ?2, name";
                    let mut names = tx.prepare(sql)?;
                    let names = names.query_map(params![space, caller], |row| {
                        row.get::<_, String>(0).map(String::into_bytes)
                    })?;
                    return Ok(names.collect::<Result<_, _>>()?);
                }
                Order::Remove(name) => {
                    let removed = remove(tx, space, &name)?;
                    return Ok(list(removed.then(Vec::new)));
                }
                Order::Alone => {
                    let others = "DELETE FROM devices WHERE space = ?1 AND key <> ?2";
                    tx.execute(others, params![space, caller])?;
                    let codes = "DELETE FROM recovery WHERE space = ?1 AND setter <> ?2";
                    tx.execute(codes, params![space, caller])?;
                    lock(&self.0.invites).retain(|invite| invite.space != space);
                }
                Order::Replace(key) => {
                    replace(tx, space, caller, &key)?;
                    lock(&self.0.invites).retain(|invite| invite.space != space);
                }
                Order::Invite(guest) => {
                    let mut invites = lock(&self.0.invites);
                    invites.retain(|invite| invite.until > Instant::now());
                    let mut places = 0..invites.len();
                    let oldest = places.find(|at| invites[*at].space == space);
                    let count = invites.iter().filter(|invite| invite.space == space);
                    if let (Some(oldest), MAX_INVITES..) = (oldest, count.count()) {
                        invites.remove(oldest);
                    }
                    invites.push(Invite {
                        guest,
                        space,
                        until: Instant::now() + INVITE_TIME,
                        request: Vec::new(),
                        answer: Vec::new(),
                    });
                }
                Order::Request(guest) => {
                    return self.invite(from(guest), |i| some(&mut i.request)).map(list);
                }
                Order::Admit {
                    guest,
                    device,
                    name,
                    answer,
                } => {
                    self.invite(from(guest), |_| ())?;
                    if answer.len() > MAX_NOTE {
                        return Err(Error::TooLarge);
                    }
                    admit(tx, space, &device, &name, Rights::Manage)?;
                    self.invite(from(guest), |invite| invite.answer = answer)?;
                }
                Order::Deny(guest) => {
                    lock(&self.0.invites).retain(|invite| !from(guest)(invite));
                }
                Order::HasRecovery => {
                    let sql = "SELECT EXISTS (SELECT 1 FROM recovery WHERE space = ?1)";
                    let has: bool = tx.query_row(sql, [space], |row| row.get(0))?;
                    return Ok(list(has.then(Vec::new)));
                }
                Order::SetRecovery(key, sealed) => {
                    if sealed.len() > MAX_NOTE {
                        return Err(Error::TooLarge);
                    }
                    tx.execute("DELETE FROM recovery WHERE space = ?1", [space])?;
                    let added = tx.execute(
                        "INSERT INTO recovery (space, key, sealed, setter) VALUES (?1, ?2, ?3, ?4)
                         ON CONFLICT DO NOTHING",
                        params![space, key, sealed, caller],
                    )?;
                    if added == 0 {
                        return Err(Error::InvalidCode);
                    }
                }
                Order::Ask(_) | Order::Answer | Order::Sealed | Order::Recover(..) => {}
            }
            Ok(Vec::new())
        })
    }

    pub(crate) fn pull(
        &self,
        device: &PublicKey,
        known: &Checkpoint,
        since: u64,
    ) -> Result<Option<Page>, Error> {
        let mut conn = self.lock();
        let tx = conn.transaction()?;
        let space = space_of(&tx, device)?;
        let Some(newest) = newest(&tx, space, known)? else {
            return Ok(None);
        };
        let mut found = tx.prepare(
            "SELECT row, version, data FROM records WHERE space = ?1 AND version > ?2
             ORDER BY version",
        )?;
        let mut found = found.query(params![space, i64::try_from(since).unwrap_or(i64::MAX)])?;
        let (mut records, mut bytes, mut more) = (Vec::new(), 0, false);
        while let Some(row) = found.next()? {
            let data: Vec<u8> = row.get(2)?;
            bytes += data.len();
            if !records.is_empty() && (records.len() == BATCH_RECORDS || bytes > BATCH_BYTES) {
                more = true;
                break;
            }
            records.push(Download {
                row: row.get(0)?,
                version: row.get(1)?,
                data,
            });
        }
        Ok(Some(Page {
            newest,
            records,
            more,
        }))
    }

    pub(crate) fn push(
        &self,
        device: &PublicKey,
        known: &Checkpoint,
        records: &[Upload],
    ) -> Result<Option<Receipt>, Error> {
        self.write(|tx| {
            let space = space_of(tx, device)?;
            let Some(before) = newest(tx, space, known)? else {
                return Ok(None);
            };
            let manages = manager(tx, device).is_ok();
            let open = (!manages).then(|| Secrets::new(&Key::none()));
            let answers = records
                .iter()
                .map(|record| put(tx, space, record, open.as_ref()))
                .collect::<Result<_, _>>()?;
            // What was just stored is newer than anything that `known` could be compared with.
            let newest = newest(tx, space, &Checkpoint::default())?.unwrap_or(before);
            Ok(Some(Receipt { newest, answers }))
        })
    }
}

/// The space that a device belongs to.
fn space_of(conn: &Connection, device: &PublicKey) -> Result<i64, Error> {
    let sql = "SELECT space FROM devices WHERE key = ?1";
    let space = conn.query_row(sql, [device], |row| row.get(0)).optional()?;
    space.ok_or(Error::NotAllowed)
}

/// The space whose devices the caller may manage.
fn manager(conn: &Connection, caller: &PublicKey) -> Result<i64, Error> {
    let sql = "SELECT space FROM devices WHERE key = ?1 AND manages";
    let space = conn.query_row(sql, [caller], |row| row.get(0)).optional()?;
    space.ok_or(Error::NotAllowed)
}

/// Another device shows the name when it asks whether to let this one in.
pub fn check_name(name: &str) -> Result<(), Error> {
    // These join letters and pictures, so names may need them. Alone they are invisible.
    let joiner = |c| matches!(c, '\u{200c}' | '\u{200d}');
    let visible = name.contains(|c: char| !c.is_whitespace() && !joiner(c));
    let trimmed = name.trim() == name;
    // Others that nobody sees could turn the text around.
    let hidden = |c: char| {
        c.is_control()
            || matches!(c, '\u{ad}' | '\u{34f}' | '\u{61c}' | '\u{115f}'..='\u{1160}'
                | '\u{17b4}'..='\u{17b5}' | '\u{180b}'..='\u{180f}' | '\u{200b}'
                | '\u{200e}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}'
                | '\u{2800}' | '\u{3164}' | '\u{feff}' | '\u{ffa0}' | '\u{e0000}'..='\u{e0fff}')
    };
    let fine = visible && trimmed && name.len() <= MAX_NAME && !name.contains(hidden);
    fine.then_some(())
        .ok_or_else(|| Error::InvalidName(name.to_owned()))
}

/// Lets a device in. Doing it again changes nothing.
fn admit(
    tx: &Transaction<'_>,
    space: i64,
    key: &PublicKey,
    name: &str,
    rights: Rights,
) -> Result<(), Error> {
    check_name(name)?;
    let sql = "SELECT count(*) FROM devices WHERE space = ?1 AND key <> ?2";
    let others = tx.query_row(sql, params![space, key], |row| row.get::<_, usize>(0))?;
    if others >= MAX_DEVICES {
        return Err(Error::TooManyDevices);
    }
    tx.execute(
        "INSERT INTO devices (key, space, name, manages) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT DO NOTHING",
        params![key, space, name, rights == Rights::Manage],
    )?;
    let sql = "SELECT EXISTS (SELECT 1 FROM devices WHERE key = ?1 AND space = ?2 AND name = ?3)";
    let there: bool = tx.query_row(sql, params![key, space, name], |row| row.get(0))?;
    there.then_some(()).ok_or(Error::NameTaken)
}

/// Returns false if there is none with that name. A recovery code that the device set goes with it, or it
/// could use that to come back. One without a setter was used already, and may be that of this device too.
fn remove(tx: &Transaction<'_>, space: i64, name: &str) -> Result<bool, Error> {
    let sql = "SELECT key FROM devices WHERE space = ?1 AND name = ?2 AND name <> ''";
    let key = tx.query_row(sql, params![space, name], |row| row.get(0));
    let key: Option<PublicKey> = key.optional()?;
    let Some(key) = key else {
        return Ok(false);
    };
    let sql = "DELETE FROM recovery WHERE space = ?1 AND setter IN (?2, X'')";
    tx.execute(sql, params![space, key])?;
    // Including the key that was about to take the place of this one.
    let sql = "DELETE FROM devices WHERE key = ?1 OR replaces = ?1";
    tx.execute(sql, [key])?;
    Ok(true)
}

/// If `caller` is a key that was sent with [`Order::Replace`], it takes the place of the old one. The
/// device uses it only after saving it, so it no longer needs the old one.
fn settle(tx: &Transaction<'_>, caller: &PublicKey) -> Result<(), Error> {
    let sql = "SELECT old.key, old.name FROM devices new JOIN devices old ON old.key = new.replaces
         WHERE new.key = ?1";
    let old = tx.query_row(sql, [caller], |row| Ok((row.get(0)?, row.get(1)?)));
    let old: Option<(PublicKey, String)> = old.optional()?;
    let Some((old, name)) = old else {
        return Ok(());
    };
    tx.execute("DELETE FROM devices WHERE key = ?1", [old])?;
    let sql = "UPDATE devices SET name = ?2, replaces = NULL WHERE key = ?1";
    tx.execute(sql, params![caller, name])?;
    let sql = "UPDATE recovery SET setter = ?1 WHERE setter = ?2";
    tx.execute(sql, params![caller, old])?;
    Ok(())
}

/// What the holder of a recovery code may do.
fn recover(tx: &Transaction<'_>, caller: &PublicKey, order: &Order) -> Result<Vec<Vec<u8>>, Error> {
    let sql = "SELECT space, sealed FROM recovery WHERE key = ?1";
    let found = tx.query_row(sql, [caller], |row| Ok((row.get(0)?, row.get(1)?)));
    let (space, sealed): (i64, _) = found.optional()?.ok_or(Error::NotAllowed)?;
    let Order::Recover(device, name) = order else {
        return Ok(vec![sealed]);
    };
    // The new phone may well have the name of the lost one. If it is there already, it only asks again.
    if space_of(tx, device).is_err() {
        // The code must outlast the old device, because an answer that gets lost makes this one ask again.
        let sql = "UPDATE recovery SET setter = ?2 WHERE space = ?1";
        tx.execute(sql, params![space, device])?;
        remove(tx, space, name)?;
        // The relay cannot tell whether a lost device used the code to let in one that stays. So it
        // belongs to nobody now, and goes with the next device that is removed.
        tx.execute("UPDATE recovery SET setter = X'' WHERE space = ?1", [space])?;
    }
    admit(tx, space, device, name, Rights::Manage)?;
    Ok(Vec::new())
}

/// Moves `device` to a new space and deletes the old one. With the old space used again, other devices
/// would not notice that it lacks what they sent.
///
/// `key` is for `device` too. Both work until it is used, because the answer to this may get lost.
fn replace(
    tx: &Transaction<'_>,
    old: i64,
    device: &PublicKey,
    key: &PublicKey,
) -> Result<(), Error> {
    let sql = "SELECT name FROM spaces WHERE id = ?1";
    let name: String = tx.query_row(sql, [old], |row| row.get(0))?;
    // No other space has an empty name. The number is higher than that of any other.
    tx.execute("INSERT INTO spaces (name) VALUES ('')", [])?;
    let new = tx.last_insert_rowid();
    let sql = "UPDATE devices SET space = ?1 WHERE key = ?2";
    tx.execute(sql, params![new, device])?;
    for table in ["records", "recovery", "devices"] {
        tx.execute(&format!("DELETE FROM {table} WHERE space = ?1"), [old])?;
    }
    tx.execute("DELETE FROM spaces WHERE id = ?1", [old])?;
    let sql = "UPDATE spaces SET name = ?2 WHERE id = ?1";
    tx.execute(sql, params![new, name])?;
    let sql =
        "INSERT INTO devices (key, space, name, manages, replaces) VALUES (?1, ?2, '', 1, ?3)";
    tx.execute(sql, params![key, new, device])?;
    Ok(())
}

/// How far `space` has counted, or `None` if it never gave out `known`.
fn newest(conn: &Connection, space: i64, known: &Checkpoint) -> Result<Option<Checkpoint>, Error> {
    let version = conn.query_row(
        "SELECT ifnull(max(version), 0) FROM records WHERE space = ?1",
        [space],
        |row| row.get::<_, u64>(0),
    )?;
    // Another space needs other runs, or a device that moves there would not notice.
    let run = |version: u64| {
        let sql = "SELECT run FROM runs WHERE first <= ?1 ORDER BY first DESC LIMIT 1";
        let run = conn.query_row(sql, [version], |row| row.get::<_, [u8; 16]>(0));
        let own = |run: [u8; 16]| {
            let mut own = [0; 16];
            let both = [&run[..], &space.to_be_bytes()].concat();
            own.copy_from_slice(&blake3::hash(&both).as_bytes()[..16]);
            own
        };
        run.optional().map(|run| run.map(own))
    };
    if known.version > version || (known.version > 0 && run(known.version)? != Some(known.run)) {
        return Ok(None);
    }
    let run = run(version)?.unwrap_or_default();
    Ok(Some(Checkpoint { run, version }))
}

/// Stores a record if it replaces the version that is there. `open` is for a device that may only send
/// unencrypted records. Anyone can tell those by their checksum, which needs no key.
fn put(
    tx: &Transaction<'_>,
    space: i64,
    record: &Upload,
    open: Option<&Secrets>,
) -> Result<Answer, Error> {
    let old: Option<(u64, usize)> = tx
        .query_row(
            "SELECT version, length(data) FROM records WHERE space = ?1 AND row = ?2",
            params![space, record.row],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if old.map_or(0, |(version, _)| version) != record.replaces {
        return Ok(Answer::Outdated);
    }
    if let Some(open) = open {
        let sql = "SELECT data FROM records WHERE space = ?1 AND row = ?2";
        let old = tx.query_row(sql, params![space, record.row], |row| row.get(0));
        let old: Option<Vec<u8>> = old.optional()?;
        if [old.as_ref(), Some(&record.data)]
            .into_iter()
            .flatten()
            .any(|data| open.open(&record.row, data).is_err())
        {
            return Ok(Answer::Refused);
        }
    }
    // A larger one would not fit in an answer, and no other device could go past it.
    if record.data.len() > MAX_UPLOAD {
        return Ok(Answer::Refused);
    }
    let before = old.map_or(0, |(_, len)| len + RECORD_COST);
    let after = record.data.len() + RECORD_COST;
    let sql = "SELECT bytes FROM spaces WHERE id = ?1";
    let bytes = tx.query_row(sql, [space], |row| row.get::<_, usize>(0))?;
    let bytes = bytes.saturating_sub(before) + after;
    // One that gets smaller always fits, so that there is a way out.
    if after > before && bytes > MAX_SPACE_BYTES {
        return Ok(Answer::Refused);
    }
    let sql = "UPDATE spaces SET bytes = ?2 WHERE id = ?1";
    tx.execute(sql, params![space, bytes])?;
    let sql = "UPDATE relay SET last = last + 1 RETURNING last";
    let version = tx.query_row(sql, [], |row| row.get(0))?;
    tx.execute(
        "INSERT OR REPLACE INTO records (space, row, version, data) VALUES (?1, ?2, ?3, ?4)",
        params![space, record.row, version, record.data],
    )?;
    Ok(Answer::Stored(version))
}

/// Whether the caller hung up before the connection was accepted.
const fn gone(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::Interrupted
    )
}

/// Who is connected right now.
#[derive(Default)]
struct Seats {
    /// Oldest first. All but the last [`MAX_STRANGERS`] were hung up on, and their threads are ending.
    strangers: Mutex<Vec<Arc<TcpStream>>>,
    left: Condvar,
    devices: Mutex<Vec<PublicKey>>,
}

struct Seat<'a>(&'a Seats, PublicKey);

struct Stranger<'a>(&'a Seats, &'a Arc<TcpStream>);

impl Drop for Stranger<'_> {
    fn drop(&mut self) {
        self.0.forget(self.1);
    }
}

impl Seats {
    /// Hangs up on the oldest stranger if there are too many. Waits if many of those are still ending.
    fn welcome(&self, stranger: &Arc<TcpStream>) {
        let mut strangers = lock(&self.strangers);
        while strangers.len() >= 2 * MAX_STRANGERS {
            strangers = self
                .left
                .wait(strangers)
                .unwrap_or_else(PoisonError::into_inner);
        }
        if let Some(oldest) = strangers.len().checked_sub(MAX_STRANGERS) {
            // Its thread notices and ends.
            drop(strangers[oldest].shutdown(Shutdown::Both));
        }
        strangers.push(stranger.clone());
    }

    fn forget(&self, stranger: &Arc<TcpStream>) {
        lock(&self.strangers).retain(|other| !Arc::ptr_eq(other, stranger));
        self.left.notify_one();
    }

    /// `None` if the device has too many connections.
    fn take(&self, device: PublicKey) -> Option<Seat<'_>> {
        let mut taken = lock(&self.devices);
        (taken.iter().filter(|seat| **seat == device).count() < MAX_CONNECTIONS).then(|| {
            taken.push(device);
            Seat(self, device)
        })
    }
}

impl Drop for Seat<'_> {
    fn drop(&mut self) {
        let mut taken = lock(&self.0.devices);
        if let Some(at) = taken.iter().position(|seat| *seat == self.1) {
            taken.swap_remove(at);
        }
    }
}

/// A panic leaves nothing half done: a transaction is rolled back, and the lists change in one step.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl fmt::Debug for RelayServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelayServer").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Read as _;

    use super::*;
    use crate::id::TEST_CLOCK;
    use crate::simulation::{TestRelay, simulate};
    use crate::store::RowId;
    use crate::sync::Transport;

    const TABLES: [&str; 4] = ["relay", "runs", "spaces", "records"];

    /// The storage of a real relay, without the network.
    #[derive(Clone)]
    struct Local(RelayServer, PublicKey);

    fn local() -> Result<Local, Error> {
        let server = RelayServer::in_memory()?;
        server.start()?;
        server.add_device("todo", "phone", "localhost:1", Rights::Manage)?;
        let key = "SELECT key FROM devices";
        let key = server.lock().query_row(key, [], |row| row.get(0))?;
        Ok(Local(server, key))
    }

    impl Transport for Local {
        fn pull(&mut self, known: &Checkpoint, since: u64) -> Result<Option<Page>, Error> {
            self.0.pull(&self.1, known, since)
        }

        fn push(&mut self, known: &Checkpoint, all: &[Upload]) -> Result<Option<Receipt>, Error> {
            self.0.push(&self.1, known, all)
        }
    }

    impl TestRelay for Local {
        type Backup = ();

        fn backup(&self) -> Result<(), Error> {
            let conn = self.0.lock();
            for table in TABLES {
                conn.execute_batch(&format!(
                    "DROP TABLE IF EXISTS temp.old_{table};
                     CREATE TEMP TABLE old_{table} AS SELECT * FROM main.{table};"
                ))?;
            }
            Ok(())
        }

        fn restore(&self, (): &()) -> Result<(), Error> {
            let copy = TABLES.map(|table| {
                format!(
                    "DELETE FROM main.{table};
                     INSERT INTO main.{table} SELECT * FROM temp.old_{table};"
                )
            });
            self.0.lock().execute_batch(&format!(
                "BEGIN IMMEDIATE; PRAGMA defer_foreign_keys = ON; {} COMMIT;",
                copy.concat()
            ))?;
            self.start()
        }

        fn start(&self) -> Result<(), Error> {
            self.0.start()
        }

        fn data(&self) -> Result<BTreeMap<RowId, Vec<u8>>, Error> {
            let conn = self.0.lock();
            let mut found = conn.prepare("SELECT row, data FROM records")?;
            let found = found.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
            Ok(found.collect::<Result<_, _>>()?)
        }
    }

    #[test]
    fn devices_lose_nothing_with_the_real_storage_either() -> Result<(), Error> {
        simulate(160, local)
    }

    fn upload(row: u8, replaces: u64, len: usize) -> Upload {
        Upload {
            row: [row; 16],
            replaces,
            data: vec![0; len],
        }
    }

    fn offer(relay: &mut Local, records: &[Upload]) -> Result<Vec<Answer>, Error> {
        let receipt = relay.push(&Checkpoint::default(), records)?;
        Ok(receipt.ok_or(Error::Busy)?.answers)
    }

    #[test]
    fn a_full_space_takes_only_what_makes_it_smaller() -> Result<(), Error> {
        let relay = &mut local()?;
        let stored = offer(relay, &[upload(1, 0, 500), upload(2, 0, 0)])?;
        assert_eq!(stored, [Answer::Stored(1), Answer::Stored(2)]);
        let bytes = "SELECT bytes FROM spaces";
        let bytes = |relay: &Local| relay.0.lock().query_row(bytes, [], |row| row.get(0));
        assert_eq!(bytes(relay), Ok(500 + 2 * RECORD_COST));

        let full = "UPDATE spaces SET bytes = ?1";
        relay.0.lock().execute(full, [MAX_SPACE_BYTES])?;
        let more = [upload(3, 0, 0), upload(1, 1, 501), upload(1, 1, 400)];
        let answers = [Answer::Refused, Answer::Refused, Answer::Stored(3)];
        assert_eq!(offer(relay, &more)?, answers);
        assert_eq!(bytes(relay), Ok(MAX_SPACE_BYTES - 100));
        Ok(())
    }

    #[test]
    fn a_device_without_a_key_cannot_touch_encrypted_records() -> Result<(), Error> {
        let mut phone = local()?;
        let gallery = [3; 32];
        let space = space_of(&phone.0.lock(), &phone.1)?;
        phone
            .0
            .write(|tx| admit(tx, space, &gallery, "gallery", Rights::SyncOnly))?;
        let mut gallery = Local(phone.0.clone(), gallery);
        let (own, none) = (Secrets::new(&Key::generate()?), Secrets::new(&Key::none()));
        let upload = |secrets: &Secrets, row, replaces, text: &[u8]| {
            let (row, data) = ([row; 16], secrets.seal(&[row; 16], text)?);
            Ok::<_, Error>(Upload {
                row,
                replaces,
                data,
            })
        };
        let from_phone = [upload(&own, 1, 0, b"note")?, upload(&none, 2, 0, b"photo")?];
        offer(&mut phone, &from_phone)?;
        let tried = [
            upload(&none, 1, 1, b"")?,
            upload(&own, 2, 2, b"photo")?,
            upload(&own, 3, 0, b"note")?,
            upload(&none, 2, 2, b"photo 2")?,
            upload(&none, 4, 0, b"photo 3")?,
        ];
        let refused = [Answer::Refused; 3];
        let answers = offer(&mut gallery, &tried)?;
        assert_eq!(answers[..3], refused);
        assert_eq!(answers[3..], [Answer::Stored(3), Answer::Stored(4)]);
        assert_eq!(phone.data()?[&[1; 16]], from_phone[0].data);
        // The phone may replace anything.
        assert_eq!(offer(&mut phone, &tried[..1])?, [Answer::Stored(5)]);
        Ok(())
    }

    #[test]
    fn a_page_ends_after_a_mebibyte_or_a_single_large_record() -> Result<(), Error> {
        let relay = &mut local()?;
        let large = 700 * 1024;
        for row in 1..=3 {
            offer(relay, &[upload(row, 0, large)])?;
        }
        offer(relay, &[upload(4, 0, 3 * 1024 * 1024)])?;
        for since in 0..4 {
            let page = relay.pull(&Checkpoint::default(), since)?;
            let page = page.ok_or(Error::Busy)?;
            assert_eq!((page.records.len(), page.more), (1, since < 3));
        }
        // Numbers that no relay gives out are no reason to fail.
        let page = relay.pull(&Checkpoint::default(), u64::MAX)?;
        assert_eq!(page.ok_or(Error::Busy)?.records, []);
        let version = u64::MAX;
        let known = Checkpoint {
            run: [0; 16],
            version,
        };
        assert_eq!(relay.pull(&known, 0)?, None);
        assert_eq!(offer(relay, &[upload(4, version, 0)])?, [Answer::Outdated]);
        Ok(())
    }

    #[test]
    fn a_device_with_a_wrong_clock_does_not_sync() -> Result<(), Error> {
        let Local(server, _) = local()?;
        let listener = TcpListener::bind("127.0.0.1:0").map_err(Error::relay)?;
        let address = listener.local_addr().map_err(Error::relay)?.to_string();
        let link = server.add_device("todo", "laptop", &address, Rights::Manage)?;
        thread::spawn(move || server.serve(&listener, |e| eprintln!("{e}")).map(drop));

        // Only this thread's clock is wrong, so the relay keeps the real time.
        let (now, minute) = (now_ms(), 60_000);
        for (clock, fine) in [
            (now, true),
            (now + 9 * minute, true),
            (now - 9 * minute, true),
            (now + 11 * minute, false),
            (now - 11 * minute, false),
        ] {
            TEST_CLOCK.set(Some(clock));
            let mut relay = crate::relay::Relay::new(link.as_str())?;
            match relay.pull(&Checkpoint::default(), 0) {
                Ok(_) if fine => {}
                Err(e @ Error::WrongClock { device, .. }) if !fine && device == clock => {
                    let way = if clock > now { "ahead of" } else { "behind" };
                    assert!(e.to_string().contains(way), "{e}");
                }
                result => return Err(Error::relay(format!("{clock}: {result:?}"))),
            }
        }
        TEST_CLOCK.set(None);
        Ok(())
    }

    #[test]
    fn a_record_that_would_not_fit_in_an_answer_is_refused() -> Result<(), Error> {
        let relay = &mut local()?;
        let records = [upload(1, 0, MAX_UPLOAD + 1), upload(2, 0, MAX_UPLOAD)];
        let answers = [Answer::Refused, Answer::Stored(1)];
        assert_eq!(offer(relay, &records)?, answers);
        let page = relay.pull(&Checkpoint::default(), 0);
        assert!(write_reply(&page)?.len() < crate::channel::MAX_MESSAGE);
        Ok(())
    }

    #[test]
    fn everyone_can_do_only_what_is_theirs() -> Result<(), Error> {
        let Local(server, phone) = local()?;
        let (guest, holder, server_only, stranger) = ([1; 32], [2; 32], [3; 32], [4; 32]);
        let space = space_of(&server.lock(), &phone)?;
        server.write(|tx| admit(tx, space, &server_only, "server", Rights::SyncOnly))?;
        let other = "SELECT key FROM devices WHERE name = 'other'";
        server.add_device("work", "other", "localhost:1", Rights::Manage)?;
        let other = server.lock().query_row(other, [], |row| row.get(0))?;
        server.obey(&phone, Order::Invite(guest))?;
        server.obey(&phone, Order::SetRecovery(holder, vec![7]))?;

        let manage: [fn() -> Order; 10] = [
            || Order::Devices,
            || Order::Remove("phone".into()),
            || Order::Replace([9; 32]),
            || Order::Invite([9; 32]),
            || Order::Request([1; 32]),
            || Order::Admit {
                guest: [1; 32],
                device: [9; 32],
                name: "thief".into(),
                answer: vec![1],
            },
            || Order::Deny([1; 32]),
            || Order::HasRecovery,
            || Order::SetRecovery([9; 32], vec![1]),
            || Order::Alone,
        ];
        for caller in [guest, holder, server_only, stranger] {
            for order in manage {
                let result = server.obey(&caller, order());
                assert!(matches!(result, Err(Error::NotAllowed)), "{result:?}");
            }
        }
        for caller in [guest, holder, stranger] {
            let known = Checkpoint::default();
            assert!(matches!(
                server.pull(&caller, &known, 0),
                Err(Error::NotAllowed)
            ));
            let pushed = server.push(&caller, &known, &[upload(1, 0, 1)]);
            assert!(matches!(pushed, Err(Error::NotAllowed)));
        }
        for caller in [phone, guest, server_only, stranger] {
            for order in [Order::Sealed, Order::Recover([9; 32], "thief".into())] {
                let result = server.obey(&caller, order);
                assert!(matches!(result, Err(Error::NotAllowed)), "{result:?}");
            }
        }
        for caller in [phone, holder, server_only, stranger] {
            for order in [Order::Ask(vec![1]), Order::Answer] {
                let result = server.obey(&caller, order);
                assert!(matches!(result, Err(Error::Expired)), "{result:?}");
            }
        }
        // The answer may get lost, so doing it twice must be the same as once.
        for _ in 0..2 {
            server.obey(&holder, Order::Recover([6; 32], "tablet".into()))?;
            assert!(server.knows(&holder)? && server.knows(&[6; 32])?);
        }
        assert!(server.remove_device("todo", "tablet")?);
        assert!(!server.knows(&holder)?);
        server.obey(&phone, Order::SetRecovery(holder, vec![7]))?;
        // Another space of the same relay cannot meddle either.
        server.obey(&guest, Order::Ask(vec![5]))?;
        for order in [Order::Request(guest), manage[5]()] {
            let result = server.obey(&other, order);
            assert!(matches!(result, Err(Error::Expired)), "{result:?}");
        }
        server.obey(&other, Order::Deny(guest))?;
        let removed = server.obey(&other, Order::Remove("phone".into()))?;
        assert_eq!(removed, [[0_u8; 0]; 0]);
        assert_eq!(server.obey(&phone, Order::Request(guest))?, [[5]]);
        for known in [phone, guest, holder, server_only, other] {
            assert!(server.knows(&known)?);
        }
        assert!(!server.knows(&stranger)?);

        // A code that another device has set goes with that device.
        server.obey(&phone, Order::Alone)?;
        for gone in [guest, server_only] {
            assert!(!server.knows(&gone)?);
        }
        assert!(server.knows(&phone)? && server.knows(&holder)? && server.knows(&other)?);
        server.write(|tx| admit(tx, space, &server_only, "thief", Rights::Manage))?;
        server.obey(&server_only, Order::SetRecovery(holder, vec![7]))?;
        server.obey(&phone, Order::Alone)?;
        assert!(!server.knows(&holder)?);
        server.obey(&phone, Order::Invite(guest))?;

        // Replacing the space shuts out everyone who had anything to do with the old one.
        server.obey(&phone, Order::Replace([8; 32]))?;
        for gone in [guest, holder, server_only] {
            assert!(!server.knows(&gone)?);
        }
        assert!(server.knows(&phone)? && server.knows(&other)?);
        assert_eq!(server.obey(&phone, Order::Devices)?, [b"phone"]);

        // The old key ends when the new one is used, not before.
        server.write(|tx| settle(tx, &phone))?;
        assert!(server.knows(&phone)?);
        server.write(|tx| settle(tx, &[8; 32]))?;
        assert!(!server.knows(&phone)?);
        assert_eq!(server.obey(&[8; 32], Order::Devices)?, [b"phone"]);
        // Removing the device in between removes both of its keys.
        server.obey(&[8; 32], Order::Replace([7; 32]))?;
        assert_eq!(server.devices()?.len(), 2);
        assert!(server.remove_device("todo", "phone")?);
        assert!(!server.knows(&[8; 32])? && !server.knows(&[7; 32])?);
        Ok(())
    }

    #[test]
    fn an_invite_is_used_once_and_does_not_last() -> Result<(), Error> {
        let Local(server, phone) = local()?;
        let ask = |guest, what: &[u8]| server.obey(&[guest; 32], Order::Ask(what.to_vec()));
        for guest in 0..=MAX_INVITES {
            let guest = u8::try_from(guest).unwrap_or(0);
            server.obey(&phone, Order::Invite([guest; 32]))?;
        }
        // The first had to go for the last.
        assert!(matches!(ask(0, &[1]), Err(Error::Expired)));
        ask(1, &[1])?;
        ask(1, &[1])?;
        assert!(matches!(ask(1, &[2]), Err(Error::Expired)));
        assert!(matches!(ask(2, &[2; MAX_NOTE + 1]), Err(Error::Expired)));
        assert_eq!(server.obey(&phone, Order::Request([1; 32]))?, [[1]]);
        for invite in lock(&server.0.invites).iter_mut() {
            invite.until = Instant::now();
        }
        assert!(!server.knows(&[1; 32])?);
        let result = server.obey(&phone, Order::Request([1; 32]));
        assert!(matches!(result, Err(Error::Expired)));
        Ok(())
    }

    #[test]
    fn a_space_has_room_for_a_limited_number_of_devices() -> Result<(), Error> {
        let Local(server, _) = local()?;
        let add = |name: &str| server.add_device("todo", name, "localhost:1", Rights::Manage);
        for n in 1..MAX_DEVICES {
            add(&n.to_string())?;
        }
        assert!(matches!(add("one more"), Err(Error::TooManyDevices)));
        server.remove_device("todo", "phone")?;
        assert!(matches!(add("1"), Err(Error::NameTaken)));
        let long = "a".repeat(MAX_NAME + 1);
        for name in [
            "",
            " \u{200d}",
            "a\nb",
            "a\u{202e}b",
            "a\u{200b}",
            "\u{2028}a",
            "phone ",
            "\u{a0}phone",
            "phone\u{3164}",
            "\u{2800}",
            "phone\u{e0041}",
            &long,
        ] {
            let result = add(name);
            assert!(matches!(result, Err(Error::InvalidName(_))), "{name:?}");
            // It may end up in a log.
            assert!(result.is_err_and(|e| !e.to_string().contains(['\n', '\u{202e}'])));
        }
        add("one more").map(drop)
    }

    #[test]
    fn a_flood_of_strangers_waits_for_seats() -> Result<(), Error> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(Error::relay)?;
        let address = listener.local_addr().map_err(Error::relay)?;
        let (seats, mut callers) = (Arc::new(Seats::default()), Vec::new());
        let mut call = || -> Result<_, Error> {
            callers.push(TcpStream::connect(address).map_err(Error::relay)?);
            Ok(Arc::new(listener.accept().map_err(Error::relay)?.0))
        };
        let mut inside = Vec::new();
        for _ in 0..2 * MAX_STRANGERS {
            let stranger = call()?;
            // Set now, because macOS refuses it once the connection has ended.
            let wait = Some(Duration::from_millis(1));
            stranger.set_read_timeout(wait).map_err(Error::relay)?;
            seats.welcome(&stranger);
            inside.push(stranger);
        }
        let (one_more, free) = (call()?, seats.clone());
        let waits = thread::spawn(move || free.welcome(&one_more));
        thread::sleep(Duration::from_millis(100));
        assert!(!waits.is_finished());
        seats.forget(&inside[0]);
        assert!(waits.join().is_ok());

        // The oldest were hung up on, and the newest were not.
        let ended = |stranger: &Arc<TcpStream>| matches!((&**stranger).read(&mut [0]), Ok(0));
        assert!(inside[..=MAX_STRANGERS].iter().all(ended));
        assert!(!inside[MAX_STRANGERS + 1..].iter().any(ended));
        Ok(())
    }

    #[test]
    fn a_removed_device_does_not_keep_the_recovery_code() -> Result<(), Error> {
        let server = RelayServer::in_memory()?;
        server.start()?;
        let (removed, laptop, code) = ([1; 32], [2; 32], [3; 32]);
        server.write(|tx| {
            tx.execute("INSERT INTO spaces (name) VALUES ('todo')", [])?;
            let space = tx.last_insert_rowid();
            admit(tx, space, &removed, "removed", Rights::Manage)?;
            admit(tx, space, &laptop, "laptop", Rights::Manage)
        })?;
        server.obey(&removed, Order::SetRecovery(code, vec![0; 64]))?;
        // It must not pass its code on to a device that stays.
        server.obey(&code, Order::Recover(laptop, "laptop".into()))?;
        server.obey(&laptop, Order::Remove("removed".into()))?;
        let back = server.obey(&code, Order::Recover([4; 32], "back".into()));
        assert!(matches!(back, Err(Error::NotAllowed)), "{back:?}");

        // A new phone with the name of the old one may ask twice, because an answer can get lost.
        server.obey(&laptop, Order::SetRecovery(code, vec![0; 64]))?;
        for _ in 0..2 {
            server.obey(&code, Order::Recover(laptop, "laptop".into()))?;
            server.obey(&code, Order::Recover([6; 32], "laptop".into()))?;
        }
        server.obey(&code, Order::Recover(laptop, "laptop".into()))?;

        // Nor by removing that one first, which makes the code let it in again.
        let removed = [5; 32];
        for shut_out in [Order::Remove("removed".into()), Order::Alone] {
            server.write(|tx| {
                let space = space_of(tx, &laptop)?;
                admit(tx, space, &removed, "removed", Rights::Manage)
            })?;
            server.obey(&removed, Order::SetRecovery(code, vec![0; 64]))?;
            server.obey(&removed, Order::Remove("laptop".into()))?;
            for _ in 0..2 {
                server.obey(&code, Order::Recover(laptop, "laptop".into()))?;
            }
            server.obey(&laptop, shut_out)?;
            let back = server.obey(&code, Order::Recover([4; 32], "back".into()));
            assert!(matches!(back, Err(Error::NotAllowed)), "{back:?}");
        }
        Ok(())
    }

    #[test]
    fn seats_are_counted_for_each_device_and_given_back() {
        let seats = Seats::default();
        let mut taken: Vec<_> = (0..MAX_CONNECTIONS).map(|_| seats.take([1; 32])).collect();
        assert!(taken.iter().all(Option::is_some));
        assert!(seats.take([1; 32]).is_none());
        assert!(seats.take([2; 32]).is_some());
        taken.pop();
        assert!(seats.take([1; 32]).is_some());
        assert_eq!(lock(&seats.devices).len(), MAX_CONNECTIONS - 1);
    }
}
