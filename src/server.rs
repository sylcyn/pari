use core::convert::Infallible;
use core::fmt;
use std::io::ErrorKind;
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use zeroize::Zeroizing;

use crate::channel::{Channel, PublicKey, SecretKey, new_keys};
use crate::error::Error;
use crate::id::now_ms;
use crate::key::random;
use crate::relay::{Link, MAX_UPLOAD};
use crate::sqlite::{Kind, new_file, open};
use crate::sync::{
    Answer, BATCH_BYTES, BATCH_RECORDS, Checkpoint, Download, Page, Receipt, Upload,
};
use crate::wire::{Request, write_reply, write_welcome};

/// `records` has row IDs because SQLite would otherwise use a whole page for each record above 1,000
/// bytes. `last` is the newest version, and `runs` holds every start with the first version that it could
/// give out.
const FILE: Kind = Kind {
    // "SynR" in ASCII.
    application_id: 0x5379_6e52,
    format: 1,
    schema: "
CREATE TABLE relay (secret BLOB NOT NULL, public BLOB NOT NULL, last INTEGER NOT NULL);
CREATE TABLE runs (first INTEGER NOT NULL PRIMARY KEY, run BLOB NOT NULL);
CREATE TABLE spaces (id INTEGER NOT NULL PRIMARY KEY, name TEXT NOT NULL UNIQUE,
    bytes INTEGER NOT NULL DEFAULT 0);
CREATE TABLE devices (key BLOB NOT NULL PRIMARY KEY, space INTEGER NOT NULL REFERENCES spaces (id),
    name TEXT NOT NULL, UNIQUE (space, name)) WITHOUT ROWID;
CREATE TABLE records (space INTEGER NOT NULL REFERENCES spaces (id), row BLOB NOT NULL,
    version INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY (space, row));
CREATE UNIQUE INDEX record_versions ON records (space, version);",
};
/// Keeps a device from filling the disk. Every record counts for a little more than its size.
const MAX_SPACE_BYTES: usize = 1024 * 1024 * 1024;
const RECORD_COST: usize = 100;
/// How long a device may stay connected without asking for anything.
const IDLE: Duration = Duration::from_secs(60);
/// Callers that have not proved who they are, and connections of one device. When a new caller is one
/// too many, the oldest stranger has to go, so silent ones cannot keep devices out.
const MAX_STRANGERS: usize = 64;
const MAX_CONNECTIONS: usize = 8;

/// A relay that keeps its records in one file and serves devices over the network. The program
/// `syncato-relay` is made of it.
///
/// Every device belongs to a space and sees only the records in it. Clones are the same relay.
#[derive(Clone)]
pub struct RelayServer(Arc<Mutex<Connection>>);

/// A device that may use a relay.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RelayDevice {
    /// Devices in the same space sync with each other.
    pub space: String,
    /// What it was called when it was added.
    pub name: String,
}

impl RelayServer {
    /// Opens the file at `path`, or creates a new relay in it.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        Self::new(open(path.as_ref(), &FILE)?)
    }

    fn new(conn: Connection) -> Result<Self, Error> {
        let server = Self(Arc::new(Mutex::new(conn)));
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

    fn lock(&self) -> MutexGuard<'_, Connection> {
        lock(&self.0)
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
    /// The first device of a space creates it. `address` is where devices reach the relay, such as
    /// `home.example.net:7700`. It works while the relay is serving, also from another program.
    pub fn add_device(&self, space: &str, name: &str, address: &str) -> Result<Link, Error> {
        if [space, name].iter().any(|name| name.trim().is_empty()) {
            return Err(Error::relay("a space and a device need a name"));
        }
        let (secret, public) = new_keys()?;
        self.write(|tx| {
            let relay = tx.query_row("SELECT public FROM relay", [], |row| row.get(0))?;
            let link = Link::new(&relay, &secret, address)
                .map_err(|_| Error::relay("the address must look like home.example.net:7700"))?;
            tx.execute("INSERT OR IGNORE INTO spaces (name) VALUES (?1)", [space])?;
            let added = tx.execute(
                "INSERT INTO devices (key, space, name) SELECT ?1, id, ?3 FROM spaces
                 WHERE name = ?2 ON CONFLICT DO NOTHING",
                params![public, space, name],
            )?;
            if added == 0 {
                return Err(Error::relay(
                    "the space already has a device with that name",
                ));
            }
            Ok(link)
        })
    }

    /// Shuts a device out at once, also if it is connected. Returns false if there is none with that
    /// name.
    ///
    /// The device keeps what it has, including its [`Key`](crate::Key). The records stay on the
    /// relay, even if this was the last device of its space.
    pub fn remove_device(&self, space: &str, name: &str) -> Result<bool, Error> {
        self.write(|tx| {
            let removed = tx.execute(
                "DELETE FROM devices WHERE name = ?2
                 AND space = (SELECT id FROM spaces WHERE name = ?1)",
                [space, name],
            )?;
            Ok(removed > 0)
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
            "SELECT spaces.name, devices.name FROM devices JOIN spaces ON spaces.id = space
             ORDER BY spaces.name, devices.name",
        )?;
        let devices = devices.query_map([], |row| {
            Ok(RelayDevice {
                space: row.get(0)?,
                name: row.get(1)?,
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
        let secret = {
            let conn = self.lock();
            conn.query_row("SELECT secret FROM relay", [], |row| row.get(0))
                .map(Zeroizing::new)?
        };
        let shared = Arc::new((self.clone(), secret, Seats::default(), on_error));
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
            let (own, stream) = (shared.clone(), Arc::new(stream));
            let talk = move || {
                let (server, secret, seats, on_error) = &*own;
                seats.welcome(&stream);
                // An error here ends the connection. The device tries again.
                drop(server.talk(&stream, secret, seats, on_error));
                seats.forget(&stream);
            };
            if let Err(e) = thread::Builder::new().spawn(talk) {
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
        secret: &SecretKey,
        seats: &Seats,
        on_error: &impl Fn(&Error),
    ) -> Result<(), Error> {
        let (mut channel, device) = Channel::accept(stream.clone(), secret)?;
        if let Err(e) = space_of(&self.lock(), &device) {
            if !matches!(e, Error::NotAllowed) {
                on_error(&e);
                return Err(e);
            }
            return channel.send(&write_welcome(None));
        }
        let Some(_seat) = seats.take(device) else {
            return Ok(());
        };
        seats.forget(stream);
        channel.send(&write_welcome(Some(now_ms())))?;
        let report = |error: &Error| {
            if !matches!(error, Error::NotAllowed) {
                on_error(error);
            }
        };
        loop {
            let request = Request::read(&channel.receive(IDLE)?)?;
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
            };
            channel.send(&reply?)?;
            if removed {
                return Ok(());
            }
        }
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
            let answers = records
                .iter()
                .map(|record| put(tx, space, record))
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

/// Stores a record if it replaces the version that is there.
fn put(tx: &Transaction<'_>, space: i64, record: &Upload) -> Result<Answer, Error> {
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
    /// Oldest first.
    strangers: Mutex<Vec<Arc<TcpStream>>>,
    devices: Mutex<Vec<PublicKey>>,
}

struct Seat<'a>(&'a Seats, PublicKey);

impl Seats {
    fn welcome(&self, stranger: &Arc<TcpStream>) {
        let mut strangers = lock(&self.strangers);
        if strangers.len() >= MAX_STRANGERS {
            // Its thread notices and ends.
            drop(strangers.remove(0).shutdown(Shutdown::Both));
        }
        strangers.push(stranger.clone());
    }

    fn forget(&self, stranger: &Arc<TcpStream>) {
        lock(&self.strangers).retain(|other| !Arc::ptr_eq(other, stranger));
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
        let conn = Connection::open_in_memory()?;
        conn.execute_batch(FILE.schema)?;
        let server = RelayServer::new(conn)?;
        server.start()?;
        server.add_device("todo", "phone", "localhost:1")?;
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
        assert_eq!(bytes(relay), Ok(700));

        let full = "UPDATE spaces SET bytes = ?1";
        relay.0.lock().execute(full, [MAX_SPACE_BYTES])?;
        let more = [upload(3, 0, 0), upload(1, 1, 501), upload(1, 1, 400)];
        let answers = [Answer::Refused, Answer::Refused, Answer::Stored(3)];
        assert_eq!(offer(relay, &more)?, answers);
        assert_eq!(bytes(relay), Ok(MAX_SPACE_BYTES - 100));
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
        let link = server.add_device("todo", "laptop", &address)?;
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
