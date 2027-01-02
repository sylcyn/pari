use core::fmt;
use core::marker::PhantomData;
use core::ops::{Deref, DerefMut};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};

use zeroize::Zeroizing;

use crate::error::Error;
use crate::id::{Id, now_ms};
use crate::key::{Key, Secrets, random};
use crate::query::{Loaded, Query};
use crate::record::{MAX_RECORD_BYTES, Record, State};
use crate::store::{MemoryStore, Row, RowId, Rows, Store, Work};
use crate::sync::{Checkpoint, Line, Mark};
use crate::value::{Reader, Value, write_bytes, write_len};

/// Holds [`About`].
pub const ABOUT: RowId = [0; 16];

/// What happened to a record. See [`Pari::on_change`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Change {
    /// The record.
    pub id: Id,
    /// Its collection, as named in [`record!`](crate::record!).
    pub collection: String,
    /// What happened.
    pub kind: ChangeKind,
    /// Whether it came from another device, through [`Pari::sync_with`].
    pub from_sync: bool,
}

/// The kind of a [`Change`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ChangeKind {
    /// It is new.
    Added,
    /// At least one field changed.
    Updated,
    /// It was moved to the trash.
    Trashed,
    /// It was taken out of the trash.
    Restored,
    /// It was deleted forever.
    Deleted,
}

/// Each only gives way to a higher one.
const INTACT: u8 = 0;
const DAMAGED: u8 = 1;
const REPAIRED: u8 = 2;

type Hook = Arc<dyn Fn(&Pari, &Change) + Send + Sync>;

/// Lets one thread at a time use something. The standard mutex could hang if the same thread came back
/// for it, so that is an error instead.
struct Gate<T: ?Sized> {
    /// The thread that is inside.
    user: Mutex<Option<ThreadId>>,
    value: Mutex<T>,
}

impl<T> Gate<T> {
    const fn new(value: T) -> Self {
        Self {
            user: Mutex::new(None),
            value: Mutex::new(value),
        }
    }

    /// Whether this thread is using it.
    #[cfg(feature = "relay")]
    fn is_mine(&self) -> bool {
        *lock(&self.user) == Some(thread::current().id())
    }

    fn enter<R>(&self, f: impl FnOnce(&mut T) -> Result<R, Error>) -> Result<R, Error> {
        struct Leave<'a>(&'a Mutex<Option<ThreadId>>);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                *lock(self.0) = None;
            }
        }

        let me = Some(thread::current().id());
        if *lock(&self.user) == me {
            return Err(Error::Busy);
        }
        let mut value = lock(&self.value);
        *lock(&self.user) = me;
        let _leave = Leave(&self.user);
        f(&mut value)
    }
}

/// What every use of the store has to know first. Another program may change it at any time.
struct Current {
    /// The row that this was read from.
    about: Vec<u8>,
    /// Made from the key that this person's devices share.
    secrets: Arc<Secrets>,
    /// The collections that are saved without encryption although there is a key. Others are refused,
    /// so that a relay cannot bring them into an app that encrypts everything.
    unencrypted: BTreeSet<String>,
}

struct Inner {
    store: Gate<Box<dyn Store>>,
    /// The connection that [`Pari::sync`] uses, and the link that it was made from.
    #[cfg(feature = "relay")]
    relay: Gate<Option<(Zeroizing<String>, crate::Relay)>>,
    hooks: Mutex<Vec<Hook>>,
    /// Made from the key that opens this file. Only [`About`] needs it.
    own: Secrets,
    /// Only changes while the store is in use, see [`Pari::refresh`].
    current: Mutex<Current>,
    /// For the records in [`Current::unencrypted`]. Their rows have names that no encrypted record can
    /// have, so neither can ever stand in for the other.
    no_secrets: Arc<Secrets>,
    /// Those that the app has asked for. The next sync adds them.
    wanted: Mutex<BTreeSet<&'static str>>,
    /// Whether the app has come across a damaged record, see [`Pari::repair`].
    repair: AtomicU8,
    device: [u8; 16],
}

/// An encrypted database of records.
///
/// Cloning it is cheap and gives another handle to the same database. Use it from any thread. Calls
/// wait for the disk, so make them outside the thread that draws your interface if that matters.
#[derive(Clone)]
pub struct Pari(Arc<Inner>);

impl Pari {
    /// Opens the database at `path`, or creates it and any missing folders.
    ///
    /// When a call that changes something returns `Ok`, the change is on disk.
    #[cfg(feature = "sqlite")]
    pub fn open(path: impl AsRef<std::path::Path>, key: Key) -> Result<Self, Error> {
        Self::with_store(crate::SqliteStore::open(path)?, key)
    }

    /// A database that is gone when the program ends, for tests.
    pub fn in_memory(key: Key) -> Result<Self, Error> {
        Self::with_store(MemoryStore::new(), key)
    }

    /// Uses a store of your own.
    // Taking the key by value lets it be wiped as soon as it has been used.
    #[allow(clippy::needless_pass_by_value)]
    pub fn with_store(mut store: impl Store + 'static, key: Key) -> Result<Self, Error> {
        let own = Secrets::new(&key);
        let mut about = About::new(key)?;
        store.write(&mut |rows| {
            if let Some(row) = rows.get(&ABOUT)? {
                about = About::read(&own, &row.data)?;
            } else if rows.is_empty()? {
                about.write(&own, rows)?;
            } else {
                // It is always the first row. Without it, any key would seem to fit.
                return Err(Error::Damaged);
            }
            Ok(())
        })?;
        Ok(Self(Arc::new(Inner {
            store: Gate::new(Box::new(store)),
            #[cfg(feature = "relay")]
            relay: Gate::new(None),
            hooks: Mutex::new(Vec::new()),
            own,
            // Empty, so that the first use reads the row again.
            current: Mutex::new(Current {
                about: Vec::new(),
                secrets: Arc::new(Secrets::new(&about.key)),
                unencrypted: about.unencrypted,
            }),
            no_secrets: Arc::new(Secrets::new(&Key::none())),
            wanted: Mutex::default(),
            repair: AtomicU8::new(INTACT),
            device: about.device,
        })))
    }

    /// The records of one kind.
    pub fn collection<T: Record>(&self) -> Collection<T> {
        if self.unencrypted::<T>() {
            lock(&self.0.wanted).insert(T::COLLECTION);
        } else {
            lock(&self.0.wanted).remove(T::COLLECTION);
        }
        Collection {
            db: self.clone(),
            kind: PhantomData,
        }
    }

    /// Calls `hook` after every change made through this database or a clone of it.
    ///
    /// It runs on the thread that made the change, before the call that made it returns. The change
    /// is already saved, so the hook can read it. Changes by another program are not reported.
    ///
    /// Use the database that the hook is given. One that the hook owns would keep itself open
    /// forever. A hook that changes a record is called again for that change. If a hook panics, later
    /// changes from the same sync are saved but not reported.
    pub fn on_change(&self, hook: impl Fn(&Self, &Change) + Send + Sync + 'static) {
        lock(&self.0.hooks).push(Arc::new(hook));
    }

    /// Notices what another program changed. Inside `read` and `write`, everything that depends on the
    /// key is then right for the rows that are there.
    fn refresh(&self, rows: &mut dyn Rows) -> Result<(), Error> {
        let row = rows.get(&ABOUT)?.ok_or(Error::Damaged)?;
        if lock(&self.0.current).about != row.data {
            let about = About::read(&self.0.own, &row.data)?;
            *lock(&self.0.current) = Current {
                about: row.data,
                secrets: Arc::new(Secrets::new(&about.key)),
                unencrypted: about.unencrypted,
            };
        }
        Ok(())
    }

    /// Reads the store in one step.
    pub(crate) fn read<R>(
        &self,
        work: impl FnOnce(&mut dyn Rows) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let work = |rows: &mut dyn Rows| self.refresh(rows).and_then(|()| work(rows));
        let store = &self.0.store;
        store.enter(|store| once(work, |work| store.read(work)))
    }

    /// Changes the store in one step.
    pub(crate) fn write<R>(
        &self,
        work: impl FnOnce(&mut dyn Rows) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let work = |rows: &mut dyn Rows| self.refresh(rows).and_then(|()| work(rows));
        let store = &self.0.store;
        store.enter(|store| once(work, |work| store.write(work)))
    }

    /// Whether the database has a key.
    pub(crate) fn encrypts(&self) -> bool {
        self.0.own.encrypt()
    }

    /// Whether `T` needs [`Inner::no_secrets`]. Without a key, the others do the same.
    fn unencrypted<T: Record>(&self) -> bool {
        T::UNENCRYPTED && self.encrypts()
    }

    /// Call it, and what uses it, inside `read` or `write`. Elsewhere the key may just have changed.
    fn secrets(&self, unencrypted: bool) -> Arc<Secrets> {
        if unencrypted {
            self.0.no_secrets.clone()
        } else {
            lock(&self.0.current).secrets.clone()
        }
    }

    fn accepts(&self, collection: &str) -> bool {
        lock(&self.0.current).unencrypted.contains(collection)
    }

    fn row(&self, id: Id, unencrypted: bool) -> RowId {
        self.secrets(unencrypted).hide("record", id.as_bytes())
    }

    fn group_named(&self, collection: &str, unencrypted: bool) -> RowId {
        self.secrets(unencrypted)
            .hide("collection", collection.as_bytes())
    }

    pub(crate) fn group(&self, state: &State) -> RowId {
        self.group_named(&state.collection, state.unencrypted)
    }

    pub(crate) fn seal(&self, row: &RowId, state: &State) -> Result<Vec<u8>, Error> {
        self.secrets(state.unencrypted)
            .seal(row, &state.to_bytes()?)
    }

    /// Reads a record of any kind that this app has used.
    pub(crate) fn state(&self, row: &RowId, data: &[u8]) -> Result<State, Error> {
        match state_as(&self.secrets(false), false, row, data) {
            Err(Error::Damaged) if self.encrypts() => {
                let state = state_as(&self.0.no_secrets, true, row, data)?;
                if self.accepts(&state.collection) {
                    Ok(state)
                } else {
                    Err(Error::Damaged)
                }
            }
            state => state,
        }
    }

    /// Notes in the file whether a collection is encrypted. Fails if it has records that were saved
    /// with another choice, because they would seem to be gone.
    fn choose(&self, collection: &str, unencrypted: bool) -> Result<(), Error> {
        let done = self.read(|rows| self.chosen(rows, collection, unencrypted))?;
        if done {
            return Ok(());
        }
        self.write(|rows| self.choose_in(rows, collection, unencrypted))
    }

    /// Whether [`Self::choose`] has nothing to note.
    fn chosen(
        &self,
        rows: &mut dyn Rows,
        collection: &str,
        unencrypted: bool,
    ) -> Result<bool, Error> {
        if !self.encrypts() {
            return Ok(true);
        }
        let other = self.group_named(collection, !unencrypted);
        rows.data(&other, &mut |_, _| Err(Error::EncryptionChanged))?;
        Ok(self.accepts(collection) == unencrypted)
    }

    fn choose_in(
        &self,
        rows: &mut dyn Rows,
        collection: &str,
        unencrypted: bool,
    ) -> Result<(), Error> {
        if self.chosen(rows, collection, unencrypted)? {
            return Ok(());
        }
        let mut about = self.about(rows)?;
        if unencrypted {
            about.unencrypted.insert(collection.to_owned());
            // Its records were refused until now, so the next sync fetches everything again.
            about.since = 0;
        } else {
            about.unencrypted.remove(collection);
        }
        self.set_about(rows, &about)?;
        self.refresh(rows)
    }

    /// Lets the unencrypted collections in that the app has asked for.
    pub(crate) fn choose_wanted(&self) -> Result<(), Error> {
        let wanted = lock(&self.0.wanted).clone();
        for collection in wanted {
            match self.choose(collection, true) {
                // The app hears about it when it uses the collection.
                Err(Error::EncryptionChanged) => {}
                result => result?,
            }
        }
        Ok(())
    }

    /// Remembers a damaged record for the next sync.
    fn noted<R>(&self, result: Result<R, Error>) -> Result<R, Error> {
        if matches!(result, Err(Error::Damaged)) {
            self.0.repair.fetch_max(DAMAGED, Ordering::Relaxed);
        }
        result
    }

    /// Lets a sync fetch everything again if a record here is damaged, because the relay may have a good
    /// copy. If it has none, that would help no more the next time, so it happens once.
    pub(crate) fn repair(&self) -> Result<(), Error> {
        if self.0.repair.load(Ordering::Relaxed) == DAMAGED {
            self.start_over()?;
            self.0.repair.store(REPAIRED, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(crate) fn about(&self, rows: &mut dyn Rows) -> Result<About, Error> {
        let row = rows.get(&ABOUT)?.ok_or(Error::Damaged)?;
        About::read(&self.0.own, &row.data)
    }

    pub(crate) fn set_about(&self, rows: &mut dyn Rows, about: &About) -> Result<(), Error> {
        about.write(&self.0.own, rows)
    }

    /// Where this device stands with the relay.
    pub(crate) fn place(&self) -> Result<Place, Error> {
        self.read(|rows| Ok(self.about(rows)?.place()))
    }

    /// Lets `f` use the relay that the link in the file leads to, one thread at a time. So a change of
    /// the key never meets a sync that still uses the old one.
    #[cfg(feature = "relay")]
    pub(crate) fn with_relay<R>(
        &self,
        f: impl FnOnce(&mut crate::Relay) -> Result<R, Error>,
    ) -> Result<R, Error> {
        // Another thread may be syncing and wait for the store.
        if self.0.store.is_mine() {
            return Err(Error::Busy);
        }
        self.0.relay.enter(|open| {
            let link = self.link()?;
            let relay = match open.take() {
                Some((old, relay)) if old == link => relay,
                _ => crate::Relay::new(&link)?,
            };
            f(&mut open.insert((link, relay)).1)
        })
    }

    #[cfg(feature = "relay")]
    pub(crate) fn link(&self) -> Result<Zeroizing<String>, Error> {
        let link = self.read(|rows| Ok(self.about(rows)?.link))?;
        link.ok_or(Error::NotConnected)
    }

    /// The key that this person's devices share.
    #[cfg(feature = "relay")]
    pub(crate) fn key(&self) -> Result<Key, Error> {
        self.read(|rows| Ok(self.about(rows)?.key))
    }

    /// Whether records still have the key that opens the file. Another device must never get that one,
    /// or it could open a copy of this file for good.
    #[cfg(feature = "relay")]
    fn has_own_key(&self) -> Result<bool, Error> {
        let name = |secrets: &Secrets| secrets.hide("key", &[]);
        self.read(|_| Ok(self.encrypts() && name(&self.secrets(false)) == name(&self.0.own)))
    }

    /// Changes the link, and the key if there is another, while no sync is running.
    #[cfg(feature = "relay")]
    pub(crate) fn move_to(&self, link: &str, key: Option<&Key>) -> Result<(), Error> {
        if self.0.store.is_mine() {
            return Err(Error::Busy);
        }
        self.0.relay.enter(|open| {
            *open = None;
            match key {
                Some(key) => self.set_key(key, link),
                None if self.has_own_key()? => self.set_key(&Key::generate()?, link),
                None => self.set_key(&self.key()?, link),
            }
        })
    }

    /// Changes the address in the link, while no sync is running.
    #[cfg(feature = "relay")]
    pub(crate) fn change_link(
        &self,
        change: impl FnOnce(&str) -> Result<crate::Link, Error>,
    ) -> Result<(), Error> {
        if self.0.store.is_mine() {
            return Err(Error::Busy);
        }
        self.0.relay.enter(|open| {
            *open = None;
            self.write(|rows| {
                let mut about = self.about(rows)?;
                let link = change(about.link.as_ref().ok_or(Error::NotConnected)?)?;
                about.link = Some(Zeroizing::new(link.as_str().to_owned()));
                self.set_about(rows, &about)
            })
        })
    }

    /// Saves every record under another key, all in one step with the key itself and the link. The
    /// next sync compares everything again.
    #[cfg(feature = "relay")]
    pub(crate) fn set_key(&self, key: &Key, link: &str) -> Result<(), Error> {
        self.write(|rows| {
            let mut about = self.about(rows)?;
            if about.key.as_bytes() != key.as_bytes() {
                let new = Secrets::new(key);
                let mut ids = Vec::new();
                rows.marks(&mut |id, _| {
                    ids.push(id);
                    Ok(())
                })?;
                for id in ids.into_iter().filter(|id| *id != ABOUT) {
                    let state = |row: Row| Ok((self.state(&id, &row.data)?, row.mark));
                    let (state, mark) = match rows.get(&id)?.ok_or(Error::Damaged).and_then(state) {
                        // Nobody can read it, so it stays as it is.
                        Err(Error::Damaged) => continue,
                        state => state?,
                    };
                    if state.unencrypted {
                        continue;
                    }
                    let row = new.hide("record", state.id.as_bytes());
                    let group = new.hide("collection", state.collection.as_bytes());
                    let data = new.seal(&row, &state.to_bytes()?)?;
                    rows.remove(&id)?;
                    rows.put(&row, &group, Row { data, mark })?;
                }
                about.key = key.clone();
            }
            about.link = Some(Zeroizing::new(link.to_owned()));
            about.start_over()?;
            self.set_about(rows, &about)
        })
    }

    /// Saves several changes in one step: either all of them or, if `work` returns an error or panics,
    /// none.
    ///
    /// ```
    /// # use pari::{Error, Id, Key, Pari, record};
    /// # record! { pub struct Project in "projects" { pub name: String } }
    /// # record! { pub struct Task in "tasks" { pub title: String, pub project: Option<Id> } }
    /// # fn main() -> Result<(), Error> {
    /// # let db = Pari::in_memory(Key::generate()?)?;
    /// db.transaction(|tx| {
    ///     let project = Some(tx.add(&Project { name: "Move".into() })?);
    ///     tx.add(&Task { title: "Rent a van".into(), project })?;
    ///     tx.add(&Task { title: "Pack".into(), project })
    /// })?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// The step is one on this device. Another device can get the records in several parts, for example
    /// when its sync is interrupted.
    ///
    /// Inside `work` use only `tx`. What [`Self::collection`] warns about in
    /// [`update`](Collection::update) holds here too. Hooks are called afterwards.
    pub fn transaction<R>(
        &self,
        work: impl FnOnce(&mut Transaction<'_>) -> Result<R, Error>,
    ) -> Result<R, Error> {
        let (result, changes) = self.write(|rows| {
            let mut tx = Transaction {
                db: self,
                rows,
                changes: Vec::new(),
                failed: false,
            };
            let result = work(&mut tx)?;
            tx.check()?;
            Ok((result, tx.changes))
        })?;
        for change in &changes {
            self.report(change);
        }
        Ok(result)
    }

    /// Reads one record, unless it is in the trash, was deleted or belongs to another collection.
    fn find<T: Record>(&self, rows: &mut dyn Rows, id: Id) -> Result<Option<Item<T>>, Error> {
        let unencrypted = self.unencrypted::<T>();
        let row = self.row(id, unencrypted);
        let found = rows.get(&row)?;
        let secrets = self.secrets(unencrypted);
        let read = |found: Row| state_as(&secrets, unencrypted, &row, &found.data);
        let state = self.noted(found.map(read).transpose())?;
        let here =
            |state: &State| !state.deleted && !state.trashed() && state.collection == T::COLLECTION;
        state
            .filter(here)
            .map(|state| Item::new(&state))
            .transpose()
    }

    /// Every record of a kind as it is stored, and what opens them.
    fn sealed<T: Record>(&self, rows: &mut dyn Rows) -> Result<Sealed, Error> {
        let unencrypted = self.unencrypted::<T>();
        let mut found = Vec::new();
        let group = self.group_named(T::COLLECTION, unencrypted);
        rows.data(&group, &mut |row, sealed| {
            found.push((row, sealed.to_vec()));
            Ok(())
        })?;
        Ok((self.secrets(unencrypted), found))
    }

    /// Opens the records that are or are not in the trash. `chosen` is what came of [`Self::choose`].
    fn unseal<T: Record>(
        &self,
        chosen: Result<(), Error>,
        (secrets, found): Sealed,
        trashed: bool,
    ) -> Result<Loaded<T>, Error> {
        let mut errors = Vec::new();
        match chosen {
            // Those saved with this choice can still be read, for example to copy them.
            Err(Error::EncryptionChanged) => errors.push(Error::EncryptionChanged),
            result => result?,
        }
        let read = |row: &RowId, sealed: &[u8]| {
            let state = state_as(&secrets, self.unencrypted::<T>(), row, sealed)?;
            if state.collection != T::COLLECTION {
                return Err(Error::Damaged);
            }
            let wanted = !state.deleted && state.trashed() == trashed;
            wanted.then(|| Item::new(&state)).transpose()
        };
        let mut items = Vec::with_capacity(found.len());
        for (row, sealed) in found {
            match self.noted(read(&row, &sealed)) {
                Ok(item) => items.extend(item),
                Err(e) => errors.push(e),
            }
        }
        items.sort_unstable_by_key(|item| item.id);
        Ok((items, errors))
    }

    /// Calls the hooks. Not while holding the list, so that a hook can add another.
    pub(crate) fn report(&self, change: &Change) {
        let hooks = lock(&self.0.hooks).clone();
        for hook in &hooks {
            hook(self, change);
        }
    }
}

type Sealed = (Arc<Secrets>, Vec<(RowId, Vec<u8>)>);

fn state_as(
    secrets: &Secrets,
    unencrypted: bool,
    row: &RowId,
    data: &[u8],
) -> Result<State, Error> {
    let mut state = match State::from_bytes(&secrets.open(row, data)?) {
        // Anyone can make one of these, so it must not stop a sync as an encrypted one does. A new
        // format for them needs other row names.
        Err(Error::UnknownFormat) if !secrets.encrypt() => return Err(Error::Damaged),
        state => state?,
    };
    state.unencrypted = unencrypted;
    // Without a key, anyone can put any record in any row.
    if secrets.hide("record", state.id.as_bytes()) == *row {
        Ok(state)
    } else {
        Err(Error::Damaged)
    }
}

/// Lets `run` call `work`, which can only be called once, and returns what it returned.
fn once<R>(
    work: impl FnOnce(&mut dyn Rows) -> Result<R, Error>,
    run: impl FnOnce(Work<'_>) -> Result<(), Error>,
) -> Result<R, Error> {
    let (mut work, mut result) = (Some(work), None);
    let misused = || Error::store("the store did not run the work exactly once");
    run(&mut |rows| {
        let work = work.take().ok_or_else(misused)?;
        result = Some(work(rows)?);
        Ok(())
    })?;
    result.ok_or_else(misused)
}

/// What a database knows about itself.
pub struct About {
    /// Tells this device's edits from those of others.
    device: [u8; 16],
    /// What the marks of the rows refer to.
    pub line: Line,
    /// The highest version that the relay is known to have given out.
    pub known: Checkpoint,
    /// This device has received everything on the relay up to this version.
    pub since: u64,
    /// See [`Current::unencrypted`].
    unencrypted: BTreeSet<String>,
    /// Encrypts the records here and on the relay. This person's devices share it, while each has its
    /// own to open its file. It is the same one until a device joins another or replaces it.
    key: Key,
    /// Leads to the relay.
    link: Option<Zeroizing<String>>,
}

/// The part of [`About`] that syncing changes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Place {
    pub line: Line,
    pub known: Checkpoint,
    pub since: u64,
}

impl About {
    pub const fn place(&self) -> Place {
        Place {
            line: self.line,
            known: self.known,
            since: self.since,
        }
    }

    /// Forgets what is on the relay, so that the next sync compares every row again.
    pub fn start_over(&mut self) -> Result<(), Error> {
        (self.line, self.known, self.since) = (random()?, Checkpoint::default(), 0);
        Ok(())
    }

    fn new(key: Key) -> Result<Self, Error> {
        Ok(Self {
            device: random()?,
            line: random()?,
            known: Checkpoint::default(),
            since: 0,
            unencrypted: BTreeSet::new(),
            key,
            link: None,
        })
    }

    /// The key check comes first, so that a wrong key can be told from damage.
    fn read(secrets: &Secrets, data: &[u8]) -> Result<Self, Error> {
        let check = secrets.hide("key", &[]);
        let sealed = data.strip_prefix(&check).ok_or(Error::WrongKey)?;
        let plain = Zeroizing::new(secrets.open(&ABOUT, sealed)?);
        let mut from = Reader(&plain);
        let about = Self {
            device: from.array()?,
            line: from.array()?,
            known: Checkpoint {
                run: from.array()?,
                version: from.number()?,
            },
            since: from.number()?,
            unencrypted: (0..from.len()?)
                .map(|_| from.text())
                .collect::<Result<_, _>>()?,
            key: if from.bool()? {
                Key::from_bytes(from.array()?).map_err(|_| Error::Damaged)?
            } else {
                Key::none()
            },
            link: if from.bool()? {
                Some(Zeroizing::new(from.text()?))
            } else {
                None
            },
        };
        // Otherwise a file could hold readable records although its app has a key.
        if from.0.is_empty() && about.key.is_some() == secrets.encrypt() {
            Ok(about)
        } else {
            Err(Error::Damaged)
        }
    }

    fn write(&self, secrets: &Secrets, rows: &mut dyn Rows) -> Result<(), Error> {
        let numbers = [self.known.version, self.since].map(u64::to_be_bytes);
        let mut plain = Zeroizing::new(Vec::with_capacity(1024));
        plain.extend([self.device, self.line, self.known.run].as_flattened());
        plain.extend_from_slice(numbers.as_flattened());
        write_len(&mut plain, self.unencrypted.len())?;
        for name in &self.unencrypted {
            write_bytes(&mut plain, name.as_bytes())?;
        }
        plain.push(self.key.is_some().into());
        if self.key.is_some() {
            plain.extend(self.key.as_bytes());
        }
        plain.push(self.link.is_some().into());
        if let Some(link) = &self.link {
            write_bytes(&mut plain, link.as_bytes())?;
        }
        let sealed = secrets.seal(&ABOUT, &plain)?;
        let row = Row {
            data: [&secrets.hide("key", &[])[..], &sealed].concat(),
            mark: Vec::new(),
        };
        rows.put(&ABOUT, &ABOUT, row)
    }
}

impl fmt::Debug for Pari {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pari").finish_non_exhaustive()
    }
}

/// A panic elsewhere leaves nothing half done: stores change a row in one step or not at all.
fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Several changes that are saved in one step. Get it from [`Pari::transaction`].
///
/// The methods do the same as those of [`Collection`]. Where the kind of record is not clear from what
/// you pass, name it: `tx.trash::<Task>(id)?`.
pub struct Transaction<'a> {
    db: &'a Pari,
    rows: &'a mut (dyn Rows + 'a),
    changes: Vec<Change>,
    /// Whether the store failed. It may have dropped the changes before that, so none may follow.
    failed: bool,
}

impl Transaction<'_> {
    fn check(&self) -> Result<(), Error> {
        if self.failed {
            return Err(Error::store("an earlier step of the transaction failed"));
        }
        Ok(())
    }

    fn step<R>(
        &mut self,
        work: impl FnOnce(&Pari, &mut dyn Rows) -> Result<R, Error>,
    ) -> Result<R, Error> {
        self.check()?;
        let result = work(self.db, &mut *self.rows);
        self.failed = matches!(result, Err(Error::Store(_)));
        result
    }

    /// Changes one record. `change` returns what it did, or `None` for nothing.
    fn edit<T: Record>(
        &mut self,
        id: Id,
        new: bool,
        change: impl FnOnce(&mut State) -> Result<Option<ChangeKind>, Error>,
    ) -> Result<(), Error> {
        let done = self.step(|db, rows| {
            let unencrypted = db.unencrypted::<T>();
            db.choose_in(rows, T::COLLECTION, T::UNENCRYPTED)?;
            let row = db.row(id, unencrypted);
            let old = rows.get(&row)?;
            let read = |old: &Row| state_as(&db.secrets(unencrypted), unencrypted, &row, &old.data);
            let mut state = match &old {
                Some(old) => db.noted(read(old))?,
                None if new => State::new(id, T::COLLECTION),
                None => return Err(Error::NotFound(id)),
            };
            state.unencrypted = unencrypted;
            if state.deleted || state.collection != T::COLLECTION {
                return Err(Error::NotFound(id));
            }
            let before = state.clone();
            let Some(kind) = change(&mut state)? else {
                return Ok(None);
            };
            // Only edits count. A record can grow past this when devices merge, or in the trash.
            let edited = matches!(kind, ChangeKind::Added | ChangeKind::Updated);
            if edited {
                let size = state.to_bytes()?.len();
                if size > MAX_RECORD_BYTES && size >= before.to_bytes()?.len() {
                    return Err(Error::TooLarge);
                }
            }
            let data = db.seal(&row, &state)?;
            let mark = Mark::edited(old.as_ref());
            rows.put(&row, &db.group(&state), Row { data, mark })?;
            Ok(Some(kind))
        })?;
        self.changes.extend(done.map(|kind| Change {
            id,
            collection: T::COLLECTION.to_owned(),
            kind,
            from_sync: false,
        }));
        Ok(())
    }

    /// See [`Collection::add`].
    pub fn add<T: Record>(&mut self, value: &T) -> Result<Id, Error> {
        let (id, device) = (Id::new()?, self.db.0.device);
        self.edit::<T>(id, true, |state| {
            state.set(value.fields(), now_ms(), device)?;
            Ok(Some(ChangeKind::Added))
        })?;
        Ok(id)
    }

    /// See [`Collection::get_or_add`].
    pub fn get_or_add<T: Record>(&mut self, name: &str, value: &T) -> Result<Item<T>, Error> {
        let (id, device) = (Id::named(T::COLLECTION, name), self.db.0.device);
        if let Some(item) = self.get(id)? {
            return Ok(item);
        }
        self.edit::<T>(id, true, |state| {
            if state.trashed() {
                return Err(Error::NotFound(id));
            }
            // Any edit is later than this one, so it never undoes one that another device has made.
            state.set(value.fields(), 0, device)?;
            Ok(Some(ChangeKind::Added))
        })?;
        self.get(id)?.ok_or(Error::NotFound(id))
    }

    /// See [`Collection::get`]. It sees the changes that this transaction has made so far.
    pub fn get<T: Record>(&mut self, id: Id) -> Result<Option<Item<T>>, Error> {
        self.step(|db, rows| {
            db.choose_in(rows, T::COLLECTION, T::UNENCRYPTED)?;
            db.find(rows, id)
        })
    }

    /// See [`Collection::query`]. It sees the changes that this transaction has made so far, and nothing
    /// else can change a record between the search and the end of the transaction.
    pub fn query<'q, T: Record + 'q>(&'q mut self) -> Query<'q, T> {
        Query::new(move |trashed| {
            self.step(|db, rows| {
                let chosen = db.choose_in(rows, T::COLLECTION, T::UNENCRYPTED);
                let sealed = db.sealed::<T>(rows)?;
                db.unseal(chosen, sealed, trashed)
            })
        })
    }

    /// See [`Collection::update`].
    pub fn update<T: Record>(&mut self, id: Id, edit: impl FnOnce(&mut T)) -> Result<(), Error> {
        let device = self.db.0.device;
        self.edit::<T>(id, false, |state| {
            if state.trashed() {
                return Err(Error::NotFound(id));
            }
            let mut item = Item::<T>::new(state)?;
            edit(&mut item.value);
            set(state, item.changes(), device)
        })
    }

    /// See [`Collection::save`]. Read the item again before you save it once more, or the same fields are
    /// written again.
    pub fn save<T: Record>(&mut self, item: &Item<T>) -> Result<(), Error> {
        let device = self.db.0.device;
        self.edit::<T>(item.id, false, |state| set(state, item.changes(), device))
    }

    /// See [`Collection::trash`].
    pub fn trash<T: Record>(&mut self, id: Id) -> Result<(), Error> {
        self.set_trashed::<T>(id, true, ChangeKind::Trashed)
    }

    /// See [`Collection::restore`].
    pub fn restore<T: Record>(&mut self, id: Id) -> Result<(), Error> {
        self.set_trashed::<T>(id, false, ChangeKind::Restored)
    }

    fn set_trashed<T: Record>(
        &mut self,
        id: Id,
        trashed: bool,
        kind: ChangeKind,
    ) -> Result<(), Error> {
        let device = self.db.0.device;
        self.edit::<T>(id, false, |state| {
            let changed = state.set_trashed(trashed, now_ms(), device)?;
            Ok(changed.then_some(kind))
        })
    }

    /// See [`Collection::delete_forever`].
    pub fn delete_forever<T: Record>(&mut self, id: Id) -> Result<(), Error> {
        self.edit::<T>(id, false, |state| {
            state.delete();
            Ok(Some(ChangeKind::Deleted))
        })
    }
}

impl fmt::Debug for Transaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transaction").finish_non_exhaustive()
    }
}

fn set(
    state: &mut State,
    changes: Vec<(&'static str, Value)>,
    device: [u8; 16],
) -> Result<Option<ChangeKind>, Error> {
    if changes.is_empty() {
        return Ok(None);
    }
    state.set(changes, now_ms(), device)?;
    Ok(Some(ChangeKind::Updated))
}

/// The records of one kind. Get it from [`Pari::collection`].
pub struct Collection<T> {
    db: Pari,
    kind: PhantomData<fn() -> T>,
}

impl<T: Record> Collection<T> {
    /// Saves a new record and returns its ID.
    pub fn add(&self, value: &T) -> Result<Id, Error> {
        self.db.transaction(|tx| tx.add(value))
    }

    /// Reads the record called `name`, or adds `value` under that name if there is none. Use it for what an
    /// app has one of, such as its settings or an inbox.
    ///
    /// The name leads to the same record on every device. If two devices add it before they sync, they
    /// end up with one. What `value` says gives way to every edit, so a new device does not undo the settings
    /// of the others.
    ///
    /// The name is only a way to find the record: it is not saved, and [`add`](Self::add) never makes such a
    /// record. One that was moved to the trash or deleted is [`Error::NotFound`]. A deleted name can never
    /// be used again.
    pub fn get_or_add(&self, name: &str, value: &T) -> Result<Item<T>, Error> {
        self.db.transaction(|tx| tx.get_or_add(name, value))
    }

    /// Reads a record. `None` if it does not exist, is in the trash or was deleted.
    pub fn get(&self, id: Id) -> Result<Option<Item<T>>, Error> {
        self.db.choose(T::COLLECTION, T::UNENCRYPTED)?;
        self.db.read(|rows| self.db.find(rows, id))
    }

    /// Reads the newest copy, lets you edit it and saves the fields you changed, in one step.
    ///
    /// Using the database inside `edit` is an error. Do not use another one there either: two
    /// threads that do so could wait for each other forever. For the same reason, do not wait there for a
    /// thread that uses this one.
    pub fn update(&self, id: Id, edit: impl FnOnce(&mut T)) -> Result<(), Error> {
        self.db.transaction(|tx| tx.update(id, edit))
    }

    /// Saves the fields that you changed since you read `item`. Other fields keep any edit made
    /// meanwhile, so a form can stay open.
    ///
    /// A record that was moved to the trash meanwhile stays there, with your changes.
    pub fn save(&self, item: &mut Item<T>) -> Result<(), Error> {
        self.db.transaction(|tx| tx.save(item))?;
        item.saved = item.value.fields();
        Ok(())
    }

    /// Moves a record to the trash. Bring it back with [`Self::restore`].
    pub fn trash(&self, id: Id) -> Result<(), Error> {
        self.db.transaction(|tx| tx.trash::<T>(id))
    }

    /// Takes a record out of the trash.
    pub fn restore(&self, id: Id) -> Result<(), Error> {
        self.db.transaction(|tx| tx.restore::<T>(id))
    }

    /// Deletes a record, whether or not it is in the trash. This cannot be undone.
    pub fn delete_forever(&self, id: Id) -> Result<(), Error> {
        self.db.transaction(|tx| tx.delete_forever::<T>(id))
    }

    /// Searches the records. Without a filter it finds all that are not in the trash.
    pub fn query<'a>(&self) -> Query<'a, T>
    where
        T: 'a,
    {
        let db = self.db.clone();
        Query::new(move |trashed| {
            let chosen = db.choose(T::COLLECTION, T::UNENCRYPTED);
            let sealed = db.read(|rows| db.sealed::<T>(rows))?;
            db.unseal(chosen, sealed, trashed)
        })
    }
}

impl<T> Clone for Collection<T> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            kind: PhantomData,
        }
    }
}

impl<T: Record> fmt::Debug for Collection<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Collection({:?})", T::COLLECTION)
    }
}

/// A record that was read. Use it like the struct inside: `item.title`.
///
/// After changing it, call [`Collection::save`].
#[derive(Clone, Debug)]
pub struct Item<T> {
    id: Id,
    value: T,
    /// The fields as they were read or last saved.
    saved: Vec<(&'static str, Value)>,
}

impl<T: Record> Item<T> {
    fn new(state: &State) -> Result<Self, Error> {
        let value: T = state.load()?;
        Ok(Self {
            id: state.id,
            saved: value.fields(),
            value,
        })
    }

    fn changes(&self) -> Vec<(&'static str, Value)> {
        let mut fields = self.value.fields();
        fields.retain(|(name, value)| {
            !self
                .saved
                .iter()
                .any(|(saved, old)| saved == name && old.order(value).is_eq())
        });
        fields
    }
}

impl<T> Item<T> {
    /// The record's ID.
    pub const fn id(&self) -> Id {
        self.id
    }

    /// The struct without its ID.
    pub fn into_inner(self) -> T {
        self.value
    }
}

impl<T> Deref for Item<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T> DerefMut for Item<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}
