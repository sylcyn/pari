use core::fmt;
use core::marker::PhantomData;
use core::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};

use crate::error::Error;
use crate::id::{Id, now_ms};
use crate::key::{Key, Secrets, random};
use crate::query::Query;
use crate::record::{MAX_RECORD_BYTES, Record, State};
use crate::store::{MemoryStore, Row, RowId, Rows, Store, Work};
use crate::sync::{Mark, RelayId};
use crate::value::{Reader, Value};

/// Holds [`About`].
pub const ABOUT: RowId = [0; 16];

/// What happened to a record. See [`Syncato::on_change`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Change {
    /// The record.
    pub id: Id,
    /// Its collection, as named in [`record!`](crate::record!).
    pub collection: String,
    /// What happened.
    pub kind: ChangeKind,
    /// Whether it came from another device, through [`Syncato::sync_with`].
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

type Hook = Arc<dyn Fn(&Syncato, &Change) + Send + Sync>;

struct Inner {
    store: Mutex<Box<dyn Store>>,
    /// The thread that is using the store.
    user: Mutex<Option<ThreadId>>,
    hooks: Mutex<Vec<Hook>>,
    secrets: Secrets,
    device: [u8; 16],
}

/// An encrypted database of records.
///
/// Cloning it is cheap and gives another handle to the same database. Use it from any thread. Calls
/// wait for the disk, so make them outside the thread that draws your interface if that matters.
#[derive(Clone)]
pub struct Syncato(Arc<Inner>);

impl Syncato {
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
        let secrets = Secrets::new(&key);
        let mut about = About::new()?;
        store.write(&mut |rows| {
            if let Some(row) = rows.get(&ABOUT)? {
                about = About::read(&secrets, &row.data)?;
            } else if rows.is_empty()? {
                about.write(&secrets, rows)?;
            } else {
                // It is always the first row. Without it, any key would seem to fit.
                return Err(Error::Damaged);
            }
            Ok(())
        })?;
        Ok(Self(Arc::new(Inner {
            store: Mutex::new(Box::new(store)),
            user: Mutex::new(None),
            hooks: Mutex::new(Vec::new()),
            secrets,
            device: about.device,
        })))
    }

    /// The records of one kind.
    pub fn collection<T: Record>(&self) -> Collection<T> {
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

    /// Runs `f` with the store. The standard mutex could hang if the same thread came back for it,
    /// so that is an error instead.
    fn locked<R>(&self, f: impl FnOnce(&mut dyn Store) -> Result<R, Error>) -> Result<R, Error> {
        struct Leave<'a>(&'a Mutex<Option<ThreadId>>);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                *lock(self.0) = None;
            }
        }

        let me = Some(thread::current().id());
        if *lock(&self.0.user) == me {
            return Err(Error::Busy);
        }
        let mut store = lock(&self.0.store);
        *lock(&self.0.user) = me;
        let _leave = Leave(&self.0.user);
        f(&mut **store)
    }

    /// Reads the store in one step.
    pub(crate) fn read<R>(
        &self,
        work: impl FnOnce(&mut dyn Rows) -> Result<R, Error>,
    ) -> Result<R, Error> {
        self.locked(|store| once(work, |work| store.read(work)))
    }

    /// Changes the store in one step.
    pub(crate) fn write<R>(
        &self,
        work: impl FnOnce(&mut dyn Rows) -> Result<R, Error>,
    ) -> Result<R, Error> {
        self.locked(|store| once(work, |work| store.write(work)))
    }

    fn row(&self, id: Id) -> RowId {
        self.0.secrets.hide("record", id.as_bytes())
    }

    pub(crate) fn group(&self, collection: &str) -> RowId {
        self.0.secrets.hide("collection", collection.as_bytes())
    }

    pub(crate) fn seal(&self, row: &RowId, state: &State) -> Result<Vec<u8>, Error> {
        self.0.secrets.seal(row, &state.to_bytes()?)
    }

    pub(crate) fn state(&self, row: &RowId, sealed: &[u8]) -> Result<State, Error> {
        State::from_bytes(&self.0.secrets.open(row, sealed)?)
    }

    pub(crate) fn about(&self, rows: &mut dyn Rows) -> Result<About, Error> {
        let row = rows.get(&ABOUT)?.ok_or(Error::Damaged)?;
        About::read(&self.0.secrets, &row.data)
    }

    pub(crate) fn set_about(&self, rows: &mut dyn Rows, about: &About) -> Result<(), Error> {
        about.write(&self.0.secrets, rows)
    }

    /// The relay that this device last synced with, and how far it came.
    pub(crate) fn place(&self) -> Result<(RelayId, u64), Error> {
        let about = self.read(|rows| self.about(rows))?;
        Ok((about.relay, about.since))
    }

    /// Changes one record in one step. `change` returns what it did, or `None` for nothing.
    fn edit(
        &self,
        id: Id,
        collection: &str,
        new: bool,
        change: impl FnOnce(&mut State) -> Result<Option<ChangeKind>, Error>,
    ) -> Result<(), Error> {
        let row = self.row(id);
        let done = self.write(|rows| {
            let old = rows.get(&row)?;
            let mut state = match &old {
                Some(old) => self.state(&row, &old.data)?,
                None if new => State::new(id, collection),
                None => return Err(Error::NotFound(id)),
            };
            if state.deleted || state.collection != collection {
                return Err(Error::NotFound(id));
            }
            let Some(kind) = change(&mut state)? else {
                return Ok(None);
            };
            let plain = state.to_bytes()?;
            // Only edits count. A record can grow past this when devices merge, or in the trash.
            let edited = matches!(kind, ChangeKind::Added | ChangeKind::Updated);
            if edited && plain.len() > MAX_RECORD_BYTES {
                let before = old.as_ref().map(|old| self.0.secrets.open(&row, &old.data));
                if plain.len() >= before.transpose()?.map_or(0, |before| before.len()) {
                    return Err(Error::TooLarge);
                }
            }
            let data = self.0.secrets.seal(&row, &plain)?;
            let mark = Mark::edited(old.as_ref());
            rows.put(&row, &self.group(collection), Row { data, mark })?;
            Ok(Some(kind))
        })?;
        if let Some(kind) = done {
            self.report(&Change {
                id,
                collection: collection.to_owned(),
                kind,
                from_sync: false,
            });
        }
        Ok(())
    }

    /// Calls the hooks. Not while holding the list, so that a hook can add another.
    pub(crate) fn report(&self, change: &Change) {
        let hooks = lock(&self.0.hooks).clone();
        for hook in &hooks {
            hook(self, change);
        }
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
    pub relay: RelayId,
    /// The relay's last version that this device has seen.
    pub since: u64,
}

impl About {
    fn new() -> Result<Self, Error> {
        Ok(Self {
            device: random()?,
            relay: [0; 16],
            since: 0,
        })
    }

    /// The key check comes first, so that a wrong key can be told from damage.
    fn read(secrets: &Secrets, data: &[u8]) -> Result<Self, Error> {
        let check = secrets.hide("key", &[]);
        let sealed = data.strip_prefix(&check).ok_or(Error::WrongKey)?;
        let plain = secrets.open(&ABOUT, sealed)?;
        let mut from = Reader(&plain);
        let about = Self {
            device: from.array()?,
            relay: from.array()?,
            since: u64::from_be_bytes(from.array()?),
        };
        if from.0.is_empty() {
            Ok(about)
        } else {
            Err(Error::Damaged)
        }
    }

    fn write(&self, secrets: &Secrets, rows: &mut dyn Rows) -> Result<(), Error> {
        let since = self.since.to_be_bytes();
        let plain = [&self.device[..], &self.relay, &since].concat();
        let sealed = secrets.seal(&ABOUT, &plain)?;
        let row = Row {
            data: [&secrets.hide("key", &[])[..], &sealed].concat(),
            mark: Vec::new(),
        };
        rows.put(&ABOUT, &ABOUT, row)
    }
}

impl fmt::Debug for Syncato {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Syncato").finish_non_exhaustive()
    }
}

/// A panic elsewhere leaves nothing half done: stores change a row in one step or not at all.
fn lock<T: ?Sized>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The records of one kind. Get it from [`Syncato::collection`].
pub struct Collection<T> {
    db: Syncato,
    kind: PhantomData<fn() -> T>,
}

impl<T: Record> Collection<T> {
    /// Saves a new record and returns its ID.
    pub fn add(&self, value: &T) -> Result<Id, Error> {
        let id = Id::new()?;
        self.db.edit(id, T::COLLECTION, true, |state| {
            state.set(value.fields(), now_ms(), self.db.0.device)?;
            Ok(Some(ChangeKind::Added))
        })?;
        Ok(id)
    }

    /// Reads a record. `None` if it does not exist, is in the trash or was deleted.
    pub fn get(&self, id: Id) -> Result<Option<Item<T>>, Error> {
        let row = self.db.row(id);
        let Some(found) = self.db.read(|rows| rows.get(&row))? else {
            return Ok(None);
        };
        let state = self.db.state(&row, &found.data)?;
        if state.deleted || state.trashed() || state.collection != T::COLLECTION {
            return Ok(None);
        }
        Item::new(&state).map(Some)
    }

    /// Reads the newest copy, lets you edit it and saves the fields you changed, in one step.
    ///
    /// Using the database inside `edit` is an error. Do not use another one there either: two
    /// threads that do so could wait for each other forever.
    pub fn update(&self, id: Id, edit: impl FnOnce(&mut T)) -> Result<(), Error> {
        self.db.edit(id, T::COLLECTION, false, |state| {
            if state.trashed() {
                return Err(Error::NotFound(id));
            }
            let mut item = Item::<T>::new(state)?;
            edit(&mut item.value);
            self.set(state, item.changes())
        })
    }

    /// Saves the fields that you changed since you read `item`. Other fields keep any edit made
    /// meanwhile, so a form can stay open.
    ///
    /// A record that was moved to the trash meanwhile stays there, with your changes.
    pub fn save(&self, item: &mut Item<T>) -> Result<(), Error> {
        self.db.edit(item.id, T::COLLECTION, false, |state| {
            self.set(state, item.changes())
        })?;
        item.saved = item.value.fields();
        Ok(())
    }

    fn set(
        &self,
        state: &mut State,
        changes: Vec<(&'static str, Value)>,
    ) -> Result<Option<ChangeKind>, Error> {
        if changes.is_empty() {
            return Ok(None);
        }
        state.set(changes, now_ms(), self.db.0.device)?;
        Ok(Some(ChangeKind::Updated))
    }

    /// Moves a record to the trash. Bring it back with [`Self::restore`].
    pub fn trash(&self, id: Id) -> Result<(), Error> {
        self.set_trashed(id, true, ChangeKind::Trashed)
    }

    /// Takes a record out of the trash.
    pub fn restore(&self, id: Id) -> Result<(), Error> {
        self.set_trashed(id, false, ChangeKind::Restored)
    }

    fn set_trashed(&self, id: Id, trashed: bool, kind: ChangeKind) -> Result<(), Error> {
        self.db.edit(id, T::COLLECTION, false, |state| {
            let changed = state.set_trashed(trashed, now_ms(), self.db.0.device);
            Ok(changed.then_some(kind))
        })
    }

    /// Deletes a record, whether or not it is in the trash. This cannot be undone.
    pub fn delete_forever(&self, id: Id) -> Result<(), Error> {
        self.db.edit(id, T::COLLECTION, false, |state| {
            state.delete();
            Ok(Some(ChangeKind::Deleted))
        })
    }

    /// Searches the records. Without a filter it finds all that are not in the trash.
    pub fn query(&self) -> Query<'_, T> {
        Query::new(self)
    }

    /// Every record that is or is not in the trash, oldest first, and an error for each that could
    /// not be read.
    pub(crate) fn load(&self, trashed: bool) -> Result<(Vec<Item<T>>, Vec<Error>), Error> {
        let mut found = Vec::new();
        self.db.read(|rows| {
            rows.data(&self.db.group(T::COLLECTION), &mut |row, sealed| {
                found.push((row, sealed.to_vec()));
                Ok(())
            })
        })?;
        let read = |row: &RowId, sealed: &[u8]| {
            let state = self.db.state(row, sealed)?;
            if state.collection != T::COLLECTION {
                return Err(Error::Damaged);
            }
            let wanted = !state.deleted && state.trashed() == trashed;
            wanted.then(|| Item::new(&state)).transpose()
        };
        let (mut items, mut errors) = (Vec::with_capacity(found.len()), Vec::new());
        for (row, sealed) in found {
            match read(&row, &sealed) {
                Ok(item) => items.extend(item),
                Err(e) => errors.push(e),
            }
        }
        items.sort_unstable_by_key(|item| item.id);
        Ok((items, errors))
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
