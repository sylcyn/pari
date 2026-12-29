use core::fmt;
use core::marker::PhantomData;
use core::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, ThreadId};

use crate::error::Error;
use crate::id::{Id, now_ms};
use crate::key::{Key, Secrets, random};
use crate::query::Query;
use crate::record::{Record, State};
use crate::store::{MemoryStore, RowId, Store};
use crate::value::Value;

/// Holds the key check and this device's ID.
const ABOUT: RowId = [0; 16];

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
        let check = secrets.hide("key", &[]);
        let mut device = random()?;
        let new = store.is_empty()?;
        store.edit(&ABOUT, &ABOUT, &mut |about| {
            let Some(about) = about else {
                // This is always the first row. Without it, any key would seem to fit.
                if !new {
                    return Err(Error::Damaged);
                }
                return Ok(Some([&check[..], &secrets.seal(&ABOUT, &device)?].concat()));
            };
            let sealed = about.strip_prefix(&check).ok_or(Error::WrongKey)?;
            device = secrets
                .open(&ABOUT, sealed)?
                .try_into()
                .map_err(|_| Error::Damaged)?;
            Ok(None)
        })?;
        Ok(Self(Arc::new(Inner {
            store: Mutex::new(Box::new(store)),
            user: Mutex::new(None),
            hooks: Mutex::new(Vec::new()),
            secrets,
            device,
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
    /// forever. A hook that changes a record is called again for that change.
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

    fn row(&self, id: Id) -> RowId {
        self.0.secrets.hide("record", id.as_bytes())
    }

    fn group(&self, collection: &str) -> RowId {
        self.0.secrets.hide("collection", collection.as_bytes())
    }

    fn state(&self, row: &RowId, sealed: &[u8]) -> Result<State, Error> {
        State::from_bytes(&self.0.secrets.open(row, sealed)?)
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
        let (mut change, mut done) = (Some(change), None);
        self.locked(|store| {
            store.edit(&row, &self.group(collection), &mut |old| {
                let mut state = match old {
                    Some(old) => self.state(&row, old)?,
                    None if new => State::new(id, collection),
                    None => return Err(Error::NotFound(id)),
                };
                if state.deleted || state.collection != collection {
                    return Err(Error::NotFound(id));
                }
                let change = change
                    .take()
                    .ok_or_else(|| Error::store("the store ran an edit twice"))?;
                done = change(&mut state)?;
                if done.is_none() {
                    return Ok(None);
                }
                self.0.secrets.seal(&row, &state.to_bytes()?).map(Some)
            })
        })?;
        if let Some(kind) = done {
            let change = Change {
                id,
                collection: collection.to_owned(),
                kind,
            };
            // Not while holding the list, so that a hook can add another.
            let hooks = lock(&self.0.hooks).clone();
            for hook in &hooks {
                hook(self, &change);
            }
        }
        Ok(())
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
        let Some(sealed) = self.db.locked(|store| store.read(&row))? else {
            return Ok(None);
        };
        let state = self.db.state(&row, &sealed)?;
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
        self.db.locked(|store| {
            store.scan(&self.db.group(T::COLLECTION), &mut |row, sealed| {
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
                .any(|(saved, old)| saved == name && old.same(value))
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
