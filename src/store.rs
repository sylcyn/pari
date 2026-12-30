use std::collections::BTreeMap;

use crate::error::Error;

/// Names a row in a [`Store`]. It says nothing about the record.
pub type RowId = [u8; 16];

/// One stored row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    /// The record as it is saved, normally encrypted.
    pub data: Vec<u8>,
    /// Where syncing stands with it, not encrypted. At most 25 bytes.
    pub mark: Vec<u8>,
}

/// Gets a row's ID and either its data or its mark.
pub type Each<'a> = &'a mut dyn FnMut(RowId, &[u8]) -> Result<(), Error>;

/// Uses the rows of a [`Store`].
pub type Work<'a> = &'a mut dyn FnMut(&mut dyn Rows) -> Result<(), Error>;

/// Keeps the rows. Implement it to store records somewhere else.
///
/// Unless the app leaves out the encryption, a store only sees encrypted records. So it can neither
/// read nor alter one unnoticed. It can still lose one, return an old copy, or keep one from syncing by
/// altering its mark.
pub trait Store: Send {
    /// Calls `work` once, to read. It must see the rows as they were at one moment. It never calls
    /// [`Rows::put`] or [`Rows::remove`].
    fn read(&mut self, work: Work<'_>) -> Result<(), Error>;

    /// Calls `work` once, to read and write in one step that nothing else can interrupt.
    ///
    /// Once this returns `Ok`, every write must survive a crash. If `work` returns an error or
    /// panics, or saving fails, no write may remain.
    fn write(&mut self, work: Work<'_>) -> Result<(), Error>;
}

/// The rows of a [`Store`], while it is being read or written.
pub trait Rows {
    /// Whether there are no rows at all.
    fn is_empty(&mut self) -> Result<bool, Error>;

    /// One row, if it exists.
    fn get(&mut self, id: &RowId) -> Result<Option<Row>, Error>;

    /// Adds or replaces a row. `group` is always the same for the same `id`.
    fn put(&mut self, id: &RowId, group: &RowId, row: Row) -> Result<(), Error>;

    /// Removes a row, if it exists. Afterwards the same `id` can come back in another group.
    fn remove(&mut self, id: &RowId) -> Result<(), Error>;

    /// Calls `each` with the data of every row in `group`, in any order. Stops at the first error
    /// and returns it.
    fn data(&mut self, group: &RowId, each: Each<'_>) -> Result<(), Error>;

    /// Calls `each` with the mark of every row, in any order. Stops at the first error and returns
    /// it.
    fn marks(&mut self, each: Each<'_>) -> Result<(), Error>;
}

type Entry = (RowId, Row);

/// Keeps rows until the program ends, for tests.
#[derive(Clone, Debug, Default)]
pub struct MemoryStore(BTreeMap<RowId, Entry>);

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Store for MemoryStore {
    fn read(&mut self, work: Work<'_>) -> Result<(), Error> {
        self.write(work)
    }

    fn write(&mut self, work: Work<'_>) -> Result<(), Error> {
        let mut rows = MemoryRows {
            rows: &mut self.0,
            undo: Vec::new(),
        };
        work(&mut rows)?;
        rows.undo.clear();
        Ok(())
    }
}

struct MemoryRows<'a> {
    rows: &'a mut BTreeMap<RowId, Entry>,
    /// What each write replaced.
    undo: Vec<(RowId, Option<Entry>)>,
}

/// Takes back what an error or a panic left half done.
impl Drop for MemoryRows<'_> {
    fn drop(&mut self) {
        while let Some((id, old)) = self.undo.pop() {
            match old {
                Some(old) => self.rows.insert(id, old),
                None => self.rows.remove(&id),
            };
        }
    }
}

impl Rows for MemoryRows<'_> {
    fn is_empty(&mut self) -> Result<bool, Error> {
        Ok(self.rows.is_empty())
    }

    fn get(&mut self, id: &RowId) -> Result<Option<Row>, Error> {
        Ok(self.rows.get(id).map(|(_, row)| row.clone()))
    }

    fn put(&mut self, id: &RowId, group: &RowId, row: Row) -> Result<(), Error> {
        // A row stays in its group, as in a file.
        let group = self.rows.get(id).map_or(*group, |(group, _)| *group);
        let old = self.rows.insert(*id, (group, row));
        self.undo.push((*id, old));
        Ok(())
    }

    fn remove(&mut self, id: &RowId) -> Result<(), Error> {
        let old = self.rows.remove(id);
        self.undo.push((*id, old));
        Ok(())
    }

    fn data(&mut self, group: &RowId, each: Each<'_>) -> Result<(), Error> {
        self.rows
            .iter()
            .filter(|(_, (in_group, _))| in_group == group)
            .try_for_each(|(id, (_, row))| each(*id, &row.data))
    }

    fn marks(&mut self, each: Each<'_>) -> Result<(), Error> {
        self.rows
            .iter()
            .try_for_each(|(id, (_, row))| each(*id, &row.mark))
    }
}
