use std::collections::BTreeMap;

use crate::error::Error;

/// Names a row in a [`Store`]. It says nothing about the record.
pub type RowId = [u8; 16];

/// Gets a row's ID and data.
pub type Each<'a> = &'a mut dyn FnMut(RowId, &[u8]) -> Result<(), Error>;

/// Gets the row's current data, if there is any. `Ok(Some(_))` replaces it, `Ok(None)` leaves it.
pub type Edit<'a> = &'a mut dyn FnMut(Option<&[u8]>) -> Result<Option<Vec<u8>>, Error>;

/// Keeps the rows. Implement it to store records somewhere else.
///
/// A store only sees encrypted data, so it can neither read nor alter a record unnoticed. It can
/// still lose one or return an old copy.
pub trait Store: Send {
    /// Whether there are no rows at all.
    fn is_empty(&mut self) -> Result<bool, Error>;

    /// The data of one row.
    fn read(&mut self, row: &RowId) -> Result<Option<Vec<u8>>, Error>;

    /// Calls `each` with the ID and data of every row in `group`, in any order. Stops at the first
    /// error and returns it.
    fn scan(&mut self, group: &RowId, each: Each<'_>) -> Result<(), Error>;

    /// Calls `edit` once with the row's data and saves what it returns, in one step that nothing
    /// else can interrupt. Once this returns `Ok`, the data must survive a crash. If `edit` or
    /// saving fails, the row must stay as it was.
    fn edit(&mut self, row: &RowId, group: &RowId, edit: Edit<'_>) -> Result<(), Error>;
}

/// Keeps rows until the program ends, for tests.
#[derive(Debug, Default)]
pub struct MemoryStore(BTreeMap<RowId, (RowId, Vec<u8>)>);

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Store for MemoryStore {
    fn is_empty(&mut self) -> Result<bool, Error> {
        Ok(self.0.is_empty())
    }

    fn read(&mut self, row: &RowId) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.0.get(row).map(|(_, data)| data.clone()))
    }

    fn scan(&mut self, group: &RowId, each: Each<'_>) -> Result<(), Error> {
        self.0
            .iter()
            .filter(|(_, (in_group, _))| in_group == group)
            .try_for_each(|(row, (_, data))| each(*row, data))
    }

    fn edit(&mut self, row: &RowId, group: &RowId, edit: Edit<'_>) -> Result<(), Error> {
        if let Some(data) = edit(self.0.get(row).map(|(_, data)| data.as_slice()))? {
            self.0.insert(*row, (*group, data));
        }
        Ok(())
    }
}
