use std::collections::BTreeMap;

use crate::error::Error;
use crate::id::Id;
use crate::value::{Field, Reader, Value, write_bytes, write_len};

/// The largest a record can be, with everything in it: 1 MiB.
pub const MAX_RECORD_BYTES: usize = 1024 * 1024;

const FORMAT: u8 = 1;
/// Whether the record is in the trash. Apps cannot use names that start with `$`.
const TRASHED: &str = "$trashed";
/// What [`TRASHED`] adds to a record. It does not count, so a full record can still be trashed.
const TRASHED_BYTES: usize = 4 + TRASHED.len() + 8 + 16 + 2;

/// A struct that can be saved. Make one with [`record!`](crate::record!).
pub trait Record: Sized {
    /// Where these records are kept. Give each struct its own.
    const COLLECTION: &'static str;

    /// Every field's name and value.
    fn fields(&self) -> Vec<(&'static str, Value)>;

    /// Builds the struct from what is stored.
    fn load(stored: &Stored<'_>) -> Result<Self, Error>;
}

/// Declares a struct and lets it be saved in a [`Collection`](crate::Collection).
///
/// ```
/// syncato::record! {
///     /// Something to do.
///     #[derive(Clone, Debug)]
///     pub struct Task in "tasks" {
///         pub title: String,
///         pub tags: Vec<String>,
///         pub due: Option<i64>,
///     }
/// }
/// ```
///
/// You can add and remove fields later. A field that a stored record does not have reads as its
/// type's default, and a field that this version does not know is kept. Do not rename a field or
/// change its type: add a new one instead.
///
/// Queries are checked when you build, so a misspelt field is an error:
///
/// ```compile_fail,E0609
/// # use syncato::{Error, Key, Syncato};
/// # syncato::record! { pub struct Task in "tasks" { pub done: bool } }
/// # fn main() -> Result<(), Error> {
/// # let db = Syncato::in_memory(Key::generate()?)?;
/// db.collection::<Task>().query().filter(|t| t.dnoe).to_vec()?;
/// # Ok(())
/// # }
/// ```
#[macro_export]
macro_rules! record {
    (
        $(#[$struct_attr:meta])*
        $vis:vis struct $name:ident in $collection:literal {
            $( $(#[$attr:meta])* $field_vis:vis $field:ident : $type:ty ),* $(,)?
        }
    ) => {
        $(#[$struct_attr])*
        $vis struct $name {
            $( $(#[$attr])* $field_vis $field: $type, )*
        }

        impl $crate::Record for $name {
            const COLLECTION: &'static str = $collection;

            fn fields(&self) -> ::std::vec::Vec<(&'static str, $crate::Value)> {
                ::std::vec![$( (
                    ::core::stringify!($field),
                    $crate::Field::to_value(&self.$field),
                ) ),*]
            }

            fn load(
                stored: &$crate::Stored<'_>,
            ) -> ::core::result::Result<Self, $crate::Error> {
                ::core::result::Result::Ok(Self {
                    $( $field: stored.get(::core::stringify!($field))?, )*
                })
            }
        }
    };
}

/// A field that shares its name with a Rust keyword is written `r#type`. The mark is not stored,
/// because a name can become a keyword later.
fn plain(name: &str) -> &str {
    name.strip_prefix("r#").unwrap_or(name)
}

/// The stored fields of one record.
pub struct Stored<'a>(&'a State);

impl Stored<'_> {
    /// Reads one field.
    pub fn get<T: Field>(&self, name: &str) -> Result<T, Error> {
        let name = plain(name);
        T::from_value(self.0.cells.get(name).map(|cell| &cell.value)).ok_or_else(|| {
            Error::WrongType {
                id: self.0.id,
                field: name.to_owned(),
            }
        })
    }
}

/// One field and its last edit. The later edit wins when two devices changed the same field.
#[derive(Clone, Debug, PartialEq)]
struct Cell {
    time: u64,
    device: [u8; 16],
    value: Value,
}

/// A record as it is stored.
#[derive(Clone, Debug, PartialEq)]
pub struct State {
    pub id: Id,
    pub collection: String,
    /// Deleted forever. Only this marker stays, so that no other device brings the record back.
    pub deleted: bool,
    cells: BTreeMap<String, Cell>,
}

impl State {
    pub fn new(id: Id, collection: &str) -> Self {
        Self {
            id,
            collection: collection.to_owned(),
            deleted: false,
            cells: BTreeMap::new(),
        }
    }

    pub fn load<T: Record>(&self) -> Result<T, Error> {
        T::load(&Stored(self))
    }

    pub fn trashed(&self) -> bool {
        self.cells
            .get(TRASHED)
            .is_some_and(|cell| cell.value == Value::Bool(true))
    }

    /// Returns whether that changed anything.
    pub fn set_trashed(&mut self, trashed: bool, now: u64, device: [u8; 16]) -> bool {
        if self.trashed() == trashed {
            return false;
        }
        let time = self.next_time(now);
        self.put(TRASHED, Value::Bool(trashed), time, device);
        true
    }

    pub fn set(
        &mut self,
        fields: Vec<(&'static str, Value)>,
        now: u64,
        device: [u8; 16],
    ) -> Result<(), Error> {
        let time = self.next_time(now);
        for (name, value) in fields {
            let name = plain(name);
            if name.is_empty() || name.starts_with('$') {
                return Err(Error::InvalidName(name.to_owned()));
            }
            self.put(name, value, time, device);
        }
        Ok(())
    }

    pub fn delete(&mut self) {
        self.deleted = true;
        self.cells.clear();
    }

    /// Later than every edit this record has seen, even if the clock was turned back.
    fn next_time(&self, now: u64) -> u64 {
        let last = self.cells.values().map(|cell| cell.time).max();
        last.map_or(now, |last| now.max(last.saturating_add(1)))
    }

    fn put(&mut self, name: &str, value: Value, time: u64, device: [u8; 16]) {
        let cell = Cell {
            time,
            device,
            value,
        };
        self.cells.insert(name.to_owned(), cell);
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, Error> {
        let mut out = vec![FORMAT];
        out.extend_from_slice(self.id.as_bytes());
        out.push(u8::from(self.deleted));
        write_bytes(&mut out, self.collection.as_bytes())?;
        write_len(&mut out, self.cells.len())?;
        for (name, cell) in &self.cells {
            write_bytes(&mut out, name.as_bytes())?;
            out.extend_from_slice(&cell.time.to_be_bytes());
            out.extend_from_slice(&cell.device);
            cell.value.write(&mut out)?;
        }
        let extra = self.cells.get(TRASHED).map_or(0, |_| TRASHED_BYTES);
        if out.len() > MAX_RECORD_BYTES + extra {
            return Err(Error::TooLarge);
        }
        Ok(out)
    }

    /// Accepts only what [`Self::to_bytes`] writes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
        let mut from = Reader(bytes);
        if from.byte()? != FORMAT {
            return Err(Error::UnknownFormat);
        }
        let id = Id::from_bytes(from.array()?);
        let deleted = from.bool()?;
        let mut state = Self {
            deleted,
            ..Self::new(id, &from.text()?)
        };
        for _ in 0..from.len()? {
            let name = from.text()?;
            if state
                .cells
                .last_key_value()
                .is_some_and(|(last, _)| *last >= name)
            {
                return Err(Error::Damaged);
            }
            let cell = Cell {
                time: u64::from_be_bytes(from.array()?),
                device: from.array()?,
                value: Value::read(&mut from)?,
            };
            state.cells.insert(name, cell);
        }
        if !from.0.is_empty() || (state.deleted && !state.cells.is_empty()) {
            return Err(Error::Damaged);
        }
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Result<State, Error> {
        let mut state = State::new(Id::from_bytes([7; 16]), "tasks");
        let fields = vec![
            ("bool", Value::Bool(true)),
            ("bytes", Value::Bytes(vec![0, 255])),
            ("float", Value::Float(1.5)),
            ("int", Value::Int(-2)),
            ("list", Value::List(vec!["a".into(), String::new()])),
            ("null", Value::Null),
            ("text", Value::Text("é".into())),
        ];
        state.set(fields, 1000, [9; 16])?;
        state.set_trashed(true, 1000, [9; 16]);
        Ok(state)
    }

    #[test]
    fn bytes_read_back_as_the_same_record_and_have_one_form() -> Result<(), Error> {
        let bytes = sample()?.to_bytes()?;
        assert_eq!(State::from_bytes(&bytes)?, sample()?);
        for at in 0..bytes.len() {
            assert!(State::from_bytes(&bytes[..at]).is_err(), "length {at}");
            for flip in 1..=255 {
                let mut changed = bytes.clone();
                changed[at] ^= flip;
                if let Ok(state) = State::from_bytes(&changed) {
                    assert_eq!(state.to_bytes()?, changed, "byte {at}");
                }
            }
        }
        assert!(State::from_bytes(&[bytes, vec![0]].concat()).is_err());
        Ok(())
    }

    /// If this fails, the format changed and existing files can no longer be read.
    #[test]
    fn the_format_is_unchanged() -> Result<(), Error> {
        let mut state = State::new(Id::from_bytes([7; 16]), "t");
        state.set(vec![("a", Value::Int(1))], 2, [9; 16])?;
        let mut expected = vec![1];
        expected.extend([7; 16]);
        expected.extend([0, 0, 0, 0, 1, b't', 0, 0, 0, 1, 0, 0, 0, 1, b'a']);
        expected.extend([0, 0, 0, 0, 0, 0, 0, 2]);
        expected.extend([9; 16]);
        expected.extend([2, 0, 0, 0, 0, 0, 0, 0, 1]);
        assert_eq!(state.to_bytes()?, expected);
        Ok(())
    }

    #[test]
    fn an_edit_is_later_than_the_one_before_even_if_the_clock_is_not() -> Result<(), Error> {
        let mut state = State::new(Id::from_bytes([7; 16]), "t");
        for now in [1000, 1000, 5] {
            state.set(vec![("a", Value::Null)], now, [9; 16])?;
        }
        assert_eq!(state.cells["a"].time, 1002);
        Ok(())
    }
}
