use std::collections::BTreeMap;

use crate::error::Error;
use crate::id::Id;
use crate::value::{Field, Reader, Value, write_bytes, write_len};

/// The largest a record can be after you add or edit it, with everything in it: 1 MiB. One that grew
/// past this when devices merged can still be made smaller.
pub const MAX_RECORD_BYTES: usize = 1024 * 1024;

const FORMAT: u8 = 1;
/// Whether the record is in the trash. Apps cannot use names that start with `$`.
const TRASHED: &str = "$trashed";

/// A struct that can be saved. Make one with [`record!`](crate::record!).
pub trait Record: Sized {
    /// Where these records are kept. Give each struct its own.
    const COLLECTION: &'static str;

    /// Whether these records are saved without encryption.
    const UNENCRYPTED: bool = false;

    /// Every field's name and value.
    fn fields(&self) -> Vec<(&'static str, Value)>;

    /// Builds the struct from what is stored.
    fn load(stored: &Stored<'_>) -> Result<Self, Error>;
}

/// Declares a struct and lets it be saved in a [`Collection`](crate::Collection).
///
/// ```
/// pari::record! {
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
/// # Without encryption
///
/// Write `unencrypted` before the name to leave out the encryption of one kind of record:
///
/// ```
/// pari::record! {
///     pub struct Photo in unencrypted "photos" { pub title: String }
/// }
/// ```
///
/// Anyone who can reach the file or the relay can then read these records and change them unnoticed.
/// That includes another program that syncs with [`Key::none`](crate::Key::none). All other records
/// stay encrypted and cannot be replaced by unencrypted ones.
///
/// Decide this before you save the first record. Afterwards a change is
/// [`Error::EncryptionChanged`](crate::Error::EncryptionChanged). Keep the old struct instead, declare
/// a new one with another collection name, copy the records and delete the old ones forever. If
/// devices have saved records with both choices,
/// [`to_vec_partial`](crate::Query::to_vec_partial) still returns those that fit the struct.
///
/// # Queries
///
/// Queries are checked when you build, so a misspelt field is an error:
///
/// ```compile_fail,E0609
/// # use pari::{Error, Key, Pari};
/// # pari::record! { pub struct Task in "tasks" { pub done: bool } }
/// # fn main() -> Result<(), Error> {
/// # let db = Pari::in_memory(Key::generate()?)?;
/// db.collection::<Task>().query().filter(|t| t.dnoe).to_vec()?;
/// # Ok(())
/// # }
/// ```
#[macro_export]
macro_rules! record {
    (
        $(#[$struct_attr:meta])*
        $vis:vis struct $name:ident in unencrypted $collection:literal { $($fields:tt)* }
    ) => {
        $crate::record! {
            @unencrypted true;
            $(#[$struct_attr])* $vis struct $name in $collection { $($fields)* }
        }
    };
    (
        $(#[$struct_attr:meta])*
        $vis:vis struct $name:ident in $collection:literal { $($fields:tt)* }
    ) => {
        $crate::record! {
            @unencrypted false;
            $(#[$struct_attr])* $vis struct $name in $collection { $($fields)* }
        }
    };
    (
        @unencrypted $unencrypted:literal;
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
            const UNENCRYPTED: bool = $unencrypted;

            fn fields(&self) -> ::std::vec::Vec<(&'static str, $crate::Value)> {
                ::std::vec![$( (
                    ::core::stringify!($field),
                    <$type as $crate::Field>::to_value(&self.$field),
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

/// One field and its last edit.
#[derive(Clone, Debug, PartialEq)]
pub struct Cell {
    pub time: u64,
    pub device: [u8; 16],
    pub value: Value,
}

impl Cell {
    /// Whether this edit wins over `other` when two devices changed the same field. The later one
    /// does. Two different edits can only have the same time and device if a file was copied. Then
    /// the values decide, so that every device still makes the same choice.
    pub fn wins_over(&self, other: &Self) -> bool {
        (self.time, self.device)
            .cmp(&(other.time, other.device))
            .then_with(|| self.value.order(&other.value))
            .is_gt()
    }
}

/// A record as it is stored.
#[derive(Clone, Debug, PartialEq)]
pub struct State {
    pub id: Id,
    pub collection: String,
    /// Deleted forever. Only this marker stays, so that no other device brings the record back.
    pub deleted: bool,
    /// How it is saved, in a database that otherwise encrypts. Not part of the bytes.
    pub unencrypted: bool,
    cells: BTreeMap<String, Cell>,
}

impl State {
    pub fn new(id: Id, collection: &str) -> Self {
        Self {
            id,
            collection: collection.to_owned(),
            deleted: false,
            unencrypted: false,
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
    pub fn set_trashed(
        &mut self,
        trashed: bool,
        now: u64,
        device: [u8; 16],
    ) -> Result<bool, Error> {
        if self.trashed() == trashed {
            return Ok(false);
        }
        let time = self.next_time(now)?;
        self.put(TRASHED, Value::Bool(trashed), time, device);
        Ok(true)
    }

    pub fn set(
        &mut self,
        fields: Vec<(&'static str, Value)>,
        now: u64,
        device: [u8; 16],
    ) -> Result<(), Error> {
        let time = self.next_time(now)?;
        for (name, value) in fields {
            let name = plain(name);
            if name.is_empty() || name.starts_with('$') {
                return Err(Error::InvalidName(name.to_owned()));
            }
            self.put(name, value, time, device);
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn into_cells(self) -> BTreeMap<String, Cell> {
        self.cells
    }

    pub fn delete(&mut self) {
        self.deleted = true;
        self.cells.clear();
    }

    /// Adds everything that `other` has and this copy lacks. Whatever order copies are merged in,
    /// and however often, the result is the same.
    pub fn merge(&mut self, other: &Self) -> Result<(), Error> {
        if self.id != other.id {
            return Err(Error::Damaged);
        }
        // Only a changed app makes one record in two collections. An error would keep every other
        // device from ever replacing its copy, so one of the two always wins.
        if self.collection != other.collection {
            if self.collection < other.collection {
                *self = other.clone();
            }
            return Ok(());
        }
        if self.deleted || other.deleted {
            self.delete();
            return Ok(());
        }
        for (name, theirs) in &other.cells {
            match self.cells.get_mut(name) {
                Some(ours) if theirs.wins_over(ours) => *ours = theirs.clone(),
                Some(_) => {}
                None => {
                    self.cells.insert(name.clone(), theirs.clone());
                }
            }
        }
        Ok(())
    }

    /// Whether every field has the same value, whoever set it and when.
    pub fn looks_like(&self, other: &Self) -> bool {
        self.cells.len() == other.cells.len()
            && self.cells.iter().zip(&other.cells).all(|(ours, theirs)| {
                ours.0 == theirs.0 && ours.1.value.order(&theirs.1.value).is_eq()
            })
    }

    /// Later than every edit this record has seen, even if the clock was turned back. No clock gets to the
    /// highest time, but a stolen device could claim it. An edit after that would be lost unnoticed.
    fn next_time(&self, now: u64) -> Result<u64, Error> {
        let last = self.cells.values().map(|cell| cell.time).max();
        last.map_or(Ok(now), |last| {
            let next = last.checked_add(1).ok_or(Error::Damaged)?;
            Ok(now.max(next))
        })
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

    /// As a later version of this crate would write it.
    #[test]
    fn a_kind_of_value_from_a_newer_version_is_kept() -> Result<(), Error> {
        let id = Id::new()?;
        let unknown = || Value::Unknown(crate::value::Unknown::new(7, vec![1, 2, 3]));
        let mut newer = State::new(id, "tasks");
        newer.set(
            vec![("place", unknown()), ("title", Value::Int(1))],
            5,
            [1; 16],
        )?;
        let bytes = newer.to_bytes()?;
        let mut here = State::from_bytes(&bytes)?;
        assert_eq!(here.to_bytes()?, bytes);
        here.set(vec![("title", Value::Int(2))], 6, [2; 16])?;
        newer.merge(&here)?;
        assert_eq!(newer.cells["place"].value, unknown());
        assert_eq!(newer.cells["title"].value, Value::Int(2));
        assert!(Stored(&newer).get::<i64>("place").is_err());
        for end in 0..bytes.len() {
            assert!(State::from_bytes(&bytes[..end]).is_err());
        }
        Ok(())
    }

    /// A stolen device could have sent it.
    #[test]
    fn an_edit_that_could_not_win_is_an_error() -> Result<(), Error> {
        let mut state = State::new(Id::new()?, "tasks");
        state.set(vec![("title", Value::Int(1))], u64::MAX - 1, [9; 16])?;
        state.set(vec![("title", Value::Int(2))], 5, [1; 16])?;
        let again = state.set(vec![("title", Value::Int(3))], 5, [1; 16]);
        assert!(matches!(again, Err(Error::Damaged)));
        assert!(state.set_trashed(true, 5, [1; 16]).is_err());
        state.delete();
        Ok(())
    }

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
        state.set_trashed(true, 1000, [9; 16])?;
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

    /// Every way in which copies of one record can differ, including edits with the same time and
    /// device, as after copying a database file.
    #[test]
    fn copies_merge_to_the_same_record_in_any_order_and_however_often() -> Result<(), Error> {
        type Edit = (&'static str, Value, u64, u8);
        let edits: [&[Edit]; 7] = [
            &[],
            &[("a", Value::Int(1), 10, 1), ("b", Value::Null, 10, 1)],
            &[("a", Value::Int(2), 10, 1)],
            &[("a", Value::Text(String::new()), 10, 1)],
            &[
                ("a", Value::Int(0), 10, 2),
                ("c", Value::Float(f64::NAN), 5, 2),
            ],
            &[
                ("a", Value::Int(3), 9, 3),
                ("$trashed", Value::Bool(true), 20, 3),
            ],
            &[
                ("$trashed", Value::Bool(false), 21, 1),
                ("c", Value::Float(-0.0), 5, 2),
            ],
        ];
        let mut copies: Vec<State> = edits
            .iter()
            .map(|edits| {
                let mut copy = State::new(Id::from_bytes([7; 16]), "t");
                for (name, value, time, device) in *edits {
                    copy.put(name, value.clone(), *time, [*device; 16]);
                }
                copy
            })
            .collect();
        let mut deleted = copies[1].clone();
        deleted.delete();
        copies.push(deleted);
        // Only a changed app makes these.
        for collection in ["s", "u"] {
            let mut moved = copies[3].clone();
            moved.collection = collection.to_owned();
            copies.push(moved);
        }

        let merged = |mut a: State, b: &State| a.merge(b).and_then(|()| a.to_bytes().map(|_| a));
        for a in &copies {
            assert_eq!(merged(a.clone(), a)?.to_bytes()?, a.to_bytes()?);
            for b in &copies {
                let ab = merged(a.clone(), b)?;
                assert_eq!(ab.to_bytes()?, merged(b.clone(), a)?.to_bytes()?);
                assert_eq!(merged(ab.clone(), b)?.to_bytes()?, ab.to_bytes()?);
                for c in &copies {
                    let bc = merged(b.clone(), c)?;
                    assert_eq!(
                        merged(ab.clone(), c)?.to_bytes()?,
                        merged(a.clone(), &bc)?.to_bytes()?
                    );
                }
            }
        }
        let mut all = copies[0].clone();
        copies[..7].iter().try_for_each(|copy| all.merge(copy))?;
        assert_eq!(
            all.cells["a"].value,
            Value::Int(0),
            "the higher device wins"
        );
        assert!(!all.trashed() && all.cells.len() == 4);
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
