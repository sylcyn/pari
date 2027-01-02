use core::cmp::Ordering;

use crate::error::Error;
use crate::id::Id;

/// What a field holds in storage.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// Nothing, for an `Option` that is `None`.
    Null,
    /// True or false.
    Bool(bool),
    /// A whole number.
    Int(i64),
    /// A fraction.
    Float(f64),
    /// Text.
    Text(String),
    /// Raw bytes. Keep them small: every edit saves the whole record.
    Bytes(Vec<u8>),
    /// A list of texts, such as tags. It is replaced as a whole.
    List(Vec<String>),
    /// A kind that only a newer version of Pari knows. It is kept as it is.
    Unknown(Unknown),
}

/// See [`Value::Unknown`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unknown {
    kind: u8,
    bytes: Vec<u8>,
}

impl Unknown {
    #[cfg(any(test, kani))]
    pub const fn new(kind: u8, bytes: Vec<u8>) -> Self {
        Self { kind, bytes }
    }
}

/// A type that a record can have as a field.
///
/// Implement it to use your own types:
///
/// ```
/// use pari::{Field, Value};
///
/// #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
/// enum Priority { Low, High }
///
/// impl Field for Priority {
///     fn to_value(&self) -> Value {
///         Value::Text(match self { Self::Low => "low", Self::High => "high" }.into())
///     }
///
///     fn from_value(value: Option<&Value>) -> Option<Self> {
///         match value {
///             Some(Value::Text(text)) if text == "high" => Some(Self::High),
///             // Also a record from before this field existed, or a name from a newer version.
///             None | Some(Value::Text(_)) => Some(Self::Low),
///             Some(_) => None,
///         }
///     }
/// }
/// ```
pub trait Field: Sized {
    /// What to store.
    fn to_value(&self) -> Value;

    /// Reads a stored value. It is `None` if the record was saved without this field, for example
    /// by an older version of the app. Return `None` if the value does not fit.
    fn from_value(value: Option<&Value>) -> Option<Self>;
}

/// Missing fields read as the type's default.
macro_rules! field {
    ($($type:ty => $kind:ident),* $(,)?) => { $(
        impl Field for $type {
            fn to_value(&self) -> Value {
                Value::$kind(self.clone().into())
            }

            fn from_value(value: Option<&Value>) -> Option<Self> {
                match value {
                    None => Some(Self::default()),
                    Some(Value::$kind(value)) => value.clone().try_into().ok(),
                    Some(_) => None,
                }
            }
        }
    )* };
}

field! {
    bool => Bool,
    i8 => Int,
    i16 => Int,
    i32 => Int,
    i64 => Int,
    u8 => Int,
    u16 => Int,
    u32 => Int,
    f64 => Float,
    String => Text,
    Vec<u8> => Bytes,
    Vec<String> => List,
}

/// `Some` of a value that stores [`Value::Null`], such as `Some(None)`, reads as `None`.
impl<T: Field> Field for Option<T> {
    fn to_value(&self) -> Value {
        self.as_ref().map_or(Value::Null, T::to_value)
    }

    fn from_value(value: Option<&Value>) -> Option<Self> {
        match value {
            None | Some(Value::Null) => Some(None),
            value => T::from_value(value).map(Some),
        }
    }
}

/// Points to another record. An `Id` alone cannot be a field, because a record that was saved before
/// the field existed would have nothing to put there.
impl Field for Option<Id> {
    fn to_value(&self) -> Value {
        self.map_or(Value::Null, |id| Value::Bytes(id.as_bytes().to_vec()))
    }

    fn from_value(value: Option<&Value>) -> Option<Self> {
        match value {
            None | Some(Value::Null) => Some(None),
            Some(Value::Bytes(id)) => Some(Some(Id::from_bytes(id.as_slice().try_into().ok()?))),
            Some(_) => None,
        }
    }
}

/// Points to several records. A field that used to be `Option<Id>` keeps its link.
impl Field for Vec<Id> {
    fn to_value(&self) -> Value {
        Value::Bytes(self.iter().flat_map(Id::as_bytes).copied().collect())
    }

    fn from_value(value: Option<&Value>) -> Option<Self> {
        match value {
            None | Some(Value::Null) => Some(Self::new()),
            Some(Value::Bytes(ids)) => {
                let (ids, rest) = ids.as_chunks();
                rest.is_empty()
                    .then(|| ids.iter().copied().map(Id::from_bytes).collect())
            }
            Some(_) => None,
        }
    }
}

impl Value {
    /// Every kind above 6 has its length in front, so that older versions can keep what they do not know.
    /// It must also be ordered by its bytes, as they do.
    pub(crate) fn write(&self, out: &mut Vec<u8>) -> Result<(), Error> {
        match self {
            Self::Null => out.push(0),
            Self::Bool(value) => out.extend_from_slice(&[1, u8::from(*value)]),
            Self::Int(value) => {
                out.push(2);
                out.extend_from_slice(&value.to_be_bytes());
            }
            Self::Float(value) => {
                out.push(3);
                out.extend_from_slice(&value.to_bits().to_be_bytes());
            }
            Self::Text(value) => {
                out.push(4);
                write_bytes(out, value.as_bytes())?;
            }
            Self::Bytes(value) => {
                out.push(5);
                write_bytes(out, value)?;
            }
            Self::List(values) => {
                out.push(6);
                write_len(out, values.len())?;
                for value in values {
                    write_bytes(out, value.as_bytes())?;
                }
            }
            Self::Unknown(value) => {
                out.push(value.kind);
                write_bytes(out, &value.bytes)?;
            }
        }
        Ok(())
    }

    pub(crate) fn read(from: &mut Reader<'_>) -> Result<Self, Error> {
        Ok(match from.byte()? {
            0 => Self::Null,
            1 => Self::Bool(from.bool()?),
            2 => Self::Int(i64::from_be_bytes(from.array()?)),
            3 => Self::Float(f64::from_bits(u64::from_be_bytes(from.array()?))),
            4 => Self::Text(from.text()?),
            5 => Self::Bytes(from.bytes()?.to_vec()),
            6 => Self::List(
                (0..from.len()?)
                    .map(|_| from.text())
                    .collect::<Result<_, _>>()?,
            ),
            kind => Self::Unknown(Unknown {
                kind,
                bytes: from.bytes()?.to_vec(),
            }),
        })
    }

    /// A fixed order for all values. Unlike with `==`, a NaN equals itself.
    pub(crate) fn order(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => a.to_bits().cmp(&b.to_bits()),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b),
            (Self::List(a), Self::List(b)) => a.cmp(b),
            (Self::Unknown(a), Self::Unknown(b)) => (a.kind, &a.bytes).cmp(&(b.kind, &b.bytes)),
            _ => self.kind().cmp(&other.kind()),
        }
    }

    const fn kind(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Int(_) => 2,
            Self::Float(_) => 3,
            Self::Text(_) => 4,
            Self::Bytes(_) => 5,
            Self::List(_) => 6,
            Self::Unknown(value) => value.kind,
        }
    }
}

pub fn write_len(out: &mut Vec<u8>, len: usize) -> Result<(), Error> {
    let len = u32::try_from(len).map_err(|_| Error::TooLarge)?;
    out.extend_from_slice(&len.to_be_bytes());
    Ok(())
}

pub fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), Error> {
    write_len(out, bytes.len())?;
    out.extend_from_slice(bytes);
    Ok(())
}

/// Reads stored bytes from front to back. Every read past the end is an error.
pub struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        let (taken, rest) = self.0.split_at_checked(len).ok_or(Error::Damaged)?;
        self.0 = rest;
        Ok(taken)
    }

    pub fn array<const N: usize>(&mut self) -> Result<[u8; N], Error> {
        self.take(N)?.try_into().map_err(|_| Error::Damaged)
    }

    pub fn byte(&mut self) -> Result<u8, Error> {
        self.array::<1>().map(|[byte]| byte)
    }

    pub fn bool(&mut self) -> Result<bool, Error> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Damaged),
        }
    }

    pub fn number(&mut self) -> Result<u64, Error> {
        self.array().map(u64::from_be_bytes)
    }

    pub fn len(&mut self) -> Result<usize, Error> {
        usize::try_from(u32::from_be_bytes(self.array()?)).map_err(|_| Error::Damaged)
    }

    pub fn bytes(&mut self) -> Result<&'a [u8], Error> {
        let len = self.len()?;
        self.take(len)
    }

    pub fn text(&mut self) -> Result<String, Error> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| Error::Damaged)
    }
}
