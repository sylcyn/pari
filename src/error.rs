use core::fmt;

use crate::id::Id;

/// What can go wrong.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The record does not exist here, is in another collection or was deleted forever. `update`
    /// also reports this for a record in the trash.
    NotFound(Id),
    /// The file was made with another key, or the part that shows this is damaged. Nothing was
    /// changed.
    WrongKey,
    /// The key is all zeros. It is not a key, but an empty record in a secret store.
    EmptyKey,
    /// Stored data does not match what was saved.
    Damaged,
    /// Records of this kind were saved before it became unencrypted, or the other way round. See
    /// [`record!`](crate::record!). Or a device with a key and one without tried to share records.
    EncryptionChanged,
    /// The file belongs to another program, or has another purpose. Its contents were not changed.
    NotSyncato,
    /// The data was saved in a format that this version does not know.
    UnknownFormat,
    /// A stored field does not fit the type in the struct.
    WrongType {
        /// The record.
        id: Id,
        /// The field's name.
        field: String,
    },
    /// A field name is empty or starts with `$`, or a device name is empty, longer than 100 bytes or
    /// contains control characters or invisible ones.
    InvalidName(String),
    /// The record is larger than [`MAX_RECORD_BYTES`](crate::MAX_RECORD_BYTES).
    TooLarge,
    /// The database was used inside a closure that was changing it.
    Busy,
    /// The system has no secure random numbers.
    NoRandomNumbers,
    /// The text is not an [`Id`].
    InvalidId,
    /// The text is not a link to a relay.
    InvalidLink,
    /// The text is not a code from another device, or not the current recovery code of this space.
    InvalidCode,
    /// The code for a new device can no longer be used: 10 minutes have passed, it was used already, or
    /// the other device said no. It also ends when the relay restarts, the key is replaced or eight newer
    /// codes were made.
    Expired,
    /// Another device already has that name.
    NameTaken,
    /// The space on the relay has 100 devices, which is the most. Remove one first.
    TooManyDevices,
    /// This database has no link to a relay yet.
    NotConnected,
    /// The relay does not let this device in, normally because it was removed. If it could sync until
    /// now, it may do only that.
    NotAllowed,
    /// The clocks of this device and the relay are more than 10 minutes apart. The newest edit wins,
    /// so a wrong clock would make the wrong one win. Both are in milliseconds since 1970.
    WrongClock {
        /// This device's clock.
        device: u64,
        /// The relay's clock.
        relay: u64,
    },
    /// Reading or writing the store failed.
    Store(Box<dyn std::error::Error + Send + Sync>),
    /// The relay could not be reached or did not do its part.
    Relay(Box<dyn std::error::Error + Send + Sync>),
}

impl Error {
    /// For a [`Store`](crate::Store) of your own.
    pub fn store(cause: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Store(cause.into())
    }

    /// For a [`Transport`](crate::Transport) of your own.
    pub fn relay(cause: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        Self::Relay(cause.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(id) => write!(f, "record {id} was not found"),
            Self::WrongKey => f.write_str("the file was made with another key or is damaged"),
            Self::EmptyKey => f.write_str("the key is empty"),
            Self::Damaged => f.write_str("the stored data is damaged"),
            Self::EncryptionChanged => {
                f.write_str("these records were saved with another choice of encryption")
            }
            Self::NotSyncato => f.write_str("the file belongs to another program"),
            Self::UnknownFormat => {
                f.write_str("the data is in a format this version does not know")
            }
            Self::WrongType { id, field } => {
                write!(f, "field `{field}` of record {id} has another type")
            }
            Self::InvalidName(name) => write!(f, "{name:?} cannot be a name"),
            Self::TooLarge => f.write_str("the record is too large"),
            Self::Busy => f.write_str("the database was used inside a change to it"),
            Self::NoRandomNumbers => f.write_str("the system has no secure random numbers"),
            Self::InvalidId => f.write_str("not a record ID"),
            Self::InvalidLink => f.write_str("not a link to a relay"),
            Self::InvalidCode => f.write_str("not a valid code"),
            Self::Expired => f.write_str("the code can no longer be used"),
            Self::NameTaken => f.write_str("another device already has that name"),
            Self::TooManyDevices => f.write_str("the relay has no room for another device"),
            Self::NotConnected => f.write_str("this device is not connected to a relay"),
            Self::NotAllowed => f.write_str("the relay does not allow this device to do that"),
            Self::WrongClock { device, relay } => {
                let minutes = device.abs_diff(*relay) / 60_000;
                let way = if device > relay { "ahead of" } else { "behind" };
                write!(
                    f,
                    "this device's clock is {minutes} minutes {way} the relay's"
                )
            }
            Self::Store(cause) => write!(f, "storage failed: {cause}"),
            Self::Relay(cause) => write!(f, "syncing failed: {cause}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(cause) | Self::Relay(cause) => Some(&**cause),
            _ => None,
        }
    }
}
