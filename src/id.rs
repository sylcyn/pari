use core::fmt;
use core::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::Error;
use crate::key::random;

/// Names one record on every device. IDs sort by when the record was added,
/// according to the clock. Those from [`get_or_add`](crate::Collection::get_or_add) come first.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Id([u8; 16]);

static LAST: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    /// Replaces the clock on this thread.
    pub static TEST_CLOCK: core::cell::Cell<Option<u64>> = const { core::cell::Cell::new(None) };
    /// Replaces the random numbers on this thread, so that a test can be repeated exactly.
    pub static TEST_RANDOM: core::cell::Cell<Option<prova::Rng64>> =
        const { core::cell::Cell::new(None) };
}

impl Id {
    /// Six bytes of time, then ten random ones.
    pub(crate) fn new() -> Result<Self, Error> {
        let now = now_ms();
        // What other threads add must not change a test that is repeated.
        #[cfg(test)]
        if TEST_RANDOM.get().is_some() {
            return Self::at(now);
        }
        // Records added within the same millisecond keep their order.
        let last = LAST
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
                Some(now.max(last.saturating_add(1)))
            })
            .unwrap_or(now);
        Self::at(now.max(last.saturating_add(1)))
    }

    fn at(time: u64) -> Result<Self, Error> {
        let mut id = random::<16>()?;
        id[..6].copy_from_slice(&time.to_be_bytes()[2..]);
        Ok(Self(id))
    }

    /// The same for the same name on every device. No clock gives the time 0, so [`Self::new`] never makes
    /// one of these.
    pub(crate) fn named(collection: &str, name: &str) -> Self {
        let mut hasher = blake3::Hasher::new_derive_key("pari.v1.named record");
        // The length keeps two different pairs apart.
        hasher.update(&(collection.len() as u64).to_be_bytes());
        hasher.update(collection.as_bytes());
        hasher.update(name.as_bytes());
        let mut id = [0; 16];
        id[6..].copy_from_slice(&hasher.finalize().as_bytes()[..10]);
        Self(id)
    }

    /// Restores an ID from its bytes.
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// The bytes.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

pub fn now_ms() -> u64 {
    #[cfg(test)]
    if let Some(now) = TEST_CLOCK.get() {
        return now;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|now| u64::try_from(now.as_millis()).ok())
        .unwrap_or(0)
}

/// 32 hexadecimal digits.
impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

impl fmt::Debug for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Id({self})")
    }
}

impl FromStr for Id {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        if text.len() != 32 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::InvalidId);
        }
        u128::from_str_radix(text, 16)
            .map(|n| Self(n.to_be_bytes()))
            .map_err(|_| Error::InvalidId)
    }
}
