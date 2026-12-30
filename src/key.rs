//! The key and everything that uses the cryptography crates: `BLAKE3` and `XChaCha20-Poly1305`.

use core::fmt;

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use zeroize::Zeroizing;

use crate::error::Error;
use crate::store::RowId;

const NONCE_LEN: usize = 24;
/// Records are padded to a multiple of this, so storage sees only a rough size.
const BUCKET: usize = 256;

pub fn random<const N: usize>() -> Result<[u8; N], Error> {
    let mut out = [0u8; N];
    #[cfg(test)]
    if let Some(mut random) = crate::id::TEST_RANDOM.get() {
        random.fill_bytes(&mut out);
        crate::id::TEST_RANDOM.set(Some(random));
        return Ok(out);
    }
    getrandom::fill(&mut out).map_err(|_| Error::NoRandomNumbers)?;
    Ok(out)
}

/// The secret that opens a database. Wiped from memory when dropped.
#[derive(Clone)]
pub struct Key(Zeroizing<[u8; 32]>);

impl Key {
    /// Creates a new random key.
    pub fn generate() -> Result<Self, Error> {
        Self::from_bytes(*Zeroizing::new(random()?))
    }

    /// Restores a key from its bytes. Use 32 random bytes, never a password. All zeros is an error.
    pub fn from_bytes(bytes: [u8; 32]) -> Result<Self, Error> {
        let bytes = Zeroizing::new(bytes);
        if *bytes == [0; 32] {
            return Err(Error::EmptyKey);
        }
        Ok(Self(bytes))
    }

    /// No key: everything in the database is unencrypted.
    ///
    /// Anyone who can reach the file or the relay can then read every record and change it unnoticed.
    /// Damage by accident is still found. A database cannot switch between a key and no key later: copy
    /// the records to a new one instead.
    ///
    /// To leave out the encryption of some records only, see [`record!`](crate::record!).
    pub fn none() -> Self {
        Self(Zeroizing::new([0; 32]))
    }

    /// Whether it is a key and not [`Self::none`].
    pub(crate) fn is_some(&self) -> bool {
        *self.0 != [0; 32]
    }

    /// The secret bytes, for keeping in a secret store.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Key(..)")
    }
}

/// A key for each purpose, made from the [`Key`].
pub struct Secrets {
    /// `None` leaves out the encryption. The names are then no secret either.
    seal: Option<Zeroizing<[u8; 32]>>,
    name: Zeroizing<[u8; 32]>,
}

impl Secrets {
    pub fn new(key: &Key) -> Self {
        // Another way of sealing needs other names here, so that no version misreads another's data.
        let derive = |purpose| Zeroizing::new(blake3::derive_key(purpose, key.as_bytes()));
        Self {
            seal: key.is_some().then(|| derive("pari.v1.seal")),
            name: derive("pari.v1.name"),
        }
    }

    /// Stands in for `name` where storage can see it. Only the key can tell what it stands for.
    pub fn hide(&self, kind: &str, name: &[u8]) -> RowId {
        self.hash(kind, &[], name)
    }

    pub const fn encrypt(&self) -> bool {
        self.seal.is_some()
    }

    /// `place` must always have the same length for the same `kind`.
    fn hash(&self, kind: &str, place: &[u8], data: &[u8]) -> [u8; 16] {
        let mut hasher = Zeroizing::new(blake3::Hasher::new_keyed(&self.name));
        hasher.update(kind.as_bytes()).update(&[0]);
        hasher.update(place).update(data);
        let mut out = [0u8; 16];
        Zeroizing::new(hasher.finalize_xof()).fill(&mut out);
        out
    }

    /// Encrypts `plain` for `row`. It opens nowhere else.
    ///
    /// Without a key it only adds a checksum. That finds damage, but anyone can make a new one.
    pub fn seal(&self, row: &RowId, plain: &[u8]) -> Result<Vec<u8>, Error> {
        let Some(key) = &self.seal else {
            return Ok([&self.hash("check", row, plain), plain].concat());
        };
        let len = u32::try_from(plain.len()).map_err(|_| Error::TooLarge)?;
        let mut padded = Zeroizing::new(Vec::with_capacity(plain.len() + 4 + BUCKET));
        padded.extend_from_slice(&len.to_be_bytes());
        padded.extend_from_slice(plain);
        let len = padded.len().next_multiple_of(BUCKET);
        padded.resize(len, 0);

        let nonce = random::<NONCE_LEN>()?;
        let sealed = cipher(key)
            .encrypt(&XNonce::from(nonce), place(row, &padded))
            .map_err(|_| Error::TooLarge)?;
        Ok([&nonce[..], &sealed].concat())
    }

    pub fn open(&self, row: &RowId, sealed: &[u8]) -> Result<Vec<u8>, Error> {
        let Some(key) = &self.seal else {
            let (check, plain) = sealed.split_first_chunk().ok_or(Error::Damaged)?;
            let intact = *check == self.hash("check", row, plain);
            return intact.then(|| plain.to_vec()).ok_or(Error::Damaged);
        };
        let (nonce, body) = sealed
            .split_first_chunk::<NONCE_LEN>()
            .ok_or(Error::Damaged)?;
        let mut plain = cipher(key)
            .decrypt(&XNonce::from(*nonce), place(row, body))
            .map_err(|_| Error::Damaged)?;
        let len = plain.first_chunk::<4>().ok_or(Error::Damaged)?;
        let end = usize::try_from(u32::from_be_bytes(*len))
            .ok()
            .and_then(|len| len.checked_add(4))
            .filter(|end| *end <= plain.len())
            .ok_or(Error::Damaged)?;
        plain.truncate(end);
        plain.drain(..4);
        Ok(plain)
    }
}

fn cipher(key: &[u8; 32]) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new(key.into())
}

const fn place<'a>(row: &'a RowId, msg: &'a [u8]) -> Payload<'a, 'a> {
    Payload { msg, aad: row }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_opens_only_with_its_key_in_its_place() -> Result<(), Error> {
        let secrets = Secrets::new(&Key::generate()?);
        let other = Secrets::new(&Key::generate()?);
        for len in [0, 1, 251, 252, 253, 5000] {
            let plain = vec![7u8; len];
            let sealed = secrets.seal(&[1; 16], &plain)?;
            assert_eq!((sealed.len() - NONCE_LEN - 16) % BUCKET, 0);
            assert_eq!(secrets.open(&[1; 16], &sealed)?, plain);
            assert!(secrets.open(&[2; 16], &sealed).is_err());
            assert!(other.open(&[1; 16], &sealed).is_err());
        }
        let none = Secrets::new(&Key::none());
        for secrets in [secrets, none] {
            let sealed = secrets.seal(&[1; 16], b"secret")?;
            assert_eq!(secrets.open(&[1; 16], &sealed)?, b"secret");
            assert!(secrets.open(&[2; 16], &sealed).is_err());
            for at in 0..sealed.len() {
                let mut damaged = sealed.clone();
                damaged[at] ^= 1;
                assert!(secrets.open(&[1; 16], &damaged).is_err(), "byte {at}");
                let short = secrets.open(&[1; 16], &sealed[..at]);
                assert!(short.is_err(), "length {at}");
            }
        }
        Ok(())
    }

    #[test]
    fn a_hidden_name_depends_on_the_key_and_the_kind() -> Result<(), Error> {
        let (a, b) = (Key::from_bytes([1; 32])?, Key::from_bytes([2; 32])?);
        let (a, b) = (Secrets::new(&a), Secrets::new(&b));
        assert_eq!(a.hide("group", b"tasks"), a.hide("group", b"tasks"));
        assert_ne!(a.hide("group", b"tasks"), a.hide("group", b"notes"));
        assert_ne!(a.hide("group", b"tasks"), a.hide("record", b"tasks"));
        assert_ne!(a.hide("group", b"tasks"), b.hide("group", b"tasks"));
        Ok(())
    }

    #[test]
    fn an_empty_key_is_refused_and_a_key_never_prints() -> Result<(), Error> {
        assert!(matches!(Key::from_bytes([0; 32]), Err(Error::EmptyKey)));
        assert_eq!(format!("{:?}", Key::from_bytes([0xab; 32])?), "Key(..)");
        Ok(())
    }
}
