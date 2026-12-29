//! The key and everything that uses the cryptography crates: `BLAKE3` and `XChaCha20-Poly1305`.

use core::fmt;

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use zeroize::Zeroizing;

use crate::error::Error;
use crate::store::RowId;

const FORMAT: u8 = 1;
const NONCE_LEN: usize = 24;
/// Records are padded to a multiple of this, so storage sees only a rough size.
const BUCKET: usize = 256;

pub fn random<const N: usize>() -> Result<[u8; N], Error> {
    let mut out = [0u8; N];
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
    seal: Zeroizing<[u8; 32]>,
    name: Zeroizing<[u8; 32]>,
}

impl Secrets {
    pub fn new(key: &Key) -> Self {
        let derive = |purpose| Zeroizing::new(blake3::derive_key(purpose, key.as_bytes()));
        Self {
            seal: derive("syncato.v1.seal"),
            name: derive("syncato.v1.name"),
        }
    }

    /// Stands in for `name` where storage can see it. Only the key can tell what it stands for.
    pub fn hide(&self, kind: &str, name: &[u8]) -> RowId {
        let mut hasher = Zeroizing::new(blake3::Hasher::new_keyed(&self.name));
        hasher.update(kind.as_bytes()).update(&[0]).update(name);
        let mut out = [0u8; 16];
        Zeroizing::new(hasher.finalize_xof()).fill(&mut out);
        out
    }

    /// Encrypts `plain` for `row`. It opens nowhere else.
    pub fn seal(&self, row: &RowId, plain: &[u8]) -> Result<Vec<u8>, Error> {
        let len = u32::try_from(plain.len()).map_err(|_| Error::TooLarge)?;
        let mut padded = Vec::with_capacity(plain.len() + 4 + BUCKET);
        padded.extend_from_slice(&len.to_be_bytes());
        padded.extend_from_slice(plain);
        padded.resize(padded.len().next_multiple_of(BUCKET), 0);

        let nonce = random::<NONCE_LEN>()?;
        let sealed = self
            .cipher()
            .encrypt(&XNonce::from(nonce), place(row, &padded))
            .map_err(|_| Error::TooLarge)?;
        let mut out = Vec::with_capacity(1 + NONCE_LEN + sealed.len());
        out.push(FORMAT);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&sealed);
        Ok(out)
    }

    pub fn open(&self, row: &RowId, sealed: &[u8]) -> Result<Vec<u8>, Error> {
        let (format, rest) = sealed.split_first().ok_or(Error::Damaged)?;
        if *format != FORMAT {
            return Err(Error::UnknownFormat);
        }
        let (nonce, body) = rest
            .split_first_chunk::<NONCE_LEN>()
            .ok_or(Error::Damaged)?;
        let mut plain = self
            .cipher()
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

    fn cipher(&self) -> XChaCha20Poly1305 {
        XChaCha20Poly1305::new((&*self.seal).into())
    }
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
            assert_eq!((sealed.len() - 1 - NONCE_LEN - 16) % BUCKET, 0);
            assert_eq!(secrets.open(&[1; 16], &sealed)?, plain);
            assert!(secrets.open(&[2; 16], &sealed).is_err());
            assert!(other.open(&[1; 16], &sealed).is_err());
        }
        let sealed = secrets.seal(&[1; 16], b"secret")?;
        for at in 0..sealed.len() {
            let mut damaged = sealed.clone();
            damaged[at] ^= 1;
            assert!(secrets.open(&[1; 16], &damaged).is_err(), "byte {at}");
            assert!(
                secrets.open(&[1; 16], &sealed[..at]).is_err(),
                "length {at}"
            );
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
