//! An encrypted connection on which both sides have proved who they are.
//!
//! The handshake and the encryption are the Noise protocol, pattern XK, from the `snow` crate. This
//! file only cuts messages into frames and limits how long and how much the other side may send.
//!
//! [`Pairing`] uses pattern NK for the two messages with which a new device joins.

use std::io::{Error as IoError, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use snow::params::DHChoice;
use snow::resolvers::{CryptoResolver, DefaultResolver};
use snow::{Builder, HandshakeState, TransportState};
use zeroize::Zeroizing;

use crate::error::Error;

pub type PublicKey = [u8; 32];
pub type SecretKey = Zeroizing<[u8; 32]>;

const PROTOCOL: &str = "Noise_XK_25519_ChaChaPoly_BLAKE2s";
/// Another version of the messages needs another name here. The two sides then refuse each other.
const NAME: &[u8] = b"pari relay 1";
/// The most that Noise allows, including what the encryption adds.
const FRAME: usize = 65_535;
const TAG: usize = 16;
/// The longest message of the handshake: a key and an empty text, both encrypted.
const HANDSHAKE_FRAME: usize = 64;
const HANDSHAKE_PATIENCE: Duration = Duration::from_secs(10);
/// How long one frame of an answer may take.
pub const PATIENCE: Duration = Duration::from_secs(30);
/// The largest message. A full batch of records and one that outgrew its size limit fit easily.
pub const MAX_MESSAGE: usize = 10 * 1024 * 1024;

pub struct Channel {
    stream: Arc<TcpStream>,
    noise: TransportState,
}

pub fn new_keys() -> Result<(SecretKey, PublicKey), Error> {
    let pair = builder()?.generate_keypair().map_err(Error::relay)?;
    let secret = Zeroizing::new(pair.private);
    Ok((Zeroizing::new(key(&secret)?), key(&pair.public)?))
}

/// The public half of `secret`.
pub fn public_key(secret: &SecretKey) -> Result<PublicKey, Error> {
    let pair = DefaultResolver.resolve_dh(&DHChoice::Curve25519);
    let mut pair = pair.ok_or_else(broken)?;
    pair.set(&secret[..]);
    key(pair.pubkey())
}

/// Asks the relay at the other end for its public key. Nothing shows yet that the answer is true.
pub fn ask_key(stream: &TcpStream) -> Result<PublicKey, Error> {
    write_frame(stream, &[])?;
    key(&read_frame(stream, HANDSHAKE_FRAME, HANDSHAKE_PATIENCE)?)
}

fn key(bytes: &[u8]) -> Result<[u8; 32], Error> {
    bytes.try_into().map_err(Error::relay)
}

fn builder<'a>() -> Result<Builder<'a>, Error> {
    let protocol = PROTOCOL.parse().map_err(Error::relay)?;
    Builder::new(protocol).prologue(NAME).map_err(Error::relay)
}

const PAIRING: &str = "Noise_NKpsk0_25519_ChaChaPoly_BLAKE2s";
const PAIRING_NAME: &[u8] = b"pari pairing 1";

/// One request and one answer between a new device and the one that made the code.
///
/// The code holds a secret and the public key of the device that made it. Without the secret, nobody
/// can ask. With it, but without the private key, nobody can read the request. And only who asked can
/// read the answer.
pub struct Pairing(HandshakeState);

impl Pairing {
    /// The new device's side. `relay` is the one that the code leads to. Returns the request with `message` inside.
    pub fn ask(
        secret: &[u8; 32],
        host: &PublicKey,
        relay: &PublicKey,
        message: &[u8],
    ) -> Result<(Self, Vec<u8>), Error> {
        let name = [PAIRING_NAME, relay].concat();
        let builder = Self::builder(secret, &name)?.remote_public_key(host);
        let noise = builder.and_then(Builder::build_initiator);
        let mut pairing = Self(noise.map_err(Error::relay)?);
        let request = pairing.write(message)?;
        Ok((pairing, request))
    }

    /// The other side. Returns the message inside `request`.
    pub fn receive(
        secret: &[u8; 32],
        own: &SecretKey,
        relay: &PublicKey,
        request: &[u8],
    ) -> Result<(Self, Vec<u8>), Error> {
        let name = [PAIRING_NAME, relay].concat();
        let builder = Self::builder(secret, &name)?.local_private_key(&own[..]);
        let noise = builder.and_then(Builder::build_responder);
        let mut pairing = Self(noise.map_err(Error::relay)?);
        let message = pairing.read(request)?.to_vec();
        Ok((pairing, message))
    }

    /// `name` includes the relay, because both must mean the same one. Otherwise someone who changed the code could bring the new device to
    /// theirs.
    fn builder<'a>(secret: &'a [u8; 32], name: &'a [u8]) -> Result<Builder<'a>, Error> {
        let builder = Builder::new(PAIRING.parse().map_err(Error::relay)?);
        let builder = builder.prologue(name);
        builder
            .and_then(|builder| builder.psk(0, secret))
            .map_err(Error::relay)
    }

    pub fn write(&mut self, message: &[u8]) -> Result<Vec<u8>, Error> {
        let mut out = vec![0; message.len() + 64];
        let len = self
            .0
            .write_message(message, &mut out)
            .map_err(Error::relay)?;
        out.truncate(len);
        Ok(out)
    }

    /// After an error it can be called again.
    pub fn read(&mut self, sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
        let mut out = Zeroizing::new(vec![0; sealed.len()]);
        let len = self
            .0
            .read_message(sealed, &mut out)
            .map_err(Error::relay)?;
        out.truncate(len);
        Ok(out)
    }
}

impl Channel {
    /// The device's side. Fails if the other side is not the relay with the key `relay`.
    pub fn connect(
        stream: Arc<TcpStream>,
        own: &SecretKey,
        relay: &PublicKey,
    ) -> Result<Self, Error> {
        let noise = builder()?
            .local_private_key(&own[..])
            .and_then(|builder| builder.remote_public_key(relay)?.build_initiator())
            .map_err(Error::relay)?;
        Self::shake_hands(stream, noise, None)
    }

    /// The relay's side. Returns who called. Nobody has checked yet whether they are welcome.
    pub fn accept(
        stream: Arc<TcpStream>,
        own: &SecretKey,
        public: &PublicKey,
    ) -> Result<(Self, PublicKey), Error> {
        let noise = builder()?
            .local_private_key(&own[..])
            .and_then(Builder::build_responder)
            .map_err(Error::relay)?;
        let channel = Self::shake_hands(stream, noise, Some(public))?;
        let caller = channel.noise.get_remote_static().unwrap_or_default();
        let caller = key(caller)?;
        Ok((channel, caller))
    }

    /// `public` is for a caller that has only a recovery code, see [`ask_key`].
    fn shake_hands(
        stream: Arc<TcpStream>,
        mut noise: HandshakeState,
        mut public: Option<&PublicKey>,
    ) -> Result<Self, Error> {
        stream.set_nodelay(true).map_err(Error::relay)?;
        stream
            .set_write_timeout(Some(PATIENCE))
            .map_err(Error::relay)?;
        let mut buffer = [0; HANDSHAKE_FRAME];
        while !noise.is_handshake_finished() {
            if noise.is_my_turn() {
                let len = noise
                    .write_message(&[], &mut buffer)
                    .map_err(Error::relay)?;
                write_frame(&stream, &buffer[..len])?;
            } else {
                let frame = read_frame(&stream, HANDSHAKE_FRAME, HANDSHAKE_PATIENCE)?;
                if frame.is_empty()
                    && let Some(public) = public.take()
                {
                    write_frame(&stream, public)?;
                    continue;
                }
                noise
                    .read_message(&frame, &mut buffer)
                    .map_err(Error::relay)?;
            }
        }
        let noise = noise.into_transport_mode().map_err(Error::relay)?;
        Ok(Self { stream, noise })
    }

    pub fn send(&mut self, message: &[u8]) -> Result<(), Error> {
        let len = u32::try_from(message.len()).map_err(|_| Error::TooLarge)?;
        let message = [&len.to_be_bytes(), message].concat();
        let mut buffer = vec![0; FRAME];
        for part in message.chunks(FRAME - TAG) {
            let len = self
                .noise
                .write_message(part, &mut buffer)
                .map_err(Error::relay)?;
            write_frame(&self.stream, &buffer[..len])?;
        }
        Ok(())
    }

    /// Waits up to `patience` for each frame. Memory is used only for what has arrived, and no message may
    /// be larger than `max`.
    pub fn receive(&mut self, patience: Duration, max: usize) -> Result<Vec<u8>, Error> {
        let mut message = self.receive_frame(patience)?;
        let len = message.first_chunk().ok_or_else(broken)?;
        let len = usize::try_from(u32::from_be_bytes(*len)).map_err(Error::relay)?;
        if len > max {
            return Err(broken());
        }
        message.drain(..4);
        let mut full = message.len() + 4 == FRAME - TAG;
        while message.len() < len {
            // `send` fills all frames but the last. Smaller ones could make a message take forever.
            if !full {
                return Err(broken());
            }
            let part = self.receive_frame(patience)?;
            full = part.len() == FRAME - TAG;
            message.extend(part);
        }
        if message.len() > len {
            return Err(broken());
        }
        Ok(message)
    }

    fn receive_frame(&mut self, patience: Duration) -> Result<Vec<u8>, Error> {
        let frame = read_frame(&self.stream, FRAME, patience)?;
        let mut plain = vec![0; frame.len()];
        let len = self
            .noise
            .read_message(&frame, &mut plain)
            .map_err(Error::relay)?;
        plain.truncate(len);
        Ok(plain)
    }
}

pub fn broken() -> Error {
    Error::relay("the other side sent something that cannot be understood")
}

fn write_frame(mut stream: &TcpStream, frame: &[u8]) -> Result<(), Error> {
    let len = u16::try_from(frame.len()).map_err(Error::relay)?;
    let frame = [&len.to_be_bytes(), frame].concat();
    stream.write_all(&frame).map_err(Error::relay)
}

fn read_frame(stream: &TcpStream, max: usize, patience: Duration) -> Result<Vec<u8>, Error> {
    let deadline = Instant::now() + patience;
    let mut len = [0; 2];
    read(stream, &mut len, deadline).map_err(Error::relay)?;
    let len = usize::from(u16::from_be_bytes(len));
    if len > max {
        return Err(broken());
    }
    let mut frame = vec![0; len];
    read(stream, &mut frame, deadline).map_err(Error::relay)?;
    Ok(frame)
}

/// Fills `out`. The deadline is for all of it, so sending byte by byte wins no time.
fn read(mut stream: &TcpStream, mut out: &mut [u8], deadline: Instant) -> Result<(), IoError> {
    while !out.is_empty() {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(ErrorKind::TimedOut.into());
        }
        // On Windows, a read that waits does not notice that the relay hangs up, so look again often.
        stream.set_read_timeout(Some(left.min(Duration::from_millis(100))))?;
        match stream.read(out) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(len) => out = &mut out[len..],
            Err(e) => match e.kind() {
                ErrorKind::Interrupted | ErrorKind::TimedOut | ErrorKind::WouldBlock => {}
                _ => return Err(e),
            },
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    /// Two ends of a connection.
    fn pair() -> Result<(Channel, Channel), Error> {
        let listener = TcpListener::bind("127.0.0.1:0").map_err(Error::relay)?;
        let address = listener.local_addr().map_err(Error::relay)?;
        let ((relay, public), (device, _)) = (new_keys()?, new_keys()?);
        std::thread::scope(|scope| {
            let accepted = scope.spawn(|| {
                let (stream, _) = listener.accept().map_err(Error::relay)?;
                Channel::accept(stream.into(), &relay, &public)
            });
            let stream = TcpStream::connect(address).map_err(Error::relay)?;
            let connected = Channel::connect(stream.into(), &device, &public)?;
            let (accepted, _) = accepted.join().map_err(|_| broken())??;
            Ok((connected, accepted))
        })
    }

    #[test]
    fn messages_of_every_length_arrive_whole() -> Result<(), Error> {
        let (mut from, mut to) = pair()?;
        let full = FRAME - TAG;
        for len in [0, 1, full - 5, full - 4, full - 3, 2 * full - 4, 200_000] {
            let message: Vec<u8> = (0..len).map(|n| n.to_le_bytes()[0]).collect();
            // On two threads, because a long one does not fit into the system's buffers.
            let received = std::thread::scope(|scope| {
                scope.spawn(|| from.send(&message));
                to.receive(PATIENCE, MAX_MESSAGE)
            });
            assert!(received? == message, "{len}");
        }
        Ok(())
    }

    #[test]
    fn a_message_in_small_pieces_or_too_large_is_refused_at_once() -> Result<(), Error> {
        let claim = |len: usize| u32::try_from(len).unwrap_or(u32::MAX).to_be_bytes();
        for first in [claim(1000), claim(MAX_MESSAGE + 1), claim(1)] {
            let (mut from, mut to) = pair()?;
            let mut buffer = [0; 100];
            let text = [&first[..], &[7; 9]].concat();
            let len = from.noise.write_message(&text, &mut buffer);
            write_frame(&from.stream, &buffer[..len.map_err(Error::relay)?])?;
            // Without the rule, it would wait for the rest until the time is up.
            let started = Instant::now();
            assert!(to.receive(PATIENCE, MAX_MESSAGE).is_err());
            assert!(started.elapsed() < Duration::from_secs(5));
        }
        Ok(())
    }
}
