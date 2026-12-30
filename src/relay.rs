use core::fmt;
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::{Duration, Instant};

use zeroize::Zeroizing;

use crate::channel::{Channel, MAX_MESSAGE, PATIENCE, PublicKey, SecretKey, broken};
use crate::error::Error;
use crate::id::now_ms;
use crate::sync::{Answer, Checkpoint, Page, Receipt, Transport, Upload};
use crate::wire::{self, Reply};

const PREFIX: &str = "syncato1";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// The relay hangs up after 60 seconds without a request, so an older connection is not used again.
const MAX_IDLE: Duration = Duration::from_secs(30);
const MAX_CLOCK_ERROR_MS: u64 = 10 * 60 * 1000;
/// Leaves room for the rest of the message.
pub const MAX_UPLOAD: usize = MAX_MESSAGE - 2 * 1024 * 1024;

/// Lets one device reach one relay. Make one with [`RelayServer::add_device`](crate::RelayServer).
///
/// Whoever has it can read and replace what the device's space on the relay contains, though not
/// understand it without the [`Key`](crate::Key). Keep it where you keep the key.
pub struct Link(Zeroizing<String>);

impl Link {
    pub(crate) fn new(relay: &PublicKey, device: &SecretKey, address: &str) -> Result<Self, Error> {
        let mut text = Zeroizing::new(String::with_capacity(200 + address.len()));
        text.push_str(PREFIX);
        text.push('.');
        for byte in relay.iter().chain(device.iter()) {
            for digit in [byte >> 4, byte & 15] {
                text.extend(char::from_digit(digit.into(), 16));
            }
        }
        text.push('.');
        text.push_str(address);
        Parts::read(&text)?;
        Ok(Self(text))
    }

    /// The text for [`Relay::new`].
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Writes the text to a new file that only its owner can read, where the system has such
    /// permissions. A file that exists is an error and stays as it is.
    pub fn save(&self, path: impl AsRef<Path>) -> std::io::Result<()> {
        let mut file = crate::sqlite::new_file(path.as_ref())?;
        std::io::Write::write_all(&mut file, self.0.as_bytes())?;
        file.sync_all()
    }
}

/// Never prints the text.
impl fmt::Debug for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Link(..)")
    }
}

/// What a [`Link`] says.
struct Parts {
    relay: PublicKey,
    device: SecretKey,
    address: String,
}

impl Parts {
    fn read(text: &str) -> Result<Self, Error> {
        let read = || {
            let text = text.trim().strip_prefix(PREFIX)?.strip_prefix('.')?;
            let (keys, address) = text.split_once('.')?;
            let (host, port) = address.rsplit_once(':')?;
            let odd = |c: char| c.is_whitespace() || c.is_control() || c == '/';
            if host.is_empty() || host.contains(odd) || port.parse::<u16>().ok()? == 0 {
                return None;
            }
            let mut digits = keys.bytes().map(|digit| char::from(digit).to_digit(16));
            let mut both = Zeroizing::new([[0; 32]; 2]);
            for byte in both.as_flattened_mut() {
                let value = digits.next()?? * 16 + digits.next()??;
                *byte = u8::try_from(value).ok()?;
            }
            digits.next().is_none().then(|| Self {
                relay: both[0],
                device: Zeroizing::new(both[1]),
                address: address.to_owned(),
            })
        };
        read().ok_or(Error::InvalidLink)
    }
}

/// Reaches a [`RelayServer`](crate::RelayServer) over the network.
///
/// It connects when a sync needs it, so creating one works offline. Keep it to use the connection for
/// several syncs. If a sync fails, the next one connects again.
///
/// If the relay cannot be reached, a sync can take 10 seconds or more to give up, so sync on another
/// thread than the one that draws your app.
pub struct Relay {
    link: Parts,
    open: Option<(Channel, Instant)>,
}

impl Relay {
    /// Uses the text of a [`Link`]. White space around it does not matter.
    pub fn new(link: &str) -> Result<Self, Error> {
        let link = Parts::read(link)?;
        Ok(Self { link, open: None })
    }

    fn connect(&self) -> Result<Channel, Error> {
        let addresses = self.link.address.to_socket_addrs();
        let mut result = Err(Error::relay("the relay's address was not found"));
        for address in addresses.map_err(Error::relay)? {
            result = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT).map_err(Error::relay);
            if result.is_ok() {
                break;
            }
        }
        let mut channel = Channel::connect(result?.into(), &self.link.device, &self.link.relay)?;
        let relay = wire::read_welcome(&channel.receive(PATIENCE)?).map_err(not_damaged)?;
        let device = now_ms();
        if device.abs_diff(relay) > MAX_CLOCK_ERROR_MS {
            return Err(Error::WrongClock { device, relay });
        }
        Ok(channel)
    }

    fn ask<T: Reply>(&mut self, request: &[u8]) -> Result<Option<T>, Error> {
        // After an error it is gone, because nobody knows what was still on its way.
        let mut channel = match self.open.take() {
            Some((channel, used)) if used.elapsed() < MAX_IDLE => channel,
            _ => self.connect()?,
        };
        channel.send(request)?;
        let reply = wire::read_reply(&channel.receive(PATIENCE)?).map_err(not_damaged)?;
        self.open = Some((channel, Instant::now()));
        Ok(reply)
    }
}

/// `Damaged` is about the app's own data. This is about what the relay said.
fn not_damaged(error: Error) -> Error {
    match error {
        Error::Damaged => broken(),
        error => error,
    }
}

impl Transport for Relay {
    fn pull(&mut self, known: &Checkpoint, since: u64) -> Result<Option<Page>, Error> {
        self.ask(&wire::pull(known, since))
    }

    fn push(&mut self, known: &Checkpoint, records: &[Upload]) -> Result<Option<Receipt>, Error> {
        // Such a record always comes alone.
        if records.iter().any(|record| record.data.len() > MAX_UPLOAD) {
            return Ok(Some(Receipt {
                newest: *known,
                answers: vec![Answer::Refused; records.len()],
            }));
        }
        self.ask(&wire::push(known, records)?)
    }
}

/// Never prints the secrets.
impl fmt::Debug for Relay {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Relay")
            .field("address", &self.link.address)
            .finish_non_exhaustive()
    }
}
