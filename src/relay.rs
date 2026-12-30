use core::fmt;
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::{Duration, Instant};

use zeroize::Zeroizing;

use crate::channel::{Channel, MAX_MESSAGE, PATIENCE, PublicKey, SecretKey, ask_key, broken};
use crate::error::Error;
use crate::id::now_ms;
use crate::sync::{Answer, Checkpoint, Page, Receipt, Transport, Upload};
use crate::wire::{self, List, Order, Reply};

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
/// understand it without the [`Key`](crate::Key). [`Syncato::connect`](crate::Syncato::connect) keeps it
/// inside the encrypted file.
pub struct Link(Zeroizing<String>);

impl Link {
    pub(crate) fn new(relay: &PublicKey, device: &SecretKey, address: &str) -> Result<Self, Error> {
        let text = write_keys(PREFIX, &[relay, device], address);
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
pub struct Parts {
    pub relay: PublicKey,
    pub device: SecretKey,
    pub address: String,
}

impl Parts {
    pub fn read(text: &str) -> Result<Self, Error> {
        let (keys, address) = read_keys::<2>(PREFIX, text).ok_or(Error::InvalidLink)?;
        Ok(Self {
            relay: keys[0],
            device: Zeroizing::new(keys[1]),
            address,
        })
    }
}

/// Some keys and the relay's address as text.
pub fn write_keys(prefix: &str, keys: &[&[u8; 32]], address: &str) -> Zeroizing<String> {
    let mut text = Zeroizing::new(String::with_capacity(300 + address.len()));
    text.push_str(prefix);
    text.push('.');
    for byte in keys.iter().copied().flatten() {
        for digit in [byte >> 4, byte & 15] {
            text.extend(char::from_digit(digit.into(), 16));
        }
    }
    text.push('.');
    text.push_str(address);
    text
}

pub fn read_keys<const N: usize>(
    prefix: &str,
    text: &str,
) -> Option<(Zeroizing<[[u8; 32]; N]>, String)> {
    let text = text.trim().strip_prefix(prefix)?.strip_prefix('.')?;
    let (digits, address) = text.split_once('.')?;
    let mut digits = digits.bytes().map(|digit| char::from(digit).to_digit(16));
    let mut keys = Zeroizing::new([[0; 32]; N]);
    for byte in keys.as_flattened_mut() {
        let value = digits.next()?? * 16 + digits.next()??;
        *byte = u8::try_from(value).ok()?;
    }
    (digits.next().is_none() && is_address(address)).then(|| (keys, address.to_owned()))
}

pub fn is_address(text: &str) -> bool {
    let odd = |c: char| c.is_whitespace() || c.is_control() || c == '/';
    text.rsplit_once(':').is_some_and(|(host, port)| {
        !host.is_empty() && !host.contains(odd) && port.parse::<u16>().is_ok_and(|port| port != 0)
    })
}

fn open_stream(address: &str) -> Result<TcpStream, Error> {
    let addresses = address.to_socket_addrs();
    let mut result = Err(Error::relay("the relay's address was not found"));
    for address in addresses.map_err(Error::relay)? {
        result = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT).map_err(Error::relay);
        if result.is_ok() {
            break;
        }
    }
    result
}

/// The public key of the relay at `address`, if it says the truth.
pub fn key_at(address: &str) -> Result<PublicKey, Error> {
    ask_key(&open_stream(address)?)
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
        Parts::read(link).map(Self::to)
    }

    pub(crate) const fn to(link: Parts) -> Self {
        Self { link, open: None }
    }

    fn connect(&self) -> Result<Channel, Error> {
        let stream = open_stream(&self.link.address)?;
        let mut channel = Channel::connect(stream.into(), &self.link.device, &self.link.relay)?;
        let relay =
            wire::read_welcome(&channel.receive(PATIENCE, MAX_MESSAGE)?).map_err(not_damaged)?;
        let device = now_ms();
        if device.abs_diff(relay) > MAX_CLOCK_ERROR_MS {
            return Err(Error::WrongClock { device, relay });
        }
        Ok(channel)
    }

    fn ask<T: Reply>(&mut self, request: &[u8]) -> Result<Option<T>, Error> {
        let talk = |mut channel: Channel| {
            channel.send(request)?;
            let reply = channel.receive(PATIENCE, MAX_MESSAGE)?;
            Ok::<_, Error>((channel, reply))
        };
        // After an error it is gone, because nobody knows what was still on its way.
        let open = self.open.take();
        let open = open.filter(|(_, used)| used.elapsed() < MAX_IDLE);
        // The relay may have restarted since, or the network changed. Asking again is safe: whatever the
        // relay has done already, it does not do twice.
        let (channel, reply) = match open.map(|(channel, _)| talk(channel)) {
            Some(Ok(done)) => done,
            _ => talk(self.connect()?)?,
        };
        let reply = wire::read_reply(&reply).map_err(not_damaged)?;
        self.open = Some((channel, Instant::now()));
        Ok(reply)
    }

    pub(crate) fn order(&mut self, order: &Order) -> Result<Vec<Vec<u8>>, Error> {
        let List(items) = self.ask(&order.write()?)?.ok_or_else(broken)?;
        Ok(items)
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
