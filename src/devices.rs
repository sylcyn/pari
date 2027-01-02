//! Adding, removing and recovering devices.

use core::fmt;
use core::ops::Deref;
use core::str::FromStr;
use std::thread;
use std::time::{Duration, Instant};

use zeroize::Zeroizing;

use crate::channel::{Pairing, PublicKey, SecretKey, broken, new_keys, public_key};
use crate::db::Pari;
use crate::error::Error;
use crate::key::{Key, Secrets, random};
use crate::relay::{Link, Parts, Relay, is_address, key_at, read_keys, write_keys};
use crate::server::check_name;
use crate::sync::SyncReport;
use crate::value::Reader;
use crate::wire::Order;

const PREFIX: &str = "pari-join1";
/// Between two questions to the relay.
const PAUSE: Duration = Duration::from_millis(500);

/// A device that syncs with this one.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Device {
    /// What it was called when it joined.
    pub name: String,
    /// Whether it is the one that asked.
    pub is_this: bool,
}

/// These need the feature `relay`.
impl Pari {
    /// Keeps the text of a [`Link`] in the file, for this and all later runs of the app.
    ///
    /// Only the first device needs it. Add the others with [`Self::invite`], which also gives them the
    /// key. It does not contact the relay, so it works offline.
    ///
    /// From then on the records have a key of their own, so this device no longer shares one with others
    /// that use the same [`Key`] and [`sync_with`](Self::sync_with).
    pub fn connect(&self, link: &str) -> Result<(), Error> {
        Parts::read(link)?;
        self.move_to(link.trim(), None)
    }

    /// Where this device looks for the relay, or `None` if it has no link to one.
    pub fn relay_address(&self) -> Result<Option<String>, Error> {
        match self.link() {
            Err(Error::NotConnected) => Ok(None),
            link => Ok(Some(Parts::read(&link?)?.address)),
        }
    }

    /// Looks for the same relay at another address from now on, such as `home.example.net:7700`. Call it on
    /// every device after you moved the relay, with its file, to another place.
    ///
    /// It does not contact the relay, so it works offline. Another relay at that address cannot take its
    /// place: syncing then fails. To use another relay, [connect](Self::connect) with a link from it.
    pub fn set_relay_address(&self, address: &str) -> Result<(), Error> {
        self.change_link(|link| {
            let Parts { relay, device, .. } = Parts::read(link)?;
            Link::new(&relay, &device, address.trim())
        })
    }

    /// Exchanges changes with the relay, see [`Self::sync_with`].
    ///
    /// The connection stays open for the next call. One thread at a time can sync, the others wait. This
    /// and all other calls that use the relay give [`Error::Busy`] in a hook that a sync has called, and
    /// inside an [`update`](crate::Collection::update).
    ///
    /// [`Error::NotAllowed`] means that this device was removed or that another one replaced the key. It
    /// keeps its records, and can [join](Self::join) again.
    pub fn sync(&self) -> Result<SyncReport, Error> {
        self.with_relay(|relay| self.sync_with(relay))
    }

    /// Lets a new device join. Show it the [code](Invite::code), which works once and for 10 minutes.
    pub fn invite(&self) -> Result<Invite, Error> {
        let link = self.link()?;
        let (own, public) = new_keys()?;
        let secret = Zeroizing::new(random()?);
        let guest = public_key(&login(&secret))?;
        self.with_relay(|relay| relay.order(&Order::Invite(guest)))?;
        let Parts { relay, address, .. } = Parts::read(&link)?;
        Ok(Invite {
            db: self.clone(),
            code: write_keys(PREFIX, &[&relay, &public, &secret], &address),
            relay: Relay::new(&link)?,
            own,
            secret,
            guest,
        })
    }

    /// Asks to join the devices of the one that shows `code`. `name` is what this one is called there.
    ///
    /// Records that this device already has stay, and are shared after joining.
    pub fn join(&self, code: &str, name: &str) -> Result<Joining, Error> {
        check_name(name)?;
        let (keys, address) = read_keys::<3>(PREFIX, code).ok_or(Error::InvalidCode)?;
        let [relay, host, secret] = &*keys;
        let (device, public) = new_keys()?;
        let link = Link::new(relay, &device, &address)?;
        // Nobody who only saw the code can know the number, so they could not show the same one.
        let number = u64::from_be_bytes(random()?) % 1_000_000;
        let number = format!("{number:06}");
        let encrypts = [u8::from(self.encrypts())];
        let message = [number.as_bytes(), &public, &encrypts, name.as_bytes()].concat();
        let (pairing, request) = Pairing::ask(secret, host, relay, &message)?;
        let mut relay = Relay::to(Parts {
            relay: *relay,
            device: login(secret),
            address,
        });
        relay.order(&Order::Ask(request)).map_err(expired)?;
        Ok(Joining {
            db: self.clone(),
            relay,
            pairing,
            link,
            number,
            key: None,
            done: false,
        })
    }

    /// The devices that sync with this one, itself first. Those that only sync are among them.
    pub fn devices(&self) -> Result<Vec<Device>, Error> {
        let names = self.with_relay(|relay| relay.order(&Order::Devices))?;
        let device = |(at, name)| {
            Ok(Device {
                name: String::from_utf8(name).map_err(|_| broken())?,
                is_this: at == 0,
            })
        };
        names.into_iter().enumerate().map(device).collect()
    }

    /// Shuts a device out that was sold or wiped. Returns false if there is none with that name.
    ///
    /// If it has set the recovery code, or that was used before, the code stops working too. Set a new one
    /// then, see [`Self::has_recovery_code`]. The device keeps the key, and devices that it let
    /// in stay. So if it may be in the wrong hands, use [`Self::replace_key`] instead.
    pub fn remove_device(&self, name: &str) -> Result<bool, Error> {
        let order = Order::Remove(name.to_owned());
        let removed = self.with_relay(|relay| relay.order(&order))?;
        Ok(!removed.is_empty())
    }

    /// Shuts out every other device, for when one was lost or stolen. Then [invite](Self::invite) the
    /// ones that you still have. They keep the changes that they have not synced yet.
    ///
    /// Everything on the relay is replaced by this device's records under a new key, which the lost
    /// device cannot read. It keeps what it already had. The recovery code stops working, so
    /// [set](Self::set_recovery_code) a new one afterwards. With the old one again, a dishonest relay could
    /// bring back the key that the lost device knows.
    ///
    /// The others are shut out first, then it syncs before and after the change. If it fails, nothing is lost, but it may be half done: call it again.
    /// No other program should sync the same file meanwhile.
    ///
    /// The report is about the first sync. Records that it counts as damaged are gone from the relay, and
    /// come back only if a device that can read them joins again. So use every unencrypted
    /// [collection](Self::collection) of your app before you call this.
    pub fn replace_key(&self) -> Result<SyncReport, Error> {
        let key = if self.encrypts() {
            Key::generate()?
        } else {
            Key::none()
        };
        self.with_relay(|relay| {
            let old = Parts::read(&self.link()?)?;
            // First, or a lost device could keep changing records so that this never ends.
            relay.order(&Order::Alone)?;
            // A copy of this file from before must not get in and go on with the old key.
            let (device, public) = new_keys()?;
            let link = Link::new(&old.relay, &device, &old.address)?;
            // Fetches everything, because the relay may have a good copy of a record that is damaged
            // here. The lost device may have sent something unknown to keep this from ending.
            self.start_over()?;
            let report = self.exchange(relay, true);
            // If this ends early, a later sync must not take what was skipped for known.
            self.start_over()?;
            let report = report?;
            // The relay goes first. Otherwise a device that is interrupted in between would send
            // records with the new key to those that have the old one.
            relay.order(&Order::Replace(public))?;
            self.set_key(&key, link.as_str())?;
            *relay = Relay::new(link.as_str())?;
            self.sync_with(relay)?;
            Ok(report)
        })
    }

    /// Makes `code` the one that gets everything back when all devices are lost. Any earlier one stops
    /// working.
    ///
    /// Show the code to the user and let them write it down before you call this. If it fails, call it
    /// again with the same one. A code that another space of the relay uses is [`Error::InvalidCode`].
    pub fn set_recovery_code(&self, code: &RecoveryCode) -> Result<(), Error> {
        self.with_relay(|relay| {
            let sealed = code.seal(&Parts::read(&self.link()?)?.relay, &self.key()?)?;
            let order = Order::SetRecovery(public_key(&code.login())?, sealed);
            relay.order(&order).map(drop)
        })
    }

    /// Whether there is a recovery code. After [`Self::replace_key`] there is none.
    pub fn has_recovery_code(&self) -> Result<bool, Error> {
        let found = self.with_relay(|relay| relay.order(&Order::HasRecovery))?;
        Ok(!found.is_empty())
    }

    /// Joins with the recovery code instead of another device, and takes the place of a lost one with the
    /// same `name`. `address` is that of the relay, such as `home.example.net:7700`.
    ///
    /// Then [sync](Self::sync). If a lost device may be in the wrong hands, use [`Self::replace_key`]
    /// afterwards.
    pub fn recover(&self, address: &str, code: &RecoveryCode, name: &str) -> Result<(), Error> {
        check_name(name)?;
        let address = address.trim();
        if !is_address(address) {
            return Err(Error::InvalidLink);
        }
        let found = key_at(address)?;
        let mut relay = Relay::to(Parts {
            relay: found,
            device: code.login(),
            address: address.to_owned(),
        });
        let unknown = |error| match error {
            Error::NotAllowed => Error::InvalidCode,
            error => error,
        };
        let sealed = relay.order(&Order::Sealed).map_err(unknown)?;
        let (expected, key) = code.open(sealed.first().ok_or_else(broken)?)?;
        // Only who knows the code could write that, so the caller is not between here and the relay.
        if expected != found {
            return Err(Error::relay("another relay answered"));
        }
        self.check_key(&key)?;
        let (device, public) = new_keys()?;
        let link = Link::new(&found, &device, address)?;
        relay
            .order(&Order::Recover(public, name.to_owned()))
            .map_err(unknown)?;
        self.move_to(link.as_str(), Some(&key))
    }

    fn check_key(&self, key: &Key) -> Result<(), Error> {
        let same = key.is_some() == self.encrypts();
        same.then_some(()).ok_or(Error::EncryptionChanged)
    }
}

/// The key with which a new device calls the relay before it has one of its own.
fn login(secret: &[u8; 32]) -> SecretKey {
    Zeroizing::new(blake3::derive_key("pari.v1.pairing login", secret))
}

/// The relay forgets a code that can no longer be used.
fn expired(error: Error) -> Error {
    match error {
        Error::NotAllowed => Error::Expired,
        error => error,
    }
}

fn write_key(key: &Key) -> Zeroizing<Vec<u8>> {
    let bytes = key.is_some().then(|| key.as_bytes().to_vec());
    Zeroizing::new(bytes.unwrap_or_default())
}

fn read_key(bytes: &[u8]) -> Result<Key, Error> {
    if bytes.is_empty() {
        return Ok(Key::none());
    }
    Key::from_bytes(bytes.try_into().map_err(|_| broken())?).map_err(|_| broken())
}

/// Asks until there is an answer, at most for the time `up_to`.
fn wait<T>(
    up_to: Duration,
    mut ask: impl FnMut() -> Result<Option<T>, Error>,
) -> Result<Option<T>, Error> {
    let started = Instant::now();
    loop {
        if let Some(answer) = ask()? {
            return Ok(Some(answer));
        }
        let left = up_to.saturating_sub(started.elapsed());
        if left.is_zero() {
            return Ok(None);
        }
        thread::sleep(PAUSE.min(left));
    }
}

/// A place for one new device. Get it from [`Pari::invite`].
pub struct Invite {
    db: Pari,
    code: Zeroizing<String>,
    relay: Relay,
    own: SecretKey,
    secret: Zeroizing<[u8; 32]>,
    guest: PublicKey,
}

impl Invite {
    /// The text for [`Pari::join`], about 220 characters. Show it as a QR code, for example.
    ///
    /// It does not contain the key. Someone who photographs it can ask to join in the new device's place,
    /// but shows another [number](JoinRequest::number).
    pub fn code(&self) -> &str {
        &self.code
    }

    /// Waits until the new device has used the code, at most for the time `up_to`. `None` means that it
    /// has not yet, so call it again or stop. After 10 minutes the result is [`Error::Expired`].
    pub fn wait(&mut self, up_to: Duration) -> Result<Option<JoinRequest>, Error> {
        let order = Order::Request(self.guest);
        let Some(request) = wait(up_to, || Ok(self.relay.order(&order)?.pop()))? else {
            return Ok(None);
        };
        let request = self.read(&request);
        if matches!(request, Err(Error::EncryptionChanged)) {
            // Otherwise the new device would wait for nothing.
            self.relay.order(&Order::Deny(self.guest))?;
        }
        request.map(Some)
    }

    fn read(&self, request: &[u8]) -> Result<JoinRequest, Error> {
        let link = self.db.link()?;
        let relay = Parts::read(&link)?.relay;
        let (mut pairing, message) = Pairing::receive(&self.secret, &self.own, &relay, request)?;
        let mut from = Reader(&message);
        let read = |from: &mut Reader<'_>| Ok((from.array::<6>()?, from.array()?, from.bool()?));
        let (number, device, encrypts) = read(&mut from).map_err(|_: Error| broken())?;
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).map_err(|_| broken());
        let (number, name) = (text(&number)?, text(from.0)?);
        if !number.bytes().all(|digit| digit.is_ascii_digit()) || check_name(&name).is_err() {
            return Err(broken());
        }
        if encrypts != self.db.encrypts() {
            return Err(Error::EncryptionChanged);
        }
        Ok(JoinRequest {
            relay: Relay::new(&link)?,
            answer: pairing.write(&write_key(&self.db.key()?))?,
            guest: self.guest,
            device,
            name,
            number,
        })
    }
}

/// A new device that asks to join. Get it from [`Invite::wait`].
///
/// Ask the user whether the new device shows the same number, then [approve](Self::approve) or
/// [deny](Self::deny) it.
pub struct JoinRequest {
    relay: Relay,
    /// The key, sealed for the new device.
    answer: Vec<u8>,
    guest: PublicKey,
    device: PublicKey,
    name: String,
    number: String,
}

impl JoinRequest {
    /// What the new device calls itself.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Six digits that the new device shows too. If they differ, someone else has used the code.
    pub fn number(&self) -> &str {
        &self.number
    }

    /// Lets the device in and gives it the key.
    ///
    /// If another one has its name, the result is [`Error::NameTaken`]. You can then
    /// [remove](Pari::remove_device) that one and call this again.
    pub fn approve(&mut self) -> Result<(), Error> {
        let order = Order::Admit {
            guest: self.guest,
            device: self.device,
            name: self.name.clone(),
            answer: self.answer.clone(),
        };
        self.relay.order(&order).map(drop)
    }

    /// Turns the device away. The code cannot be used again.
    pub fn deny(mut self) -> Result<(), Error> {
        self.relay.order(&Order::Deny(self.guest)).map(drop)
    }
}

/// This device while it waits to be let in. Get it from [`Pari::join`].
pub struct Joining {
    db: Pari,
    relay: Relay,
    pairing: Pairing,
    link: Link,
    number: String,
    key: Option<Key>,
    done: bool,
}

impl Joining {
    /// Six digits to compare with those on the other device.
    pub fn number(&self) -> &str {
        &self.number
    }

    /// Waits until the other device has let this one in, at most for the time `up_to`. Returns false if
    /// it has not yet, so call it again or stop. If it said no, the result is [`Error::Expired`].
    ///
    /// Once this returns true, call [`Pari::sync`].
    pub fn wait(&mut self, up_to: Duration) -> Result<bool, Error> {
        if self.done {
            return Ok(true);
        }
        if self.key.is_none() {
            let ask = || Ok(self.relay.order(&Order::Answer).map_err(expired)?.pop());
            let Some(answer) = wait(up_to, ask)? else {
                return Ok(false);
            };
            let key = read_key(&self.pairing.read(&answer)?)?;
            self.db.check_key(&key)?;
            self.key = Some(key);
        }
        // If the disk is full, for example, the next call tries again.
        self.db.move_to(self.link.as_str(), self.key.as_ref())?;
        self.done = true;
        Ok(true)
    }
}

/// Gets everything back when all devices are lost, together with the relay's address. Wiped from
/// memory when dropped.
///
/// Whoever has it can read all records on the relay. The user keeps it on paper, away from the devices.
pub struct RecoveryCode(Zeroizing<[u8; 16]>);

/// Wiped from memory when dropped.
struct Text(Zeroizing<String>);

impl Deref for Text {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

/// Leaves out the letters that look like a digit or another letter.
const DIGITS: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const CODE_LEN: usize = 28;

impl RecoveryCode {
    /// Creates a new random code.
    pub fn generate() -> Result<Self, Error> {
        Ok(Self(Zeroizing::new(random()?)))
    }

    /// The code as the user writes it down: 28 letters and digits in groups of four.
    pub fn text(&self) -> impl Deref<Target = str> + use<> {
        let mut text = Zeroizing::new(String::with_capacity(CODE_LEN + 6));
        let bytes = self.checked();
        for at in 0..CODE_LEN {
            if at > 0 && at % 4 == 0 {
                text.push('-');
            }
            let bits = (at * 5..)
                .take(5)
                .map(|bit| bytes[bit / 8] >> (7 - bit % 8) & 1);
            let digit = bits.fold(0, |digit, bit| digit * 2 + usize::from(bit));
            text.push(char::from(DIGITS[digit]));
        }
        Text(text)
    }

    /// The secret and 12 more bits, which find most typing errors.
    fn checked(&self) -> Zeroizing<[u8; 18]> {
        let mut all = Zeroizing::new([0; 18]);
        all[..16].copy_from_slice(&*self.0);
        let check = blake3::derive_key("pari.v1.recovery check", &*self.0);
        (all[16], all[17]) = (check[0], check[1] & 0xf0);
        all
    }

    fn login(&self) -> SecretKey {
        Zeroizing::new(blake3::derive_key("pari.v1.recovery login", &*self.0))
    }

    fn secrets(&self) -> Result<Secrets, Error> {
        let key = blake3::derive_key("pari.v1.recovery seal", &*self.0);
        Ok(Secrets::new(&Key::from_bytes(key)?))
    }

    /// Only who knows the code can open or make this, so the relay can do neither.
    fn seal(&self, relay: &PublicKey, key: &Key) -> Result<Vec<u8>, Error> {
        let plain = Zeroizing::new([&relay[..], &write_key(key)].concat());
        self.secrets()?.seal(&[0; 16], &plain)
    }

    fn open(&self, sealed: &[u8]) -> Result<(PublicKey, Key), Error> {
        let plain = self.secrets()?.open(&[0; 16], sealed);
        let plain = Zeroizing::new(plain.map_err(|_| broken())?);
        let (relay, key) = plain.split_first_chunk().ok_or_else(broken)?;
        Ok((*relay, read_key(key)?))
    }
}

/// Reads a code that the user typed. Spaces, hyphens and small letters do not matter, and `O`, `I` and
/// `L` count as the digits that they look like.
impl FromStr for RecoveryCode {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        let (mut all, mut len) = (Zeroizing::new([0; 18]), 0);
        for typed in text.chars().filter(|c| !c.is_whitespace() && *c != '-') {
            let typed = match typed.to_ascii_uppercase() {
                'O' => '0',
                'I' | 'L' => '1',
                other => other,
            };
            let digit = DIGITS
                .iter()
                .zip(0_u8..)
                .find(|(d, _)| char::from(**d) == typed);
            let (_, digit) = digit.ok_or(Error::InvalidCode)?;
            for bit in (0..5).rev().map(|bit| digit >> bit & 1) {
                *all.get_mut(len / 8).ok_or(Error::InvalidCode)? |= bit << (7 - len % 8);
                len += 1;
            }
        }
        let mut secret = Zeroizing::new([0; 16]);
        secret.copy_from_slice(&all[..16]);
        let code = Self(secret);
        let fine = len == CODE_LEN * 5 && *all == *code.checked();
        fine.then_some(code).ok_or(Error::InvalidCode)
    }
}

/// Never prints the secrets.
macro_rules! hidden {
    ($($name:ident),+) => {$(
        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($name)).finish_non_exhaustive()
            }
        }
    )+};
}
hidden!(Invite, JoinRequest, Joining, RecoveryCode);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::State;
    use crate::sync::{Checkpoint, Transport, Upload};

    #[test]
    fn a_recovery_code_survives_being_written_down() -> Result<(), Error> {
        for secret in [[0; 16], [0xff; 16], random()?, random()?] {
            let code = RecoveryCode(Zeroizing::new(secret));
            let text = code.text();
            assert_eq!(text.len(), 34);
            let typed = text.to_lowercase().replace('-', " ").replace('0', "o");
            let typed = format!(" {} ", typed.replacen('1', "l", 1).replace('1', "I"));
            for text in [&*text, &typed] {
                assert_eq!(*text.parse::<RecoveryCode>()?.0, secret, "{text}");
            }
            let sealed = code.seal(&[5; 32], &Key::from_bytes([6; 32])?)?;
            let (relay, key) = code.open(&sealed)?;
            assert_eq!((relay, key.as_bytes()), ([5; 32], &[6; 32]));
            assert!(RecoveryCode::generate()?.open(&sealed).is_err());
        }
        Ok(())
    }

    #[test]
    fn a_mistyped_recovery_code_is_noticed() {
        let text = RecoveryCode(Zeroizing::new([0x5a; 16])).text();
        let wrong = |text: &str| matches!(text.parse::<RecoveryCode>(), Err(Error::InvalidCode));
        let mut missed = 0;
        for at in (0..text.len()).filter(|at| at % 5 != 4) {
            for digit in DIGITS.iter().map(|digit| char::from(*digit)) {
                let typed = format!("{}{digit}{}", &text[..at], &text[at + 1..]);
                missed += usize::from(typed != text[..] && !wrong(&typed));
            }
        }
        // 1 in 4,096 is expected to slip through. The relay does not know those.
        assert!(missed <= 3, "{missed}");
        for typed in [
            "",
            "0",
            &text[1..],
            &format!("{}0", &*text),
            "\u{e4}",
            &text.repeat(9),
        ] {
            assert!(wrong(typed), "{typed}");
        }
    }

    crate::record! { struct Note in "notes" { text: String } }

    fn serve(space: &str) -> Result<(Pari, String), Error> {
        let server = crate::RelayServer::in_memory()?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").map_err(Error::relay)?;
        let at = listener.local_addr().map_err(Error::relay)?.to_string();
        let db = Pari::in_memory(Key::generate()?)?;
        let link = |name| server.add_device(space, name, &at, crate::Rights::Manage);
        db.connect(link("phone")?.as_str())?;
        let lost = link("lost")?.as_str().to_owned();
        thread::spawn(move || server.serve(&listener, |e| eprintln!("{e}")).map(drop));
        Ok((db, lost))
    }

    /// It knows the key, so what it sends is sealed as it should be.
    #[test]
    fn a_lost_device_cannot_keep_the_key_from_being_replaced() -> Result<(), Error> {
        let (phone, lost) = serve("todo")?;
        let notes = phone.collection();
        let id = notes.add(&Note { text: "a".into() })?;
        phone.sync()?;
        notes.update(id, |note| note.text = "b".into())?;

        let stolen = phone.key()?;
        let secrets = Secrets::new(&stolen);
        let mut relay = Relay::new(&lost)?;
        // A new record, and one that has taken the place of a good one.
        for (row, replaces) in [(random()?, 0), (secrets.hide("record", id.as_bytes()), 1)] {
            let data = secrets.seal(&row, &[99, 1, 2, 3])?;
            let upload = Upload {
                row,
                replaces,
                data,
            };
            relay.push(&Checkpoint::default(), &[upload])?;
        }
        assert!(matches!(phone.sync(), Err(Error::UnknownFormat)));
        assert_eq!(phone.replace_key()?.damaged, 2);
        assert_eq!(phone.sync()?.damaged, 0);
        assert_eq!(notes.query().to_vec()?[0].text, "b");
        assert_ne!(phone.key()?.as_bytes(), stolen.as_bytes());
        Ok(())
    }

    /// It never stops overwriting a record that the phone keeps repairing.
    #[test]
    fn a_lost_device_that_is_connected_is_shut_out_first() -> Result<(), Error> {
        let (phone, lost) = serve("todo")?;
        phone.collection().add(&Note { text: "a".into() })?;
        phone.sync()?;
        let (started, wait) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            let thief = scope.spawn(move || {
                let mut relay = Relay::new(&lost)?;
                let page = relay.pull(&Checkpoint::default(), 0)?.ok_or(Error::Busy)?;
                let (row, mut replaces) = (page.records[0].row, page.records[0].version);
                // Ends by itself if nobody stops it.
                let started_at = Instant::now();
                while started_at.elapsed() < Duration::from_secs(10) {
                    let upload = Upload {
                        row,
                        replaces,
                        data: vec![0; 40],
                    };
                    let receipt = relay.push(&Checkpoint::default(), &[upload])?;
                    let answers = receipt.ok_or(Error::Busy)?.answers;
                    if let [crate::Answer::Stored(version)] = answers[..] {
                        replaces = version;
                        started.send(()).map_err(Error::relay)?;
                    } else {
                        let page = relay.pull(&Checkpoint::default(), 0)?.ok_or(Error::Busy)?;
                        let found = page.records.iter().find(|record| record.row == row);
                        replaces = found.map_or(0, |record| record.version);
                    }
                }
                Ok(())
            });
            for _ in 0..20 {
                wait.recv().map_err(Error::relay)?;
            }
            phone.replace_key()?;
            let end: Result<(), Error> = thief.join().map_err(|_| broken())?;
            assert!(matches!(end, Err(Error::NotAllowed)), "{end:?}");
            assert_eq!(phone.collection::<Note>().query().count()?, 1);
            assert_eq!(phone.devices()?.len(), 1);
            Ok(())
        })
    }

    #[test]
    fn a_relay_says_that_it_does_not_know_a_request() -> Result<(), Error> {
        use crate::channel::{Channel, MAX_MESSAGE, PATIENCE};
        let (_phone, link) = serve("todo")?;
        let link = Parts::read(&link)?;
        let stream = std::net::TcpStream::connect(&link.address).map_err(Error::relay)?;
        let mut channel = Channel::connect(stream.into(), &link.device, &link.relay)?;
        channel.receive(PATIENCE, MAX_MESSAGE)?;
        for request in [vec![99, 1, 2], Order::Devices.write()?] {
            channel.send(&request)?;
            let reply = channel.receive(PATIENCE, MAX_MESSAGE)?;
            let reply = crate::wire::read_reply::<crate::wire::List>(&reply);
            let old = |e: &Error| e.to_string().contains("update it");
            assert_eq!(reply.as_ref().is_err_and(old), request[0] == 99);
            assert_eq!(reply.is_ok(), request[0] != 99);
        }
        Ok(())
    }

    #[test]
    fn the_key_that_opens_a_file_is_never_shared() -> Result<(), Error> {
        let own = Key::generate()?;
        let (host, link) = serve("todo")?;
        let phone = Pari::in_memory(own.clone())?;
        phone.collection().add(&Note { text: "a".into() })?;
        phone.connect(&link)?;
        let shared = phone.key()?;
        assert_ne!(shared.as_bytes(), own.as_bytes());
        assert_eq!(phone.collection::<Note>().query().count()?, 1);
        // Another link leaves the key alone, or devices that share it would be cut off.
        phone.connect(&link)?;
        assert_eq!(phone.key()?.as_bytes(), shared.as_bytes());
        drop(host);
        Ok(())
    }

    /// A lost device can put a record with the same ID in another collection.
    #[test]
    fn a_lost_device_cannot_move_a_record_to_stop_a_new_key() -> Result<(), Error> {
        for collection in ["another", "zoo"] {
            let (phone, lost) = serve("todo")?;
            let notes = phone.collection();
            let id = notes.add(&Note { text: "a".into() })?;
            phone.sync()?;
            let stolen = Secrets::new(&phone.key()?);
            let row = stolen.hide("record", id.as_bytes());
            let data = stolen.seal(&row, &State::new(id, collection).to_bytes()?)?;
            let upload = Upload {
                row,
                replaces: 1,
                data,
            };
            Relay::new(&lost)?.push(&Checkpoint::default(), &[upload])?;

            // Either copy may win, but every device has to agree.
            let kept = usize::from(collection < "notes");
            assert_eq!(phone.sync()?.damaged, 0);
            assert_eq!(notes.query().count()?, kept);
            notes.add(&Note { text: "b".into() })?;
            phone.replace_key()?;
            assert!(matches!(
                Relay::new(&lost)?.pull(&Checkpoint::default(), 0),
                Err(Error::NotAllowed)
            ));
            phone.sync()?;
            assert_eq!(notes.query().count()?, kept + 1);
        }
        Ok(())
    }

    /// Someone in the middle, such as the relay, who may also have a photo of the code.
    #[test]
    fn only_the_two_devices_can_read_what_they_tell_each_other() -> Result<(), Error> {
        let ((own, public), (other, _)) = (new_keys()?, new_keys()?);
        let (secret, wrong, relay) = ([7; 32], [8; 32], [9; 32]);
        let (mut new, request) = Pairing::ask(&secret, &public, &relay, b"482913 phone")?;
        assert!(!request.windows(5).any(|part| part == b"phone"));
        // Without the code nobody can ask, and with a photo of it nobody can read the number.
        let (_, forged) = Pairing::ask(&wrong, &public, &relay, b"000000 thief")?;
        assert!(Pairing::receive(&secret, &own, &relay, &forged).is_err());
        assert!(Pairing::receive(&secret, &other, &relay, &request).is_err());
        // Nor can someone change the relay in the code.
        assert!(Pairing::receive(&secret, &own, &[1; 32], &request).is_err());

        let (mut host, message) = Pairing::receive(&secret, &own, &relay, &request)?;
        assert_eq!(message, b"482913 phone");
        let answer = host.write(b"the key")?;
        let (mut thief, _) = Pairing::ask(&secret, &public, &relay, b"000000 thief")?;
        assert!(thief.read(&answer).is_err());
        for at in 0..answer.len() {
            let mut changed = answer.clone();
            changed[at] ^= 1;
            assert!(new.read(&changed).is_err(), "byte {at}");
        }
        assert_eq!(**new.read(&answer)?, *b"the key");
        Ok(())
    }
}
