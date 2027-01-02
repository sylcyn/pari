//! Adding, removing and recovering devices, with a relay over real connections.
#![allow(missing_docs)]

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use pari::{Collection, Error, Key, Pari, RecoveryCode, Relay, RelayServer, Rights, record};

mod common;
use common::{Folder, serve};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

record! {
    struct Task in "tasks" { title: String }
}

record! {
    struct Photo in unencrypted "photos" { title: String }
}

const SOON: Duration = Duration::from_secs(20);

fn add(db: &Pari, title: &str) -> Result {
    db.collection().add(&Task {
        title: title.into(),
    })?;
    Ok(())
}

fn titles(db: &Pari) -> Result<Vec<String>> {
    let tasks: Collection<Task> = db.collection();
    let found = tasks.query().order_by(|t| t.title.clone()).to_vec()?;
    Ok(found.into_iter().map(|t| t.title.clone()).collect())
}

fn new() -> Result<Pari> {
    Ok(Pari::in_memory(Key::generate()?)?)
}

/// The first device of a space.
fn first(server: &RelayServer, at: SocketAddr) -> Result<Pari> {
    let db = new()?;
    let link = server.add_device("todo", "phone", &at.to_string(), Rights::Manage)?;
    db.connect(link.as_str())?;
    Ok(db)
}

fn join(host: &Pari, db: &Pari, name: &str) -> Result {
    let mut invite = host.invite()?;
    let mut joining = db.join(invite.code(), name)?;
    let mut request = invite.wait(SOON)?.ok_or("nobody asked")?;
    assert_eq!(request.number(), joining.number());
    assert_eq!(request.name(), name);
    request.approve()?;
    assert!(joining.wait(SOON)?);
    Ok(())
}

fn names(db: &Pari) -> Result<Vec<(String, bool)>> {
    let devices = db.devices()?.into_iter();
    Ok(devices.map(|d| (d.name, d.is_this)).collect())
}

macro_rules! assert_fails {
    ($result:expr, $error:pat) => {
        let result = $result;
        assert!(matches!(result, Err($error)), "{result:?}");
    };
}

#[test]
fn a_new_device_joins_with_a_code_and_keeps_what_it_had() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let phone = first(&server, at)?;
    add(&phone, "Milk")?;
    phone.sync()?;

    // Each device has a key of its own for its file.
    let own = Key::generate()?;
    let file = folder.file("laptop.db");
    let laptop = Pari::open(&file, own.clone())?;
    assert_fails!(laptop.sync(), Error::NotConnected);
    assert_fails!(laptop.invite(), Error::NotConnected);
    add(&laptop, "Bread")?;

    let mut invite = phone.invite()?;
    assert!(invite.wait(Duration::ZERO)?.is_none());
    let mut joining = laptop.join(&format!(" {}\n", invite.code()), "laptop")?;
    assert!(!joining.wait(Duration::ZERO)?);
    let mut request = invite.wait(SOON)?.ok_or("nobody asked")?;
    assert_eq!(
        (request.name(), request.number()),
        ("laptop", joining.number())
    );
    assert!(joining.number().len() == 6 && joining.number().parse::<u32>().is_ok());
    // Nothing happens until the user agrees.
    assert!(!joining.wait(Duration::ZERO)?);
    assert_eq!(names(&phone)?, [("phone".into(), true)]);
    for _ in 0..2 {
        request.approve()?;
        assert!(joining.wait(SOON)?);
    }
    // The code is used up.
    assert_fails!(new()?.join(invite.code(), "thief"), Error::Expired);

    laptop.sync()?;
    phone.sync()?;
    assert_eq!(titles(&laptop)?, ["Bread", "Milk"]);
    assert_eq!(titles(&phone)?, ["Bread", "Milk"]);
    let both = [("laptop".into(), true), ("phone".into(), false)];
    assert_eq!(names(&laptop)?, both);

    // The file remembers all of it, and opens only with its own key.
    drop((laptop, joining));
    let again = Pari::open(&file, own)?;
    add(&again, "Tea")?;
    assert_eq!(again.sync()?.sent, 1);
    phone.sync()?;
    assert_eq!(titles(&phone)?, titles(&again)?);
    Ok(())
}

#[test]
fn a_device_that_is_turned_away_gets_nothing() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let phone = first(&server, at)?;
    let laptop = new()?;
    add(&laptop, "Bread")?;

    let mut invite = phone.invite()?;
    let mut joining = laptop.join(invite.code(), "laptop")?;
    invite.wait(SOON)?.ok_or("nobody asked")?.deny()?;
    assert_fails!(joining.wait(SOON), Error::Expired);
    assert_fails!(invite.wait(SOON), Error::Expired);
    assert_fails!(laptop.sync(), Error::NotConnected);
    assert_eq!(names(&phone)?.len(), 1);

    // A name that is taken can be made free, and then the same request goes on.
    let mut invite = phone.invite()?;
    let mut joining = laptop.join(invite.code(), "phone")?;
    let mut request = invite.wait(SOON)?.ok_or("nobody asked")?;
    assert_fails!(request.approve(), Error::NameTaken);
    assert!(!joining.wait(Duration::ZERO)?);

    // A device without a key and one with a key do not mix.
    let open = Pari::in_memory(Key::none())?;
    let mut invite = phone.invite()?;
    let mut joining = open.join(invite.code(), "open")?;
    assert_fails!(invite.wait(SOON), Error::EncryptionChanged);
    assert_fails!(joining.wait(SOON), Error::Expired);

    let code = phone.invite()?.code().to_owned();
    for bad in ["", "x", &code[1..], &code.replace(':', ""), &code[..60]] {
        assert_fails!(laptop.join(bad, "laptop"), Error::InvalidCode);
    }
    for name in ["", "a\nb"] {
        assert_fails!(laptop.join(&code, name), Error::InvalidName(_));
    }
    assert_fails!(laptop.connect("x"), Error::InvalidLink);
    let shown = format!("{:?} {joining:?} {request:?}", phone.invite()?);
    assert!(!shown.contains("pari-join1") && !shown.contains("127."));
    Ok(())
}

#[test]
fn a_lost_device_is_shut_out_and_cannot_read_the_new_key() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let file = folder.file("phone.db");
    let own = Key::generate()?;
    let phone = Pari::open(&file, own.clone())?;
    let link = server.add_device("todo", "phone", &at.to_string(), Rights::Manage)?;
    phone.connect(link.as_str())?;
    // Another program uses the same file.
    let other_program = Pari::open(&file, own)?;
    let (laptop, lost) = (new()?, new()?);
    join(&phone, &laptop, "laptop")?;
    // Any device can let others in.
    join(&laptop, &lost, "lost")?;
    phone.collection::<Photo>().add(&Photo {
        title: "Cat".into(),
    })?;
    for db in [&phone, &laptop, &lost] {
        db.collection::<Photo>();
        add(db, "before")?;
    }
    for db in [&phone, &laptop, &lost, &phone, &laptop] {
        db.sync()?;
    }
    let open_invite = lost.invite()?;
    let planted = RecoveryCode::generate()?;
    lost.set_recovery_code(&planted)?;
    assert!(phone.has_recovery_code()?);
    add(&laptop, "offline")?;
    let deleted = laptop.collection::<Task>();
    let one = deleted.query().first()?.ok_or("no task")?.id();
    deleted.delete_forever(one)?;

    phone.replace_key()?;
    assert_eq!(names(&phone)?, [("phone".into(), true)]);
    add(&phone, "secret")?;
    add(&other_program, "secret too")?;
    phone.sync()?;
    assert_eq!(other_program.sync()?.damaged, 0);

    // Nothing that the lost device prepared helps it.
    assert_fails!(lost.sync(), Error::NotAllowed);
    assert_fails!(lost.invite(), Error::NotAllowed);
    assert_fails!(new()?.join(open_invite.code(), "x"), Error::Expired);
    let recovered = new()?.recover(&at.to_string(), &planted, "x");
    assert!(
        matches!(recovered, Err(Error::InvalidCode)),
        "{recovered:?}"
    );
    // Even with the relay's help it reads only what was never encrypted.
    let link = server.add_device("todo", "help", &at.to_string(), Rights::Manage)?;
    let before = titles(&lost)?;
    let report = lost.sync_with(&mut Relay::new(link.as_str())?)?;
    assert_eq!(titles(&lost)?, before);
    assert_eq!((report.received, report.damaged), (0, before.len() + 2));
    assert_eq!(lost.collection::<Photo>().query().count()?, 1);

    // The others come back with what they did meanwhile.
    assert_fails!(laptop.sync(), Error::NotAllowed);
    join(&phone, &laptop, "laptop")?;
    laptop.sync()?;
    phone.sync()?;
    let all = ["before", "before", "offline", "secret", "secret too"];
    assert_eq!(titles(&phone)?, all);
    assert_eq!(titles(&laptop)?, all);
    assert_eq!(titles(&other_program)?, all);
    assert_eq!(laptop.collection::<Photo>().query().count()?, 1);
    Ok(())
}

#[test]
fn the_recovery_code_brings_everything_back() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let at = at.to_string();
    let code = RecoveryCode::generate()?;
    {
        let phone = first(&server, at.parse()?)?;
        add(&phone, "Milk")?;
        phone.sync()?;
        assert!(!phone.has_recovery_code()?);
        phone.set_recovery_code(&RecoveryCode::generate()?)?;
        phone.set_recovery_code(&code)?;
        phone.set_recovery_code(&code)?;
        assert!(phone.has_recovery_code()?);
    }
    let written = code.text().to_lowercase();
    let phone = new()?;
    let other = RecoveryCode::generate()?;
    assert_fails!(phone.recover(&at, &other, "phone"), Error::InvalidCode);
    assert_fails!(phone.recover("x", &code, "phone"), Error::InvalidLink);
    let open = Pari::in_memory(Key::none())?;
    assert_fails!(open.recover(&at, &code, "phone"), Error::EncryptionChanged);

    // It takes the place of the lost one.
    phone.recover(&format!(" {at} "), &written.parse()?, "phone")?;
    phone.sync()?;
    assert_eq!(titles(&phone)?, ["Milk"]);
    assert_eq!(names(&phone)?, [("phone".into(), true)]);

    // The code works until the key is replaced.
    new()?.recover(&at, &code, "laptop")?;
    phone.replace_key()?;
    assert!(!phone.has_recovery_code()?);
    assert_fails!(new()?.recover(&at, &code, "x"), Error::InvalidCode);
    phone.set_recovery_code(&code)?;
    let tablet = new()?;
    tablet.recover(&at, &code, "tablet")?;
    tablet.sync()?;
    assert_eq!(titles(&tablet)?, ["Milk"]);
    Ok(())
}

/// The server has the right login, but not the code.
#[test]
fn a_false_relay_cannot_recover_anyone() -> Result {
    let folder = Folder::new()?;
    let code = RecoveryCode::generate()?;
    let (mut copies, mut last) = (Vec::new(), None);
    for name in ["true.db", "false.db"] {
        let (server, at) = serve(&folder.file(name))?;
        first(&server, at)?.set_recovery_code(&code)?;
        copies.push(rusqlite::Connection::open(folder.file(name))?);
        last = Some(at);
    }
    // The false one hands out what the true one has.
    let sealed: Vec<u8> = copies[0].query_row("SELECT sealed FROM recovery", [], |r| r.get(0))?;
    copies[1].execute("UPDATE recovery SET sealed = ?1", [sealed])?;
    let at = last.ok_or("no relay")?.to_string();
    let phone = new()?;
    let refused = phone.recover(&at, &code, "phone");
    let another = |e: &Error| e.to_string().contains("another relay");
    assert!(refused.as_ref().is_err_and(another), "{refused:?}");
    // Or something that it made up.
    copies[1].execute("UPDATE recovery SET sealed = zeroblob(200)", [])?;
    assert_fails!(phone.recover(&at, &code, "phone"), Error::Relay(_));
    assert_fails!(phone.sync(), Error::NotConnected);
    Ok(())
}

#[test]
fn a_device_that_may_only_sync_does_only_that() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let phone = first(&server, at)?;
    phone.collection::<Photo>().add(&Photo {
        title: "Cat".into(),
    })?;
    add(&phone, "Milk")?;
    phone.sync()?;
    let gallery = Pari::in_memory(Key::none())?;
    gallery.collection::<Photo>();
    let link = server.add_device("todo", "gallery", &at.to_string(), Rights::SyncOnly)?;
    gallery.connect(link.as_str())?;
    let report = gallery.sync()?;
    assert_eq!((report.received, report.damaged), (1, 1));
    assert_fails!(gallery.invite(), Error::NotAllowed);
    assert_fails!(gallery.devices(), Error::NotAllowed);
    assert_fails!(gallery.remove_device("phone"), Error::NotAllowed);
    assert_fails!(gallery.replace_key(), Error::NotAllowed);
    let code = RecoveryCode::generate()?;
    assert_fails!(gallery.set_recovery_code(&code), Error::NotAllowed);
    gallery.sync()?;

    assert!(phone.remove_device("gallery")?);
    assert!(!phone.remove_device("gallery")?);
    assert_fails!(gallery.sync(), Error::NotAllowed);
    // Devices without any key can add others too.
    let link = server.add_device("open", "a", &at.to_string(), Rights::Manage)?;
    gallery.connect(link.as_str())?;
    let other = Pari::in_memory(Key::none())?;
    join(&gallery, &other, "b")?;
    gallery.replace_key()?;
    assert_fails!(other.sync(), Error::NotAllowed);
    Ok(())
}

#[test]
fn a_hook_cannot_sync_inside_a_sync_and_threads_take_turns() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let (phone, laptop) = (first(&server, at)?, new()?);
    join(&phone, &laptop, "laptop")?;
    let busy = Arc::new(AtomicI64::new(0));
    let count = busy.clone();
    laptop.on_change(move |db, change| {
        if change.from_sync && matches!(db.sync(), Err(Error::Busy)) {
            count.fetch_add(1, Ordering::Relaxed);
        }
    });
    for n in 0..50 {
        add(&phone, &format!("{n:02}"))?;
    }
    phone.sync()?;
    laptop.sync()?;
    assert_eq!(busy.load(Ordering::Relaxed), 50);

    // A new key in the middle of everything mixes nothing up.
    std::thread::scope(|scope| {
        let sync = scope.spawn(|| (0..40).try_for_each(|_| phone.sync().map(drop)));
        let edit = scope.spawn(|| {
            (0..200)
                .try_for_each(|n| add(&phone, &format!("new {n:03}")).map_err(|e| e.to_string()))
        });
        let read = scope.spawn(|| {
            (0..100).try_for_each(|_| titles(&phone).map(drop).map_err(|e| e.to_string()))
        });
        for _ in 0..5 {
            phone.replace_key()?;
        }
        sync.join().map_err(|_| "panic")??;
        edit.join().map_err(|_| "panic")??;
        read.join().map_err(|_| "panic")??;
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    assert_eq!(phone.sync()?.damaged, 0);
    let tablet = new()?;
    join(&phone, &tablet, "tablet")?;
    assert_eq!(tablet.sync()?.damaged, 0);
    assert_eq!(titles(&tablet)?.len(), 250);
    Ok(())
}

/// Calls `f` on another thread while `db` is in the middle of `work`, and gives it time to go wrong.
fn meanwhile<R: Send>(
    db: &Pari,
    work: impl FnOnce() -> Result,
    f: impl FnOnce() -> R + Send,
) -> Result<R> {
    let (reached, wait) = std::sync::mpsc::channel();
    db.on_change(move |_, change| {
        if change.from_sync && reached.send(()).is_ok() {
            std::thread::sleep(Duration::from_millis(300));
        }
    });
    std::thread::scope(|scope| {
        let other = scope.spawn(move || wait.recv_timeout(SOON).map(|()| f()));
        work()?;
        Ok(other.join().map_err(|_| "panic")??)
    })
}

#[test]
fn nothing_gets_between_the_steps_of_a_sync() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let (phone, laptop, tablet) = (first(&server, at)?, new()?, new()?);
    join(&phone, &laptop, "laptop")?;
    join(&phone, &tablet, "tablet")?;
    let news = |title: &str| -> Result {
        add(&tablet, title)?;
        tablet.sync()?;
        Ok(())
    };
    let sync = |db: &Pari| -> Result {
        db.sync()?;
        Ok(())
    };

    // One thread syncs and then needs the records, the other has them and wants to sync.
    let tasks: Collection<Task> = laptop.collection();
    let id = tasks.add(&Task { title: "a".into() })?;
    news("b")?;
    let mut inside = None;
    let work = || sync(&laptop);
    meanwhile(&laptop, work, || {
        tasks.update(id, |_| {
            std::thread::sleep(Duration::from_millis(600));
            inside = Some(laptop.sync());
        })
    })??;
    assert_fails!(inside.ok_or("not called")?, Error::Busy);

    // A device that moves to other people in the middle of a sync tells neither of them too much.
    let link = server.add_device("work", "desk", &at.to_string(), Rights::Manage)?;
    let desk = new()?;
    desk.connect(link.as_str())?;
    let mut invite = desk.invite()?;
    let mut joining = laptop.join(invite.code(), "laptop")?;
    invite.wait(SOON)?.ok_or("nobody asked")?.approve()?;
    news("c")?;
    add(&laptop, "d")?;
    assert!(meanwhile(
        &laptop,
        || sync(&laptop),
        || joining.wait(SOON)
    )??);
    assert_eq!(phone.sync()?.damaged, 0);
    laptop.sync()?;
    assert_eq!(desk.sync()?.damaged, 0);
    assert_eq!(titles(&desk)?, ["a", "b", "c", "d"]);

    // A recovery code that is set while the key is replaced gets the new one.
    news("e")?;
    let code = RecoveryCode::generate()?;
    let replace = || -> Result {
        phone.replace_key()?;
        Ok(())
    };
    meanwhile(&phone, replace, || phone.set_recovery_code(&code))??;
    let found = new()?;
    found.recover(&at.to_string(), &code, "found")?;
    assert_eq!(found.sync()?.damaged, 0);
    assert_eq!(titles(&found)?, titles(&phone)?);
    Ok(())
}

#[test]
fn a_new_key_leaves_nothing_old_behind() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let (file, copy) = (folder.file("phone.db"), folder.file("copy.db"));
    let own = Key::generate()?;
    let link = server.add_device("todo", "phone", &at.to_string(), Rights::Manage)?;
    let phone = Pari::open(&file, own.clone())?;
    phone.connect(link.as_str())?;
    add(&phone, "Milk")?;
    phone.sync()?;
    rusqlite::Connection::open(&file)?.execute("VACUUM INTO ?1", [copy.to_str()])?;

    // The relay has a good copy of what is damaged here, and is about to delete it.
    let raw = rusqlite::Connection::open(&file)?;
    let damage = "UPDATE pari_rows SET data = zeroblob(300) WHERE in_group <> zeroblob(16)";
    assert_eq!(raw.execute(damage, [])?, 1);
    assert_fails!(phone.collection::<Task>().query().count(), Error::Damaged);
    assert_eq!(phone.replace_key()?.damaged, 0);
    assert_eq!(titles(&phone)?, ["Milk"]);

    // An old copy of the file has the old key, so it must not go on as if nothing had happened.
    let old = Pari::open(&copy, own)?;
    add(&old, "Bread")?;
    assert_fails!(old.sync(), Error::NotAllowed);
    assert_eq!(names(&phone)?, [("phone".into(), true)]);
    join(&phone, &old, "copy")?;
    old.sync()?;
    phone.sync()?;
    assert_eq!(titles(&phone)?, ["Bread", "Milk"]);

    // Asking again whether a finished request was granted does not bring the old key back.
    let laptop = new()?;
    let mut invite = phone.invite()?;
    let mut joining = laptop.join(invite.code(), "laptop")?;
    invite.wait(SOON)?.ok_or("nobody asked")?.approve()?;
    assert!(joining.wait(SOON)?);
    laptop.replace_key()?;
    assert!(joining.wait(SOON)?);
    laptop.sync()?;
    Ok(())
}

#[test]
fn a_recovery_code_ends_with_the_device_that_set_it() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let (phone, lost) = (first(&server, at)?, new()?);
    join(&phone, &lost, "lost")?;
    let code = RecoveryCode::generate()?;
    let at = at.to_string();
    lost.set_recovery_code(&code)?;
    // One space cannot use the code of another.
    let link = server.add_device("work", "desk", &at, Rights::Manage)?;
    let desk = new()?;
    desk.connect(link.as_str())?;
    assert_fails!(desk.set_recovery_code(&code), Error::InvalidCode);
    assert!(phone.has_recovery_code()?);

    assert!(server.remove_device("todo", "lost")?);
    assert!(!phone.has_recovery_code()?);
    assert_fails!(lost.recover(&at, &code, "x"), Error::InvalidCode);
    // That of another device stays.
    join(&phone, &lost, "lost")?;
    phone.set_recovery_code(&code)?;
    assert!(phone.remove_device("lost")?);
    assert!(phone.has_recovery_code()?);
    Ok(())
}

/// Passes everything on until `left` bytes have gone through, then cuts every connection.
struct Wire {
    at: SocketAddr,
    left: Arc<AtomicI64>,
}

impl Wire {
    fn new(to: SocketAddr) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let at = listener.local_addr()?;
        let left = Arc::new(AtomicI64::new(i64::MAX));
        let budget = left.clone();
        std::thread::spawn(move || {
            for from in listener.incoming().flatten() {
                let Ok(to) = TcpStream::connect(to) else {
                    continue;
                };
                let (Ok(from2), Ok(to2)) = (from.try_clone(), to.try_clone()) else {
                    continue;
                };
                for (from, to) in [(from, to), (to2, from2)] {
                    let budget = budget.clone();
                    std::thread::spawn(move || pass(&from, &to, &budget));
                }
            }
        });
        Ok(Self { at, left })
    }

    fn cut_after(&self, bytes: i64) {
        self.left.store(bytes, Ordering::SeqCst);
    }

    fn mend(&self) {
        self.cut_after(i64::MAX);
    }
}

fn pass(mut from: &TcpStream, mut to: &TcpStream, left: &AtomicI64) {
    let mut buffer = [0; 4096];
    while let Ok(len @ 1..) = from.read(&mut buffer) {
        let bytes = i64::try_from(len).unwrap_or(i64::MAX);
        let before = left.fetch_sub(bytes, Ordering::SeqCst);
        let len = usize::try_from(before.clamp(0, bytes)).unwrap_or(0);
        if to.write_all(&buffer[..len]).is_err() || before < bytes {
            break;
        }
    }
    drop(from.shutdown(Shutdown::Both));
    drop(to.shutdown(Shutdown::Both));
}

/// Runs `test` with the connection cut after every few bytes, until it is not cut any more. `test`
/// returns whether it was. A request and its answer can be as short as 50 bytes together.
fn cut_everywhere(step: usize, test: impl Fn(&RelayServer, &Wire, i64) -> Result<bool>) -> Result {
    let folder = Folder::new()?;
    let mut cuts = 0;
    for bytes in (0..).step_by(step) {
        let (server, at) = serve(&folder.file(&format!("relay-{bytes}.db")))?;
        if !test(&server, &Wire::new(at)?, bytes)? {
            break;
        }
        cuts += 1;
    }
    assert!(cuts > 20, "{cuts}");
    Ok(())
}

#[test]
fn a_new_key_that_is_interrupted_anywhere_loses_nothing() -> Result {
    cut_everywhere(23, |server, wire, bytes| {
        let (phone, laptop, lost) = (first(server, wire.at)?, new()?, new()?);
        add(&phone, "phone")?;
        join(&phone, &laptop, "laptop")?;
        join(&phone, &lost, "lost")?;
        for db in [&phone, &laptop, &lost] {
            db.sync()?;
        }
        add(&laptop, "laptop, offline")?;
        add(&phone, "phone, offline")?;
        lost.set_recovery_code(&RecoveryCode::generate()?)?;

        wire.cut_after(bytes);
        let cut = phone.replace_key().is_err();
        wire.mend();
        let mut all = vec!["laptop, offline", "phone", "phone, offline"];
        if cut {
            // The device goes on working, whichever step was reached.
            add(&phone, "phone, between")?;
            all.insert(2, "phone, between");
            assert_eq!(phone.sync()?.damaged, 0, "{bytes}");
            // The others are either shut out or can read everything that it sends.
            match laptop.sync() {
                Err(Error::NotAllowed) => {}
                report => assert_eq!(report?.damaged, 0, "{bytes}"),
            }
            phone.replace_key()?;
        }
        assert_fails!(lost.sync(), Error::NotAllowed);
        assert!(!phone.has_recovery_code()?);
        join(&phone, &laptop, "laptop")?;
        assert_eq!(laptop.sync()?.damaged, 0);
        phone.sync()?;
        assert_eq!(titles(&phone)?, all, "{bytes}");
        assert_eq!(titles(&laptop)?, all, "{bytes}");
        Ok(cut)
    })
}

#[test]
fn joining_and_recovering_can_be_interrupted_anywhere() -> Result {
    cut_everywhere(37, |server, wire, bytes| {
        let (phone, laptop) = (first(server, wire.at)?, new()?);
        add(&phone, "Milk")?;
        phone.sync()?;
        let mut invite = phone.invite()?;
        wire.cut_after(bytes);
        let mut cut = false;
        let joining = laptop.join(invite.code(), "laptop");
        if joining.is_err() {
            // The code may be used up, so make another.
            wire.mend();
            cut = true;
            invite = phone.invite()?;
        }
        let mut joining = joining.or_else(|_| laptop.join(invite.code(), "laptop"))?;
        let mut again = |failed: bool| {
            cut |= failed;
            wire.mend();
        };
        let request = invite.wait(SOON);
        again(request.is_err());
        let mut request = request.or_else(|_| invite.wait(SOON))?.ok_or("nobody")?;
        wire.cut_after(bytes / 2);
        let approved = request.approve();
        again(approved.is_err());
        approved.or_else(|_| request.approve())?;
        wire.cut_after(bytes / 2);
        let joined = joining.wait(SOON);
        again(joined.is_err());
        assert!(joined.or_else(|_| joining.wait(SOON))?);
        laptop.sync()?;
        assert_eq!(titles(&laptop)?, ["Milk"], "{bytes}");

        let code = RecoveryCode::generate()?;
        wire.cut_after(bytes);
        let set = laptop.set_recovery_code(&code);
        again(set.is_err());
        set.or_else(|_| laptop.set_recovery_code(&code))?;
        let new = new()?;
        let at = wire.at.to_string();
        wire.cut_after(bytes);
        let recovered = new.recover(&at, &code, "laptop");
        again(recovered.is_err());
        recovered.or_else(|_| new.recover(&at, &code, "laptop"))?;
        new.sync()?;
        assert_eq!(titles(&new)?, ["Milk"], "{bytes}");
        assert_eq!(names(&new)?.len(), 2);
        Ok(cut)
    })
}

#[test]
fn a_relay_can_move_to_another_address() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let (file, key) = (folder.file("phone.db"), Key::generate()?);
    let phone = Pari::open(&file, key.clone())?;
    assert_eq!(phone.relay_address()?, None);
    assert_fails!(phone.set_relay_address("localhost:1"), Error::NotConnected);
    let old = at.to_string();
    let link = server.add_device("todo", "phone", &old, Rights::Manage)?;
    phone.connect(link.as_str())?;
    add(&phone, "Milk")?;
    phone.sync()?;

    // The same relay, somewhere else.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let new = listener.local_addr()?.to_string();
    std::thread::spawn(move || server.serve(&listener, |e| eprintln!("{e}")).map(drop));
    assert_fails!(phone.set_relay_address("no port"), Error::InvalidLink);
    assert_eq!(phone.relay_address()?, Some(old));
    phone.set_relay_address(&format!(" {new} "))?;
    add(&phone, "Bread")?;
    drop(phone);
    let phone = Pari::open(&file, key)?;
    assert_eq!(phone.relay_address()?, Some(new));
    // Nothing starts over.
    assert_eq!(phone.unsynced()?, 1);
    assert_eq!(phone.sync()?.sent, 1);

    // Another relay there does not get anything.
    let (_, other) = serve(&folder.file("other.db"))?;
    phone.set_relay_address(&other.to_string())?;
    assert!(phone.sync().is_err());
    Ok(())
}
