//! The relay over real connections, with good callers and bad ones.
#![allow(missing_docs)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use pari::{
    Answer, Checkpoint, Collection, Error, Key, Pari, Relay, RelayServer, Rights, Transport,
    Upload, record,
};

mod common;
use common::{Folder, serve};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

record! {
    pub struct Task in "tasks" { pub title: String, pub done: bool }
}

record! {
    struct Note in "notes" { text: Vec<u8> }
}

fn task(title: &str) -> Task {
    Task {
        title: title.into(),
        done: false,
    }
}

fn device() -> Result<(Pari, Collection<Task>)> {
    let db = Pari::in_memory(Key::from_bytes([1; 32])?)?;
    let tasks = db.collection();
    Ok((db, tasks))
}

fn titles(tasks: &Collection<Task>) -> Result<Vec<String>> {
    let found = tasks.query().order_by(|t| t.title.clone()).to_vec()?;
    Ok(found.into_iter().map(|t| t.title.clone()).collect())
}

fn join(server: &RelayServer, space: &str, name: &str, at: SocketAddr) -> Result<Relay> {
    let link = server.add_device(space, name, &at.to_string(), Rights::Manage)?;
    Ok(Relay::new(link.as_str())?)
}

/// More than the relay keeps, and than it lets end at once.
#[test]
fn silent_strangers_do_not_keep_a_device_waiting() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let mut relay = join(&server, "todo", "phone", at)?;
    let silent = (0..300).map(|_| TcpStream::connect(at));
    let silent = silent.collect::<std::io::Result<Vec<_>>>()?;
    let started = Instant::now();
    device()?.0.sync_with(&mut relay)?;
    assert!(started.elapsed() < Duration::from_secs(5));
    drop(silent);
    Ok(())
}

#[test]
fn devices_sync_over_the_network_and_a_removed_one_is_shut_out() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let mut phone_relay = join(&server, "todo", "phone", at)?;
    let mut laptop_relay = join(&server, "todo", "laptop", at)?;
    let ((phone, on_phone), (laptop, on_laptop)) = (device()?, device()?);
    let id = on_phone.add(&task("Milk"))?;
    // More than one page, and a record of several frames.
    for n in 0..150 {
        on_phone.add(&task(&format!("Task {n:03}")))?;
    }
    let text: Vec<u8> = (0..900_000_u32).map(|n| n.to_le_bytes()[0]).collect();
    let note = phone.collection().add(&Note { text: text.clone() })?;
    assert_eq!(phone.sync_with(&mut phone_relay)?.sent, 152);
    assert_eq!(laptop.sync_with(&mut laptop_relay)?.received, 152);
    let copy = laptop.collection::<Note>().get(note)?.ok_or("no note")?;
    assert!(copy.text == text);

    on_phone.update(id, |t| t.title = "Oat milk".into())?;
    on_laptop.update(id, |t| t.done = true)?;
    phone.sync_with(&mut phone_relay)?;
    laptop.sync_with(&mut laptop_relay)?;
    phone.sync_with(&mut phone_relay)?;
    let item = on_phone.get(id)?.ok_or("no task")?;
    assert_eq!((&*item.title, item.done), ("Oat milk", true));

    // Another space of the same relay shows nothing of this one.
    let mut other = join(&server, "work", "phone", at)?;
    assert_eq!(device()?.0.sync_with(&mut other)?.received, 0);

    // Shut out while connected, and when it calls again. The others go on.
    assert!(server.remove_device("todo", "phone")?);
    assert!(!server.remove_device("todo", "phone")?);
    on_phone.add(&task("late"))?;
    for _ in 0..2 {
        let result = phone.sync_with(&mut phone_relay);
        assert!(matches!(result, Err(Error::NotAllowed)), "{result:?}");
    }
    on_laptop.add(&task("fine"))?;
    assert_eq!(laptop.sync_with(&mut laptop_relay)?.sent, 1);
    // The same name can be used again, and nothing was lost meanwhile.
    let mut again = join(&server, "todo", "phone", at)?;
    phone.sync_with(&mut again)?;
    laptop.sync_with(&mut laptop_relay)?;
    assert_eq!(titles(&on_phone)?, titles(&on_laptop)?);
    Ok(())
}

/// Each space must count as a relay of its own.
#[test]
fn a_device_that_moves_to_another_space_loses_nothing() -> Result {
    for syncs in [1, 2] {
        let folder = Folder::new()?;
        let (server, at) = serve(&folder.file("relay.db"))?;
        let ((laptop, on_laptop), (phone, on_phone)) = (device()?, device()?);
        let mut laptop_relay = join(&server, "todo", "laptop", at)?;
        on_laptop.add(&task("laptop old"))?;
        laptop.sync_with(&mut laptop_relay)?;
        let mut mistyped = join(&server, "tood", "phone", at)?;
        on_phone.add(&task("phone"))?;
        for _ in 0..syncs {
            phone.sync_with(&mut mistyped)?;
        }
        on_laptop.add(&task("laptop new"))?;
        laptop.sync_with(&mut laptop_relay)?;
        phone.sync_with(&mut join(&server, "todo", "phone", at)?)?;
        laptop.sync_with(&mut laptop_relay)?;
        for tasks in [&on_laptop, &on_phone] {
            assert_eq!(titles(tasks)?, ["laptop new", "laptop old", "phone"]);
        }
    }
    Ok(())
}

#[test]
fn a_relay_restored_from_a_backup_gets_everything_back() -> Result {
    let folder = Folder::new()?;
    let (file, backup) = (folder.file("relay.db"), folder.file("backup.db"));
    let (server, at) = serve(&file)?;
    let link = server.add_device("todo", "phone", &at.to_string(), Rights::Manage)?;
    let (phone, tasks) = device()?;
    tasks.add(&task("a"))?;
    phone.sync_with(&mut Relay::new(link.as_str())?)?;
    server.backup(&backup)?;
    assert!(server.backup(&backup).is_err(), "it would replace a file");
    tasks.add(&task("b"))?;
    phone.sync_with(&mut Relay::new(link.as_str())?)?;

    // The restored relay has the same keys, but another address here.
    let (restored, at) = serve(&backup)?;
    let moved = link.as_str().rsplit_once('.').ok_or("no address")?.0;
    let moved = moved.strip_suffix(".0.0").unwrap_or(moved);
    let moved = format!("{}.{at}", moved.trim_end_matches(".127"));
    // Another device takes the version that the lost record had.
    let (laptop, others) = device()?;
    others.add(&task("c"))?;
    laptop.sync_with(&mut join(&restored, "todo", "laptop", at)?)?;
    let report = phone.sync_with(&mut Relay::new(&moved)?)?;
    assert_eq!((report.received, report.sent), (1, 1));
    laptop.sync_with(&mut join(&restored, "todo", "tablet", at)?)?;
    assert_eq!(titles(&others)?, ["a", "b", "c"]);
    Ok(())
}

#[test]
fn a_link_works_only_with_its_relay_and_never_prints() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("one.db"))?;
    let (_, other_at) = serve(&folder.file("two.db"))?;
    let link = server.add_device("todo", "phone", &at.to_string(), Rights::Manage)?;
    let text = link.as_str();
    let secret = &text[6..134];
    let relay = Relay::new(&format!(" {text}\n"))?;
    for shown in [
        format!("{link:?}"),
        format!("{relay:?}"),
        format!("{server:?}"),
    ] {
        assert!(
            !shown.contains(&secret[..8]) && !shown.contains(&secret[64..72]),
            "{shown}"
        );
    }
    // Another relay at the address cannot pass for this one.
    let moved = text.replace(&at.to_string(), &other_at.to_string());
    let (db, tasks) = device()?;
    tasks.add(&task("a"))?;
    let result = db.sync_with(&mut Relay::new(&moved)?);
    assert!(matches!(result, Err(Error::Relay(_))), "{result:?}");
    // Nor can someone who only knows where the relay is and what its key is.
    let guess = text.replace(&secret[64..], &"ab".repeat(32));
    let result = db.sync_with(&mut Relay::new(&guess)?);
    assert!(matches!(result, Err(Error::NotAllowed)), "{result:?}");

    for bad in [
        "",
        "pari1",
        &text[1..],
        &text[..100],
        &text.replace("pari1", "pari2"),
        &format!("{text}0"),
        &format!("{text}:x"),
        &text.replace(secret, &secret[1..]),
        &text.replace(secret, &format!("{secret}0")),
        &text.replace(secret, &"é".repeat(64)),
        &text.replace("127.0.0.1", ""),
        &text.replace("127.0.0.1", "a b"),
    ] {
        let result = Relay::new(bad);
        assert!(
            matches!(result, Err(Error::InvalidLink)),
            "{bad} {result:?}"
        );
    }
    for (space, name, address) in [
        ("todo", "phone", "a:1"),
        ("", "b", "a:1"),
        ("todo", " ", "a:1"),
        ("todo", "b", "a"),
        ("todo", "b", "a:0"),
        ("todo", "b", "a:70000"),
        ("todo", "b", "http://a:7700"),
    ] {
        assert!(
            server
                .add_device(space, name, address, Rights::Manage)
                .is_err(),
            "{space} {name} {address}"
        );
    }
    assert_eq!(server.devices()?.len(), 1);

    let file = folder.file("phone.link");
    link.save(&file)?;
    assert_eq!(std::fs::read_to_string(&file)?, text);
    assert!(link.save(&file).is_err());
    #[cfg(unix)]
    for name in ["phone.link", "one.db", "one.db-wal"] {
        let mode = std::os::unix::fs::MetadataExt::mode(&std::fs::metadata(folder.file(name))?);
        assert_eq!(mode & 0o777, 0o600, "{name}");
    }
    // The relay does not keep the device's secret. Its file is no app database either.
    let mut kept = std::fs::read(folder.file("one.db"))?;
    kept.extend(std::fs::read(folder.file("one.db-wal"))?);
    let secret: Vec<u8> = (64..128)
        .step_by(2)
        .map(|at| u8::from_str_radix(&secret[at..at + 2], 16))
        .collect::<std::result::Result<_, _>>()?;
    assert!(!kept.windows(32).any(|part| part == secret));
    let result = Pari::open(folder.file("one.db"), Key::generate()?);
    assert!(matches!(result, Err(Error::NotPari)), "{result:?}");
    Ok(())
}

/// Sends `bytes` and returns how long the relay took to hang up.
fn send(at: SocketAddr, bytes: &[u8]) -> Result<Duration> {
    let started = Instant::now();
    let mut stream = TcpStream::connect(at)?;
    stream.write_all(bytes)?;
    stream.set_read_timeout(Some(Duration::from_secs(20)))?;
    match stream.read(&mut [0; 100]) {
        Ok(0) => {}
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
        result => return Err(format!("not hung up on {bytes:?}: {result:?}").into()),
    }
    Ok(started.elapsed())
}

#[test]
fn strangers_get_nothing_and_cannot_hold_up_devices() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let mut relay = join(&server, "todo", "phone", at)?;
    let (db, tasks) = device()?;
    let handshake = [&[0, 48][..], &[7; 48]].concat();
    for bytes in [
        &b"GET / HTTP/1.1\r\n\r\n"[..],
        &[255; 9_000],
        &[0, 65],
        &handshake,
    ] {
        assert!(send(at, bytes)? < Duration::from_secs(5));
    }
    // An empty message gets the relay's public key, which a recovery code needs, and nothing more.
    let mut curious = TcpStream::connect(at)?;
    curious.write_all(&[0, 0])?;
    let mut answer = [0; 34];
    curious.read_exact(&mut answer)?;
    let link = server.add_device("other", "phone", &at.to_string(), Rights::Manage)?;
    let public = link.as_str().get(6..70).ok_or("no key")?;
    let public = (0..64)
        .step_by(2)
        .map(|at| u8::from_str_radix(&public[at..at + 2], 16));
    assert_eq!(answer[..2], [0, 32]);
    assert_eq!(
        answer[2..],
        public.collect::<std::result::Result<Vec<_>, _>>()?
    );
    curious.write_all(&[0, 0])?;
    assert!(!matches!(curious.read(&mut answer), Ok(1..)));
    // Someone who says nothing, and someone who sends one byte at a time, are cut off together.
    std::thread::scope(|scope| {
        let silent = scope.spawn(move || send(at, &[]).map_err(|e| e.to_string()));
        let slow = scope.spawn(move || {
            let started = Instant::now();
            let mut stream = TcpStream::connect(at).map_err(|e| e.to_string())?;
            for byte in &[&[0, 48][..], &[7; 47]].concat() {
                if stream.write_all(&[*byte]).is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(300));
            }
            Ok::<_, String>(started.elapsed())
        });
        // Meanwhile a device syncs as if nothing had happened.
        tasks.add(&task("a"))?;
        let started = Instant::now();
        assert_eq!(db.sync_with(&mut relay)?.sent, 1);
        assert!(started.elapsed() < Duration::from_secs(5));
        for caller in [silent, slow] {
            let took = caller.join().map_err(|_| "a caller failed")??;
            assert!((9..14).contains(&took.as_secs()), "{took:?}");
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    // More silent connections than there are seats, and all of them stay open.
    let crowd: Vec<_> = (0..100).map(|_| TcpStream::connect(at)).collect();
    for n in 0..5 {
        tasks.add(&task(&format!("{n}")))?;
        let mut relay = join(&server, "todo", &format!("laptop {n}"), at)?;
        assert_eq!(db.sync_with(&mut relay)?.sent, 1);
    }
    drop(crowd);
    Ok(())
}

/// Sits between a device and the relay and changes one byte.
#[test]
fn a_changed_byte_ends_the_connection_and_loses_nothing() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let between = TcpListener::bind("127.0.0.1:0")?;
    let link = server.add_device(
        "todo",
        "phone",
        &between.local_addr()?.to_string(),
        Rights::Manage,
    )?;
    std::thread::spawn(move || -> std::io::Result<()> {
        for position in [2, 60, 110, 200, 400, usize::MAX] {
            let (mut device, _) = between.accept()?;
            let mut relay = TcpStream::connect(at)?;
            let (mut back, mut out) = (relay.try_clone()?, device.try_clone()?);
            std::thread::spawn(move || {
                drop(std::io::copy(&mut back, &mut out));
                drop(out.shutdown(std::net::Shutdown::Both));
            });
            let (mut buffer, mut before) = ([0; 1000], 0);
            while let Ok(len @ 1..) = device.read(&mut buffer) {
                if (before..before + len).contains(&position) {
                    buffer[position - before] ^= 1;
                }
                before += len;
                if relay.write_all(&buffer[..len]).is_err() {
                    break;
                }
            }
            drop(relay.shutdown(std::net::Shutdown::Both));
        }
        Ok(())
    });
    let (db, tasks) = device()?;
    tasks.add(&task("a"))?;
    let mut relay = Relay::new(link.as_str())?;
    let mut failures = 0;
    while let Err(e) = db.sync_with(&mut relay) {
        assert!(matches!(e, Error::Relay(_)), "{e:?}");
        failures += 1;
        assert!(failures < 6);
    }
    // The last change hits a connection that has worked before, so the sync asks again by itself.
    assert_eq!(failures, 4);
    let (other, copies) = device()?;
    other.sync_with(&mut join(&server, "todo", "laptop", at)?)?;
    assert_eq!(titles(&copies)?, ["a"]);
    Ok(())
}

#[test]
fn a_record_that_is_too_large_is_refused_without_ending_the_connection() -> Result {
    let folder = Folder::new()?;
    let (server, at) = serve(&folder.file("relay.db"))?;
    let mut relay = join(&server, "todo", "phone", at)?;
    let upload = |mib: usize| Upload {
        row: [1; 16],
        replaces: 0,
        data: vec![1; mib * 1024 * 1024 + 1],
    };
    let nothing = Checkpoint::default();
    let mut answers = |mib| -> Result<_> {
        let receipt = relay.push(&nothing, &[upload(mib)])?;
        Ok(receipt.ok_or("no receipt")?.answers)
    };
    assert_eq!(answers(8)?, [Answer::Refused]);
    assert_eq!(answers(7)?, [Answer::Stored(1)]);
    let page = relay.pull(&nothing, 0)?.ok_or("no page")?;
    assert_eq!(page.records[0].data, upload(7).data);
    Ok(())
}

struct Program(Child, SocketAddr);

impl Program {
    fn start(file: &Path, listen: &str) -> Result<Self> {
        let mut child = Command::new(env!("CARGO_BIN_EXE_pari-relay"))
            .args([
                "serve".as_ref(),
                file.as_os_str(),
                "--listen".as_ref(),
                listen.as_ref(),
            ])
            .stdout(Stdio::piped())
            .spawn()?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().ok_or("no output")?).read_line(&mut line)?;
        let address = line
            .trim()
            .rsplit(' ')
            .next()
            .ok_or("no address")?
            .parse()?;
        Ok(Self(child, address))
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        drop(self.0.kill());
        drop(self.0.wait());
    }
}

fn command(args: &[&str]) -> Result<(bool, String)> {
    let output = Command::new(env!("CARGO_BIN_EXE_pari-relay"))
        .args(args)
        .output()?;
    let text = [output.stdout, output.stderr].concat();
    Ok((output.status.success(), String::from_utf8(text)?))
}

#[test]
fn the_program_serves_adds_and_removes_and_survives_being_killed() -> Result {
    let folder = Folder::new()?;
    let (file, link) = (folder.file("relay.db"), folder.file("phone.link"));
    let (file_name, link_name) = (file.to_str().ok_or("name")?, link.to_str().ok_or("name")?);
    let add = |address: &str| {
        command(&[
            "add",
            file_name,
            "todo",
            "phone",
            "--address",
            address,
            "--link",
            link_name,
        ])
    };
    // A mistyped name must not make a second relay.
    assert!(!add("localhost:1")?.0);
    assert!(!file.exists());

    let mut program = Program::start(&file, "127.0.0.1:0")?;
    let at = program.1.to_string();
    let (added, shown) = add(&at)?;
    assert!(added, "{shown}");
    let text = std::fs::read_to_string(&link)?;
    assert!(!shown.contains(&text[6..14]), "{shown}");
    assert!(!add(&at)?.0, "the name is taken");
    let used = command(&[
        "add",
        file_name,
        "todo",
        "tv",
        "--address",
        &at,
        "--link",
        link_name,
    ])?;
    assert!(!used.0);
    assert_eq!(
        command(&["list", file_name])?,
        (true, "todo\tphone\n".into())
    );

    // Killed again and again while the device is syncing.
    let (db, tasks) = device()?;
    let mut finished = 0;
    for round in 0..6 {
        std::thread::scope(|scope| -> Result {
            let syncing = scope.spawn(|| {
                let mut relay = Relay::new(&text)?;
                let mut done = 0;
                for n in 0..1000 {
                    tasks.add(&task(&format!("{round} {n:03}")))?;
                    if db.sync_with(&mut relay).is_err() {
                        break;
                    }
                    done = n + 1;
                }
                Ok::<_, Error>(done)
            });
            std::thread::sleep(Duration::from_millis(150 + 40 * round));
            program.0.kill()?;
            program.0.wait()?;
            finished += syncing.join().map_err(|_| "syncing failed")??;
            Ok(())
        })?;
        program = Program::start(&file, &at)?;
        // Everything that a sync reported as sent is there, before the device calls again.
        let (_, kept) = {
            let conn = rusqlite::Connection::open(&file)?;
            let count = conn.query_row("SELECT count(*) FROM records", [], |row| {
                row.get::<_, i32>(0)
            })?;
            (conn, count)
        };
        assert!(kept >= finished, "{kept} of {finished}");
        db.sync_with(&mut Relay::new(&text)?)?;
        finished = i32::try_from(tasks.query().count()?)?;
    }
    // A connection from before a restart is replaced without an error.
    let mut relay = Relay::new(&text)?;
    db.sync_with(&mut relay)?;
    program.0.kill()?;
    program.0.wait()?;
    let _program = Program::start(&file, &at)?;
    tasks.add(&task("after a restart"))?;
    assert_eq!(db.sync_with(&mut relay)?.sent, 1);
    println!("{finished} records");
    assert!(finished > 20);

    assert!(command(&["remove", file_name, "todo", "phone"])?.0);
    assert!(!command(&["remove", file_name, "todo", "phone"])?.0);
    let result = db.sync_with(&mut Relay::new(&text)?);
    assert!(matches!(result, Err(Error::NotAllowed)), "{result:?}");
    assert!(command(&["help"])?.1.starts_with("Usage"));
    for asks in [["serve", "--help"], ["serve", "-h"], ["add", "--help"]] {
        assert!(command(&asks)?.1.starts_with("Usage"));
    }
    for wrong in [
        &["serve"][..],
        &["serve", "--listen"],
        &["dance", file_name],
    ] {
        assert!(!command(wrong)?.0, "{wrong:?}");
    }
    Ok(())
}

#[test]
fn a_backup_taken_right_after_a_crash_has_everything() -> Result {
    let folder = Folder::new()?;
    let (file, copy) = (folder.file("relay.db"), folder.file("backup.db"));
    let (file_name, copy_name) = (file.to_str().ok_or("name")?, copy.to_str().ok_or("name")?);
    let program = Program::start(&file, "127.0.0.1:0")?;
    let link = RelayServer::open(&file)?.add_device(
        "todo",
        "phone",
        &program.1.to_string(),
        Rights::Manage,
    )?;
    let (db, tasks) = device()?;
    tasks.add(&task("a"))?;
    db.sync_with(&mut Relay::new(link.as_str())?)?;
    let at = program.1.to_string();
    // This kills it.
    drop(program);

    assert!(!command(&["backup", copy_name, file_name])?.0);
    let (done, shown) = command(&["backup", file_name, copy_name])?;
    assert!(done, "{shown}");
    assert!(!command(&["backup", file_name, copy_name])?.0);
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::fs::MetadataExt::mode(&std::fs::metadata(&copy)?) & 0o777,
        0o600
    );

    let _program = Program::start(&copy, &at)?;
    let (new, copies) = device()?;
    new.sync_with(&mut Relay::new(link.as_str())?)?;
    assert_eq!(titles(&copies)?, ["a"]);
    Ok(())
}

/// The steps in the README.
#[test]
fn a_backup_from_before_a_new_key_does_not_let_a_lost_device_in() -> Result {
    let folder = Folder::new()?;
    let (file, copy) = (folder.file("relay.db"), folder.file("backup.db"));
    let (name, copy_name) = (file.to_str().ok_or("name")?, copy.to_str().ok_or("name")?);
    let program = Program::start(&file, "127.0.0.1:0")?;
    let at = program.1.to_string();
    let link = |file: &str| -> Result<String> {
        let link = folder.file(file);
        let to = link.to_str().ok_or("name")?;
        let add = ["add", name, "todo", "phone", "--address", &at, "--link", to];
        assert!(command(&add)?.0);
        Ok(std::fs::read_to_string(&link)?.trim().to_owned())
    };
    let ((phone, tasks), (lost, copies)) = (device()?, device()?);
    phone.connect(&link("first")?)?;
    tasks.add(&task("before"))?;
    phone.sync()?;
    let mut invite = phone.invite()?;
    let mut joining = lost.join(invite.code(), "lost")?;
    let wait = Duration::from_secs(10);
    invite.wait(wait)?.ok_or("no request")?.approve()?;
    assert!(joining.wait(wait)?);
    lost.sync()?;
    assert!(command(&["backup", name, copy_name])?.0);
    phone.replace_key()?;
    tasks.add(&task("after"))?;
    phone.sync()?;

    drop(program);
    for end in ["", "-wal", "-shm"] {
        drop(std::fs::remove_file(format!("{name}{end}")));
    }
    std::fs::copy(&copy, &file)?;
    for device in ["lost", "phone"] {
        assert!(command(&["remove", name, "todo", device])?.0);
    }
    let link = link("second")?;
    let _program = Program::start(&file, &at)?;
    assert!(matches!(lost.sync(), Err(Error::NotAllowed)));
    phone.connect(&link)?;
    phone.replace_key()?;
    assert!(matches!(lost.sync(), Err(Error::NotAllowed)));
    assert_eq!(titles(&tasks)?, ["after", "before"]);
    assert_eq!(titles(&copies)?, ["before"]);
    Ok(())
}
