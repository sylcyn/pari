//! Leaving out the encryption, for a whole database or for one kind of record.
#![allow(missing_docs)]

use std::sync::{Arc, Mutex};

use syncato::{
    Answer, Checkpoint, Error, Key, MemoryRelay, Page, Record, Syncato, Transport, Upload, record,
};

type Result<T = ()> = std::result::Result<T, Error>;

record! {
    #[derive(Clone, Debug, PartialEq)]
    pub struct Task in "tasks" { pub title: String, pub done: bool }
}

record! {
    #[derive(Clone, Debug, PartialEq)]
    pub struct Photo in unencrypted "photos" { pub title: String, pub stars: i64 }
}

record! {
    /// What an attacker, or a careless change of the app, makes of a task.
    struct OpenTask in unencrypted "tasks" { title: String, done: bool }
}

fn task(title: &str) -> Task {
    Task {
        title: title.into(),
        done: false,
    }
}

fn photo(title: &str) -> Photo {
    Photo {
        title: title.into(),
        stars: 0,
    }
}

/// What a new device would get.
fn page(relay: &MemoryRelay, since: u64) -> Result<Page> {
    let page = relay.clone().pull(&Checkpoint::default(), since)?;
    page.ok_or(Error::Busy)
}

fn device() -> Result<Syncato> {
    Syncato::in_memory(Key::from_bytes([1; 32])?)
}

fn titles<T: Record>(db: &Syncato, title: fn(&T) -> &str) -> Result<Vec<String>> {
    let found = db.collection::<T>().query().to_vec()?;
    let mut found: Vec<_> = found.iter().map(|item| title(item).to_owned()).collect();
    found.sort();
    Ok(found)
}

fn tasks(db: &Syncato) -> Result<Vec<String>> {
    titles::<Task>(db, |t| &t.title)
}

fn photos(db: &Syncato) -> Result<Vec<String>> {
    titles::<Photo>(db, |p| &p.title)
}

fn shows(relay: &MemoryRelay, text: &str) -> Result<bool> {
    let records = page(relay, 0)?.records;
    let shown = |data: &[u8]| data.windows(text.len()).any(|part| part == text.as_bytes());
    Ok(records.iter().any(|record| shown(&record.data)))
}

#[test]
fn one_kind_is_readable_without_the_key_and_the_rest_is_not() -> Result {
    let relay = MemoryRelay::new()?;
    let (phone, laptop) = (device()?, device()?);
    let id = phone.collection().add(&photo("a beach"))?;
    phone.collection().add(&task("a secret"))?;
    phone.sync_with(&mut relay.clone())?;
    assert!(shows(&relay, "a beach")? && !shows(&relay, "a secret")?);

    // Edits of different fields still merge.
    let copies = laptop.collection::<Photo>();
    laptop.sync_with(&mut relay.clone())?;
    copies.update(id, |p| p.stars = 5)?;
    let originals = phone.collection::<Photo>();
    originals.update(id, |p| p.title = "the beach".into())?;
    for db in [&phone, &laptop, &phone] {
        db.sync_with(&mut relay.clone())?;
    }
    for photos in [&originals, &copies] {
        let item = photos.get(id)?.ok_or(Error::NotFound(id))?;
        assert_eq!((&*item.title, item.stars), ("the beach", 5));
    }

    // Someone without the key can take part, but only in what is not encrypted.
    let server = Syncato::in_memory(Key::none())?;
    let report = server.sync_with(&mut relay.clone())?;
    assert_eq!((report.received, report.damaged), (1, 1));
    assert_eq!(photos(&server)?, ["the beach"]);
    assert_eq!(tasks(&server)?, [""; 0]);
    server.collection::<Photo>().trash(id)?;
    server.sync_with(&mut relay.clone())?;
    phone.sync_with(&mut relay.clone())?;
    assert!(originals.get(id)?.is_none());
    assert_eq!(tasks(&phone)?, ["a secret"]);
    Ok(())
}

#[test]
fn unencrypted_records_cannot_stand_in_for_encrypted_ones() -> Result {
    let relay = MemoryRelay::new()?;
    let attacker = Syncato::in_memory(Key::none())?;
    attacker.collection().add(&task("forged"))?;
    attacker.collection().add(&photo("forged"))?;
    attacker.sync_with(&mut relay.clone())?;
    let forged = page(&relay, 0)?.records;

    let db = device()?;
    let id = db.collection().add(&task("real"))?;
    let heard = Arc::new(Mutex::new(0));
    let count = heard.clone();
    db.on_change(move |_, _| {
        if let Ok(mut count) = count.lock() {
            *count += 1;
        }
    });
    // An app that encrypts everything takes nothing in.
    let report = db.sync_with(&mut relay.clone())?;
    assert_eq!((report.received, report.sent, report.damaged), (0, 1, 2));
    assert_eq!(tasks(&db)?, ["real"]);

    // Nor does it when the forgery sits where the real record belongs.
    let page = page(&relay, 2)?;
    let upload = |data: &[u8], replaces| Upload {
        row: page.records[0].row,
        replaces,
        data: data.to_vec(),
    };
    let first = upload(&forged[0].data, page.records[0].version);
    let answers = relay.clone().push(&page.newest, &[first])?;
    let answers = answers.ok_or(Error::Busy)?.answers;
    assert_eq!(answers, [Answer::Stored(4)]);
    assert_eq!(db.sync_with(&mut relay.clone())?.damaged, 1);

    // One that uses some unencrypted records takes in only those.
    assert_eq!(photos(&db)?, [""; 0]);
    let second = upload(&forged[1].data, 5);
    relay.clone().push(&page.newest, &[second])?;
    let report = db.sync_with(&mut relay.clone())?;
    assert_eq!((report.received, report.damaged), (1, 2));
    assert_eq!(photos(&db)?, ["forged"]);
    let item = db
        .collection::<Task>()
        .get(id)?
        .ok_or(Error::NotFound(id))?;
    assert_eq!(item.title, "real");
    assert_eq!(tasks(&db)?, ["real"]);
    assert_eq!(heard.lock().map_or(0, |count| *count), 1);

    let other = device()?;
    other.sync_with(&mut relay.clone())?;
    assert_eq!(tasks(&other)?, ["real"]);
    Ok(())
}

#[test]
fn records_that_came_before_the_app_used_their_kind_are_not_lost() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let (phone, laptop) = (device()?, device()?);
    phone.collection().add(&photo("a"))?;
    phone.collection().add(&task("b"))?;
    phone.sync_with(relay)?;
    let report = laptop.sync_with(relay)?;
    assert_eq!((report.received, report.damaged), (1, 1));
    assert_eq!(photos(&laptop)?, [""; 0]);
    let report = laptop.sync_with(relay)?;
    assert_eq!((report.received, report.damaged), (1, 0));
    assert_eq!(photos(&laptop)?, ["a"]);
    Ok(())
}

#[test]
fn another_choice_for_the_same_records_is_an_error() -> Result {
    let db = device()?;
    let id = db.collection().add(&task("a"))?;
    let changed = db.collection::<OpenTask>();
    let refused = |result: Result| matches!(result, Err(Error::EncryptionChanged));
    assert!(refused(changed.get(id).map(drop)));
    assert!(refused(changed.query().to_vec().map(drop)));
    assert!(refused(changed.update(id, |t| t.done = true)));
    let title = "b".to_owned();
    assert!(refused(
        changed.add(&OpenTask { title, done: true }).map(drop)
    ));
    assert_eq!(tasks(&db)?, ["a"]);

    let db = device()?;
    let title = "a".to_owned();
    db.collection().add(&OpenTask { title, done: true })?;
    assert!(refused(db.collection::<Task>().query().to_vec().map(drop)));

    // Without a key both are the same.
    let db = Syncato::in_memory(Key::none())?;
    db.collection().add(&task("a"))?;
    assert_eq!(db.collection::<OpenTask>().query().count()?, 1);
    Ok(())
}

#[test]
fn a_mistaken_choice_opens_no_door_and_both_kinds_can_be_copied() -> Result {
    // Whether or not there are tasks, a look with the wrong struct leaves nothing behind.
    for has_tasks in [true, false] {
        let relay = MemoryRelay::new()?;
        let attacker = Syncato::in_memory(Key::none())?;
        attacker.collection().add(&task("forged"))?;
        attacker.sync_with(&mut relay.clone())?;
        let db = device()?;
        if has_tasks {
            db.collection().add(&task("a"))?;
        }
        let looked = db.collection::<OpenTask>().query().to_vec();
        assert_eq!(looked.is_err(), has_tasks);
        assert_eq!(tasks(&db)?.len(), usize::from(has_tasks));
        let before = tasks(&db)?;
        db.sync_with(&mut relay.clone())?;
        assert_eq!(tasks(&db)?, before);
    }

    // One version of the app saves readable tasks and another secret ones.
    let relay = MemoryRelay::new()?;
    let (old, new) = (device()?, device()?);
    old.collection().add(&task("secret"))?;
    let title = "readable".to_owned();
    new.collection().add(&OpenTask { title, done: true })?;
    old.sync_with(&mut relay.clone())?;
    new.sync_with(&mut relay.clone())?;
    let (found, errors) = new.collection::<OpenTask>().query().to_vec_partial()?;
    assert_eq!((found.len(), &*found[0].title), (1, "readable"));
    assert!(matches!(errors[..], [Error::EncryptionChanged]));
    let (found, errors) = new.collection::<Task>().query().to_vec_partial()?;
    assert_eq!(
        (found.len(), &*found[0].title, errors.len()),
        (1, "secret", 1)
    );
    Ok(())
}

#[cfg(feature = "sqlite")]
#[test]
fn files_keep_the_choice_and_open_only_with_it()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let name = format!("unencrypted-{}", std::process::id());
    let folder = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let relay = &mut MemoryRelay::new()?;
    let key = || Key::from_bytes([1; 32]);
    let (none, some) = (folder.join("none.db"), folder.join("some.db"));
    Syncato::open(&none, Key::none())?
        .collection()
        .add(&task("a visible task"))?;
    let early = Syncato::open(&some, key()?)?;
    let db = Syncato::open(&some, key()?)?;
    db.collection().add(&task("a secret"))?;
    db.collection().add(&photo("a beach"))?;
    // Another program that opened the file before that knows about the photos too.
    let phone = device()?;
    phone.collection().add(&photo("a hill"))?;
    phone.sync_with(relay)?;
    assert_eq!(early.sync_with(relay)?.received, 1);
    assert_eq!(photos(&db)?, ["a beach", "a hill"]);
    db.sync_with(relay)?;
    drop((db, early));

    let shows = |file, text: &str| -> std::io::Result<bool> {
        let bytes = std::fs::read(file)?;
        Ok(bytes
            .windows(text.len())
            .any(|part| part == text.as_bytes()))
    };
    assert!(shows(&none, "a visible task")?);
    assert!(shows(&some, "a beach")? && !shows(&some, "a secret")?);
    assert!(matches!(Syncato::open(&none, key()?), Err(Error::WrongKey)));
    assert!(matches!(
        Syncato::open(&some, Key::none()),
        Err(Error::WrongKey)
    ));

    // A program that only shows photos, while another one syncs, gets to see them.
    let (window, syncs) = (folder.join("both.db"), folder.join("both.db"));
    let (window, syncs) = (
        Syncato::open(window, key()?)?,
        Syncato::open(syncs, key()?)?,
    );
    syncs.sync_with(relay)?;
    assert_eq!(photos(&window)?, [""; 0]);
    syncs.sync_with(relay)?;
    assert_eq!(photos(&window)?, ["a beach", "a hill"]);
    drop((window, syncs));

    // It syncs even if this run of the app has not used the photos yet.
    let db = Syncato::open(&some, key()?)?;
    let report = db.sync_with(&mut MemoryRelay::new()?)?;
    assert_eq!((report.sent, report.damaged), (3, 0));
    drop(db);

    // Damage is still found.
    let mut bytes = std::fs::read(&none)?;
    let text = b"a visible task";
    let at = bytes.windows(text.len()).position(|part| part == text);
    bytes[at.ok_or("the task is not there")?] = b'b';
    std::fs::write(&none, bytes)?;
    let db = Syncato::open(&none, Key::none())?;
    assert!(matches!(tasks(&db), Err(Error::Damaged)));
    drop(db);
    std::fs::remove_dir_all(folder)?;
    Ok(())
}
