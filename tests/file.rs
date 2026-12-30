//! The encrypted file: restarts, wrong keys, damage, crashes and several users at once.
#![allow(missing_docs)]

use std::error::Error as StdError;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use pari::{Error, Id, Key, MemoryRelay, Pari, record};

type Result<T = ()> = std::result::Result<T, Box<dyn StdError + Send + Sync>>;

record! {
    pub struct Task in "secret-collection" { pub secret_field: String, pub count: i64 }
}

fn task(text: &str) -> Task {
    Task {
        secret_field: text.into(),
        count: 0,
    }
}

fn key() -> std::result::Result<Key, Error> {
    Key::from_bytes([7; 32])
}

/// A folder of its own, removed at the end.
struct Folder(PathBuf);

impl Folder {
    fn new() -> Result<Self> {
        let name = Id::from_bytes(*Key::generate()?.as_bytes().first_chunk().ok_or("short")?);
        let path = std::env::temp_dir().join(format!("pari-{name}"));
        std::fs::create_dir(&path)?;
        Ok(Self(path))
    }

    fn file(&self) -> PathBuf {
        self.0.join("data").join("todo.db")
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every file in the folder of `path`, byte for byte.
fn contents(path: &Path) -> Result<Vec<u8>> {
    let mut all = Vec::new();
    for entry in std::fs::read_dir(path.parent().ok_or("no folder")?)? {
        all.extend(std::fs::read(entry?.path())?);
    }
    Ok(all)
}

#[test]
fn records_survive_a_restart_and_the_file_shows_nothing() -> Result {
    let folder = Folder::new()?;
    let id = {
        let db = Pari::open(folder.file(), key()?)?;
        let id = db.collection::<Task>().add(&task("secret-text"))?;
        let open = contents(&folder.file())?;
        assert!(!open.windows(6).any(|part| part == b"secret"));
        assert!(!open.windows(16).any(|part| part == id.as_bytes()));
        id
    };
    assert!(
        !contents(&folder.file())?
            .windows(6)
            .any(|part| part == b"secret")
    );
    let tasks = Pari::open(folder.file(), key()?)?.collection::<Task>();
    assert!(
        tasks
            .get(id)?
            .is_some_and(|t| t.secret_field == "secret-text")
    );
    Ok(())
}

#[test]
fn a_wrong_key_and_the_files_of_others_are_refused_and_left_alone() -> Result {
    let folder = Folder::new()?;
    Pari::open(folder.file(), key()?)?
        .collection::<Task>()
        .add(&task("x"))?;
    let before = std::fs::read(folder.file())?;
    let wrong = Pari::open(folder.file(), Key::generate()?);
    assert!(matches!(wrong, Err(Error::WrongKey)));
    assert_eq!(std::fs::read(folder.file())?, before);

    let text = folder.0.join("notes.txt");
    std::fs::write(
        &text,
        "not a database, but longer than an SQLite header is. ".repeat(9),
    )?;
    let other = folder.0.join("other.db");
    rusqlite::Connection::open(&other)?.execute_batch("CREATE TABLE theirs (a);")?;
    let marked = folder.0.join("marked.db");
    rusqlite::Connection::open(&marked)?.execute_batch("PRAGMA user_version = 3;")?;
    for path in [text, other, marked] {
        let before = std::fs::read(&path)?;
        assert!(
            matches!(Pari::open(&path, key()?), Err(Error::NotPari)),
            "{path:?}"
        );
        assert_eq!(std::fs::read(&path)?, before, "{path:?}");
    }

    rusqlite::Connection::open(folder.file())?.execute_batch("PRAGMA user_version = 1;")?;
    assert!(matches!(
        Pari::open(folder.file(), key()?),
        Err(Error::UnknownFormat)
    ));
    Ok(())
}

#[test]
fn a_damaged_file_never_shows_a_wrong_record() -> Result {
    let folder = Folder::new()?;
    {
        let tasks = Pari::open(folder.file(), key()?)?.collection::<Task>();
        for text in ["one", "two", "three"] {
            tasks.add(&task(text))?;
        }
    }
    let good = std::fs::read(folder.file())?;
    let path = folder.0.join("damaged.db");
    let (mut refused, mut unharmed) = (0, 0);
    // Every seventh byte reaches each part of the file in a reasonable time.
    for at in (0..good.len()).step_by(7) {
        let mut bad = good.clone();
        bad[at] ^= 0x55;
        std::fs::write(&path, &bad)?;
        let read =
            Pari::open(&path, key()?).and_then(|db| db.collection::<Task>().query().to_vec());
        match read {
            Err(_) => refused += 1,
            Ok(found) => {
                let texts: Vec<_> = found.iter().map(|t| t.secret_field.as_str()).collect();
                // Damage to the index can hide a record. It must never alter or invent one.
                let mut all = ["one", "two", "three"].iter();
                assert!(
                    texts.iter().all(|text| all.any(|t| t == text)),
                    "byte {at}: {texts:?}"
                );
                unharmed += usize::from(texts.len() == 3);
            }
        }
    }
    assert!(
        refused > 0 && unharmed > 0,
        "{refused} refused, {unharmed} unharmed"
    );
    Ok(())
}

#[test]
fn rows_cannot_trade_places() -> Result {
    let folder = Folder::new()?;
    let tasks = Pari::open(folder.file(), key()?)?.collection::<Task>();
    let ids = [tasks.add(&task("one"))?, tasks.add(&task("two"))?];
    let conn = rusqlite::Connection::open(folder.file())?;
    conn.execute_batch(
        "CREATE TEMP TABLE old AS SELECT * FROM pari_rows WHERE in_group <> zeroblob(16);
         UPDATE pari_rows SET data = (SELECT data FROM old WHERE old.id <> pari_rows.id)
         WHERE in_group <> zeroblob(16);",
    )?;
    for id in ids {
        assert!(matches!(tasks.get(id), Err(Error::Damaged)));
    }
    assert!(tasks.query().to_vec().is_err());
    Ok(())
}

#[test]
fn several_handles_lose_no_edit() -> Result {
    let folder = Folder::new()?;
    let id = Pari::open(folder.file(), key()?)?
        .collection::<Task>()
        .add(&task("x"))?;
    let path = &folder.file();
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(move || -> Result {
                    // Its own connection, as another program would have.
                    let tasks = Pari::open(path, key()?)?.collection::<Task>();
                    (0..25).try_for_each(|_| tasks.update(id, |t| t.count += 1))?;
                    Ok(())
                })
            })
            .collect();
        threads
            .into_iter()
            .try_for_each(|thread| thread.join().map_err(|_| "a thread died")?)
    })?;
    let tasks = Pari::open(path, key()?)?.collection::<Task>();
    assert_eq!(tasks.get(id)?.map(|t| t.count), Some(100));
    Ok(())
}

#[test]
fn a_new_file_can_be_opened_by_everyone_at_once() -> Result {
    let folder = Folder::new()?;
    let path = &folder.file();
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..8)
            .map(|n| {
                scope.spawn(move || -> Result {
                    Pari::open(path, key()?)?
                        .collection::<Task>()
                        .add(&task(&n.to_string()))?;
                    Ok(())
                })
            })
            .collect();
        threads
            .into_iter()
            .try_for_each(|thread| thread.join().map_err(|_| "a thread died")?)
    })?;
    assert_eq!(
        Pari::open(path, key()?)?
            .collection::<Task>()
            .query()
            .count()?,
        8
    );
    Ok(())
}

const CHILD: &str = "PARI_TEST_CRASH_FILE";

/// Not a test of its own: the next one runs it in another process and kills it.
#[test]
fn crash_child() -> Result {
    let Some(path) = std::env::var_os(CHILD) else {
        return Ok(());
    };
    let tasks = Pari::open(path, key()?)?.collection::<Task>();
    for n in 0.. {
        let id = tasks.add(&task(&n.to_string()))?;
        tasks.update(id, |t| t.count = n)?;
        writeln!(std::io::stderr(), "saved {n} {id}")?;
    }
    Ok(())
}

#[test]
fn everything_reported_as_saved_survives_a_killed_program() -> Result {
    let folder = Folder::new()?;
    let mut saved: Vec<(i64, Id)> = Vec::new();
    for round in 1..=5 {
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "crash_child", "--nocapture"])
            .env(CHILD, folder.file())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut lines = BufReader::new(child.stderr.take().ok_or("no output")?).lines();
        for line in lines.by_ref().take(round * 7) {
            let line = line?;
            let mut words = line.strip_prefix("saved ").ok_or(line.clone())?.split(' ');
            let n = words.next().ok_or("no number")?.parse()?;
            saved.push((n, words.next().ok_or("no ID")?.parse()?));
        }
        child.kill()?;
        child.wait()?;

        let tasks = Pari::open(folder.file(), key()?)?.collection::<Task>();
        for (n, id) in &saved {
            let task = tasks.get(*id)?.ok_or("a saved record is gone")?;
            assert_eq!((task.secret_field.clone(), task.count), (n.to_string(), *n));
        }
        assert!(tasks.query().count()? >= saved.len());
    }
    Ok(())
}

#[test]
fn odd_paths_make_a_real_file_or_fail() -> Result {
    let folder = Folder::new()?;
    let path = folder
        .0
        .join("a b%20#?é.db".replace(if cfg!(windows) { '?' } else { '\0' }, ""));
    Pari::open(&path, key()?)?
        .collection::<Task>()
        .add(&task("x"))?;
    assert!(path.is_file());
    assert_eq!(
        Pari::open(&path, key()?)?
            .collection::<Task>()
            .query()
            .count()?,
        1
    );
    assert!(Pari::open("", key()?).is_err());
    assert!(Pari::open(&folder.0, key()?).is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn only_the_owner_can_read_a_new_file() -> Result {
    use std::os::unix::fs::PermissionsExt;
    let folder = Folder::new()?;
    let db = Pari::open(folder.file(), key()?)?;
    db.collection::<Task>().add(&task("x"))?;
    let mut files = 0;
    for entry in std::fs::read_dir(folder.0.join("data"))? {
        assert_eq!(entry?.metadata()?.permissions().mode() & 0o777, 0o600);
        files += 1;
    }
    assert!(files > 1, "the companion files were not checked");
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_link_to_nowhere_is_not_followed() -> Result {
    let folder = Folder::new()?;
    let target = folder.file().with_file_name("elsewhere");
    std::fs::create_dir_all(folder.0.join("data"))?;
    std::os::unix::fs::symlink(&target, folder.file())?;
    assert!(Pari::open(folder.file(), key()?).is_err());
    assert!(!target.exists());
    Ok(())
}

#[test]
fn a_missing_key_check_is_damage_and_not_a_new_file() -> Result {
    let folder = Folder::new()?;
    Pari::open(folder.file(), key()?)?
        .collection::<Task>()
        .add(&task("x"))?;
    rusqlite::Connection::open(folder.file())?
        .execute_batch("DELETE FROM pari_rows WHERE id = zeroblob(16);")?;
    for key in [Key::generate()?, key()?] {
        assert!(matches!(
            Pari::open(folder.file(), key),
            Err(Error::Damaged)
        ));
    }
    Ok(())
}

#[test]
fn one_damaged_record_does_not_hide_the_rest() -> Result {
    let folder = Folder::new()?;
    let tasks = Pari::open(folder.file(), key()?)?.collection::<Task>();
    for text in ["one", "two", "three"] {
        tasks.add(&task(text))?;
    }
    rusqlite::Connection::open(folder.file())?.execute_batch(
        "UPDATE pari_rows SET data = x'01' WHERE id =
           (SELECT max(id) FROM pari_rows WHERE in_group <> zeroblob(16));",
    )?;
    assert!(matches!(tasks.query().to_vec(), Err(Error::Damaged)));
    assert!(tasks.query().count().is_err() && tasks.query().first().is_err());
    let (found, errors) = tasks.query().to_vec_partial()?;
    assert_eq!((found.len(), errors.len()), (2, 1));
    Ok(())
}

#[test]
fn files_sync_and_carry_on_where_they_were_and_a_damaged_row_is_repaired() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let (folder, other) = (Folder::new()?, Folder::new()?);
    let id = {
        let db = Pari::open(folder.file(), key()?)?;
        let id = db.collection().add(&task("one"))?;
        assert_eq!(db.sync_with(relay)?.sent, 1);
        id
    };
    let db = Pari::open(folder.file(), key()?)?;
    let report = db.sync_with(relay)?;
    assert_eq!((report.received, report.sent), (0, 0));

    let there = Pari::open(other.file(), key()?)?;
    there.sync_with(relay)?;
    there
        .collection::<Task>()
        .update(id, |t| t.secret_field = "two".into())?;
    there.sync_with(relay)?;
    rusqlite::Connection::open(folder.file())?
        .execute_batch("UPDATE pari_rows SET data = x'01' WHERE in_group <> zeroblob(16)")?;
    let report = db.sync_with(relay)?;
    assert_eq!((report.received, report.damaged), (1, 0));
    let item = db
        .collection::<Task>()
        .get(id)?
        .ok_or(Error::NotFound(id))?;
    assert_eq!(item.secret_field, "two");

    // Nor can a damaged mark hold up an edit, even if it is not made of bytes.
    for (at, mark) in [(1, "x'01'"), (2, "x''"), (3, "7"), (4, "'text'")] {
        db.collection::<Task>().update(id, |t| t.count = at)?;
        there
            .collection::<Task>()
            .update(id, |t| t.secret_field = mark.into())?;
        there.sync_with(relay)?;
        rusqlite::Connection::open(folder.file())?.execute_batch(&format!(
            "UPDATE pari_rows SET mark = {mark} WHERE in_group <> zeroblob(16)"
        ))?;
        assert_eq!(db.sync_with(relay)?.damaged, 0);
        there.sync_with(relay)?;
        for db in [&db, &there] {
            let item = db
                .collection::<Task>()
                .get(id)?
                .ok_or(Error::NotFound(id))?;
            assert_eq!((&*item.secret_field, item.count), (mark, at));
        }
    }

    // Not even if the relay has nothing new that would repair it.
    db.sync_with(relay)?;
    db.collection::<Task>().update(id, |t| t.count = 9)?;
    rusqlite::Connection::open(folder.file())?
        .execute_batch("UPDATE pari_rows SET mark = x'' WHERE in_group <> zeroblob(16)")?;
    db.sync_with(relay)?;
    there.sync_with(relay)?;
    let item = there
        .collection::<Task>()
        .get(id)?
        .ok_or(Error::NotFound(id))?;
    assert_eq!(item.count, 9);

    // One record that cannot be read does not hold up the others.
    db.collection::<Task>().update(id, |t| t.count = 0)?;
    db.collection().add(&task("three"))?;
    rusqlite::Connection::open(folder.file())?.execute_batch(
        "UPDATE pari_rows SET data = 7 WHERE id =
           (SELECT min(id) FROM pari_rows WHERE in_group <> zeroblob(16))",
    )?;
    let report = db.sync_with(relay)?;
    assert_eq!((report.sent, report.damaged), (1, 1));
    Ok(())
}

#[test]
fn a_closed_database_is_one_complete_file_even_with_a_hook() -> Result {
    let folder = Folder::new()?;
    let db = Pari::open(folder.file(), key()?)?;
    db.on_change(|db, change| {
        let _ = db.collection::<Task>().get(change.id);
    });
    let tasks = db.collection::<Task>();
    for text in ["one", "two"] {
        tasks.add(&task(text))?;
    }
    drop((db, tasks));
    assert_eq!(std::fs::read_dir(folder.0.join("data"))?.count(), 1);
    let copy = folder.0.join("copy.db");
    std::fs::copy(folder.file(), &copy)?;
    assert_eq!(
        Pari::open(copy, key()?)?
            .collection::<Task>()
            .query()
            .count()?,
        2
    );
    Ok(())
}

/// It undoes every change right after it is saved.
#[test]
fn a_file_with_something_added_to_it_does_not_open() -> Result {
    let folder = Folder::new()?;
    let tasks = Pari::open(folder.file(), key()?)?.collection::<Task>();
    tasks.add(&task("one"))?;
    drop(tasks);
    // Statistics from a tool do no harm.
    let conn = rusqlite::Connection::open(folder.file())?;
    conn.execute_batch("ANALYZE;")?;
    Pari::open(folder.file(), key()?)?;
    conn.execute_batch(
        "CREATE TRIGGER t AFTER UPDATE ON pari_rows WHEN new.data <> old.data
         BEGIN UPDATE pari_rows SET data = old.data WHERE id = old.id; END;",
    )?;
    let opened = Pari::open(folder.file(), key()?);
    assert!(matches!(opened, Err(Error::Damaged)), "{opened:?}");
    Ok(())
}

#[test]
fn a_damaged_record_comes_back_from_the_relay() -> Result {
    let folder = Folder::new()?;
    let relay = &mut pari::MemoryRelay::new()?;
    let db = Pari::open(folder.file(), key()?)?;
    let tasks = db.collection::<Task>();
    let ids = [tasks.add(&task("one"))?, tasks.add(&task("two"))?];
    db.sync_with(relay)?;
    db.sync_with(relay)?;
    let damage = "UPDATE pari_rows SET data = zeroblob(300) WHERE id <> zeroblob(16)";
    let conn = rusqlite::Connection::open(folder.file())?;
    assert_eq!(conn.execute(damage, [])?, 2);
    assert!(matches!(tasks.query().to_vec(), Err(Error::Damaged)));
    assert_eq!(db.sync_with(relay)?.damaged, 0);
    assert_eq!(tasks.query().count()?, 2);
    drop((db, tasks));

    // Also when the app finds it by its ID.
    for by_edit in [false, true] {
        let db = Pari::open(folder.file(), key()?)?;
        let tasks = db.collection::<Task>();
        conn.execute(damage, [])?;
        let found = if by_edit {
            tasks.trash(ids[0])
        } else {
            tasks.get(ids[0]).map(drop)
        };
        assert!(matches!(found, Err(Error::Damaged)));
        db.sync_with(relay)?;
        assert_eq!(tasks.query().count()?, 2);
    }
    Ok(())
}
