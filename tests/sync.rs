//! Syncing through a relay, good and bad.
#![allow(missing_docs)]

use std::sync::{Arc, Mutex};

use syncato::{
    Answer, ChangeKind, Collection, Download, Error, Key, MemoryRelay, MemoryStore, Page, RelayId,
    Row, Store, Syncato, Transport, Upload, record,
};

type Result<T = ()> = std::result::Result<T, Error>;

record! {
    #[derive(Clone, Debug, PartialEq)]
    pub struct Task in "tasks" {
        pub title: String,
        pub done: bool,
    }
}

fn task(title: &str) -> Task {
    Task {
        title: title.into(),
        done: false,
    }
}

fn device(key: u8) -> Result<(Syncato, Collection<Task>)> {
    let db = Syncato::in_memory(Key::from_bytes([key; 32])?)?;
    let tasks = db.collection();
    Ok((db, tasks))
}

fn titles(tasks: &Collection<Task>) -> Result<Vec<String>> {
    let found = tasks.query().order_by(|t| t.title.clone()).to_vec()?;
    Ok(found.into_iter().map(|t| t.title.clone()).collect())
}

/// Changes what a real relay sends.
struct Bad(MemoryRelay, fn(&mut Page));

impl Transport for Bad {
    fn pull(&mut self, since: u64) -> Result<Page> {
        let mut page = self.0.pull(since)?;
        self.1(&mut page);
        Ok(page)
    }

    fn push(&mut self, relay: &RelayId, records: &[Upload]) -> Result<Vec<Answer>> {
        self.0.push(relay, records)
    }
}

/// Has nothing and always gives the same answers.
struct Empty(Vec<Answer>);

impl Transport for Empty {
    fn pull(&mut self, _: u64) -> Result<Page> {
        Ok(Page {
            relay: [5; 16],
            records: vec![],
            more: false,
        })
    }

    fn push(&mut self, _: &RelayId, _: &[Upload]) -> Result<Vec<Answer>> {
        Ok(self.0.clone())
    }
}

#[test]
fn edits_of_different_fields_both_stay_and_hooks_hear_about_them() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let ((phone, on_phone), (laptop, on_laptop)) = (device(1)?, device(1)?);
    let heard = Arc::new(Mutex::new(Vec::new()));
    let list = heard.clone();
    laptop.on_change(move |_, change| {
        if let Ok(mut list) = list.lock() {
            list.push((change.kind, change.from_sync));
        }
    });

    let id = on_phone.add(&task("Milk"))?;
    let gone = on_phone.add(&task("Gone"))?;
    on_phone.delete_forever(gone)?;
    let report = phone.sync_with(relay)?;
    assert_eq!((report.received, report.sent, report.damaged), (0, 2, 0));
    let report = laptop.sync_with(relay)?;
    // The deleted one was never here, so nothing changed for it.
    assert_eq!((report.received, report.sent), (1, 0));

    on_phone.update(id, |t| t.title = "Oat milk".into())?;
    on_laptop.update(id, |t| t.done = true)?;
    phone.sync_with(relay)?;
    laptop.sync_with(relay)?;
    phone.sync_with(relay)?;
    for tasks in [&on_phone, &on_laptop] {
        let item = tasks.get(id)?.ok_or(Error::NotFound(id))?;
        assert_eq!((&*item.title, item.done), ("Oat milk", true));
    }
    on_phone.trash(id)?;
    phone.sync_with(relay)?;
    laptop.sync_with(relay)?;
    on_phone.delete_forever(id)?;
    phone.sync_with(relay)?;
    laptop.sync_with(relay)?;
    // Nothing is said about a record that was already deleted when it arrived.
    let heard = heard.lock().map_err(|_| Error::Busy)?;
    assert_eq!(
        *heard,
        [
            (ChangeKind::Added, true),
            (ChangeKind::Updated, false),
            (ChangeKind::Updated, true),
            (ChangeKind::Trashed, true),
            (ChangeKind::Deleted, true),
        ]
    );
    Ok(())
}

#[test]
fn many_records_arrive_in_several_pages() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let ((from, tasks), (to, copies)) = (device(1)?, device(1)?);
    for at in 0..250 {
        tasks.add(&task(&format!("{at}")))?;
    }
    assert_eq!(from.sync_with(relay)?.sent, 250);
    assert_eq!(to.sync_with(relay)?.received, 250);
    assert_eq!(titles(&copies)?, titles(&tasks)?);
    Ok(())
}

#[test]
fn a_relay_takes_only_what_replaces_the_version_it_has() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let id = relay.pull(0)?.relay;
    let upload = |replaces| Upload {
        row: [1; 16],
        replaces,
        data: vec![1],
    };
    assert_eq!(relay.push(&[9; 16], &[upload(0)])?, [Answer::Outdated]);
    assert_eq!(
        relay.push(&id, &[upload(1), upload(0)])?,
        [Answer::Outdated, Answer::Stored(1)]
    );
    let answer = relay.push(&id, &[upload(0), upload(1), upload(1)])?;
    assert_eq!(
        answer,
        [Answer::Outdated, Answer::Stored(2), Answer::Outdated]
    );
    assert_eq!(relay.pull(1)?.records.len(), 1);
    assert_eq!(relay.pull(2)?.records, []);
    Ok(())
}

#[test]
fn a_relay_that_misbehaves_is_an_error_and_loses_nothing() -> Result {
    let relay = MemoryRelay::new()?;
    let (other, others) = device(1)?;
    for title in ["b", "c"] {
        others.add(&task(title))?;
    }
    other.sync_with(&mut relay.clone())?;
    let (db, tasks) = device(1)?;
    tasks.add(&task("a"))?;

    let pages: [fn(&mut Page); 4] = [
        |page| page.records.reverse(),
        |page| page.records[1].version = page.records[0].version,
        |page| page.records[0].version = 0,
        |page| (page.records, page.more) = (vec![], true),
    ];
    for page in pages {
        let result = db.sync_with(&mut Bad(relay.clone(), page));
        assert!(matches!(result, Err(Error::Relay(_))), "{result:?}");
        assert_eq!(titles(&tasks)?, ["a"]);
    }
    for answers in [0, 1, 2].map(|n| vec![Answer::Outdated; n]) {
        let result = db.sync_with(&mut Empty(answers));
        assert!(matches!(result, Err(Error::Relay(_))), "{result:?}");
    }
    db.sync_with(&mut relay.clone())?;
    other.sync_with(&mut relay.clone())?;
    assert_eq!(titles(&tasks)?, ["a", "b", "c"]);
    assert_eq!(titles(&others)?, ["a", "b", "c"]);
    Ok(())
}

#[test]
fn a_damaged_copy_on_the_relay_is_counted_and_replaced_by_a_good_one() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let ((db, tasks), (new, copies)) = (device(1)?, device(1)?);
    tasks.add(&task("a"))?;
    db.sync_with(relay)?;
    let page = relay.pull(0)?;
    let damage = |record: &Download| Upload {
        row: record.row,
        replaces: record.version,
        data: vec![0; 300],
    };
    relay.push(&page.relay, &[damage(&page.records[0])])?;
    // One that would replace what the database knows about itself.
    let about = Upload {
        row: [0; 16],
        replaces: 0,
        data: vec![],
    };
    relay.push(&page.relay, &[about])?;

    assert_eq!(new.sync_with(relay)?.damaged, 2);
    let report = db.sync_with(relay)?;
    assert_eq!((report.damaged, report.sent), (2, 1));
    let report = new.sync_with(relay)?;
    assert_eq!((report.received, report.damaged), (1, 0));
    assert_eq!(titles(&copies)?, ["a"]);
    Ok(())
}

#[test]
fn a_device_with_another_key_reads_nothing_and_breaks_nothing() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let ((db, tasks), (stranger, theirs)) = (device(1)?, device(2)?);
    tasks.add(&task("private words"))?;
    theirs.add(&task("theirs"))?;
    db.sync_with(relay)?;
    let shown = format!("{:?}", relay.pull(0)?.records);
    assert!(!shown.contains(&format!("{:?}", b"private words").replace(['[', ']'], "")));
    assert_eq!(stranger.sync_with(relay)?.damaged, 1);
    db.sync_with(relay)?;
    assert_eq!(titles(&theirs)?, ["theirs"]);
    assert_eq!(titles(&tasks)?, ["private words"]);
    Ok(())
}

#[test]
fn a_failed_write_leaves_the_memory_store_as_it_was() -> Result {
    let mut store = MemoryStore::new();
    let row = |byte| Row {
        data: vec![byte],
        mark: vec![byte],
    };
    store.write(&mut |rows| rows.put(&[1; 16], &[0; 16], row(1)))?;
    let failed = store.write(&mut |rows| {
        for (id, byte) in [(1, 2), (1, 3), (2, 4)] {
            rows.put(&[id; 16], &[0; 16], row(byte))?;
        }
        Err(Error::Busy)
    });
    assert!(matches!(failed, Err(Error::Busy)));
    store.read(&mut |rows| {
        assert_eq!(rows.get(&[1; 16])?, Some(row(1)));
        assert_eq!(rows.get(&[2; 16])?, None);
        Ok(())
    })
}

/// Runs something once, after the relay did its part and before the answer arrives.
struct Late<P, U>(MemoryRelay, Option<P>, Option<U>);

impl<P: FnOnce() -> Result, U: FnOnce() -> Result> Transport for Late<P, U> {
    fn pull(&mut self, since: u64) -> Result<Page> {
        let page = self.0.pull(since)?;
        self.1.take().map_or(Ok(()), |f| f())?;
        Ok(page)
    }

    fn push(&mut self, relay: &RelayId, records: &[Upload]) -> Result<Vec<Answer>> {
        let answers = self.0.push(relay, records)?;
        self.2.take().map_or(Ok(()), |f| f())?;
        Ok(answers)
    }
}

/// A relay with the same records and another name.
fn restored(relay: &MemoryRelay) -> Result<MemoryRelay> {
    let new = MemoryRelay::new()?;
    let id = new.clone().pull(0)?.relay;
    let records = relay.clone().pull(0)?.records.into_iter();
    let records = records.map(|record| Upload {
        row: record.row,
        replaces: 0,
        data: record.data,
    });
    new.clone().push(&id, &records.collect::<Vec<_>>())?;
    Ok(new)
}

#[test]
fn a_late_answer_from_a_replaced_relay_does_no_harm() -> Result {
    for late_page in [true, false] {
        let old = MemoryRelay::new()?;
        let (db, tasks) = device(1)?;
        let id = tasks.add(&task("a"))?;
        db.sync_with(&mut old.clone())?;
        tasks.update(id, |t| t.title = "b".into())?;
        let new = restored(&old)?;
        let meanwhile = || {
            db.sync_with(&mut new.clone())?;
            db.sync_with(&mut new.clone()).map(drop)
        };
        let (page, answer) = (
            late_page.then_some(meanwhile),
            (!late_page).then_some(meanwhile),
        );
        db.sync_with(&mut Late(old, page, answer))?;
        tasks.update(id, |t| t.done = true)?;
        db.sync_with(&mut new.clone())?;
        let (other, copies) = device(1)?;
        other.sync_with(&mut new.clone())?;
        let item = copies.get(id)?.ok_or(Error::NotFound(id))?;
        assert_eq!((&*item.title, item.done), ("b", true));
    }
    Ok(())
}

/// Takes no request above 1 MiB and a bit.
struct Small(MemoryRelay);

impl Transport for Small {
    fn pull(&mut self, since: u64) -> Result<Page> {
        self.0.pull(since)
    }

    fn push(&mut self, relay: &RelayId, records: &[Upload]) -> Result<Vec<Answer>> {
        if records
            .iter()
            .map(|record| record.data.len())
            .sum::<usize>()
            > 1024 * 1024 + 1000
        {
            assert_eq!(records.len(), 1, "a large record must come alone");
            return Ok(vec![Answer::Refused]);
        }
        self.0.push(relay, records)
    }
}

record! {
    struct Note in "notes" { title: String, one: Vec<u8>, two: Vec<u8> }
}

#[test]
fn a_record_that_outgrew_the_relay_does_not_hold_up_others_and_can_shrink() -> Result {
    let relay = MemoryRelay::new()?;
    let ((a, tasks), (b, copies)) = (device(1)?, device(1)?);
    let (notes, same) = (a.collection::<Note>(), b.collection::<Note>());
    let (title, one, two) = (String::new(), vec![], vec![]);
    let id = notes.add(&Note { title, one, two })?;
    a.sync_with(&mut relay.clone())?;
    b.sync_with(&mut relay.clone())?;
    notes.update(id, |n| n.one = vec![1; 1_000_000])?;
    same.update(id, |n| n.two = vec![2; 1_000_000])?;
    b.sync_with(&mut relay.clone())?;
    for at in 0..250 {
        tasks.add(&task(&format!("{at}")))?;
    }
    let report = a.sync_with(&mut Small(relay.clone()))?;
    assert_eq!((report.sent, report.refused), (250, 1));
    b.sync_with(&mut relay.clone())?;
    assert_eq!(copies.query().count()?, 250);

    let larger = notes.update(id, |n| n.title = "too much".into());
    assert!(matches!(larger, Err(Error::TooLarge)));
    notes.update(id, |n| n.one.clear())?;
    let report = a.sync_with(&mut Small(relay.clone()))?;
    assert_eq!((report.sent, report.refused), (1, 0));
    b.sync_with(&mut relay.clone())?;
    let item = same.get(id)?.ok_or(Error::NotFound(id))?;
    assert_eq!((item.one.len(), item.two.len()), (0, 1_000_000));
    Ok(())
}

/// Never comes to an end.
struct Endless;

impl Transport for Endless {
    fn pull(&mut self, since: u64) -> Result<Page> {
        let record = Download {
            row: [3; 16],
            version: since + 1,
            data: vec![],
        };
        Ok(Page {
            relay: [5; 16],
            records: vec![record],
            more: true,
        })
    }

    fn push(&mut self, _: &RelayId, _: &[Upload]) -> Result<Vec<Answer>> {
        Ok(vec![])
    }
}

#[test]
fn a_relay_without_an_end_is_an_error() -> Result {
    let result = device(1)?.0.sync_with(&mut Endless);
    assert!(matches!(result, Err(Error::Relay(_))), "{result:?}");
    Ok(())
}

#[test]
fn the_same_value_from_two_devices_is_not_reported_as_a_change() -> Result {
    let relay = &mut MemoryRelay::new()?;
    let ((a, tasks), (b, copies)) = (device(1)?, device(1)?);
    let id = tasks.add(&task("a"))?;
    a.sync_with(relay)?;
    b.sync_with(relay)?;
    copies.update(id, |t| t.done = true)?;
    tasks.update(id, |t| t.done = true)?;
    a.sync_with(relay)?;
    b.on_change(|_, change| assert_eq!(format!("{change:?}"), "nothing"));
    assert_eq!(b.sync_with(relay)?.received, 0);
    Ok(())
}
