//! Random devices, clocks and failures. Whatever happens, no edit may be lost and all devices must
//! end up with the same records.
//!
//! Prova makes every choice. When a run fails, it looks for the shortest one that still fails, and the
//! test prints its steps.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use prova::{Config, Rng64, Tape, check_tape};

use crate::db::{ABOUT, Collection, Pari};
use crate::error::Error;
use crate::id::{Id, TEST_CLOCK, TEST_RANDOM};
use crate::key::Key;
use crate::record::{Cell, State};
use crate::store::{MemoryStore, RowId, Store, Work};
use crate::sync::{Checkpoint, MemoryRelay, Page, Receipt, Relay, Transport, Upload};

const RUNS: usize = 400;
const LENGTH: u64 = 70;
const THREADS: usize = 8;

crate::record! {
    #[derive(Clone, Debug, PartialEq)]
    struct Task in "tasks" { title: String, done: bool, priority: i64 }
}

thread_local! {
    /// Where the choices of the current run come from.
    static TAPE: RefCell<Tape> = const { RefCell::new(Tape::random(0)) };
    /// What the current run has done.
    static STEPS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Lends a tape to the run, and gives it back after a panic too.
struct Lent<'a>(&'a mut Tape);

impl<'a> Lent<'a> {
    fn new(tape: &'a mut Tape) -> Self {
        TAPE.with_borrow_mut(|lent| std::mem::swap(lent, tape));
        Self(tape)
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        TAPE.with_borrow_mut(|lent| std::mem::swap(lent, self.0));
    }
}

/// A number below `end`, or `None` when the tape has run out and the run should end.
fn choose(end: u64) -> Option<u64> {
    TAPE.with_borrow_mut(|tape| tape.draw_u64(end - 1))
}

/// Prova tries lower numbers first, so 0 should be the simplest choice.
fn below(end: u64) -> u64 {
    choose(end).unwrap_or(0)
}

fn one_in(chances: u64) -> bool {
    below(chances) == chances - 1
}

fn note(step: impl Into<String>) {
    STEPS.with_borrow_mut(|steps| steps.push(step.into()));
}

/// A disk that outlives the database that uses it, and sometimes cannot save.
#[derive(Clone)]
struct Disk {
    rows: Arc<Mutex<MemoryStore>>,
    failing: Arc<AtomicBool>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Disk {
    fn fail(&self, sometimes: bool) {
        self.failing.store(sometimes, Ordering::Relaxed);
    }
}

impl Store for Disk {
    fn read(&mut self, work: Work<'_>) -> Result<(), Error> {
        lock(&self.rows).read(work)
    }

    fn write(&mut self, work: Work<'_>) -> Result<(), Error> {
        let fails = self.failing.load(Ordering::Relaxed) && one_in(25);
        lock(&self.rows).write(&mut |rows| {
            work(rows)?;
            if fails {
                note("  the disk is full");
                return Err(Error::store("the disk is full"));
            }
            Ok(())
        })
    }
}

/// What a screen would show if it only listened to the hook.
type Screen = Arc<Mutex<BTreeMap<Id, Task>>>;

struct Device {
    key: Key,
    disk: Disk,
    db: Pari,
    screen: Screen,
    skew: u64,
}

impl Device {
    fn start(key: &Key, disk: Disk, skew: u64) -> Result<Self, Error> {
        let db = Pari::with_store(disk.clone(), key.clone())?;
        let screen = Screen::default();
        for item in db.collection::<Task>().query().to_vec()? {
            lock(&screen).insert(item.id(), item.into_inner());
        }
        let shown = screen.clone();
        db.on_change(move |db, change| {
            let now = db.collection::<Task>().get(change.id);
            let mut shown = lock(&shown);
            if let Ok(Some(item)) = now {
                shown.insert(change.id, item.into_inner());
            } else {
                shown.remove(&change.id);
            }
        });
        Ok(Self {
            key: key.clone(),
            disk,
            db,
            screen,
            skew,
        })
    }

    fn tasks(&self) -> Collection<Task> {
        self.db.collection()
    }

    fn states(&self) -> Result<BTreeMap<RowId, State>, Error> {
        self.db.read(|rows| {
            let mut ids = Vec::new();
            rows.marks(&mut |id, _| {
                ids.push(id);
                Ok(())
            })?;
            let mut states = BTreeMap::new();
            for id in ids.into_iter().filter(|id| *id != ABOUT) {
                let row = rows.get(&id)?.ok_or(Error::Damaged)?;
                states.insert(id, self.db.state(&id, &row.data)?);
            }
            Ok(states)
        })
    }

    fn edit_something(&self, ids: &mut Vec<Id>) -> Result<(), Error> {
        let tasks = self.tasks();
        let number = below(1000).cast_signed();
        if one_in(12) {
            note("  adds the inbox and a record in one step");
            let both = self.db.transaction(|tx| {
                let title = number.to_string();
                let new = Task {
                    title,
                    done: false,
                    priority: 0,
                };
                Ok([tx.get_or_add("inbox", &new)?.id(), tx.add(&new)?])
            });
            // It may have been deleted.
            if !matches!(both, Err(Error::NotFound(_))) {
                ids.extend(both?);
            }
            return Ok(());
        }
        if ids.is_empty() || one_in(4) {
            note(format!("  adds record {}", ids.len()));
            ids.push(tasks.add(&Task {
                title: number.to_string(),
                done: false,
                priority: 0,
            })?);
            return Ok(());
        }
        let at = below(ids.len() as u64);
        let id = ids[usize::try_from(at).unwrap_or(0)];
        let (what, done) = match below(16) {
            0..6 => ("prioritises", tasks.update(id, |t| t.priority = number)),
            6..10 => ("ticks", tasks.update(id, |t| t.done = !t.done)),
            10..12 => ("trashes", tasks.trash(id)),
            12..15 => ("restores", tasks.restore(id)),
            _ => ("deletes", tasks.delete_forever(id)),
        };
        note(format!("  {what} record {at}"));
        done
    }
}

/// A relay that can be set back to a backup.
pub(crate) trait TestRelay: Transport + Clone {
    type Backup;
    fn backup(&self) -> Result<Self::Backup, Error>;
    /// Nobody tells the relay about this. It only starts, as it does every day.
    fn restore(&self, backup: &Self::Backup) -> Result<(), Error>;
    fn start(&self) -> Result<(), Error>;
    fn data(&self) -> Result<BTreeMap<RowId, Vec<u8>>, Error>;
}

impl TestRelay for MemoryRelay {
    type Backup = Relay;

    fn backup(&self) -> Result<Relay, Error> {
        Ok(lock(&self.0).clone())
    }

    fn restore(&self, backup: &Relay) -> Result<(), Error> {
        lock(&self.0).clone_from(backup);
        self.start()
    }

    fn start(&self) -> Result<(), Error> {
        lock(&self.0).start()
    }

    fn data(&self) -> Result<BTreeMap<RowId, Vec<u8>>, Error> {
        let records = lock(&self.0).records.clone();
        Ok(records
            .into_iter()
            .map(|(row, (_, data))| (row, data))
            .collect())
    }
}

/// Loses requests and answers, and lets other things happen while it waits for the relay.
struct Network<'a, R> {
    relay: R,
    meanwhile: &'a mut dyn FnMut(),
}

impl<R> Network<'_, R> {
    fn may_fail() -> Result<(), Error> {
        if one_in(12) {
            note("  the connection is lost");
            return Err(Error::relay("the connection was lost"));
        }
        Ok(())
    }
}

impl<R: Transport> Transport for Network<'_, R> {
    fn pull(&mut self, known: &Checkpoint, since: u64) -> Result<Option<Page>, Error> {
        Self::may_fail()?;
        let mut page = self.relay.pull(known, since)?;
        // Short pages, so that a failure can come between two of them.
        if let Some(page) = page.as_mut().filter(|page| page.records.len() > 3) {
            page.records.truncate(3);
            page.more = true;
        }
        (self.meanwhile)();
        Self::may_fail()?;
        Ok(page)
    }

    fn push(&mut self, known: &Checkpoint, records: &[Upload]) -> Result<Option<Receipt>, Error> {
        Self::may_fail()?;
        let receipt = self.relay.push(known, records)?;
        (self.meanwhile)();
        Self::may_fail()?;
        Ok(receipt)
    }
}

/// Failures that the simulation causes on purpose, and edits of records that are gone.
fn expected(result: Result<(), Error>) -> Result<bool, Error> {
    match result {
        Ok(()) => Ok(true),
        Err(Error::Store(_) | Error::Relay(_) | Error::NotFound(_)) => Ok(false),
        Err(e) => Err(e),
    }
}

/// The best edit of every field, and every deleted record.
#[derive(Default)]
struct Truth {
    edits: BTreeMap<(RowId, String), Cell>,
    deleted: BTreeSet<RowId>,
}

impl Truth {
    fn learn(&mut self, states: BTreeMap<RowId, State>) {
        for (row, state) in states {
            if state.deleted {
                self.deleted.insert(row);
            }
            for (name, cell) in state.into_cells() {
                match self.edits.get(&(row, name.clone())) {
                    Some(best) if !cell.wins_over(best) => {}
                    _ => {
                        self.edits.insert((row, name), cell);
                    }
                }
            }
        }
    }
}

fn three_devices() -> Result<Vec<Device>, Error> {
    // Leaving out the encryption must not change anything else.
    let key = if one_in(3) {
        Key::none()
    } else {
        Key::from_bytes([1; 32])?
    };
    let mut devices = Vec::new();
    for skew in [0, below(50), below(100_000)] {
        let disk = Disk {
            rows: Arc::default(),
            failing: Arc::default(),
        };
        devices.push(Device::start(&key, disk, skew)?);
        devices[devices.len() - 1].disk.fail(true);
    }
    Ok(devices)
}

/// Restarts a device, or starts it from a copy of another one's file, device ID included.
fn restart(devices: &mut [Device], at: usize) -> Result<(), Error> {
    let from = if one_in(3) { (at + 1) % 3 } else { at };
    note(format!(
        "device {at} restarts with the file of device {from}"
    ));
    devices[at].disk.fail(false);
    if from != at {
        let rows = lock(&devices[from].disk.rows).clone();
        let gone = devices[at].states()?;
        *lock(&devices[at].disk.rows) = rows;
        // The replaced file may have held the only copy of an edit, so put those back.
        let db = &devices[at].db;
        for (row, state) in gone {
            db.write(|rows| restore(db, rows, &row, &state))?;
        }
    }
    let old = &devices[at];
    devices[at] = Device::start(&old.key, old.disk.clone(), old.skew)?;
    devices[at].disk.fail(true);
    Ok(())
}

fn run<R: TestRelay>(relay: &R, count: &mut [u64; 5]) -> Result<(), Error> {
    let mut devices = three_devices()?;
    let mut backup = relay.backup()?;
    let (mut truth, mut ids) = (Truth::default(), Vec::new());
    let mut delivered = Delivered::new();

    for step in 0..LENGTH {
        let Some(at) = choose(3) else { break };
        let at = usize::try_from(at).unwrap_or(0);
        TEST_CLOCK.set(Some(1000 + step * 3 + devices[at].skew));
        match below(20) {
            0..9 => {
                note(format!("device {at} is used:"));
                expected(devices[at].edit_something(&mut ids))?;
            }
            9..17 => {
                let (device, other) = (&devices[at], &devices[(at + 1) % 3]);
                note(format!("device {at} syncs. Meanwhile:"));
                let before = device.states()?;
                let mut failed = Ok(());
                let mut replaced = false;
                let mut meanwhile = || {
                    if one_in(12) {
                        note("  the relay is set back to its backup");
                        if let Err(e) = relay.restore(&backup) {
                            failed = Err(e);
                        }
                        delivered.clear();
                        replaced = true;
                    }
                    for _ in 0..below(4) {
                        let done = match below(4) {
                            0 => device.edit_something(&mut ids),
                            1 => {
                                note(format!("  device {} syncs", (at + 1) % 3));
                                sync(other, relay, &mut delivered)
                            }
                            2 => {
                                note("  it syncs a second time");
                                sync(device, relay, &mut delivered)
                            }
                            _ => continue,
                        };
                        count[0] += 1;
                        if let Err(e) = expected(done) {
                            failed = Err(e);
                        }
                    }
                };
                let result = device.db.sync_with(&mut Network {
                    relay: relay.clone(),
                    meanwhile: &mut meanwhile,
                });
                failed?;
                if expected(result.map(drop))? {
                    count[1] += 1;
                    if !replaced {
                        deliver(before, &mut delivered)?;
                    }
                } else {
                    count[2] += 1;
                }
            }
            17 => {
                restart(&mut devices, at)?;
                count[3] += 1;
            }
            18 if one_in(3) => {
                note("the relay is backed up");
                backup = relay.backup()?;
            }
            19 if one_in(4) => {
                note("the relay is set back to its backup");
                relay.restore(&backup)?;
                delivered.clear();
                count[4] += 1;
            }
            _ if one_in(2) => {
                note("the relay restarts");
                relay.start()?;
            }
            _ => {}
        }
        for device in &devices {
            truth.learn(device.states()?);
        }
        check_delivered(&devices[0], relay, &delivered)?;
    }

    for device in &devices {
        device.disk.fail(false);
    }
    for _ in 0..2 {
        for device in &devices {
            device.db.sync_with(&mut relay.clone())?;
        }
    }
    check_end(&devices, relay, &truth)
}

/// Everything that finished syncs promised to have brought to the relay.
type Delivered = BTreeMap<RowId, State>;

fn deliver(states: Delivered, delivered: &mut Delivered) -> Result<(), Error> {
    for (row, state) in states {
        let all = delivered.entry(row).or_insert_with(|| state.clone());
        all.merge(&state)?;
    }
    Ok(())
}

fn sync(device: &Device, relay: &impl TestRelay, delivered: &mut Delivered) -> Result<(), Error> {
    let before = device.states()?;
    device.db.sync_with(&mut relay.clone())?;
    deliver(before, delivered)
}

/// Merges `state` into a file, as if it had been edited there.
fn restore(
    db: &Pari,
    rows: &mut dyn crate::store::Rows,
    row: &RowId,
    state: &State,
) -> Result<(), Error> {
    let old = rows.get(row)?;
    let mut merged = state.clone();
    if let Some(old) = &old {
        merged.merge(&db.state(row, &old.data)?)?;
    }
    let mark = crate::sync::Mark::edited(old.as_ref());
    let data = db.seal(row, &merged)?;
    rows.put(row, &db.group(state), crate::store::Row { data, mark })
}

/// What a finished sync delivered must still be on the relay.
fn check_delivered(
    reader: &Device,
    relay: &impl TestRelay,
    delivered: &Delivered,
) -> Result<(), Error> {
    let data = relay.data()?;
    for (row, state) in delivered {
        let data = data.get(row).ok_or(Error::Damaged)?;
        let on_relay = reader.db.state(row, data)?;
        let mut both = on_relay.clone();
        both.merge(state)?;
        assert_eq!(both, on_relay, "a delivered edit left the relay");
    }
    Ok(())
}

fn check_end(devices: &[Device], relay: &impl TestRelay, truth: &Truth) -> Result<(), Error> {
    let first = devices[0].states()?;
    for device in devices {
        assert_eq!(device.states()?, first, "the devices differ");
        let report = device.db.sync_with(&mut relay.clone())?;
        assert_eq!((report.received, report.sent, report.damaged), (0, 0, 0));
        let shown = device.tasks().query().to_vec()?;
        let shown: BTreeMap<_, _> = shown
            .into_iter()
            .map(|t| (t.id(), t.into_inner()))
            .collect();
        assert_eq!(*lock(&device.screen), shown, "a hook missed a change");
    }
    assert_eq!(relay.data()?.len(), first.len());
    let mut kept = Truth::default();
    kept.learn(first);
    assert_eq!(kept.deleted, truth.deleted, "a deleted record is back");
    let mut best = truth.edits.clone();
    best.retain(|(row, _), _| !truth.deleted.contains(row));
    assert_eq!(kept.edits, best, "an edit was lost");
    Ok(())
}

/// Does many random runs, each with a relay from `new`.
pub(crate) fn simulate<R: TestRelay>(
    runs: usize,
    new: impl Fn() -> Result<R, Error> + Sync,
) -> Result<(), Error> {
    let mut count = [0; 5];
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS as u64)
            .map(|seed| {
                let new = &new;
                scope.spawn(move || {
                    let mut count = [0; 5];
                    let config = Config::default()
                        .seed(seed)
                        .cases(runs / THREADS)
                        .max_shrink_steps(2000);
                    let result = check_tape(config, |tape| {
                        STEPS.with_borrow_mut(Vec::clear);
                        TEST_RANDOM.set(Some(Rng64::seeded(1)));
                        let _lent = Lent::new(tape);
                        let result = new().and_then(|relay| run(&relay, &mut count));
                        result.map_err(|e| e.to_string())
                    });
                    result.map(|_| count).map_err(|failure| {
                        // The last run was the shortest that fails.
                        let steps = STEPS.with_borrow(|steps| steps.join("\n"));
                        eprintln!("{failure}\n{steps}\n");
                        Error::store("a run failed")
                    })
                })
            })
            .collect();
        threads.into_iter().try_for_each(|thread| {
            let part = thread.join().map_err(|_| Error::store("a run failed"))??;
            count
                .iter_mut()
                .zip(part)
                .for_each(|(all, part)| *all += part);
            Ok::<_, Error>(())
        })
    })?;
    let [meanwhile, finished, failed, restarts, restores] = count;
    println!(
        "{runs} runs: {finished} syncs, {failed} failed ones, {meanwhile} interruptions, \
         {restarts} restarts, {restores} relays restored from a backup"
    );
    assert!(
        count.iter().all(|count| *count > runs as u64 / 2),
        "{count:?}"
    );
    Ok(())
}

#[test]
fn devices_agree_and_lose_nothing_whatever_goes_wrong() -> Result<(), Error> {
    simulate(RUNS, MemoryRelay::new)
}

/// Receives, but sends nothing.
struct OnlyDown(MemoryRelay);

impl Transport for OnlyDown {
    fn pull(&mut self, known: &Checkpoint, since: u64) -> Result<Option<Page>, Error> {
        self.0.pull(known, since)
    }

    fn push(&mut self, _: &Checkpoint, _: &[Upload]) -> Result<Option<Receipt>, Error> {
        Err(Error::relay("the connection was lost"))
    }
}

/// Does something between the relay's work and its answer.
struct Slow<F>(MemoryRelay, Option<F>);

impl<F: FnOnce() -> Result<(), Error>> Transport for Slow<F> {
    fn pull(&mut self, known: &Checkpoint, since: u64) -> Result<Option<Page>, Error> {
        self.0.pull(known, since)
    }

    fn push(&mut self, known: &Checkpoint, records: &[Upload]) -> Result<Option<Receipt>, Error> {
        let receipt = self.0.push(known, records)?;
        self.1.take().map_or(Ok(()), |meanwhile| meanwhile())?;
        Ok(receipt)
    }
}

/// The relay stored a record and was then set back. By the time that its answer arrives, the
/// device already knows of higher versions of the restored relay.
#[test]
fn a_late_answer_from_before_a_restore_does_not_count() -> Result<(), Error> {
    let relay = MemoryRelay::new()?;
    let key = Key::from_bytes([1; 32])?;
    let (db, other) = (Pari::in_memory(key.clone())?, Pari::in_memory(key)?);
    let task = |title: &str| Task {
        title: title.into(),
        done: false,
        priority: 0,
    };
    db.collection().add(&task("a"))?;
    db.sync_with(&mut relay.clone())?;
    let backup = relay.backup()?;
    db.collection().add(&task("b"))?;
    let meanwhile = || {
        relay.restore(&backup)?;
        for title in ["c", "d", "e"] {
            other.collection().add(&task(title))?;
        }
        other.sync_with(&mut relay.clone())?;
        // Receives those, but its own record does not get through.
        let result = db.sync_with(&mut OnlyDown(relay.clone()));
        assert!(matches!(result, Err(Error::Relay(_))), "{result:?}");
        Ok(())
    };
    db.sync_with(&mut Slow(relay.clone(), Some(meanwhile)))?;
    assert_eq!(relay.data()?.len(), 5);
    Ok(())
}

#[test]
fn a_record_from_a_newer_app_is_left_alone_and_holds_up_no_edit() -> Result<(), Error> {
    let relay = &mut MemoryRelay::new()?;
    let key = Key::from_bytes([1; 32])?;
    let device = || {
        Device::start(
            &key,
            Disk {
                rows: Arc::default(),
                failing: Arc::default(),
            },
            0,
        )
    };
    let (new, old) = (device()?, device()?);
    let title = |title: &str| Task {
        title: title.into(),
        done: false,
        priority: 0,
    };
    let id = new.tasks().add(&title("shared"))?;
    new.db.sync_with(relay)?;
    old.db.sync_with(relay)?;

    let known = Checkpoint::default();
    let page = relay.pull(&known, 0)?.ok_or(Error::Busy)?;
    let row = page.records[0].row;
    let secrets = crate::key::Secrets::new(&key);
    let data = secrets.seal(&row, &[99, 1, 2, 3])?;
    let upload = Upload {
        row,
        replaces: page.records[0].version,
        data: data.clone(),
    };
    relay.push(&known, &[upload])?;

    old.tasks().update(id, |t| t.done = true)?;
    old.tasks().add(&title("mine"))?;
    for _ in 0..2 {
        let result = old.db.sync_with(relay);
        assert!(matches!(result, Err(Error::UnknownFormat)), "{result:?}");
    }
    let records = &lock(&relay.0).records;
    assert_eq!((records.len(), &records[&row].1), (2, &data));
    Ok(())
}

/// The damaged row must not stay among the records of its old collection.
#[test]
fn a_damaged_record_that_was_moved_elsewhere_is_repaired() -> Result<(), Error> {
    let relay = &mut MemoryRelay::new()?;
    let key = Key::from_bytes([1; 32])?;
    let disk = Disk {
        rows: Arc::default(),
        failing: Arc::default(),
    };
    let device = Device::start(&key, disk, 0)?;
    let id = device.tasks().add(&Task {
        title: "a".into(),
        done: false,
        priority: 0,
    })?;
    device.db.sync_with(relay)?;

    let secrets = crate::key::Secrets::new(&key);
    let row = secrets.hide("record", id.as_bytes());
    let data = secrets.seal(&row, &State::new(id, "zoo").to_bytes()?)?;
    let replaces = 1;
    let moved = Upload {
        row,
        replaces,
        data,
    };
    relay.push(&Checkpoint::default(), &[moved])?;
    let group = secrets.hide("collection", b"tasks");
    lock(&device.disk.rows).write(&mut |rows| {
        let mut damaged = rows.get(&row)?.ok_or(Error::Damaged)?;
        damaged.data = vec![1, 2, 3];
        rows.put(&row, &group, damaged)
    })?;
    let count = || device.tasks().query().count();
    assert!(matches!(count(), Err(Error::Damaged)));
    device.db.sync_with(relay)?;
    assert_eq!(count()?, 0);
    Ok(())
}

crate::record! {
    struct Photo in unencrypted "photos" { title: String }
}

/// Without a key anyone can make a valid checksum, for any record and any row.
#[test]
fn an_unencrypted_record_counts_only_in_its_own_row() -> Result<(), Error> {
    let relay = &mut MemoryRelay::new()?;
    let key = Key::from_bytes([1; 32])?;
    let (from, to) = (Pari::in_memory(key.clone())?, Pari::in_memory(key)?);
    let title = "a".to_owned();
    from.collection().add(&Photo {
        title: title.clone(),
    })?;
    from.collection().add(&Task {
        title,
        done: false,
        priority: 0,
    })?;
    from.sync_with(relay)?;
    assert_eq!(to.collection::<Photo>().query().count()?, 0);

    let none = crate::key::Secrets::new(&Key::none());
    let known = Checkpoint::default();
    let mut page = relay.pull(&known, 0)?.ok_or(Error::Busy)?;
    page.records
        .sort_by_key(|record| none.open(&record.row, &record.data).is_err());
    let photo = none.open(&page.records[0].row, &page.records[0].data)?;
    for (at, row) in [page.records[1].row, [9; 16]].into_iter().enumerate() {
        let replaces = if at == 0 { page.records[1].version } else { 0 };
        let data = none.seal(&row, &photo)?;
        relay.push(
            &known,
            &[Upload {
                row,
                replaces,
                data,
            }],
        )?;
    }
    // Nor can one in an unknown format stop everyone's sync.
    for row in [page.records[0].row, [8; 16]] {
        let replaces = if row == [8; 16] {
            0
        } else {
            page.records[0].version
        };
        let data = none.seal(&row, &[&[99], &photo[1..]].concat())?;
        relay.push(
            &known,
            &[Upload {
                row,
                replaces,
                data,
            }],
        )?;
    }
    from.collection().add(&Task {
        title: "b".into(),
        done: false,
        priority: 0,
    })?;
    let report = to.sync_with(relay)?;
    assert_eq!((report.received, report.damaged), (0, 4));
    from.sync_with(relay)?;
    let report = to.sync_with(relay)?;
    assert_eq!((report.received, report.damaged), (3, 0));
    assert_eq!(to.collection::<Photo>().query().count()?, 1);
    assert_eq!(to.collection::<Task>().query().count()?, 2);
    Ok(())
}

/// Anyone can send one to a program without a key.
#[test]
fn an_unknown_record_does_not_stop_a_program_without_a_key() -> Result<(), Error> {
    let relay = &mut MemoryRelay::new()?;
    let (from, to) = (Pari::in_memory(Key::none())?, Pari::in_memory(Key::none())?);
    let row = [8; 16];
    let data = crate::key::Secrets::new(&Key::none()).seal(&row, &[99, 1])?;
    let replaces = 0;
    relay.push(
        &Checkpoint::default(),
        &[Upload {
            row,
            replaces,
            data,
        }],
    )?;
    from.collection().add(&Photo { title: "a".into() })?;
    from.sync_with(relay)?;
    let report = to.sync_with(relay)?;
    assert_eq!((report.received, report.damaged), (1, 1));
    Ok(())
}
