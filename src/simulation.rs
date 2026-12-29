//! Random devices, clocks and failures. Whatever happens, no edit may be lost and all devices must
//! end up with the same records.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use crate::db::{ABOUT, Collection, Syncato};
use crate::error::Error;
use crate::id::{Id, TEST_CLOCK};
use crate::key::Key;
use crate::record::{Cell, State};
use crate::store::{MemoryStore, RowId, Store, Work};
use crate::sync::{Answer, MemoryRelay, Page, Relay, RelayId, Transport, Upload};

const RUNS: u64 = 400;
const STEPS: u64 = 70;
const THREADS: usize = 8;

crate::record! {
    #[derive(Clone, Debug, PartialEq)]
    struct Task in "tasks" { title: String, done: bool, priority: i64 }
}

struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }

    fn one_in(&mut self, chances: u64) -> bool {
        self.below(chances) == 0
    }

    fn fork(&mut self) -> Self {
        Self(self.below(u64::MAX) | 1)
    }
}

/// A disk that outlives the database that uses it, and sometimes cannot save.
#[derive(Clone)]
struct Disk {
    rows: Arc<Mutex<MemoryStore>>,
    failing: Arc<Mutex<Option<Random>>>,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Store for Disk {
    fn read(&mut self, work: Work<'_>) -> Result<(), Error> {
        lock(&self.rows).read(work)
    }

    fn write(&mut self, work: Work<'_>) -> Result<(), Error> {
        let fails = lock(&self.failing).as_mut().is_some_and(|r| r.one_in(25));
        lock(&self.rows).write(&mut |rows| {
            work(rows)?;
            if fails {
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
    db: Syncato,
    screen: Screen,
    skew: u64,
}

impl Device {
    fn start(key: &Key, disk: Disk, skew: u64) -> Result<Self, Error> {
        let db = Syncato::with_store(disk.clone(), key.clone())?;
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

    fn edit_something(&self, ids: &mut Vec<Id>, random: &mut Random) -> Result<(), Error> {
        let tasks = self.tasks();
        let number = random.below(1000).cast_signed();
        if ids.is_empty() || random.one_in(4) {
            ids.push(tasks.add(&Task {
                title: number.to_string(),
                done: false,
                priority: 0,
            })?);
            return Ok(());
        }
        let at = random.below(ids.len() as u64);
        let id = ids[usize::try_from(at).unwrap_or(0)];
        match random.below(16) {
            0..6 => tasks.update(id, |t| t.priority = number),
            6..10 => tasks.update(id, |t| t.done = !t.done),
            10..12 => tasks.trash(id),
            12..15 => tasks.restore(id),
            _ => tasks.delete_forever(id),
        }
    }
}

/// Loses requests and answers, and lets other things happen while it waits for the relay.
struct Network<'a> {
    relay: MemoryRelay,
    random: Random,
    meanwhile: &'a mut dyn FnMut(),
}

impl Network<'_> {
    fn may_fail(&mut self) -> Result<(), Error> {
        if self.random.one_in(12) {
            return Err(Error::relay("the connection was lost"));
        }
        Ok(())
    }
}

impl Transport for Network<'_> {
    fn pull(&mut self, since: u64) -> Result<Page, Error> {
        self.may_fail()?;
        let mut page = self.relay.pull(since)?;
        // Short pages, so that a failure can come between two of them.
        if page.records.len() > 3 {
            page.records.truncate(3);
            page.more = true;
        }
        (self.meanwhile)();
        self.may_fail()?;
        Ok(page)
    }

    fn push(&mut self, relay: &RelayId, records: &[Upload]) -> Result<Vec<Answer>, Error> {
        self.may_fail()?;
        let versions = self.relay.push(relay, records)?;
        (self.meanwhile)();
        self.may_fail()?;
        Ok(versions)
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

fn three_devices(random: &mut Random) -> Result<Vec<Device>, Error> {
    // Leaving out the encryption must not change anything else.
    let key = if random.one_in(3) {
        Key::none()
    } else {
        Key::from_bytes([1; 32])?
    };
    let mut devices = Vec::new();
    for skew in [0, random.below(50), random.below(100_000)] {
        let disk = Disk {
            rows: Arc::default(),
            failing: Arc::default(),
        };
        devices.push(Device::start(&key, disk, skew)?);
        *lock(&devices[devices.len() - 1].disk.failing) = Some(random.fork());
    }
    Ok(devices)
}

fn run(seed: u64, count: &mut [u64; 5]) -> Result<(), Error> {
    let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut devices = three_devices(&mut random)?;
    let relay = MemoryRelay::new()?;
    let mut backup = lock(&relay.0).clone();
    let (mut truth, mut ids) = (Truth::default(), Vec::new());
    let mut delivered = Delivered::new();

    for step in 0..STEPS {
        let at = usize::try_from(random.below(3)).unwrap_or(0);
        TEST_CLOCK.set(Some(1000 + step * 3 + devices[at].skew));
        match random.below(20) {
            0..9 => {
                expected(devices[at].edit_something(&mut ids, &mut random))?;
            }
            9..17 => {
                let (device, other) = (&devices[at], &devices[(at + 1) % 3]);
                let before = device.states()?;
                let mut chance = random.fork();
                let mut failed = Ok(());
                let mut replaced = false;
                let mut meanwhile = || {
                    if chance.one_in(12) {
                        replace(&relay, &backup, &mut delivered);
                        replaced = true;
                    }
                    for _ in 0..chance.below(4) {
                        let done = match chance.below(4) {
                            0 => device.edit_something(&mut ids, &mut chance),
                            1 => sync(other, &relay, &mut delivered),
                            2 => sync(device, &relay, &mut delivered),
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
                    random: random.fork(),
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
                // Restart, or start from a copy of another device's file, device ID included.
                let from = if random.one_in(3) { (at + 1) % 3 } else { at };
                let failing = lock(&devices[at].disk.failing).take();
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
                *lock(&devices[at].disk.failing) = failing;
                count[3] += 1;
            }
            18 if random.one_in(3) => backup = lock(&relay.0).clone(),
            19 if random.one_in(4) => {
                replace(&relay, &backup, &mut delivered);
                count[4] += 1;
            }
            _ => {}
        }
        for device in &devices {
            truth.learn(device.states()?);
        }
        check_delivered(&devices[0], &relay, &delivered)?;
    }

    for device in &devices {
        *lock(&device.disk.failing) = None;
    }
    for _ in 0..2 {
        for device in &devices {
            device.db.sync_with(&mut relay.clone())?;
        }
    }
    check_end(seed, &devices, &relay, &truth)
}

/// Everything that finished syncs promised to have brought to the relay.
type Delivered = BTreeMap<RowId, State>;

/// Restores the relay from a backup. What came after it is no longer there.
fn replace(relay: &MemoryRelay, backup: &Relay, delivered: &mut Delivered) {
    let mut old = backup.clone();
    old.id = crate::key::random().unwrap_or_default();
    *lock(&relay.0) = old;
    delivered.clear();
}

fn deliver(states: Delivered, delivered: &mut Delivered) -> Result<(), Error> {
    for (row, state) in states {
        let all = delivered.entry(row).or_insert_with(|| state.clone());
        all.merge(&state)?;
    }
    Ok(())
}

fn sync(device: &Device, relay: &MemoryRelay, delivered: &mut Delivered) -> Result<(), Error> {
    let before = device.states()?;
    device.db.sync_with(&mut relay.clone())?;
    deliver(before, delivered)
}

/// Merges `state` into a file, as if it had been edited there.
fn restore(
    db: &Syncato,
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
    relay: &MemoryRelay,
    delivered: &Delivered,
) -> Result<(), Error> {
    for (row, state) in delivered {
        let found = lock(&relay.0).records.get(row).cloned();
        let (_, data) = found.ok_or(Error::Damaged)?;
        let on_relay = reader.db.state(row, &data)?;
        let mut both = on_relay.clone();
        both.merge(state)?;
        assert_eq!(both, on_relay, "a delivered edit left the relay");
    }
    Ok(())
}

fn check_end(
    seed: u64,
    devices: &[Device],
    relay: &MemoryRelay,
    truth: &Truth,
) -> Result<(), Error> {
    let first = devices[0].states()?;
    for device in devices {
        assert_eq!(device.states()?, first, "the devices differ in run {seed}");
        let report = device.db.sync_with(&mut relay.clone())?;
        assert_eq!((report.received, report.sent, report.damaged), (0, 0, 0));
        let shown = device.tasks().query().to_vec()?;
        let shown: BTreeMap<_, _> = shown
            .into_iter()
            .map(|t| (t.id(), t.into_inner()))
            .collect();
        assert_eq!(
            *lock(&device.screen),
            shown,
            "a hook missed a change in run {seed}"
        );
    }
    assert_eq!(lock(&relay.0).records.len(), first.len());
    let mut kept = Truth::default();
    kept.learn(first);
    assert_eq!(
        kept.deleted, truth.deleted,
        "a deleted record is back in run {seed}"
    );
    let mut best = truth.edits.clone();
    best.retain(|(row, _), _| !truth.deleted.contains(row));
    assert_eq!(kept.edits, best, "an edit was lost in run {seed}");
    Ok(())
}

#[test]
fn devices_agree_and_lose_nothing_whatever_goes_wrong() -> Result<(), Error> {
    let mut count = [0; 5];
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|first| {
                scope.spawn(move || {
                    let mut count = [0; 5];
                    let mut seeds = (1..=RUNS).skip(first).step_by(THREADS);
                    seeds
                        .try_for_each(|seed| run(seed, &mut count))
                        .map(|()| count)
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
        "{RUNS} runs: {finished} syncs, {failed} failed ones, {meanwhile} interruptions, \
         {restarts} restarts, {restores} relays restored from a backup"
    );
    assert!(count.iter().all(|count| *count > RUNS / 2), "{count:?}");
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

    let page = relay.pull(0)?;
    let row = page.records[0].row;
    let secrets = crate::key::Secrets::new(&key);
    let data = secrets.seal(&row, &[99, 1, 2, 3])?;
    let upload = Upload {
        row,
        replaces: page.records[0].version,
        data: data.clone(),
    };
    relay.push(&page.relay, &[upload])?;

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

crate::record! {
    struct Photo in unencrypted "photos" { title: String }
}

/// Without a key anyone can make a valid checksum, for any record and any row.
#[test]
fn an_unencrypted_record_counts_only_in_its_own_row() -> Result<(), Error> {
    let relay = &mut MemoryRelay::new()?;
    let key = Key::from_bytes([1; 32])?;
    let (from, to) = (Syncato::in_memory(key.clone())?, Syncato::in_memory(key)?);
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
    let mut page = relay.pull(0)?;
    page.records
        .sort_by_key(|record| none.open(&record.row, &record.data).is_err());
    let photo = none.open(&page.records[0].row, &page.records[0].data)?;
    for (at, row) in [page.records[1].row, [9; 16]].into_iter().enumerate() {
        let replaces = if at == 0 { page.records[1].version } else { 0 };
        let data = none.seal(&row, &photo)?;
        relay.push(
            &page.relay,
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
            &page.relay,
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
