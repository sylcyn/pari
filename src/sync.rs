use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use crate::db::{ABOUT, Change, ChangeKind, Pari, Place};
use crate::error::Error;
use crate::key::random;
use crate::record::State;
use crate::store::{Row, RowId, Rows};

/// How far a relay has counted. Devices keep the highest one they know of and show it with every
/// request, so that a relay which was restored from a backup is noticed. See [`Transport`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Checkpoint {
    /// Random bytes that the relay chose when it started, before it gave out `version`.
    pub run: [u8; 16],
    /// The newest version that the relay has given out, or 0 for none.
    pub version: u64,
}

/// Names what this device has compared with one relay. Another one means that everything has to be
/// compared again.
pub type Line = [u8; 16];

/// How many records go up at once, and how many bytes unless a single record is larger.
pub const BATCH_RECORDS: usize = 100;
pub const BATCH_BYTES: usize = 1024 * 1024;
/// Every round delivers something, so this many only fail to finish if something is wrong.
const MAX_ROUNDS: usize = 100;
/// After this many rounds, fetch everything again in case this device has lost its place.
const START_OVER: usize = 5;
/// Stops a relay that never comes to an end. What arrived is kept, so the next sync goes on there.
/// A full space of the relay in this crate has fewer than half as many.
pub const MAX_PAGES: usize = 20_000;

/// One record as a relay keeps it. Unless the app leaves out the encryption, the relay cannot read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Download {
    /// Which record it is.
    pub row: RowId,
    /// Given by the relay. Every accepted upload gets a higher number than all before it.
    pub version: u64,
    /// The record as it is saved, normally encrypted.
    pub data: Vec<u8>,
}

/// A record on its way to the relay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Upload {
    /// Which record it is.
    pub row: RowId,
    /// The version that this one contains and replaces, or 0 for none.
    pub replaces: u64,
    /// The record as it is saved, normally encrypted.
    pub data: Vec<u8>,
}

/// Records that are newer than a device has seen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// How far the relay has counted. At least the last version in `records`.
    pub newest: Checkpoint,
    /// The records, lowest version first.
    pub records: Vec<Download>,
    /// Whether there are more after these.
    pub more: bool,
}

/// What a relay did with all records of one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    /// How far the relay has counted. At least the last version in `answers`.
    pub newest: Checkpoint,
    /// One for each record, in the same order.
    pub answers: Vec<Answer>,
}

/// What a relay did with an [`Upload`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Answer {
    /// The relay has it, with this version.
    Stored(u64),
    /// The relay has another version than the one it replaces.
    Outdated,
    /// The relay does not take it, for example because it is too large. The next sync offers it
    /// again.
    Refused,
}

/// Reaches a relay, which keeps the newest copy of each record.
///
/// Implement it to sync over a connection of your own. The relay's part is small, and
/// [`MemoryRelay`] shows all of it. For no edit to be lost, a relay must:
///
/// - give every stored record a version above all earlier ones, starting at 1
/// - replace a record only if `replaces` is the version it has, in one step
/// - never let a version appear after a pull has shown a higher one. If two uploads could be saved
///   at once, give out versions and save the records under one lock.
/// - keep a stored record through a crash
/// - choose a new random `run` each time it starts, and whenever its data may have been set back while
///   it was running. It must remember with which version each run began, but needs to keep only those
///   in which it gave out a version.
/// - answer `None` if it has not given out `known`: its newest version is lower, or that version
///   belongs to another run. It has then lost something, such as when its data was restored from a
///   backup, or it is another relay. The device compares everything again. Version 0 is always
///   fine.
/// - keep all of this apart for each set of records, if it has several. No two sets may share a
///   `run`, or a device that moves from one to the other would not notice.
pub trait Transport {
    /// Fetches records with a version above `since`. A page may stop early if it says that there
    /// are more.
    fn pull(&mut self, known: &Checkpoint, since: u64) -> Result<Option<Page>, Error>;

    /// Offers records to the relay.
    ///
    /// There are at most 100, of 1 MiB together. A larger record comes alone. One can grow past
    /// 1 MiB when devices add to different fields of it.
    fn push(&mut self, known: &Checkpoint, records: &[Upload]) -> Result<Option<Receipt>, Error>;
}

/// What a sync did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SyncReport {
    /// Records that changed on this device.
    pub received: usize,
    /// Records that the relay stored for this device.
    pub sent: usize,
    /// Records on their way in or out that could not be read. They were left out. A copy on the
    /// relay is replaced if this device has a good one. It is the other way round once the app has come
    /// across the damage, for example in a [query](crate::Query), and syncs.
    pub damaged: usize,
    /// Records that the relay did not take. They are only on this device.
    pub refused: usize,
}

/// A [`SyncReport`] in the making. A record can turn up damaged in every round.
#[derive(Default)]
struct Progress {
    received: usize,
    sent: usize,
    damaged: BTreeSet<RowId>,
    refused: BTreeSet<RowId>,
    pages: usize,
    /// Treats records in an unknown format as damaged, instead of stopping there.
    skip_unknown: bool,
}

/// Where syncing stands with one row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Mark {
    line: Line,
    /// The relay's version that this row contains.
    version: u64,
    /// Whether the row also contains something that the relay lacks.
    changed: bool,
}

impl Mark {
    /// Reads one that is damaged as if the row had never been synced, which is always safe.
    fn read(bytes: &[u8]) -> Self {
        let read = || {
            let (line, rest) = bytes.split_first_chunk()?;
            let (version, rest) = rest.split_first_chunk()?;
            Some(Self {
                line: *line,
                version: u64::from_be_bytes(*version),
                changed: rest != [0],
            })
        };
        read().unwrap_or(Self {
            changed: true,
            ..Self::default()
        })
    }

    /// The mark of a row that was edited here.
    pub fn edited(old: Option<&Row>) -> Vec<u8> {
        let old = old.map_or(Self::default(), |row| Self::read(&row.mark));
        Self {
            changed: true,
            ..old
        }
        .write()
    }

    fn write(self) -> Vec<u8> {
        let version = self.version.to_be_bytes();
        [&self.line[..], &version, &[u8::from(self.changed)]].concat()
    }

    /// Whether the relay that `line` is about lacks something in this row.
    fn waits(&self, line: &Line) -> bool {
        self.changed || self.line != *line
    }

    /// The version that this row contains, or 0.
    fn version_on(&self, line: &Line) -> u64 {
        if self.line == *line { self.version } else { 0 }
    }
}

impl Pari {
    /// Exchanges changes with the relay that `transport` reaches, so that this device and the relay
    /// have the same records.
    ///
    /// When this returns `Ok`, the relay has every change that was made here before the call, except
    /// to records that the report counts as damaged or refused. If it fails, nothing is lost: call
    /// it again later. You can keep using the database meanwhile.
    ///
    /// If a newer version of your app has synced a record that this one cannot read, everything
    /// else is still sent, and the result is [`Error::UnknownFormat`].
    ///
    /// With the feature `relay`, `connect` and `sync` are simpler. This is for a [`Transport`] of your
    /// own. Devices must then share a key: open their databases with the same [`Key`](crate::Key),
    /// or let them join each other. Records of a kind that is
    /// [unencrypted](crate::record!) arrive once the app has used its [collection](Self::collection), so
    /// do that before the first sync. Until then they count as damaged.
    pub fn sync_with(
        &self,
        transport: &mut (impl Transport + ?Sized),
    ) -> Result<SyncReport, Error> {
        self.exchange(transport, false)
    }

    /// How many records here have changes that the relay may not have yet, for example to show "3 changes
    /// waiting". After a complete sync it is 0, unless some are damaged or the relay refused them.
    ///
    /// After this device connects, joins or replaces the key, every record counts until the next sync has
    /// compared them.
    pub fn unsynced(&self) -> Result<usize, Error> {
        self.read(|rows| {
            let (line, mut count) = (self.about(rows)?.line, 0);
            rows.marks(&mut |id, mark| {
                count += usize::from(id != ABOUT && Mark::read(mark).waits(&line));
                Ok(())
            })?;
            Ok(count)
        })
    }

    /// See [`Self::sync_with`] and [`Progress::skip_unknown`].
    pub(crate) fn exchange(
        &self,
        transport: &mut (impl Transport + ?Sized),
        skip_unknown: bool,
    ) -> Result<SyncReport, Error> {
        let mut report = Progress {
            skip_unknown,
            ..Progress::default()
        };
        self.choose_wanted()?;
        self.repair()?;
        for round in 0..MAX_ROUNDS {
            if round == START_OVER {
                self.start_over()?;
            }
            let (place, all_read) = self.pull(transport, &mut report)?;
            let all_sent = self.push(transport, &place, &mut report)?;
            if !all_read {
                return Err(Error::UnknownFormat);
            }
            if all_sent {
                return Ok(SyncReport {
                    received: report.received,
                    sent: report.sent,
                    damaged: report.damaged.len(),
                    refused: report.refused.len(),
                });
            }
        }
        Err(Error::relay(
            "the relay keeps saying that records are outdated",
        ))
    }

    /// Makes the next sync compare every record again.
    pub(crate) fn start_over(&self) -> Result<(), Error> {
        self.write(|rows| {
            let mut about = self.about(rows)?;
            about.start_over()?;
            self.set_about(rows, &about)
        })
    }

    /// Returns the place reached, and false if it has a record in a format that is not known here.
    fn pull(
        &self,
        transport: &mut (impl Transport + ?Sized),
        report: &mut Progress,
    ) -> Result<(Place, bool), Error> {
        while report.pages < MAX_PAGES {
            report.pages += 1;
            let place = self.place()?;
            let Some(page) = transport.pull(&place.known, place.since)? else {
                if place.known.version == 0 {
                    return Err(Error::relay("the relay does not accept a new device"));
                }
                self.write(|rows| {
                    let mut about = self.about(rows)?;
                    if about.place() == place {
                        about.start_over()?;
                        self.set_about(rows, &about)?;
                    }
                    Ok(())
                })?;
                continue;
            };
            let versions = page.records.iter().map(|record| record.version);
            let in_order = std::iter::once(place.since)
                .chain(versions)
                .is_sorted_by(|a, b| a < b)
                && page
                    .records
                    .last()
                    .is_none_or(|last| last.version <= page.newest.version);
            if !in_order || (page.more && page.records.is_empty()) {
                return Err(Error::relay("the relay sent records in the wrong order"));
            }
            let Some((place, all_read)) = self.receive(&page, place, report)? else {
                continue;
            };
            if !all_read || !page.more {
                return Ok((place, all_read));
            }
        }
        Err(Error::relay("the relay has too many records for one sync"))
    }

    /// Saves a page together with the place reached, so that neither is ever without the other.
    /// Returns that place. Stops before a record in an unknown format and then returns false. Returns
    /// `None` if the place is no longer where the page was fetched from.
    fn receive(
        &self,
        page: &Page,
        place: Place,
        report: &mut Progress,
    ) -> Result<Option<(Place, bool)>, Error> {
        let (mut changes, mut all_read) = (Vec::new(), true);
        let reached = self.write(|rows| {
            let mut about = self.about(rows)?;
            if about.place() != place {
                // Another sync was faster, maybe with another relay, so this page may be old.
                return Ok(None);
            }
            for record in &page.records {
                match self.receive_one(rows, place.line, record, report.skip_unknown) {
                    Ok(change) => changes.extend(change),
                    Err(Error::Damaged) => drop(report.damaged.insert(record.row)),
                    Err(Error::UnknownFormat) => {
                        all_read = false;
                        break;
                    }
                    Err(e) => return Err(e),
                }
                about.since = record.version;
            }
            about.known = page.newest;
            if about.place() != place {
                self.set_about(rows, &about)?;
            }
            Ok(Some(about.place()))
        })?;
        report.received += changes.len();
        for change in &changes {
            self.report(change);
        }
        Ok(reached.map(|place| (place, all_read)))
    }

    fn receive_one(
        &self,
        rows: &mut dyn Rows,
        line: Line,
        record: &Download,
        skip_unknown: bool,
    ) -> Result<Option<Change>, Error> {
        let id = &record.row;
        if *id == ABOUT {
            return Err(Error::Damaged);
        }
        let old = rows.get(id)?;
        let mark = old
            .as_ref()
            .map_or(Mark::default(), |row| Mark::read(&row.mark));
        if mark.version_on(&line) >= record.version {
            return Ok(None);
        }
        let mark = |changed| {
            let version = record.version;
            Mark {
                line,
                version,
                changed,
            }
            .write()
        };
        // The usual case after this device sent the record itself.
        if let Some(row) = old.as_ref().filter(|row| row.data == record.data) {
            let state = self.state(id, &row.data)?;
            let row = Row {
                mark: mark(false),
                data: row.data.clone(),
            };
            rows.put(id, &self.group(&state), row)?;
            return Ok(None);
        }

        // A damaged row here is replaced by the relay's copy.
        let ours = match old
            .as_ref()
            .map(|row| self.state(id, &row.data))
            .transpose()
        {
            Err(Error::Damaged) => None,
            ours => ours?,
        };
        let theirs = match self.state(id, &record.data) {
            Err(Error::UnknownFormat) if skip_unknown => Err(Error::Damaged),
            theirs => theirs,
        };
        let theirs = match theirs {
            // And a damaged one there by ours.
            Err(Error::Damaged) => {
                if let (Some(row), Some(ours)) = (old, ours) {
                    let row = Row {
                        mark: mark(true),
                        ..row
                    };
                    rows.put(id, &self.group(&ours), row)?;
                }
                return Err(Error::Damaged);
            }
            theirs => theirs?,
        };
        let mut merged = theirs.clone();
        if let Some(ours) = &ours {
            merged.merge(ours)?;
        }
        let same_as =
            |other: &State| -> Result<bool, Error> { Ok(merged.to_bytes()? == other.to_bytes()?) };
        let row = if same_as(&theirs)? {
            Row {
                mark: mark(false),
                data: record.data.clone(),
            }
        } else {
            let data = self.seal(id, &merged)?;
            Row {
                mark: mark(true),
                data,
            }
        };
        let stays = |ours: &State| ours.collection == merged.collection;
        if old.is_some() && !ours.as_ref().is_some_and(stays) {
            // `put` does not move a row to another group, and nobody knows that of a damaged one.
            rows.remove(id)?;
        }
        rows.put(id, &self.group(&merged), row)?;
        if ours.as_ref().map(same_as).transpose()? == Some(true) {
            return Ok(None);
        }
        Ok(kind(ours.as_ref(), &merged).map(|kind| Change {
            id: merged.id,
            collection: merged.collection,
            kind,
            from_sync: true,
        }))
    }

    /// Offers everything that the relay lacks. Returns false if that was not certain, because another
    /// device or another sync was faster.
    fn push(
        &self,
        transport: &mut (impl Transport + ?Sized),
        reached: &Place,
        report: &mut Progress,
    ) -> Result<bool, Error> {
        let line = &reached.line;
        let mut waiting = Vec::new();
        let same = self.read(|rows| {
            rows.marks(&mut |id, mark| {
                if id != ABOUT && Mark::read(mark).waits(line) {
                    waiting.push(id);
                }
                Ok(())
            })?;
            let now = self.about(rows)?.place();
            Ok((now.line, now.known) == (reached.line, reached.known))
        })?;
        // Another sync, maybe with another relay, may have marked rows as sent there.
        if !same {
            return Ok(false);
        }
        let mut all_sent = true;
        while !waiting.is_empty() {
            let uploads = self.read(|rows| self.batch(rows, line, &mut waiting, report))?;
            if uploads.is_empty() {
                continue;
            }
            let place = self.place()?;
            if place.line != *line {
                return Ok(false);
            }
            let Some(receipt) = transport.push(&place.known, &uploads)? else {
                // The next round notices it too, and starts over.
                return Ok(false);
            };
            let Receipt { newest, answers } = receipt;
            let too_high = |answer| matches!(answer, &Answer::Stored(v) if v > newest.version);
            if answers.len() != uploads.len() || answers.iter().any(too_high) {
                return Err(Error::relay("the relay gave answers that do not fit"));
            }
            for (upload, answer) in uploads.iter().zip(&answers) {
                match answer {
                    Answer::Stored(_) => report.sent += 1,
                    Answer::Outdated => all_sent = false,
                    Answer::Refused => drop(report.refused.insert(upload.row)),
                }
            }
            self.write(|rows| {
                let mut about = self.about(rows)?;
                if about.line != place.line || about.known != place.known {
                    // Another sync was faster, and the relay may have been restored since. Offering
                    // these again is safe.
                    all_sent = false;
                    return Ok(());
                }
                for (upload, answer) in uploads.iter().zip(&answers) {
                    if let Answer::Stored(version) = *answer {
                        self.sent(rows, *line, upload, version)?;
                        // Without this, nobody would notice that a backup lacks these.
                        about.known = newest;
                    }
                }
                if about.known != place.known {
                    self.set_about(rows, &about)?;
                }
                Ok(())
            })?;
        }
        Ok(all_sent)
    }

    /// Takes the next records from `waiting`.
    fn batch(
        &self,
        rows: &mut dyn Rows,
        line: &Line,
        waiting: &mut Vec<RowId>,
        report: &mut Progress,
    ) -> Result<Vec<Upload>, Error> {
        let (mut uploads, mut bytes) = (Vec::new(), 0);
        while let Some(id) = waiting.pop() {
            let Some(row) = readable(rows.get(&id))? else {
                report.damaged.insert(id);
                continue;
            };
            if readable(self.state(&id, &row.data).map(Some))?.is_none() {
                report.damaged.insert(id);
                continue;
            }
            bytes += row.data.len();
            if !uploads.is_empty() && (uploads.len() == BATCH_RECORDS || bytes > BATCH_BYTES) {
                waiting.push(id);
                break;
            }
            uploads.push(Upload {
                row: id,
                replaces: Mark::read(&row.mark).version_on(line),
                data: row.data,
            });
        }
        Ok(uploads)
    }

    /// Notes that the relay has `upload`. The row may have been edited while it was on its way.
    fn sent(
        &self,
        rows: &mut dyn Rows,
        line: Line,
        upload: &Upload,
        version: u64,
    ) -> Result<(), Error> {
        let Some(row) = readable(rows.get(&upload.row))? else {
            return Ok(());
        };
        if Mark::read(&row.mark).version_on(&line) >= version {
            return Ok(());
        }
        let Some(state) = readable(self.state(&upload.row, &row.data).map(Some))? else {
            return Ok(());
        };
        let changed = row.data != upload.data;
        let mark = Mark {
            line,
            version,
            changed,
        }
        .write();
        rows.put(&upload.row, &self.group(&state), Row { mark, ..row })
    }
}

/// `None` for something damaged.
fn readable<T>(result: Result<Option<T>, Error>) -> Result<Option<T>, Error> {
    match result {
        Err(Error::Damaged) => Ok(None),
        result => result,
    }
}

/// What a merge did, as the app sees it.
fn kind(old: Option<&State>, new: &State) -> Option<ChangeKind> {
    let Some(old) = old.filter(|old| !old.deleted) else {
        let kind = if new.trashed() {
            ChangeKind::Trashed
        } else {
            ChangeKind::Added
        };
        return (!new.deleted).then_some(kind);
    };
    match (old.trashed(), new.trashed()) {
        _ if new.deleted => Some(ChangeKind::Deleted),
        (false, true) => Some(ChangeKind::Trashed),
        (true, false) => Some(ChangeKind::Restored),
        _ => (!old.looks_like(new)).then_some(ChangeKind::Updated),
    }
}

/// A relay inside the program, for tests. Clones share the same records.
#[derive(Clone, Debug)]
pub struct MemoryRelay(pub(crate) Arc<Mutex<Relay>>);

#[derive(Clone, Debug, Default)]
pub(crate) struct Relay {
    /// Every start, with the first version that it could give out.
    runs: Vec<Checkpoint>,
    last: u64,
    pub records: BTreeMap<RowId, (u64, Vec<u8>)>,
}

impl Relay {
    pub fn start(&mut self) -> Result<(), Error> {
        let (run, version) = (random()?, self.last + 1);
        self.runs.retain(|run| run.version < version);
        self.runs.push(Checkpoint { run, version });
        Ok(())
    }

    fn run_of(&self, version: u64) -> [u8; 16] {
        let mut runs = self.runs.iter().rev();
        let run = runs.find(|run| run.version <= version);
        run.map_or([0; 16], |run| run.run)
    }

    fn newest(&self) -> Checkpoint {
        Checkpoint {
            run: self.run_of(self.last),
            version: self.last,
        }
    }

    fn gave_out(&self, known: &Checkpoint) -> bool {
        known.version == 0
            || (known.version <= self.last && self.run_of(known.version) == known.run)
    }
}

impl MemoryRelay {
    /// An empty relay.
    pub fn new() -> Result<Self, Error> {
        let mut relay = Relay::default();
        relay.start()?;
        Ok(Self(Arc::new(Mutex::new(relay))))
    }
}

impl Transport for MemoryRelay {
    fn pull(&mut self, known: &Checkpoint, since: u64) -> Result<Option<Page>, Error> {
        let relay = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !relay.gave_out(known) {
            return Ok(None);
        }
        let mut newer: Vec<_> = relay
            .records
            .iter()
            .filter(|(_, (version, _))| *version > since)
            .collect();
        newer.sort_unstable_by_key(|(_, (version, _))| *version);
        Ok(Some(Page {
            newest: relay.newest(),
            more: newer.len() > BATCH_RECORDS,
            records: newer
                .into_iter()
                .take(BATCH_RECORDS)
                .map(|(row, (version, data))| Download {
                    row: *row,
                    version: *version,
                    data: data.clone(),
                })
                .collect(),
        }))
    }

    fn push(&mut self, known: &Checkpoint, records: &[Upload]) -> Result<Option<Receipt>, Error> {
        let mut relay = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !relay.gave_out(known) {
            return Ok(None);
        }
        let accept = |upload: &Upload| {
            let old = relay.records.get(&upload.row);
            if old.map_or(0, |(version, _)| *version) != upload.replaces {
                return Answer::Outdated;
            }
            relay.last += 1;
            let record = (relay.last, upload.data.clone());
            relay.records.insert(upload.row, record);
            Answer::Stored(relay.last)
        };
        let answers = records.iter().map(accept).collect();
        let newest = relay.newest();
        Ok(Some(Receipt { newest, answers }))
    }
}
