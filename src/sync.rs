use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use crate::db::{ABOUT, Change, ChangeKind, Syncato};
use crate::error::Error;
use crate::key::random;
use crate::record::State;
use crate::store::{Row, RowId, Rows};

/// Names one set of stored records on a relay. See [`Transport`].
pub type RelayId = [u8; 16];

/// How many records go up at once, and how many bytes unless a single record is larger.
const BATCH_RECORDS: usize = 100;
const BATCH_BYTES: usize = 1024 * 1024;
/// Every round delivers something, so this many only fail to finish if something is wrong.
const MAX_ROUNDS: usize = 100;
/// After this many rounds, fetch everything again in case this device has lost its place.
const START_OVER: usize = 5;
/// Stops a relay that never comes to an end. What arrived is kept, so the next sync goes on there.
const MAX_PAGES: usize = 10_000;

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
    /// The relay that they came from.
    pub relay: RelayId,
    /// The records, lowest version first.
    pub records: Vec<Download>,
    /// Whether there are more after these.
    pub more: bool,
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
/// - change its [`RelayId`] whenever it may have lost something, such as after its data was restored
///   from a backup. Devices then compare everything again.
pub trait Transport {
    /// Fetches records with a version above `since`. A page may stop early if it says that there
    /// are more.
    fn pull(&mut self, since: u64) -> Result<Page, Error>;

    /// Offers records to the relay named `relay`. Returns an answer for each, in the same order.
    ///
    /// A relay with another name must answer [`Answer::Outdated`] to them all.
    ///
    /// There are at most 100 records, of 1 MiB together. A larger record comes alone. One can grow
    /// past 1 MiB when devices add to different fields of it.
    fn push(&mut self, relay: &RelayId, records: &[Upload]) -> Result<Vec<Answer>, Error>;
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
    /// relay is replaced if this device has a good one, and the other way round.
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
}

/// Where syncing stands with one row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Mark {
    relay: RelayId,
    /// The relay's version that this row contains.
    version: u64,
    /// Whether the row also contains something that the relay lacks.
    changed: bool,
}

impl Mark {
    /// Reads one that is damaged as if the row had never been synced, which is always safe.
    fn read(bytes: &[u8]) -> Self {
        let read = || {
            let (relay, rest) = bytes.split_first_chunk()?;
            let (version, rest) = rest.split_first_chunk()?;
            Some(Self {
                relay: *relay,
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
        [&self.relay[..], &version, &[u8::from(self.changed)]].concat()
    }

    /// The version of `relay` that this row contains, or 0.
    fn version_on(&self, relay: &RelayId) -> u64 {
        if self.relay == *relay {
            self.version
        } else {
            0
        }
    }
}

impl Syncato {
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
    /// Devices must open their databases with the same [`Key`](crate::Key). Records of a kind that is
    /// [unencrypted](crate::record!) arrive once the app has used its [collection](Self::collection), so
    /// do that before the first sync. Until then they count as damaged.
    pub fn sync_with(&self, transport: &mut impl Transport) -> Result<SyncReport, Error> {
        let mut report = Progress::default();
        self.choose_wanted()?;
        for round in 0..MAX_ROUNDS {
            if round == START_OVER {
                self.write(|rows| {
                    let mut about = self.about(rows)?;
                    about.since = 0;
                    self.set_about(rows, &about)
                })?;
            }
            let (relay, all_read) = self.pull(transport, &mut report)?;
            let all_sent = self.push(transport, &relay, &mut report)?;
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

    /// Returns the relay's name, and false if it has a record in a format that is not known here.
    fn pull(
        &self,
        transport: &mut impl Transport,
        report: &mut Progress,
    ) -> Result<(RelayId, bool), Error> {
        while report.pages < MAX_PAGES {
            report.pages += 1;
            let place = self.place()?;
            let mut page = transport.pull(place.1)?;
            if page.relay != place.0 && place.1 > 0 {
                // That was the place in another relay's list. Start at the front of this one's.
                page = transport.pull(0)?;
            }
            let since = if page.relay == place.0 { place.1 } else { 0 };
            let versions = page.records.iter().map(|record| record.version);
            let in_order = std::iter::once(since)
                .chain(versions)
                .is_sorted_by(|a, b| a < b);
            if !in_order || (page.more && page.records.is_empty()) {
                return Err(Error::relay("the relay sent records in the wrong order"));
            }
            let Some(all_read) = self.receive(&page, place, since, report)? else {
                continue;
            };
            if !all_read || !page.more {
                return Ok((page.relay, all_read));
            }
        }
        Err(Error::relay("the relay has too many records for one sync"))
    }

    /// Saves a page together with the place reached, so that neither is ever without the other.
    /// Stops before a record in an unknown format and then returns false. Returns `None` if the place
    /// is no longer where the page was fetched from.
    fn receive(
        &self,
        page: &Page,
        place: (RelayId, u64),
        mut since: u64,
        report: &mut Progress,
    ) -> Result<Option<bool>, Error> {
        let (mut changes, mut all_read) = (Vec::new(), Some(true));
        self.write(|rows| {
            let mut about = self.about(rows)?;
            if (about.relay, about.since) != place {
                // Another sync was faster, maybe with another relay, so this page may be old.
                all_read = None;
                return Ok(());
            }
            for record in &page.records {
                match self.receive_one(rows, page.relay, record) {
                    Ok(change) => changes.extend(change),
                    Err(Error::Damaged) => drop(report.damaged.insert(record.row)),
                    Err(Error::UnknownFormat) => {
                        all_read = Some(false);
                        break;
                    }
                    Err(e) => return Err(e),
                }
                since = record.version;
            }
            if (page.relay, since) != place {
                (about.relay, about.since) = (page.relay, since);
                self.set_about(rows, &about)?;
            }
            Ok(())
        })?;
        report.received += changes.len();
        for change in &changes {
            self.report(change);
        }
        Ok(all_read)
    }

    fn receive_one(
        &self,
        rows: &mut dyn Rows,
        relay: RelayId,
        record: &Download,
    ) -> Result<Option<Change>, Error> {
        let id = &record.row;
        if *id == ABOUT {
            return Err(Error::Damaged);
        }
        let old = rows.get(id)?;
        let mark = old
            .as_ref()
            .map_or(Mark::default(), |row| Mark::read(&row.mark));
        if mark.version_on(&relay) >= record.version {
            return Ok(None);
        }
        let mark = |changed| {
            let version = record.version;
            Mark {
                relay,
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

    /// Offers everything that the relay lacks. Returns false if some of it was outdated, because
    /// another device was faster.
    fn push(
        &self,
        transport: &mut impl Transport,
        relay: &RelayId,
        report: &mut Progress,
    ) -> Result<bool, Error> {
        let mut waiting = Vec::new();
        self.read(|rows| {
            rows.marks(&mut |id, mark| {
                if id != ABOUT {
                    let mark = Mark::read(mark);
                    if mark.changed || mark.relay != *relay {
                        waiting.push(id);
                    }
                }
                Ok(())
            })
        })?;
        let mut all_sent = true;
        while !waiting.is_empty() {
            let uploads = self.read(|rows| self.batch(rows, relay, &mut waiting, report))?;
            if uploads.is_empty() {
                continue;
            }
            let answers = transport.push(relay, &uploads)?;
            if answers.len() != uploads.len() {
                return Err(Error::relay(
                    "the relay answered for another number of records",
                ));
            }
            for (upload, answer) in uploads.iter().zip(&answers) {
                match answer {
                    Answer::Stored(_) => report.sent += 1,
                    Answer::Outdated => all_sent = false,
                    Answer::Refused => drop(report.refused.insert(upload.row)),
                }
            }
            self.write(|rows| {
                // After a sync with another relay, a mark for this one would hide where that is.
                if self.about(rows)?.relay == *relay {
                    for (upload, answer) in uploads.iter().zip(&answers) {
                        if let Answer::Stored(version) = *answer {
                            self.sent(rows, *relay, upload, version)?;
                        }
                    }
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
        relay: &RelayId,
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
                replaces: Mark::read(&row.mark).version_on(relay),
                data: row.data,
            });
        }
        Ok(uploads)
    }

    /// Notes that the relay has `upload`. The row may have been edited while it was on its way.
    fn sent(
        &self,
        rows: &mut dyn Rows,
        relay: RelayId,
        upload: &Upload,
        version: u64,
    ) -> Result<(), Error> {
        let Some(row) = readable(rows.get(&upload.row))? else {
            return Ok(());
        };
        if Mark::read(&row.mark).version_on(&relay) >= version {
            return Ok(());
        }
        let Some(state) = readable(self.state(&upload.row, &row.data).map(Some))? else {
            return Ok(());
        };
        let changed = row.data != upload.data;
        let mark = Mark {
            relay,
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

#[derive(Clone, Debug)]
pub(crate) struct Relay {
    pub id: RelayId,
    last: u64,
    pub records: BTreeMap<RowId, (u64, Vec<u8>)>,
}

impl MemoryRelay {
    /// An empty relay.
    pub fn new() -> Result<Self, Error> {
        Ok(Self(Arc::new(Mutex::new(Relay {
            id: random()?,
            last: 0,
            records: BTreeMap::new(),
        }))))
    }
}

impl Transport for MemoryRelay {
    fn pull(&mut self, since: u64) -> Result<Page, Error> {
        let relay = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let mut newer: Vec<_> = relay
            .records
            .iter()
            .filter(|(_, (version, _))| *version > since)
            .collect();
        newer.sort_unstable_by_key(|(_, (version, _))| *version);
        Ok(Page {
            relay: relay.id,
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
        })
    }

    fn push(&mut self, id: &RelayId, records: &[Upload]) -> Result<Vec<Answer>, Error> {
        let mut relay = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let accept = |upload: &Upload| {
            let has = relay
                .records
                .get(&upload.row)
                .map_or(0, |(version, _)| *version);
            if relay.id != *id || has != upload.replaces {
                return Answer::Outdated;
            }
            relay.last += 1;
            let version = relay.last;
            relay
                .records
                .insert(upload.row, (version, upload.data.clone()));
            Answer::Stored(version)
        };
        Ok(records.iter().map(accept).collect())
    }
}
