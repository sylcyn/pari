use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::{Connection, ErrorCode, OpenFlags, OptionalExtension, TransactionBehavior, params};

use crate::error::Error;
use crate::store::{Each, Edit, RowId, Store};

/// Marks the file as ours: "Sync" in ASCII.
const APPLICATION_ID: i32 = 0x5379_6e63;
const FORMAT: i32 = 1;
const SCHEMA: &str = "
CREATE TABLE syncato_rows (
    id BLOB NOT NULL PRIMARY KEY,
    in_group BLOB NOT NULL,
    data BLOB NOT NULL
) WITHOUT ROWID;
CREATE INDEX syncato_groups ON syncato_rows (in_group);";
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Keeps rows in an SQLite file. [`Syncato::open`](crate::Syncato::open) uses it.
#[derive(Debug)]
pub struct SqliteStore(Connection);

impl SqliteStore {
    /// Opens the file at `path`, or creates it and any missing folders. A database from another
    /// program is an error and keeps its contents.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        // SQLite gives some relative names, such as `:memory:`, a meaning of their own.
        let path = std::path::absolute(path).map_err(Error::store)?;
        create(&path).map_err(Error::store)?;
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let mut conn = Connection::open_with_flags(path, flags)?;
        conn.busy_timeout(BUSY_TIMEOUT)?;
        // Before any setting that would change the file. The transaction makes it one reading, so that
        // another program cannot create the tables halfway through.
        let tx = conn.transaction()?;
        is_new(&tx)?;
        drop(tx);
        configure(&conn)?;
        // Another program may be creating the same file, so take the write lock and look again.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        if is_new(&tx)? {
            tx.execute_batch(SCHEMA)?;
            tx.pragma_update(None, "application_id", APPLICATION_ID)?;
            tx.pragma_update(None, "user_version", FORMAT)?;
        }
        tx.commit()?;
        Ok(Self(conn))
    }
}

/// Creates an empty file that only its owner can read, where the system has such permissions.
/// SQLite gives its companion files the same ones.
fn create(path: &Path) -> std::io::Result<()> {
    if path.exists() {
        return Ok(());
    }
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    match options.open(path) {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        created => created.map(drop),
    }
}

/// Whether the file is still empty. Fails if it belongs to another program or version.
fn is_new(conn: &Connection) -> Result<bool, Error> {
    let number = |sql| conn.query_row(sql, [], |row| row.get::<_, i32>(0));
    match number("PRAGMA application_id")? {
        APPLICATION_ID if number("PRAGMA user_version")? == FORMAT => Ok(false),
        APPLICATION_ID => Err(Error::UnknownFormat),
        0 if number("SELECT count(*) FROM sqlite_schema")? == 0
            && number("PRAGMA user_version")? == 0 =>
        {
            Ok(true)
        }
        _ => Err(Error::NotSyncato),
    }
}

/// `FULL` keeps a change that was reported as saved even if the power fails right after. Apple
/// systems also need `fullfsync` for that. Others ignore it. `secure_delete` overwrites what is
/// deleted.
fn configure(conn: &Connection) -> Result<(), Error> {
    let started = Instant::now();
    loop {
        // Switching to WAL can fail at once, without waiting, while another program does the same
        // to a new file.
        match conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA fullfsync = ON;
             PRAGMA checkpoint_fullfsync = ON; PRAGMA secure_delete = ON;",
        ) {
            Err(e)
                if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
                    && started.elapsed() < BUSY_TIMEOUT =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            done => return Ok(done?),
        }
    }
}

impl From<rusqlite::Error> for Error {
    fn from(cause: rusqlite::Error) -> Self {
        match cause.sqlite_error_code() {
            Some(ErrorCode::NotADatabase) => Self::NotSyncato,
            Some(ErrorCode::DatabaseCorrupt) => Self::Damaged,
            _ => Self::store(cause),
        }
    }
}

const READ: &str = "SELECT data FROM syncato_rows WHERE id = ?1";

impl Store for SqliteStore {
    fn is_empty(&mut self) -> Result<bool, Error> {
        let sql = "SELECT NOT EXISTS (SELECT 1 FROM syncato_rows)";
        Ok(self.0.query_row(sql, [], |row| row.get(0))?)
    }

    fn read(&mut self, row: &RowId) -> Result<Option<Vec<u8>>, Error> {
        let mut read = self.0.prepare(READ)?;
        Ok(read.query_row([row], |row| row.get(0)).optional()?)
    }

    fn scan(&mut self, group: &RowId, each: Each<'_>) -> Result<(), Error> {
        let mut scan = self
            .0
            .prepare("SELECT id, data FROM syncato_rows WHERE in_group = ?1")?;
        let mut rows = scan.query([group])?;
        while let Some(row) = rows.next()? {
            let data = row.get_ref(1)?.as_blob().map_err(|_| Error::Damaged)?;
            each(row.get(0)?, data)?;
        }
        Ok(())
    }

    fn edit(&mut self, row: &RowId, group: &RowId, edit: Edit<'_>) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old: Option<Vec<u8>> = tx
            .prepare(READ)?
            .query_row([row], |row| row.get(0))
            .optional()?;
        if let Some(data) = edit(old.as_deref())? {
            tx.prepare(
                "INSERT INTO syncato_rows (id, in_group, data) VALUES (?1, ?2, ?3)
                 ON CONFLICT (id) DO UPDATE SET data = excluded.data",
            )?
            .execute(params![row, group, data])?;
        }
        Ok(tx.commit()?)
    }
}
