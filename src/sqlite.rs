use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Params, TransactionBehavior, params,
};

use crate::error::Error;
use crate::store::{Each, Row, RowId, Rows, Store, Work};

/// Marks the file as ours: "Sync" in ASCII.
const APPLICATION_ID: i32 = 0x5379_6e63;
const FORMAT: i32 = 2;
const SCHEMA: &str = "
CREATE TABLE syncato_rows (
    id BLOB NOT NULL PRIMARY KEY,
    in_group BLOB NOT NULL,
    mark BLOB NOT NULL,
    data BLOB NOT NULL
) WITHOUT ROWID;
CREATE INDEX syncato_groups ON syncato_rows (in_group, mark);";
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

impl Store for SqliteStore {
    fn read(&mut self, work: Work<'_>) -> Result<(), Error> {
        let tx = self.0.transaction()?;
        work(&mut SqliteRows(&tx))
    }

    fn write(&mut self, work: Work<'_>) -> Result<(), Error> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        work(&mut SqliteRows(&tx))?;
        Ok(tx.commit()?)
    }
}

/// The rows inside a transaction, which is undone unless it is committed.
struct SqliteRows<'a>(&'a Connection);

impl SqliteRows<'_> {
    fn each(&self, sql: &str, of: impl Params, each: Each<'_>) -> Result<(), Error> {
        let mut query = self.0.prepare(sql)?;
        let mut rows = query.query(of)?;
        while let Some(row) = rows.next()? {
            // Something other than bytes is damage, and as good as nothing.
            let bytes = row.get_ref(1)?.as_blob().unwrap_or_default();
            each(row.get(0).map_err(|_| Error::Damaged)?, bytes)?;
        }
        Ok(())
    }
}

impl Rows for SqliteRows<'_> {
    fn is_empty(&mut self) -> Result<bool, Error> {
        let sql = "SELECT NOT EXISTS (SELECT 1 FROM syncato_rows)";
        Ok(self.0.query_row(sql, [], |row| row.get(0))?)
    }

    fn get(&mut self, id: &RowId) -> Result<Option<Row>, Error> {
        let sql = "SELECT data, mark FROM syncato_rows WHERE id = ?1";
        let row = self.0.query_row(sql, [id], |row| {
            let bytes = |at| -> rusqlite::Result<_> {
                Ok(row.get_ref(at)?.as_blob().unwrap_or_default().to_vec())
            };
            Ok(Row {
                data: bytes(0)?,
                mark: bytes(1)?,
            })
        });
        Ok(row.optional()?)
    }

    fn put(&mut self, id: &RowId, group: &RowId, row: Row) -> Result<(), Error> {
        self.0.execute(
            "INSERT INTO syncato_rows (id, in_group, mark, data) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (id) DO UPDATE SET mark = excluded.mark, data = excluded.data",
            params![id, group, row.mark, row.data],
        )?;
        Ok(())
    }

    fn data(&mut self, group: &RowId, each: Each<'_>) -> Result<(), Error> {
        let sql = "SELECT id, data FROM syncato_rows WHERE in_group = ?1";
        self.each(sql, [group], each)
    }

    fn marks(&mut self, each: Each<'_>) -> Result<(), Error> {
        self.each("SELECT id, mark FROM syncato_rows", [], each)
    }
}
