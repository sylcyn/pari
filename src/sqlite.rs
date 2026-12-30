use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Params, TransactionBehavior, params,
};

use crate::error::Error;
use crate::store::{Each, Row, RowId, Rows, Store, Work};

/// What a file is for.
pub struct Kind {
    /// Marks the file as ours.
    pub application_id: i32,
    pub format: i32,
    pub schema: &'static str,
}

const RECORDS: Kind = Kind {
    // "Sync" in ASCII.
    application_id: 0x5379_6e63,
    format: 5,
    schema: "
CREATE TABLE syncato_rows (
    id BLOB NOT NULL PRIMARY KEY,
    in_group BLOB NOT NULL,
    mark BLOB NOT NULL,
    data BLOB NOT NULL
);
CREATE INDEX syncato_groups ON syncato_rows (in_group, mark);",
};
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Keeps rows in an SQLite file. [`Syncato::open`](crate::Syncato::open) uses it.
#[derive(Debug)]
pub struct SqliteStore(Connection);

impl SqliteStore {
    /// Opens the file at `path`, or creates it and any missing folders. A database from another
    /// program is an error and keeps its contents.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        open(path.as_ref(), &RECORDS).map(Self)
    }
}

/// Opens the file at `path`, or creates it and any missing folders.
pub fn open(path: &Path, kind: &Kind) -> Result<Connection, Error> {
    // SQLite gives some relative names, such as `:memory:`, a meaning of their own.
    let path = std::path::absolute(path).map_err(Error::store)?;
    create(&path).map_err(Error::store)?;
    let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let mut conn = Connection::open_with_flags(path, flags)?;
    conn.busy_timeout(BUSY_TIMEOUT)?;
    // Before any setting that would change the file. The transaction makes it one reading, so that
    // another program cannot create the tables halfway through.
    let tx = conn.transaction()?;
    is_new(&tx, kind)?;
    drop(tx);
    configure(&conn)?;
    // Another program may be creating the same file, so take the write lock and look again.
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if is_new(&tx, kind)? {
        tx.execute_batch(kind.schema)?;
        tx.pragma_update(None, "application_id", kind.application_id)?;
        tx.pragma_update(None, "user_version", kind.format)?;
    }
    tx.commit()?;
    Ok(conn)
}

/// Creates an empty file unless there is one. SQLite gives its companion files the same permissions.
fn create(path: &Path) -> std::io::Result<()> {
    if path.exists() {
        return Ok(());
    }
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder)?;
    }
    match new_file(path) {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        created => created.map(drop),
    }
}

/// Creates a file that only its owner can read, where the system has such permissions.
pub fn new_file(path: &Path) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// Whether the file is still empty. Fails if it belongs to another program or version.
fn is_new(conn: &Connection, kind: &Kind) -> Result<bool, Error> {
    let number = |sql| conn.query_row(sql, [], |row| row.get::<_, i32>(0));
    match number("PRAGMA application_id")? {
        id if id == kind.application_id => {
            if number("PRAGMA user_version")? != kind.format {
                Err(Error::UnknownFormat)
            } else if tables(conn)? == expected(kind)? {
                Ok(false)
            } else {
                Err(Error::Damaged)
            }
        }
        0 if number("SELECT count(*) FROM sqlite_schema")? == 0
            && number("PRAGMA user_version")? == 0 =>
        {
            Ok(true)
        }
        _ => Err(Error::NotSyncato),
    }
}

/// Everything in a file that has a definition, except the statistics that some tools add.
fn tables(conn: &Connection) -> Result<Vec<String>, Error> {
    let mut found = conn.prepare(
        "SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL
         AND NOT (type = 'table' AND name GLOB 'sqlite_stat[0-9]') ORDER BY sql",
    )?;
    let found = found.query_map([], |row| row.get(0))?;
    Ok(found.collect::<Result<_, _>>()?)
}

/// What [`tables`] must return. A trigger that someone added could undo every change as soon as it is
/// saved, without an error.
fn expected(kind: &Kind) -> Result<Vec<String>, Error> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch(kind.schema)?;
    tables(&conn)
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
             PRAGMA checkpoint_fullfsync = ON; PRAGMA secure_delete = ON;
             PRAGMA trusted_schema = OFF; PRAGMA journal_size_limit = 16777216;",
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

    fn remove(&mut self, id: &RowId) -> Result<(), Error> {
        let sql = "DELETE FROM syncato_rows WHERE id = ?1";
        self.0.execute(sql, [id])?;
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
