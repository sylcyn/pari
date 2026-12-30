//! Encrypted records that work offline, built to sync between one person's devices.
//!
//! Start with [`Syncato`]:
//!
//! ```
//! use syncato::{Key, Syncato, record};
//!
//! record! {
//!     pub struct Task in "tasks" {
//!         pub title: String,
//!         pub done: bool,
//!         pub due: Option<i64>,
//!     }
//! }
//!
//! # fn main() -> Result<(), syncato::Error> {
//! let db = Syncato::in_memory(Key::generate()?)?;
//! let tasks = db.collection::<Task>();
//!
//! let id = tasks.add(&Task { title: "Buy milk".into(), done: false, due: None })?;
//! tasks.update(id, |t| t.title = "Buy oat milk".into())?;
//!
//! let open = tasks.query().filter(|t| !t.done).order_by(|t| t.due).to_vec()?;
//! assert_eq!(open[0].title, "Buy oat milk");
//! # Ok(())
//! # }
//! ```

#[cfg(feature = "relay")]
mod channel;
mod db;
#[cfg(feature = "relay")]
mod devices;
mod error;
mod id;
mod key;
#[cfg(kani)]
mod proofs;
mod query;
mod record;
#[cfg(feature = "relay")]
mod relay;
#[cfg(feature = "relay")]
mod server;
#[cfg(test)]
mod simulation;
#[cfg(feature = "sqlite")]
mod sqlite;
mod store;
mod sync;
mod value;
#[cfg(feature = "relay")]
mod wire;

pub use db::{Change, ChangeKind, Collection, Item, Syncato};
#[cfg(feature = "relay")]
pub use devices::{Device, Invite, JoinRequest, Joining, RecoveryCode};
pub use error::Error;
pub use id::Id;
pub use key::Key;
pub use query::Query;
pub use record::{MAX_RECORD_BYTES, Record, Stored};
#[cfg(feature = "relay")]
pub use relay::{Link, Relay};
#[cfg(feature = "relay")]
pub use server::{RelayDevice, RelayServer, Rights};
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteStore;
pub use store::{Each, MemoryStore, Row, RowId, Rows, Store, Work};
pub use sync::{
    Answer, Checkpoint, Download, MemoryRelay, Page, Receipt, SyncReport, Transport, Upload,
};
pub use value::{Field, Value};
