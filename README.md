# Syncato

Syncato keeps an application's records in an encrypted file that works offline, and merges the changes
that one person makes on several devices. It needs no accounts.

> **Status:** storage, queries, change hooks and merging work today. The server that devices sync
> through is not built yet, so for now you bring your own connection. The file format can still change.

## Install

```sh
cargo add --git https://github.com/sylcyn/syncato
```

It needs Rust 1.100.1 or later and a C compiler, which builds SQLite.

## Use

```rust
use syncato::{Key, Syncato, record};

record! {
    pub struct Task in "tasks" {
        pub title: String,
        pub done: bool,
        pub due: Option<i64>,
    }
}

let db = Syncato::open("todo.db", key)?; // See "Keep the key".
let tasks = db.collection::<Task>();

let id = tasks.add(&Task { title: "Buy milk".into(), done: false, due: None })?;
tasks.update(id, |t| t.done = true)?;

let next = tasks
    .query()
    .filter(|t| !t.done)
    .order_by(|t| t.due)
    .then_by(|t| t.title.clone())
    .take(10)
    .to_vec()?;
```

- When a call returns without an error, the change is on disk.
- The compiler checks queries, so a misspelt field does not build.
- `Syncato` can be cloned and used from any thread.
- A field can be text, a number, a `bool`, bytes, a list of texts or an `Option` of these. Use
  `Option<Id>` to point to another record, and implement `Field` for your own types.

To try it, clone this repository and run `cargo run --example todo -- "Buy milk"`.

### Keep the key

Create the key once and save its 32 bytes in a secret store such as the system keychain, never beside
the file:

```rust
// First run
let key = Key::generate()?;
save_in_keychain(key.as_bytes());

// Every run
let db = Syncato::open("todo.db", Key::from_bytes(load_from_keychain())?)?;
```

Without the key the records cannot be read. There is no recovery.

### Edit a record that stays open

An item remembers how it looked when you read it, and `save` writes only the fields you changed. A form
can stay open without undoing an edit made meanwhile:

```rust
if let Some(mut task) = tasks.get(id)? {
    task.title = "Buy oat milk".into();
    tasks.save(&mut task)?;
}
```

### React to changes

```rust
db.on_change(|db, change| {
    if let Ok(Some(task)) = db.collection::<Task>().get(change.id) {
        println!("{:?}: {}", change.kind, task.title);
    }
});
```

A hook runs after the change is saved, on the thread that made it. `change.from_sync` tells whether it
came from another device. A hook does not hear about changes made by another program. Use the `db` it is
given: a hook that owns one keeps the file open forever.

### Use the trash

```rust
tasks.trash(id)?;
let trash = tasks.query().in_trash().to_vec()?;
tasks.restore(id)?;
tasks.delete_forever(id)?; // Cannot be undone.
```

### Sync devices

Devices that use the same key can sync through a relay, which keeps the newest encrypted copy of each
record and can read none of them. `MemoryRelay` is one inside your program, for trying it out and for
tests:

```rust
let relay = MemoryRelay::new()?;
let phone = Syncato::in_memory(Key::from_bytes(key)?)?;
let laptop = Syncato::in_memory(Key::from_bytes(key)?)?;

phone.collection::<Task>().add(&task)?;
phone.sync_with(&mut relay.clone())?;
laptop.sync_with(&mut relay.clone())?; // Now the laptop has it too.
```

To sync over a network, implement `Transport` for your connection. Its documentation lists what the
relay behind it has to do.

- When `sync_with` returns without an error, the relay has every change made before the call. The
  exceptions are records that its report counts as `damaged` or `refused`. After an error nothing is
  lost, so call it again later.
- Edits to different fields of a record are both kept. If two devices edit the same field, the later
  edit wins by their clocks, so a device whose clock is wrong can win or lose unfairly.
- Moving a record to the trash does not undo edits to it. Deleting one forever does, on every device.

### Leave out the encryption

Everything is encrypted unless you say otherwise. You can leave it out for one kind of record, for
example to let a server show photos:

```rust
record! {
    pub struct Photo in unencrypted "photos" { pub title: String }
}
```

Or for the whole database, which then needs no key:

```rust
let db = Syncato::open("todo.db", Key::none())?;
```

Anyone who can reach the file or the relay can read unencrypted records **and change them unnoticed**,
so protect both. A program without the key can sync with the same relay by using `Key::none()`. It gets
only the unencrypted records, and cannot replace an encrypted one.

Before the first sync, call `db.collection::<Photo>()`. Unencrypted records of a kind that your app has
never asked for are refused and count as `damaged`. They arrive with the next sync after you ask.

Decide before you save the first record. To change your mind about one kind, keep the old struct, declare
a new one with another collection name and copy the records. For a whole database, copy them to a new
file. Readable copies stay in the file and on the relay until you delete the old records forever and
sync.

### Change a struct later

You can add and remove fields. A field that a stored record does not have reads as empty, zero, `false`
or `None`, and a field that this version does not know is kept. Do not rename a field or change its
type: add a new one instead.

## What the file protects

Unless you [leave it out](#leave-out-the-encryption), records, field names and collection names are
encrypted with XChaCha20-Poly1305. Someone who has the file but not the key cannot read a record, and an
altered one is an error. They can see how many records there are, roughly how large each is and which
share a collection. Deleting a record forever leaves a small marker behind. Two files with the same key
can be recognised as such.

They can also see which records are waiting to sync. A relay sees how large each record is and when it
changes, but not its collection.

Someone who can change the file can remove a record or put back an old copy of one without being
noticed. So can a relay, but it cannot make a device forget an edit that the device already has.

### Back up the file

Close the database in every program, then copy the file. If there is a file with the same name and
`-wal` at the end, a program is still using the database or has crashed. That file holds the newest
changes, so open and close the database before you copy.

### Deal with damage

`to_vec` fails if any record in the collection cannot be read. To show the others, use
`to_vec_partial`, which returns the readable records and an error for each of the rest.

## Your own storage

`Syncato::in_memory` keeps nothing, which suits tests. To keep records somewhere else, implement `Store`
and pass it to `Syncato::with_store`. A store only receives encrypted records, unless you leave out the
encryption, and how far each one has synced.

Set `default-features = false` to build without SQLite and C code. This leaves out `Syncato::open`.

## Checks

`cargo test` includes a simulation of three devices with wrong clocks, lost connections, failing disks
and a relay restored from an old backup. After every run all devices must have the same records, with no
edit lost.

[Kani](https://github.com/model-checking/kani) proves that two edits of a field always have one winner,
whatever order they arrive in. The proofs are in [`src/proofs.rs`](src/proofs.rs), which names what they
cover:

```sh
cargo kani --no-default-features
```
