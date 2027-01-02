<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/sylcyn/pari/main/.github/pari-white.svg">
    <img src="https://raw.githubusercontent.com/sylcyn/pari/main/.github/pari-black.svg" alt="" width="160">
  </picture>
  <br>
  Pari
</h1>

Pari keeps an application's records in an encrypted file that works offline, and merges the changes
that one person makes on several devices. It needs no accounts.

## Install

```sh
cargo add pari --features relay
```

Leave out `--features relay` if you do not sync over a network.

It needs Rust 1.95 or later and a C compiler, which builds SQLite.

The file format can still change in a later version.

## Use

```rust
use pari::{Key, Pari, record};

record! {
    pub struct Task in "tasks" {
        pub title: String,
        pub done: bool,
        pub due: Option<i64>,
    }
}

let db = Pari::open("todo.db", key)?; // See "Keep the key".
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
- `Pari` can be cloned and used from any thread.
- A field can be text, an `i64` or smaller integer, an `f64`, a `bool`, bytes, a list of texts or an `Option` of these. Use
  `Option<Id>` to point to another record or `Vec<Id>` for several, and implement `Field` for your own types.
- A list is one value: if two devices change the same one before they sync, the later change wins.

To try it, clone this repository and run `cargo run --example todo -- "Buy milk"`.

### Keep the key

Create the key once and save its 32 bytes in a secret store such as the system keychain, never beside
the file:

```rust
// First run
let key = Key::generate()?;
save_in_keychain(key.as_bytes());

// Every run
let db = Pari::open("todo.db", Key::from_bytes(load_from_keychain())?)?;
```

Without the key the file cannot be read. What was synced can come back from another device or with a
[recovery code](#when-all-devices-are-lost).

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

### Save several records in one step

Either all of it is saved or, if something fails, none of it:

```rust
db.transaction(|tx| {
    let project = Some(tx.add(&Project { name: "Move".into() })?);
    tx.add(&Task { title: "Rent a van".into(), project })?;
    tx.add(&Task { title: "Pack".into(), project })
})?;
```

A search inside it also finds what it has changed so far, and nothing can change in between:

```rust
db.transaction(|tx| {
    for task in tx.query::<Task>().filter(|t| t.project == Some(id)).to_vec()? {
        tx.trash::<Task>(task.id())?;
    }
    tx.trash::<Project>(id)
})?;
```

Hooks run afterwards. Another device may get the records one after the other, and can add a task to the
project before it hears that the project is gone.

### Keep a record that exists once

Settings or an inbox exist once, on all devices together. Give such a record a name instead of adding it:

```rust
let mut settings = db.collection::<Settings>().get_or_add("main", &Settings::default())?;
settings.dark = true;
db.collection().save(&mut settings)?;
```

Two devices that add it before they sync end up with one record, and the defaults of a new device never
undo an edit. Do not delete such a record forever: its name cannot be used again.

### Use the trash

```rust
tasks.trash(id)?;
let trash = tasks.query().in_trash().to_vec()?;
tasks.restore(id)?;
tasks.delete_forever(id)?; // Cannot be undone.
```

### Sync devices

Devices sync through a relay: a small program that you run yourself. It keeps the newest encrypted copy
of each record and can read none of them. [Run a relay](#run-a-relay) shows how to start one and get a
link for the first device:

```rust
db.connect(&link)?; // Once. The file remembers it.
db.sync()?;
```

Call `sync` when the app opens, after an edit and every few minutes, on another thread than the one that
draws the app.

- When `sync` returns without an error, the relay has every change made before the call. The
  exceptions are records that its report counts as `damaged` or `refused`. After an error nothing is
  lost, so call it again later.
- Edits to different fields of a record are both kept. If two devices edit the same field, the later
  edit wins by their clocks. A device whose clock is more than 10 minutes off gets `Error::WrongClock`
  instead of a sync. Edits that it made meanwhile keep the wrong time.
- Moving a record to the trash does not undo edits to it. Deleting one forever does, on every device.

`db.unsynced()` counts the records with changes that the relay does not have yet, for example to show "3
changes waiting". `db.relay_address()` is `None` while the device is not connected to a relay.

If the relay moves to another address, tell every device. Nobody has to join again:

```rust
db.set_relay_address("new.example.net:7700")?;
```

### Add a device

A device that you already use lets the next one in. It shows a code, and the new device reads it, for
example with its camera:

```rust
let mut invite = db.invite()?;
show_qr_code(invite.code());
if let Some(mut request) = invite.wait(Duration::from_secs(60))? {
    // "Let Pixel 9 in? It must show 482913."
    if user_agrees(request.name(), request.number()) {
        request.approve()?;
    } else {
        request.deny()?;
    }
}
```

On the new device:

```rust
let mut joining = db.join(&scanned, "Pixel 9")?;
show(joining.number());
if joining.wait(Duration::from_secs(60))? {
    db.sync()?;
}
```

- The code works once and for 10 minutes. It does not contain the key, so a photo of it is not enough:
  whoever uses it shows another number.
- Only join with a code from a device of your own. Whoever made it gets the records that the new device
  already has.
- Every device creates a key of its own for `Pari::open`. The key that they share stays inside the
  encrypted files, and your app never handles it.
- Records that the new device already had stay, and are shared.
- Every device can add and remove others. `db.devices()` lists them, and `db.remove_device("Pixel 9")`
  shuts one out that you sold or wiped. Devices that it added stay. There can be up to 100.

### When a device is lost

Do this at once on a device that you still have:

```rust
db.replace_key()?;
```

It shuts out every other device and puts the records under a new key. Then add the devices that you still
have again, as above. They keep what they had not synced yet. The lost device keeps the records that it
already had, but gets no new ones. If the call fails, repeat it.

Before the call, use `db.collection` for every kind of [unencrypted](#leave-out-the-encryption) record. The
relay's old copies are deleted, so what this device cannot read must come back from another one. The report
counts such records as `damaged`.

### When all devices are lost

A recovery code opens the copy on the relay. Let the user write it down, then set it:

```rust
let code = RecoveryCode::generate()?;
show(&code.text()); // Seven groups of four letters and digits
db.set_recovery_code(&code)?;
```

On a new device:

```rust
db.recover("home.example.net:7700", &typed.parse()?, "New phone")?;
db.sync()?;
```

`replace_key` cancels the code, because a lost device could have set one of its own. Generate a new one
afterwards and let the user destroy the old one. With the old one again, a dishonest relay could bring back
the key that the lost device knows.

Removing the device that set the code cancels it too. Once a code was used, removing any device does.
`db.has_recovery_code()` tells whether there is one. Two apps on one relay need different codes.

Without a device and without a code, the records on the relay cannot be read. There is no other way in.

### Run a relay

Any computer that your devices can reach will do. Install the program and start it:

```sh
cargo install pari --features relay
pari-relay serve relay.db
```

Then make a link for your first device, on the same computer. `--address` is where devices reach the relay:

```sh
pari-relay add relay.db todo phone --address home.example.net:7700 --link phone.link
```

`todo` is a space. Devices in the same space sync with each other, so use another one for each app. Move
the text in `phone.link` to the app on that device, call `db.connect` with it once, and delete the file.
That device can then [add the others](#add-a-device).

Whoever controls the relay's computer has the last word. This shuts a device out:

```sh
pari-relay remove relay.db todo phone
```

- The connection is encrypted, and both sides prove who they are. You need no domain name and no
  certificate.
- Strangers who find the relay can learn that it is one and its public key, and nothing else.
- To reach a relay at home from elsewhere, open its port, which is 7700, on your router, or use a private
  network such as WireGuard.
- Whoever has a copy of the relay's file cannot read encrypted records or call your relay, but can pose
  as it and see the names of spaces and devices. Keep the file, its backups and links in a folder that other
  users of the computer cannot open.
- A space holds up to 1 GiB, and every record counts for about 1 KiB more than its size. After that, larger
  and new records are `refused`.

To back it up, use this command, also while the relay is running. Do not copy the file yourself: the
newest records may be in another one beside it.

```sh
pari-relay backup relay.db backup.db
```

To restore a backup:

1. Stop the relay and move `relay.db`, `relay.db-wal` and `relay.db-shm` away, if they exist. An old
   `-wal` file would damage the backup.
2. Copy the backup to `relay.db`, but do not start the relay yet.
3. Run `pari-relay list relay.db`. A device that you removed after the backup is back, so remove it
   again. One that you added since has to be added again.
4. If you replaced the key after the backup, the old logins are back too. Also remove the device that
   replaced the key, and use `pari-relay add` to give it a new link.
5. Start the relay. Your devices notice what it lacks and send it. After step 4, first call `connect` with
   the new link on that device, then `replace_key`, and add the others again.
6. Set a new recovery code right away. The one from the time of the backup works again, and later ones do
   not.

If the relay runs in a virtual machine that you set back to a snapshot, restart the relay in it.

To run a relay inside a program of your own, use `RelayServer`. To sync over another kind of connection,
implement `Transport` and call `db.sync_with`. Its documentation lists what the relay behind it has to do.
Your app then brings the devices together itself: they must all use the same key in `Pari::open`. For
tests, `MemoryRelay` is a relay inside your program.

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
let db = Pari::open("todo.db", Key::none())?;
```

Anyone who can reach the file or the relay can read unencrypted records **and change them unnoticed**,
so protect both. A program without the key can sync with the same relay by using `Key::none()` and a link
made with `pari-relay add` and `--sync-only`. It also receives the encrypted records, but cannot read
them and counts them as `damaged`. The relay refuses encrypted records from it and does not let it replace
one, and it cannot add or remove devices.

Before the first sync, call `db.collection::<Photo>()`. Unencrypted records of a kind that your app has
never asked for are refused and count as `damaged`. They arrive with the next sync after you ask.

Decide before you save the first record. To change your mind about one kind, keep the old struct, declare
a new one with another collection name and copy the records. For a whole database, copy them to a new
file. Readable copies stay in the file and on the relay until you delete the old records forever, sync and
close the database in every program.

### Change a struct later

You can add and remove fields. A field that a stored record does not have reads as empty, zero, `false`
or `None`, and a field that this version does not know is kept. It still counts towards the 1 MiB that a
record can hold. Do not rename a field or change its
type: add a new one instead.

## What the file protects

Unless you [leave it out](#leave-out-the-encryption), records, field names and collection names are
encrypted with XChaCha20-Poly1305. Someone who has the file but not the key cannot read a record, and an
altered one is an error. They can see how many records there are, roughly how large each is and which
share a collection. Deleting a record forever leaves a small marker behind. Two files with the same key
can be recognised as such.

They can also see which records are waiting to sync. A relay sees how large each record is and when it
changes, but not its collection. It also knows which device sent it and from which address.

Someone who can change the file can remove a record, put back an old copy of one or keep one from syncing
without being noticed. So can a relay, but it cannot make a device forget an edit that the device already has.

### Back up the file

Close the database in every program, then copy the file. If there is a file with the same name and
`-wal` at the end, a program is still using the database or has crashed. That file holds the newest
changes, so open and close the database before you copy.

A copy from before `replace_key` can no longer sync. Its records are still there, and once the device is
[added again](#add-a-device) they are shared.

### Deal with damage

`to_vec` fails if any record in the collection cannot be read. To show the others, use
`to_vec_partial`, which returns the readable records and an error for each of the rest. The next sync then
gets a good copy from the relay, if it has one.

## Your own storage

`Pari::in_memory` keeps nothing, which suits tests. To keep records somewhere else, implement `Store`
and pass it to `Pari::with_store`. A store only receives encrypted records, unless you leave out the
encryption, and how far each one has synced.

Set `default-features = false` to build without SQLite and C code. This leaves out `Pari::open`.

## Checks

`cargo test --features relay` includes a simulation of three devices with wrong clocks, lost
connections, failing disks and a relay restored from an old backup. It runs with the storage of the real
relay too. After every run all devices must have the same records, with no edit lost. If a run fails,
[Prova](https://github.com/sylcyn/prova) shortens it to the few steps that matter. Other tests cut the
connection at many points while a device joins, replaces the key or is recovered.

[Kani](https://github.com/model-checking/kani) proves that two edits of a field always have one winner,
whatever order they arrive in. The proofs are in [`src/proofs.rs`](src/proofs.rs), which names what they
cover:

```sh
cargo kani --lib --no-default-features
```
