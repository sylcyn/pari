# Pari

Pari keeps an application's records in an encrypted file that works offline, and syncs them between
one person's devices through a relay that they run. It is not for sharing records between people.

This file is for agents. The first part is about helping a developer use Pari in their application.
The last part is about changing Pari itself. The [README](README.md) explains every feature, so read
the section you need instead of guessing an API.

## Help the developer learn

The developer should be able to explain and maintain their data without you.

1. Start with what their users want to keep and find again. That decides the records.
2. Read how their application starts, handles errors and stores secrets before you suggest anything.
3. Make the smallest change that works: one record, one screen that uses it and one test. Add sync only
   when saving works.
4. Say why, in a sentence or two, when you first use an idea: why the key is not beside the file, why a
   sync that fails loses nothing, why the user compares two numbers.
5. Show them how to see it work. Restart the app and find the record, then sync two databases in a test.
6. Name what is left for them to do, such as saving the key.

## Decisions that belong to the developer

Explain the choice, recommend one and ask. Do not decide these silently:

| Decision | What to tell them |
| --- | --- |
| Where the key lives | The system's secret store, never beside the file. See [Keep the key](README.md#keep-the-key). |
| Whether anything is unencrypted | Encrypted is the default. Without it, others can read and change records unnoticed. It is hard to change later. See [Leave out the encryption](README.md#leave-out-the-encryption). |
| Who runs the relay, and where | It must be reachable and backed up. Whoever controls it can shut devices out. See [Run a relay](README.md#run-a-relay). |
| When to offer a recovery code | Without a device and without a code, everything is gone. See [When all devices are lost](README.md#when-all-devices-are-lost). |
| What the user hears when a sync fails | Usually nothing at first, because the next one makes up for it. `NotAllowed` and `WrongClock` need their help. |
| Trash or delete forever | Trash can be undone. Deleting forever wins over edits on every device. See [Use the trash](README.md#use-the-trash). |

## Pick the right part

| To | Use |
| --- | --- |
| Keep records in one file | `Pari::open` and `record!`. Start here. |
| Save several records together | [`transaction`](README.md#save-several-records-in-one-step) |
| Keep settings, or anything that exists once | [`get_or_add`](README.md#keep-a-record-that-exists-once) |
| Show a list | [`query`](README.md#use) |
| Edit in a form that stays open | [`get` and `save`](README.md#edit-a-record-that-stays-open) |
| Refresh the screen after a sync | [`on_change`](README.md#react-to-changes) |
| Sync | [`connect` once, then `sync`](README.md#sync-devices) |
| Add a second device | [`invite` and `join`](README.md#add-a-device) |
| Shut out a lost device | [`replace_key`](README.md#when-a-device-is-lost) |
| Shut out one that was sold or wiped | [`remove_device`](README.md#add-a-device) |
| Sync over another kind of connection | `Transport` and `sync_with`. Read their documentation first. |

## Write good records

- Give a field one meaning. Two devices can edit different fields of a record at once and both edits
  stay, but in one field the later edit wins.
- Use `Option<Id>` to point to another record, or `Vec<Id>` for several. It may be missing, because it can be
  deleted elsewhere.
- Keep collection names fixed and never use one for two structs.
- Add fields, but do not rename them or change their type. See
  [Change a struct later](README.md#change-a-struct-later).
- Do not store what can be worked out, such as a count of open tasks. Two devices would disagree.

## Rules to keep

- Never put a key, link, pairing code or recovery code in source code, a settings file, a log or your
  reply.
- Never ignore an error from a write, for example with `let _ =`. It means the change is not saved.
- Never delete or recreate the file to make an error go away. Leave it as it is and tell the developer.
- Never approve a new device without asking the user whether both show the same number. Let them join only
  with a code from a device of their own.
- Call `sync`, `join`, `recover` and the other calls that use the relay on another thread than the one
  that draws the app.
- Do not call the database inside the closure of `update` or `transaction`, or wait there for another
  thread, and use the `db` that a hook is given.
- Open each file once and clone `Pari` to share it.
- Do not claim more than Pari does. A lost device keeps what it already had, and a relay can hold
  records back.

## Test it

Test the application's own code against a database in memory. Two of them with the same key and a
`MemoryRelay` are two devices:

```rust
#[test]
fn a_task_reaches_the_other_device() -> Result<(), Error> {
    let key = Key::generate()?;
    let (phone, laptop) = (Pari::in_memory(key.clone())?, Pari::in_memory(key)?);
    let mut relay = MemoryRelay::new()?;
    add_task(&phone, "Buy milk")?;

    phone.sync_with(&mut relay)?;
    laptop.sync_with(&mut relay)?;
    assert_eq!(laptop.collection::<Task>().query().count()?, 1);
    Ok(())
}
```

## Change Pari itself

- Do not change how records are stored, encrypted, merged or sent without asking the maintainer.
  Existing files and relays would stop working.
- Add a test that fails without your change. Update the README if users will notice it.
- Start commit messages with a prefix such as `feat:`, `fix:` or `docs:`. Add `!` for a breaking change.
- Run these before a push:

```sh
cargo fmt --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo clippy --locked --all-targets --no-default-features -- -D warnings
cargo test --locked --all-features
cargo test --locked
cargo test --locked --no-default-features
```

If you change `src/record.rs`, `src/value.rs` or how edits are merged, also run the
[proofs](README.md#checks).
