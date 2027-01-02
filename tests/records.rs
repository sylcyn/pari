//! Records, queries and hooks.
#![allow(missing_docs)]

use std::sync::{Arc, Mutex};

use pari::{ChangeKind, Error, Id, Key, Pari, Record, Stored, Value, record};

type Result<T = ()> = std::result::Result<T, Error>;

record! {
    #[derive(Clone, Debug, PartialEq)]
    pub struct Task in "tasks" {
        pub title: String,
        pub done: bool,
        pub due: Option<i64>,
        pub priority: u8,
        pub tags: Vec<String>,
        pub hours: f64,
        pub parent: Option<Id>,
    }
}

fn task(title: &str) -> Task {
    Task {
        title: title.into(),
        done: false,
        due: None,
        priority: 0,
        tags: vec![],
        hours: 0.0,
        parent: None,
    }
}

fn db() -> Result<Pari> {
    Pari::in_memory(Key::generate()?)
}

#[test]
fn a_record_reads_back_as_it_was_saved() -> Result {
    let tasks = db()?.collection::<Task>();
    let parent = tasks.add(&task("Shop"))?;
    let saved = Task {
        due: Some(-5),
        priority: 255,
        tags: vec!["home".into(), "é".into()],
        hours: 0.25,
        parent: Some(parent),
        ..task("Buy milk")
    };
    let id = tasks.add(&saved)?;
    let item = tasks.get(id)?.ok_or(Error::NotFound(id))?;
    assert_eq!((item.id(), item.into_inner()), (id, saved));
    assert_eq!(id.to_string().parse::<Id>()?, id);
    assert!(matches!(
        "+1".repeat(16).parse::<Id>(),
        Err(Error::InvalidId)
    ));
    Ok(())
}

#[test]
fn a_saved_form_keeps_what_was_changed_meanwhile() -> Result {
    let tasks = db()?.collection::<Task>();
    let id = tasks.add(&task("Buy milk"))?;
    let mut form = tasks.get(id)?.ok_or(Error::NotFound(id))?;
    tasks.update(id, |t| t.title = "Buy oat milk".into())?;
    form.done = true;
    tasks.save(&mut form)?;
    // A second save sends only what changed since the first.
    tasks.update(id, |t| t.done = false)?;
    form.priority = 3;
    tasks.save(&mut form)?;

    let now = tasks.get(id)?.ok_or(Error::NotFound(id))?;
    assert_eq!(
        (now.title.as_str(), now.done, now.priority),
        ("Buy oat milk", false, 3)
    );
    Ok(())
}

#[test]
fn queries_filter_then_sort_then_skip_then_take() -> Result {
    let tasks = db()?.collection::<Task>();
    for (title, priority, due) in [
        ("a", 1, Some(9)),
        ("b", 2, None),
        ("c", 2, Some(1)),
        ("d", 1, Some(9)),
    ] {
        tasks.add(&Task {
            due,
            priority,
            ..task(title)
        })?;
    }
    tasks.add(&Task {
        done: true,
        ..task("done")
    })?;
    let titles = |query: pari::Query<'_, Task>| -> Result<String> {
        Ok(query.to_vec()?.iter().map(|t| t.title.as_str()).collect())
    };
    let lowest = 1; // A filter can borrow from the caller.
    let open = || {
        tasks
            .query()
            .filter(|t| !t.done)
            .filter(|t| t.priority >= lowest)
    };

    assert_eq!(titles(open())?, "abcd", "oldest first");
    assert_eq!(titles(open().order_by(|t| t.due))?, "bcad");
    assert_eq!(
        titles(open().order_by(|t| (t.due.is_none(), t.due)))?,
        "cadb"
    );
    let sorted = || {
        open()
            .order_by_desc(|t| t.priority)
            .then_by(|t| t.due)
            .then_by_desc(pari::Item::id)
    };
    assert_eq!(titles(sorted())?, "bcda");
    assert_eq!(titles(sorted().take(2).skip(1))?, "cd");
    assert_eq!(titles(sorted().order_by(|t| t.title.clone()))?, "abcd");
    assert_eq!(
        sorted()
            .skip(2)
            .first()?
            .map(|t| t.title.clone())
            .as_deref(),
        Some("d")
    );
    assert_eq!(
        (
            sorted().count()?,
            sorted().take(3).count()?,
            sorted().skip(3).count()?
        ),
        (4, 3, 1)
    );
    assert!(tasks.query().take(0).first()?.is_none());
    Ok(())
}

#[test]
fn the_trash_can_be_undone_and_deleting_forever_cannot() -> Result {
    let tasks = db()?.collection::<Task>();
    let id = tasks.add(&task("Buy milk"))?;
    let mut form = tasks.get(id)?.ok_or(Error::NotFound(id))?;

    tasks.trash(id)?;
    assert!(tasks.get(id)?.is_none());
    assert_eq!(
        (tasks.query().count()?, tasks.query().in_trash().count()?),
        (0, 1)
    );
    assert!(matches!(
        tasks.update(id, |t| t.done = true),
        Err(Error::NotFound(_))
    ));
    form.done = true;
    tasks.save(&mut form)?;
    tasks.restore(id)?;
    assert!(
        tasks
            .get(id)?
            .is_some_and(|t| t.done && t.title == "Buy milk")
    );

    tasks.delete_forever(id)?;
    assert!(tasks.get(id)?.is_none());
    assert_eq!(
        (tasks.query().count()?, tasks.query().in_trash().count()?),
        (0, 0)
    );
    form.done = false;
    for gone in [
        tasks.save(&mut form),
        tasks.restore(id),
        tasks.trash(id),
        tasks.delete_forever(id),
    ] {
        assert!(matches!(gone, Err(Error::NotFound(found)) if found == id));
    }
    Ok(())
}

#[test]
fn hooks_hear_about_each_real_change_once_it_is_saved() -> Result {
    let db = db()?;
    let tasks = db.collection::<Task>();
    let heard = Arc::new(Mutex::new(Vec::new()));
    let list = heard.clone();
    db.on_change(move |db, change| {
        let found = db
            .collection::<Task>()
            .get(change.id)
            .is_ok_and(|item| item.is_some());
        if let Ok(mut list) = list.lock() {
            list.push((change.collection.clone(), change.kind, found));
        }
    });
    let id = tasks.add(&task("Buy milk"))?;
    tasks.update(id, |t| t.done = true)?;
    tasks.update(id, |t| t.done = true)?;
    tasks.restore(id)?;
    tasks.trash(id)?;
    tasks.trash(id)?;
    tasks.restore(id)?;
    tasks.delete_forever(id)?;
    assert!(tasks.trash(id).is_err());

    let expected = [
        (ChangeKind::Added, true),
        (ChangeKind::Updated, true),
        (ChangeKind::Trashed, false),
        (ChangeKind::Restored, true),
        (ChangeKind::Deleted, false),
    ];
    let heard = heard.lock().map(|list| list.clone()).unwrap_or_default();
    assert_eq!(
        heard,
        expected.map(|(kind, found)| ("tasks".to_owned(), kind, found))
    );
    Ok(())
}

#[test]
fn using_the_database_inside_an_edit_is_an_error_and_a_panic_changes_nothing() -> Result {
    let tasks = db()?.collection::<Task>();
    let id = tasks.add(&task("Buy milk"))?;
    tasks.update(id, |t| {
        t.done = matches!(tasks.get(id), Err(Error::Busy))
            && matches!(tasks.add(&task("Another")), Err(Error::Busy));
    })?;
    assert!(tasks.get(id)?.is_some_and(|t| t.done));

    let other = tasks.clone();
    let died = std::thread::spawn(move || {
        other.update(id, |t| {
            t.title = "half".into();
            let nothing: [u8; 0] = [];
            t.priority = nothing[t.tags.len()];
        })
    });
    assert!(died.join().is_err());
    assert!(tasks.get(id)?.is_some_and(|t| t.title == "Buy milk"));
    Ok(())
}

mod newer {
    pari::record! {
        pub struct Task in "tasks" { pub title: String, pub colour: String, pub starred: bool }
    }
}

#[test]
fn versions_of_an_app_can_share_records() -> Result {
    let db = db()?;
    let (old, new) = (db.collection::<Task>(), db.collection::<newer::Task>());
    let id = new.add(&newer::Task {
        title: "x".into(),
        colour: "red".into(),
        starred: true,
    })?;
    // The old version does not know the colour. The new one never saved the tags.
    old.update(id, |t| t.title = format!("{}{}", t.title, t.tags.len()))?;
    let item = new.get(id)?.ok_or(Error::NotFound(id))?;
    assert_eq!(
        (item.title.as_str(), item.colour.as_str(), item.starred),
        ("x0", "red", true)
    );
    Ok(())
}

mod changed {
    pari::record! { pub struct Task in "tasks" { pub title: i64 } }
    pari::record! { pub struct Note in "notes" { pub title: String } }
}

#[test]
fn a_changed_type_is_an_error_and_collections_are_separate() -> Result {
    let db = db()?;
    let id = db.collection::<Task>().add(&task("Buy milk"))?;
    let changed = db.collection::<changed::Task>();
    assert!(matches!(changed.get(id), Err(Error::WrongType { field, .. }) if field == "title"));
    assert!(changed.query().to_vec().is_err());

    let notes = db.collection::<changed::Note>();
    assert!(notes.get(id)?.is_none());
    assert_eq!(notes.query().count()?, 0);
    assert!(matches!(notes.delete_forever(id), Err(Error::NotFound(_))));
    Ok(())
}

#[test]
fn a_record_that_is_too_large_is_refused_and_the_old_one_stays() -> Result {
    let tasks = db()?.collection::<Task>();
    let id = tasks.add(&task("Buy milk"))?;
    let long = "x".repeat(pari::MAX_RECORD_BYTES);
    assert!(matches!(tasks.add(&task(&long)), Err(Error::TooLarge)));
    assert!(matches!(
        tasks.update(id, |t| t.title = long),
        Err(Error::TooLarge)
    ));
    assert_eq!(tasks.query().to_vec()?.len(), 1);
    assert!(tasks.get(id)?.is_some_and(|t| t.title == "Buy milk"));
    Ok(())
}

struct Reserved;

impl Record for Reserved {
    const COLLECTION: &'static str = "tasks";

    fn fields(&self) -> Vec<(&'static str, Value)> {
        vec![("$trashed", Value::Bool(true))]
    }

    fn load(_: &Stored<'_>) -> Result<Self> {
        Ok(Self)
    }
}

#[test]
fn reserved_field_names_are_refused() -> Result {
    let added = db()?.collection::<Reserved>().add(&Reserved);
    assert!(matches!(added, Err(Error::InvalidName(_))));
    Ok(())
}

mod keywords {
    pari::record! { pub struct Task in "tasks" { pub r#type: String, pub parent: Option<pari::Id> } }
}

struct ByHand(String);

impl Record for ByHand {
    const COLLECTION: &'static str = "tasks";

    fn fields(&self) -> Vec<(&'static str, Value)> {
        vec![("type", Value::Text(self.0.clone()))]
    }

    fn load(stored: &Stored<'_>) -> Result<Self> {
        stored.get("type").map(Self)
    }
}

#[test]
fn a_name_that_is_a_keyword_is_stored_without_its_mark() -> Result {
    let db = db()?;
    let marked = db.collection::<keywords::Task>();
    let plain = db.collection::<ByHand>();
    let id = plain.add(&ByHand("a".into()))?;
    marked.update(id, |t| t.r#type.push('b'))?;
    assert!(plain.get(id)?.is_some_and(|t| t.0 == "ab"));
    assert!(
        marked.get(id)?.is_some_and(|t| t.parent.is_none()),
        "a new link is empty"
    );
    Ok(())
}

#[test]
fn a_full_record_can_still_go_to_the_trash_and_back() -> Result {
    let tasks = db()?.collection::<ByHand>();
    // Format, ID, deleted, collection, count, name, time, device, type and length.
    let full = pari::MAX_RECORD_BYTES - (1 + 16 + 1 + 9 + 4 + 8 + 8 + 16 + 5);
    assert!(matches!(
        tasks.add(&ByHand("x".repeat(full + 1))),
        Err(Error::TooLarge)
    ));
    let id = tasks.add(&ByHand("x".repeat(full)))?;
    tasks.trash(id)?;
    tasks.restore(id)?;
    assert!(tasks.get(id)?.is_some_and(|t| t.0.len() == full));
    assert!(matches!(
        tasks.update(id, |t| t.0.push('x')),
        Err(Error::TooLarge)
    ));
    Ok(())
}

#[test]
fn a_transaction_saves_everything_or_nothing() -> Result {
    let db = db()?;
    let tasks = db.collection::<Task>();
    let heard = Arc::new(Mutex::new(Vec::new()));
    let list = heard.clone();
    db.on_change(move |db, change| {
        // By now all of it is saved.
        let count = db.collection::<Task>().query().count().unwrap_or(99);
        if let Ok(mut list) = list.lock() {
            list.push((change.id, change.kind, count));
        }
    });
    let old = tasks.add(&task("old"))?;
    let (first, second) = db.transaction(|tx| {
        let first = tx.add(&task("first"))?;
        let second = tx.add(&Task {
            parent: Some(first),
            ..task("second")
        })?;
        tx.update::<Task>(first, |t| t.priority = 1)?;
        let mut item = tx.get::<Task>(first)?.ok_or(Error::NotFound(first))?;
        assert_eq!(item.priority, 1);
        item.done = true;
        tx.save(&item)?;
        tx.trash::<Task>(old)?;
        Ok((first, second))
    })?;
    let saved = tasks.get(first)?.ok_or(Error::NotFound(first))?;
    assert_eq!((saved.priority, saved.done), (1, true));
    let kinds = [
        (old, ChangeKind::Added, 1),
        (first, ChangeKind::Added, 2),
        (second, ChangeKind::Added, 2),
        (first, ChangeKind::Updated, 2),
        (first, ChangeKind::Updated, 2),
        (old, ChangeKind::Trashed, 2),
    ];
    let heard = || heard.lock().map(|list| list.clone()).unwrap_or_default();
    assert_eq!(heard(), kinds);

    // An error, also from the app, undoes all of it. One that the app handles undoes only its step.
    for deleted in [first, Id::from_bytes([9; 16])] {
        let result = db.transaction(|tx| {
            tx.add(&task("lost"))?;
            tx.restore::<Task>(old)?;
            tx.delete_forever::<Task>(deleted)?;
            Err::<(), _>(Error::InvalidId)
        });
        assert!(result.is_err());
    }
    let panics = std::panic::AssertUnwindSafe(|| {
        db.transaction(|tx| {
            let id = tx.add(&task("lost"))?;
            assert!(tx.get::<Task>(id)?.is_none(), "on purpose");
            Ok(())
        })
    });
    assert!(std::panic::catch_unwind(panics).is_err());
    assert_eq!((tasks.query().count()?, heard().len()), (2, 6));
    let large = Task {
        tags: vec!["x".repeat(pari::MAX_RECORD_BYTES)],
        ..task("large")
    };
    db.transaction(|tx| {
        assert!(matches!(tx.add(&large), Err(Error::TooLarge)));
        tx.add(&task("small"))
    })?;
    assert_eq!(tasks.query().count()?, 3);
    let inside = db.transaction(|_| tasks.query().count());
    assert!(matches!(inside, Err(Error::Busy)));
    Ok(())
}

#[test]
fn a_name_always_leads_to_the_same_record() -> Result {
    let db = db()?;
    let tasks = db.collection::<Task>();
    let inbox = tasks.get_or_add("inbox", &task("Inbox"))?;
    tasks.update(inbox.id(), |t| t.title = "Mine".into())?;
    let again = tasks.get_or_add("inbox", &task("Inbox"))?;
    assert_eq!((again.id(), again.title.as_str()), (inbox.id(), "Mine"));
    let other = tasks.get_or_add("other", &task("Other"))?;
    assert_ne!(other.id(), inbox.id());
    assert_eq!(tasks.query().count()?, 2);

    // Not silently a new one when it is in the trash or gone.
    tasks.trash(inbox.id())?;
    let missing = |result| matches!(result, Err(Error::NotFound(id)) if id == inbox.id());
    assert!(missing(tasks.get_or_add("inbox", &task("Inbox"))));
    db.transaction(|tx| {
        assert!(missing(tx.get_or_add("inbox", &task("Inbox"))));
        Ok(())
    })?;
    tasks.restore(inbox.id())?;
    assert_eq!(tasks.get_or_add("inbox", &task("Inbox"))?.title, "Mine");
    tasks.delete_forever(inbox.id())?;
    assert!(missing(tasks.get_or_add("inbox", &task("Inbox"))));
    Ok(())
}

#[test]
fn a_transaction_finds_what_it_has_changed() -> Result {
    let db = db()?;
    let tasks = db.collection::<Task>();
    let project = tasks.add(&task("project"))?;
    let child = Task {
        parent: Some(project),
        ..task("child")
    };
    tasks.add(&child)?;
    let trashed = db.transaction(|tx| {
        tx.add(&child)?;
        let children = tx.query::<Task>().filter(|t| t.parent == Some(project));
        let children = children.to_vec()?;
        for child in &children {
            tx.trash::<Task>(child.id())?;
        }
        tx.trash::<Task>(project)?;
        assert_eq!(tx.query::<Task>().count()?, 0);
        assert_eq!(tx.query::<Task>().in_trash().count()?, 3);
        Ok(children.len())
    })?;
    assert_eq!((trashed, tasks.query().in_trash().count()?), (2, 3));

    let undone = db.transaction(|tx| {
        tx.restore::<Task>(project)?;
        assert!(tx.query::<Task>().first()?.is_some());
        Err::<(), _>(Error::InvalidId)
    });
    assert!(undone.is_err());
    assert_eq!(tasks.query().count()?, 0);
    Ok(())
}

mod links {
    use super::*;

    record! { pub struct One in "links" { pub to: Option<Id> } }
    record! { pub struct Many in "links" { pub to: Vec<Id> } }
    record! { pub struct Raw in "links" { pub to: Vec<u8> } }

    #[test]
    fn a_record_can_point_to_several_and_to_one_before_that() -> Result {
        let db = db()?;
        let (a, b) = (Id::from_bytes([1; 16]), Id::from_bytes([2; 16]));
        let many = db.collection::<Many>();
        let id = many.add(&Many { to: vec![b, a, b] })?;
        let links =
            |id| -> std::result::Result<_, Error> { Ok(many.get(id)?.map(|m| m.to.clone())) };
        assert_eq!(links(id)?, Some(vec![b, a, b]));
        many.update(id, |m| m.to.clear())?;
        assert_eq!(links(id)?, Some(vec![]));

        for (to, expected) in [(None, vec![]), (Some(a), vec![a])] {
            let id = db.collection().add(&One { to })?;
            assert_eq!(links(id)?, Some(expected));
        }
        let id = db.collection().add(&Raw { to: vec![1; 17] })?;
        assert!(links(id).is_err());
        Ok(())
    }
}
