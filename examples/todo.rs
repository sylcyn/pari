//! A small todo list that is still there the next time you run it.
//!
//! `cargo run --example todo -- "Buy milk"` adds a task. Without text it shows the list.

use std::path::Path;

use syncato::{Key, Syncato, record};

record! {
    /// Something to do.
    struct Task in "tasks" {
        title: String,
        done: bool,
        due: Option<i64>,
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Syncato::open("todo.db", example_key(Path::new("todo.key"))?)?;
    let tasks = db.collection::<Task>();
    db.on_change(|_, change| println!("{:?}: {}", change.kind, change.id));

    if let Some(title) = std::env::args().nth(1) {
        tasks.add(&Task {
            title,
            done: false,
            due: None,
        })?;
    }

    let open = tasks
        .query()
        .filter(|t| !t.done)
        .order_by(|t| (t.due.is_none(), t.due))
        .to_vec()?;
    for task in &open {
        println!("[ ] {}", task.title);
    }
    println!("{} to do", open.len());
    Ok(())
}

/// For this example only. An app keeps its key in the system's keychain, not in a file beside the
/// data that it protects.
fn example_key(path: &Path) -> Result<Key, Box<dyn std::error::Error>> {
    if !path.exists() {
        std::fs::write(path, Key::generate()?.as_bytes())?;
    }
    Ok(Key::from_bytes(
        std::fs::read(path)?.as_slice().try_into()?,
    )?)
}
