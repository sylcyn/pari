//! What the tests with a real relay share.

use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};

use syncato::{Key, RelayServer, Syncato, record};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

record! { struct Name in "names" {} }

/// A folder that goes away with the test, or with the build folder if a relay still uses it.
pub struct Folder(PathBuf);

impl Folder {
    pub fn new() -> Result<Self> {
        let name = format!(
            "syncato-relay-{}",
            Syncato::in_memory(Key::none())?
                .collection()
                .add(&Name {})?
        );
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        std::fs::create_dir(&path)?;
        Ok(Self(path))
    }

    pub fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
    }
}

/// Serves until the test program ends.
pub fn serve(file: &Path) -> Result<(RelayServer, SocketAddr)> {
    let server = RelayServer::open(file)?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    let serving = server.clone();
    std::thread::spawn(move || serving.serve(&listener, |e| eprintln!("{e}")).map(drop));
    Ok((server, address))
}
