//! Runs a relay that devices sync through. See the README for how to set one up.

use std::net::TcpListener;
use std::path::Path;
use std::process::ExitCode;

use syncato::{RelayServer, Rights};

const USAGE: &str = "\
Usage:
  syncato-relay serve <file> [--listen <address:port>]
  syncato-relay add <file> <space> <device> --address <host:port> --link <new file>
                    [--sync-only]
  syncato-relay list <file>
  syncato-relay remove <file> <space> <device>
  syncato-relay backup <file> <new file>

`serve` creates the file if there is none, and listens on 0.0.0.0:7700 unless told otherwise.
`add` writes a link for the device to a new file. Whoever has the link can use the relay as that
device. Use it for the first device of a space, which can then add others in the app. With
`--sync-only` it is for a program without a key: it can send only unencrypted records and cannot add or
remove devices. The other commands also work while the relay is running.";

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> ExitCode {
    let args = std::env::args_os()
        .skip(1)
        .map(std::ffi::OsString::into_string);
    let result = args.collect::<std::result::Result<Vec<_>, _>>();
    let result = result.map_err(|_| "the names must be Unicode".into());
    match result.and_then(|args| run(&args.iter().map(String::as_str).collect::<Vec<_>>())) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[&str]) -> Result<()> {
    match args {
        [] | ["help" | "--help" | "-h"] | [_, "--help" | "-h"] => {
            println!("{USAGE}");
            Ok(())
        }
        // A mistyped option is no file.
        [_, file, ..] if file.starts_with('-') => Err(USAGE.into()),
        ["serve", file] => serve(file, "0.0.0.0:7700"),
        ["serve", file, "--listen", address] => serve(file, address),
        ["add", file, space, device, options @ ..] => add(file, space, device, options),
        ["list", file] => {
            for device in existing(file)?.devices()? {
                let note = match device.rights {
                    Rights::SyncOnly => "\tsync only",
                    _ => "",
                };
                println!("{}\t{}{note}", device.space, device.name);
            }
            Ok(())
        }
        ["remove", file, space, device] => {
            if !existing(file)?.remove_device(space, device)? {
                return Err(format!("there is no {device} in {space}").into());
            }
            println!("Removed {device} from {space}. It still has the records it received.");
            Ok(())
        }
        ["backup", file, copy] => {
            existing(file)?.backup(copy)?;
            println!("Copied {file} to {copy}. Protect it like the relay itself.");
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}

fn add(file: &str, space: &str, device: &str, options: &[&str]) -> Result<()> {
    let (mut address, mut link, mut rights) = (None, None, Rights::Manage);
    let mut options = options.iter();
    while let Some(option) = options.next() {
        match *option {
            "--address" => address = options.next(),
            "--link" => link = options.next(),
            "--sync-only" => rights = Rights::SyncOnly,
            _ => return Err(USAGE.into()),
        }
    }
    let (Some(address), Some(link)) = (address, link) else {
        return Err(USAGE.into());
    };
    let relay = existing(file)?;
    let first = !relay.devices()?.iter().any(|device| device.space == space);
    if let Err(e) = relay.add_device(space, device, address, rights)?.save(link) {
        // Without the link, nobody could ever use it.
        relay.remove_device(space, device)?;
        return Err(format!("{link} could not be written: {e}").into());
    }
    println!("Added {device} to {space}. Move {link} to the device and keep it secret.");
    if !first && rights == Rights::Manage {
        println!(
            "Note: {space} already has a device. This one gets no key from it, so they cannot read each \
             other's records. To share them, let that device invite this one in the app instead."
        );
    }
    Ok(())
}

fn serve(file: &str, address: &str) -> Result<()> {
    let relay = RelayServer::open(file)?;
    let listener = TcpListener::bind(address)?;
    println!("Listening on {}", listener.local_addr()?);
    match relay.serve(&listener, |e| eprintln!("{e}"))? {}
}

/// Only `serve` creates a file. Elsewhere a mistyped name would make a second relay.
fn existing(file: &str) -> Result<RelayServer> {
    if !Path::new(file).is_file() {
        return Err(format!("there is no relay in {file}").into());
    }
    Ok(RelayServer::open(file)?)
}
