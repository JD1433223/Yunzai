use std::{env, ffi::OsString, io, path::PathBuf};
use trss_rust_plugins::snapshot;

fn usage() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "usage: migrate-ai-chat <legacy-plugin-directory> <new-directory> <bot-qq-id> [--billing-file PATH] [--voice-file PATH]",
    )
}
fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let path = |value: Option<OsString>| value.map(PathBuf::from).ok_or_else(usage);
    let src = path(args.next())?;
    let dst = path(args.next())?;
    let bot = args
        .next()
        .and_then(|v| v.to_str()?.parse::<u64>().ok())
        .ok_or_else(usage)?;
    let (mut billing, mut voice) = (None, None);
    while let Some(flag) = args.next() {
        match flag.to_str() {
            Some("--billing-file") if billing.is_none() => billing = Some(path(args.next())?),
            Some("--voice-file") if voice.is_none() => voice = Some(path(args.next())?),
            _ => return Err(usage()),
        }
    }
    let result = snapshot::take(&src, &dst, bot, billing.as_deref(), voice.as_deref())?;
    println!(
        "Snapshot ready: {} SQLite database(s), {} other file(s). No services started.",
        result.databases, result.files
    );
    Ok(())
}
