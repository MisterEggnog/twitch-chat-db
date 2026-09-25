use rusqlite::Connection;
use std::fs::remove_file;
use std::io::ErrorKind;

use twitch_chat_db::{SQLITE_DB, SQLITE_SCHEMA, db};

fn main() -> anyhow::Result<()> {
    if let Err(e) = remove_file(SQLITE_DB) {
        if e.kind() != ErrorKind::NotFound {
            panic!("Failed to remove file for reason {}", e);
        }
    }

    db::init_db(SQLITE_DB)?;

    Ok(())
}
