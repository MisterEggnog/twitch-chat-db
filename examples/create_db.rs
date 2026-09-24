use rusqlite::Connection;
use std::fs::remove_file;
use std::io::ErrorKind;

use twitch_chat_db::{SQLITE_DB, SQLITE_SCHEMA};

fn main() {
    if let Err(e) = remove_file(SQLITE_DB) {
        if e.kind() != ErrorKind::NotFound {
            panic!("Failed to remove file for reason {}", e);
        }
    }

    let db = Connection::open(SQLITE_DB).expect("Unable to connect to db");
    db.execute_batch(SQLITE_SCHEMA).expect("Failed to execute");
}
