use rusqlite::Connection;
use std::fs::remove_file;
use std::io::ErrorKind;

const SQLITE_DB: &str = "/tmp/message.db";

fn main() {
    if let Err(e) = remove_file(SQLITE_DB) {
        if e.kind() != ErrorKind::NotFound {
            panic!("Failed to remove file for reason {}", e);
        }
    }

    let db = Connection::open(SQLITE_DB).expect("Unable to connect to db");
    db.execute_batch(include_str!("../schema.sql"))
        .expect("Failed to execute");
}
