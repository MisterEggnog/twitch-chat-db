use rusqlite::Connection;
use rusqlite::Transaction;
use rusqlite::TransactionBehavior;
use tracing::{Level, event};

use crate::Message;
use crate::SQLITE_DB;

pub fn write_messages(msgs: &[Message]) {
    event!(Level::INFO, "writing to db");

    let mut db = Connection::open(SQLITE_DB).expect("Unable to connect to db");
    let tns = Transaction::new(&mut db, TransactionBehavior::Exclusive)
        .expect("failed to make transaction");
    for msg in msgs {
        tns.execute(
            "INSERT INTO ChatMessages (PostTime, Channel, Name, Color, Message) VALUES (?, ?, ?, ?, ?);",
            (&msg.timestamp, &msg.channel, &msg.name, &msg.color, &msg.msg),
        )
        .expect("Failed to execute SQLite insert");
    }
    tns.commit().expect("Failed to commit write");
}
