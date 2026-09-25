use rusqlite::Connection;
use rusqlite::Transaction;
use rusqlite::TransactionBehavior;
use std::path::Path;
use tracing::{Level, event};

use crate::Message;
use crate::SQLITE_DB;
use crate::SQLITE_SCHEMA;
use tokio::sync::mpsc::UnboundedReceiver;

pub fn db_tasks(mut tasks: UnboundedReceiver<Vec<Message>>) {
    while let Some(messages) = tasks.blocking_recv() {
        write_messages(&messages);
        // Might try and send this array back to original worker with oneshot.
    }
}

pub fn write_messages(msgs: &[Message]) {
    event!(Level::INFO, "writing to db");

    let mut db = Connection::open(SQLITE_DB).expect("Unable to connect to db");
    let tns = Transaction::new(&mut db, TransactionBehavior::Exclusive)
        .expect("failed to make transaction");
    for msg in msgs {
        let timestamp = msg.timestamp.to_rfc3339();

        tns.execute(
            "INSERT INTO ChatMessages (PostTime, Channel, Name, Color, Message) VALUES (?, ?, ?, ?, ?);",
            (&timestamp, &msg.channel, &msg.name, &msg.color, &msg.msg),
        )
        .expect("Failed to execute SQLite insert");
    }
    tns.commit().expect("Failed to commit write");
}

pub fn init_db<P: AsRef<Path>>(db: P) -> rusqlite::Result<()> {
    let db = Connection::open(db).expect("Unable to connect to db");
    db.execute_batch(SQLITE_SCHEMA).expect("Failed to execute");

    Ok(())
}
