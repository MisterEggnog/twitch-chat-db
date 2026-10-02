use rusqlite::Connection;
use rusqlite::Transaction;
use rusqlite::TransactionBehavior;
use std::mem::drop;
use std::path::Path;
use tokio::sync::mpsc::UnboundedReceiver;
use tracing::{Level, event};

use crate::DbTask;
use crate::Message;
use crate::SQLITE_SCHEMA;

pub fn db_tasks(db: &Path, mut tasks: UnboundedReceiver<DbTask>) {
    while let Some(task) = tasks.blocking_recv() {
        match task {
            DbTask::Write(messages) => write_messages(db, &messages),
            // Might try and send this array back to original worker with oneshot.
            DbTask::TrimMessages => todo!(),
            DbTask::Vacuum => todo!(),
        }
    }
}

pub fn write_messages(db: &Path, msgs: &[Message]) {
    event!(Level::INFO, "writing to db");

    let mut conn = Connection::open(db).expect("Unable to connect to db");
    let tns = Transaction::new(&mut conn, TransactionBehavior::Exclusive)
        .expect("failed to make transaction");

    let mut insert = tns.prepare(
            "INSERT INTO ChatMessages (PostTime, Channel, Name, Color, Message) VALUES (?, ?, ?, ?, ?);").expect("This is valid sql");

    for msg in msgs {
        let timestamp = msg.timestamp.to_rfc3339();

        insert
            .execute((&timestamp, &msg.channel, &msg.name, &msg.color, &msg.msg))
            .expect("Failed to execute SQLite insert");
    }
    drop(insert);
    tns.commit().expect("Failed to commit write");
}

pub fn init_db<P: AsRef<Path>>(db: P) -> rusqlite::Result<()> {
    let db = Connection::open(db).expect("Unable to connect to db");
    db.execute_batch(SQLITE_SCHEMA).expect("Failed to execute");

    Ok(())
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_write_messages() -> anyhow::Result<()> {
        use chrono::{Days, Utc};
        use std::sync::Arc;
        use tempfile::NamedTempFile;
        let db = NamedTempFile::new().expect("Could not get temp path");

        let test_input = [("Tom", 2), ("Dick", 4), ("Harry", 8)].map(|(n, d)| {
            (
                n,
                Utc::now()
                    .checked_add_days(Days::new(d))
                    .expect("Hopefully a few days offset should be fine"),
            )
        });

        let input: Vec<Message> = test_input
            .iter()
            .map(|(name, date)| Message {
                name: name.to_string(),
                timestamp: *date,
                ..Default::default()
            })
            .collect();

        init_db(db.path())?;
        write_messages(db.path(), &input);

        let conn = Connection::open(db)?;
        let sql = "SELECT Name, PostTime FROM ChatMessages
            ORDER BY PostTime ASC";
        let mut stmt = conn.prepare(sql)?;
        let results = stmt.query_map([], |r| r.get(0))?;
        let results: Result<Vec<Arc<str>>, _> = results.collect();
        let results = results?;

        for ((expected, _), result) in test_input.iter().zip(results) {
            assert_eq!(expected, &result.as_ref());
            // Why can't I compare &str == Arc<str>?
            // Why do I need to call as_ref on it & then dereference it?
        }

        Ok(())
    }

    #[test]
    fn dbtask_write_messages() -> anyhow::Result<()> {
        use std::iter;
        use tempfile::NamedTempFile;
        use tokio::sync::mpsc::unbounded_channel;
        let input: Vec<Message> = iter::repeat_with(Message::default).take(10).collect();

        let db = NamedTempFile::new().expect("Could not get temp path");
        init_db(db.path())?;

        let (db_send, db_recv) = unbounded_channel();
        db_send
            .send(DbTask::Write(input))
            .expect("channel should not be closed yet");
        std::mem::drop(db_send);
        db_tasks(db.path(), db_recv);

        let sql = "SELECT COUNT(*) FROM ChatMessages";
        let conn = Connection::open(db)?;
        let mut stmt = conn.prepare(sql)?;
        let result: i32 = stmt.query_one([], |r| r.get(0))?;
        assert_eq!(result, 10);

        Ok(())
    }
}
