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
            DbTask::TrimMessages => trim_messages(db).expect("Failure while trimming"),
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

fn trim_messages(db: &Path) -> rusqlite::Result<()> {
    event!(Level::INFO, "Trimming messages older than 48 hours");

    // I would like to be able to customize the number of hours in the code
    // I don't how I could pass in the number of hours in the query.
    let sql = "DELETE FROM ChatMessages
        WHERE PostTime < datetime('now', '-48 hours')";

    let mut conn = Connection::open(db)?;
    let tns = Transaction::new(&mut conn, TransactionBehavior::Exclusive)?;
    tns.execute(sql, ())?;
    tns.commit()?;

    Ok(())
}

pub fn init_db<P: AsRef<Path>>(db: P) -> rusqlite::Result<()> {
    let db = Connection::open(db)?;

    if !has_chat_message_table(&db)? {
        db.execute_batch(SQLITE_SCHEMA)?;
    }

    Ok(())
}

pub fn check_database(db: &Path) -> anyhow::Result<()> {
    use anyhow::Context;
    use rusqlite::OpenFlags;
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY)?;

    let table_exists = has_chat_message_table(&conn).context("Not a valid sqlite database")?;
    if !table_exists {
        event!(
            Level::ERROR,
            "Database file does not have a defined ChatMessages table. Run `meh` to init the database"
        );
        anyhow::bail!("Database does not have ChatMessages table");
    }

    Ok(())
}

fn has_chat_message_table(conn: &Connection) -> rusqlite::Result<bool> {
    let schema_count: i32 = conn.query_one(
        "SELECT COUNT(*) FROM sqlite_schema WHERE tbl_name = 'ChatMessages'",
        (),
        |r| r.get(0),
    )?;
    Ok(schema_count == 1)
}

#[cfg(test)]
mod test {
    use super::*;

    use chrono::{DateTime, Days, Utc};
    use std::fs;
    use std::iter;
    use std::mem::drop;
    use tempfile::NamedTempFile;
    use tokio::sync::mpsc::unbounded_channel;

    fn get_names_in_db(db: &Path) -> rusqlite::Result<Vec<String>> {
        let conn = Connection::open(db)?;
        let sql = "SELECT Name, PostTime FROM ChatMessages
            ORDER BY PostTime ASC";
        let mut stmt = conn.prepare(sql)?;
        let results = stmt.query_map([], |r| r.get(0))?;
        results.collect()
    }

    fn get_count_in_db(db: &Path) -> rusqlite::Result<i32> {
        let sql = "SELECT COUNT(*) FROM ChatMessages";
        let conn = Connection::open(db)?;
        let mut stmt = conn.prepare(sql)?;
        stmt.query_one([], |r| r.get(0))
    }

    #[test]
    fn test_write_messages() -> anyhow::Result<()> {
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

        let results = get_names_in_db(db.path())?;

        for ((expected, _), result) in test_input.iter().zip(results) {
            assert_eq!(expected, &result);
        }

        Ok(())
    }

    #[test]
    fn dbtask_write_messages() -> anyhow::Result<()> {
        let input: Vec<Message> = iter::repeat_with(Message::default).take(10).collect();

        let db = NamedTempFile::new().expect("Could not get temp path");
        init_db(db.path())?;

        let (db_send, db_recv) = unbounded_channel();
        db_send
            .send(DbTask::Write(input))
            .expect("channel should not be closed yet");
        drop(db_send);
        db_tasks(db.path(), db_recv);

        let result = get_count_in_db(db.path())?;
        assert_eq!(result, 10);

        Ok(())
    }

    fn trim_data() -> Vec<Message> {
        let unix_epoch =
            DateTime::from_timestamp_millis(0).expect("Timestamp 0 milliseconds is valid datetime");
        let old_messages = iter::repeat_n(
            Message {
                timestamp: unix_epoch,
                ..Default::default()
            },
            5,
        );
        let name = "foo".to_string();
        let new_messages = iter::repeat_n(
            Message {
                name,
                timestamp: Utc::now(),
                ..Default::default()
            },
            5,
        );
        iter::chain(old_messages, new_messages).collect()
    }

    #[test]
    fn trim_messages_removes_ancient_msgs() -> anyhow::Result<()> {
        let messages = trim_data();
        let db = NamedTempFile::new()?;
        init_db(db.path())?;
        write_messages(db.path(), &messages);

        trim_messages(db.path())?;

        let results = get_names_in_db(db.path())?;
        for name in results {
            assert_eq!(name, "foo");
        }

        Ok(())
    }

    #[test]
    fn dbtask_trims_messages() -> anyhow::Result<()> {
        let messages = trim_data();
        let db = NamedTempFile::new()?;
        init_db(db.path())?;
        write_messages(db.path(), &messages);

        let (db_send, db_recv) = unbounded_channel();
        db_send
            .send(DbTask::TrimMessages)
            .expect("channel should not be closed yet");
        drop(db_send);
        db_tasks(db.path(), db_recv);

        let result = get_count_in_db(db.path())?;
        assert_eq!(result, 5);

        Ok(())
    }

    #[test]
    fn check_database_valid() -> anyhow::Result<()> {
        let db = NamedTempFile::new()?;
        init_db(db.path())?;

        assert!(check_database(db.path()).is_ok());

        Ok(())
    }

    #[test]
    fn check_database_err_if_not_db_file() -> anyhow::Result<()> {
        let db = NamedTempFile::new()?;
        fs::write(db.path(), "This file is not real")?;

        assert!(check_database(db.path()).is_err());

        Ok(())
    }

    #[test]
    fn check_database_err_for_wrong_schema() -> anyhow::Result<()> {
        let db = NamedTempFile::new()?;

        assert!(check_database(db.path()).is_err());

        Ok(())
    }

    #[test]
    fn init_db_does_nothing_twice() -> anyhow::Result<()> {
        let db = NamedTempFile::new()?;

        init_db(db.path()).expect("Should not fail the first time");
        init_db(db.path()).expect("Should not fail on a second run");

        Ok(())
    }
}
