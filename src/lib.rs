use rusqlite::Connection;
use rusqlite::Transaction;
use rusqlite::TransactionBehavior;
use std::env;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::time::{interval, sleep};
use tracing::{Level, event};
use twitch_irc::login::StaticLoginCredentials;
use twitch_irc::message::ServerMessage;
use twitch_irc::{ClientConfig, SecureTCPTransport, TwitchIRCClient};

type TwitchClient = TwitchIRCClient<SecureTCPTransport, StaticLoginCredentials>;

const SQLITE_DB: &str = "/tmp/message.db";

/// Based on format used with <https://github.com/Kam1k4dze/SubChat>
#[derive(Debug)]
struct Message {
    timestamp: String,
    channel: String,
    name: String,
    color: Option<u32>,
    msg: String,
}

fn write_messages(msgs: &[Message]) {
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

// (Visual) test that program has not started sleeping.
// This does work
// This will not be in the final program
async fn tick() {
    use chrono::Utc;
    let minutes_per_check = 1;
    let start_time = Utc::now();
    let mut interval = interval(Duration::from_mins(minutes_per_check));
    let mut time_passed = 0;
    loop {
        interval.tick().await;
        let current = Utc::now().signed_duration_since(start_time);
        eprintln!("tick: {} min(s) passed", time_passed);
        eprintln!("Minutes since start {}", current.num_minutes());
        time_passed += minutes_per_check;
    }
}

pub fn main_int() {
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("Failed to build runtime");
    let (tx, rx) = oneshot::channel();

    let channel_name = env::var("CHANNEL").expect("Must pass channel name in `CHANNEL`");

    runtime.spawn(async move {
        let config = ClientConfig::default();
        let (incoming, client) = TwitchClient::new(config);
        client.join(channel_name).expect("Failed to join channel");
        tx.send(incoming).expect("Failed to send recv");

        tokio::select! {
            _ = sleep(Duration::from_hours(48)) => (),
            _ = tick() => (),
        };
    });
    let mut recv = rx.blocking_recv().expect("Failed to receive recv");
    let mut message_array = Vec::with_capacity(15);

    while let Some(msg) = recv.blocking_recv() {
        if let ServerMessage::Privmsg(msg) = msg {
            let timestamp = msg.server_timestamp.to_rfc3339();
            let color = msg
                .name_color
                .map(|c| (c.r as u32) << 16 | (c.g as u32) << 8 | (c.b as u32));
            event!(Level::DEBUG, "{:x?} {:x?}", msg.name_color, color);
            message_array.push(Message {
                timestamp,
                channel: msg.channel_login,
                name: msg.sender.name,
                color,
                msg: msg.message_text,
            });
        }
        if message_array.len() == message_array.capacity() {
            write_messages(&message_array);
            message_array.clear();
        }
    }
    if !message_array.is_empty() {
        write_messages(&message_array);
    }
}
