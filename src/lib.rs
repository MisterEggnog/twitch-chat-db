use std::env;
use std::mem;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::{interval, sleep};
use tracing::{Level, event};
use twitch_irc::login::StaticLoginCredentials;
use twitch_irc::message::ServerMessage;
use twitch_irc::{ClientConfig, SecureTCPTransport, TwitchIRCClient};

mod db;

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

async fn process_messages(
    mut recv: UnboundedReceiver<ServerMessage>,
    db_tasks: UnboundedSender<Vec<Message>>,
) {
    let mut message_array = Vec::with_capacity(15);

    while let Some(msg) = recv.recv().await {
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
            let package = mem::replace(&mut message_array, Vec::with_capacity(15));
            // TODO Use a oneshot to return this array
            if db_tasks.send(package).is_err() {
                return;
            }
        }
    }
    if !message_array.is_empty() {
        let _ = db_tasks.send(message_array);
        //db::write_messages(&message_array);
    }
}

pub fn main_int() {
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("Failed to build runtime");
    let (db_send, db_recv) = unbounded_channel();

    let channel_name = env::var("CHANNEL").expect("Must pass channel name in `CHANNEL`");

    runtime.spawn(async move {
        let config = ClientConfig::default();
        let (incoming, client) = TwitchClient::new(config);
        client.join(channel_name).expect("Failed to join channel");

        let processing = tokio::spawn(async { process_messages(incoming, db_send).await });

        tokio::select! {
            _ = sleep(Duration::from_hours(48)) => (),
            _ = tick() => (),
        };

        let _ = processing.await;
    });

    db::db_tasks(db_recv);
}
