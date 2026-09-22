use std::env;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::{interval, sleep};
use twitch_irc::login::StaticLoginCredentials;
use twitch_irc::{ClientConfig, SecureTCPTransport, TwitchIRCClient};

mod db;
mod sync;

type TwitchClient = TwitchIRCClient<SecureTCPTransport, StaticLoginCredentials>;

const SQLITE_DB: &str = "/tmp/message.db";
const MSG_BUFFER_SIZE: usize = 15;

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

        let processing = tokio::spawn(async { sync::process_messages(incoming, db_send).await });

        tokio::select! {
            _ = sleep(Duration::from_hours(48)) => (),
            _ = tick() => (),
        };

        let _ = processing.await;
    });

    db::db_tasks(db_recv);
}
