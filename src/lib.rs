//! This library is intended for internal purposes
use chrono::{DateTime, Utc};
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::OnceLock;
use tokio::runtime::Builder;
use tokio::signal::ctrl_c;
use tokio::sync::mpsc::unbounded_channel;
use tokio_util::sync::CancellationToken;
use tracing::{Level, event};
use twitch_irc::login::StaticLoginCredentials;
use twitch_irc::message::PrivmsgMessage;
use twitch_irc::{ClientConfig, SecureTCPTransport, TwitchIRCClient};

pub mod config;
pub mod db;
mod sync;

type TwitchClient = TwitchIRCClient<SecureTCPTransport, StaticLoginCredentials>;

const MSG_BUFFER_SIZE: usize = cfg_select! {
    debug_assertions => 15,
    _ => 50,
};
const ASYNC_THREADS: usize = 2;

pub const SQLITE_DB: &str = "/tmp/message.db";
pub const CONFIG_FILE: &str = "twitch_chat_db.toml";
pub const SQLITE_SCHEMA: &str = include_str!("../schema.sql");

static CONFIG: OnceLock<config::Configuration> = OnceLock::new();

/// Since oncelock.get_or_default is not a thing
#[inline]
fn config_get() -> &'static config::Configuration {
    CONFIG.get_or_init(Default::default)
}

/// Based on format used with <https://github.com/Kam1k4dze/SubChat>
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Message {
    timestamp: DateTime<Utc>,
    channel: String,
    name: String,
    color: Option<u32>,
    msg: String,
}

impl Message {
    pub fn new(msg: PrivmsgMessage) -> Self {
        let color = msg
            .name_color
            .map(|c| (c.r as u32) << 16 | (c.g as u32) << 8 | (c.b as u32));
        event!(Level::DEBUG, "{:x?} {:x?}", msg.name_color, color);
        Message {
            timestamp: msg.server_timestamp,
            channel: msg.channel_login,
            name: msg.sender.name,
            color,
            msg: msg.message_text,
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum DbTask {
    Write(Vec<Message>),
    TrimMessages,
    Vacuum,
}

pub fn main_int() -> anyhow::Result<ExitCode> {
    let init_db = match config::handle_cmd_args(env::args_os()) {
        config::CmdResult::Terminate => return Ok(ExitCode::SUCCESS),
        config::CmdResult::Continue => false,
        config::CmdResult::InitDb => true,
    };

    let config::Setup {
        channels,
        db,
        config,
    } = config::get_config()?;

    // Remove this later
    // Check for enviromental variable instead
    let db = if db.is_empty() {
        PathBuf::from(SQLITE_DB)
    } else {
        db
    };

    if init_db {
        db::init_db(db)?;
        return Ok(ExitCode::SUCCESS);
    }

    let async_threads = config.async_threads.unwrap_or(ASYNC_THREADS);
    CONFIG.set(config).expect("Cell should not be set yet.");

    let runtime = Builder::new_multi_thread()
        .worker_threads(async_threads)
        .enable_all()
        .build()
        .expect("Failed to build runtime");
    let (db_send, db_recv) = unbounded_channel();

    let channels = env::var("CHANNEL").map(|ch| vec![ch]).unwrap_or(channels);
    if channels[0].is_empty() {
        event!(
            Level::ERROR,
            "A channel must be passed in, either in config file or as env variable"
        );
        return Ok(ExitCode::FAILURE);
    }

    if let Err(e) = db::check_database(&db) {
        event!(
            Level::ERROR,
            "Database is not correctly configured. Run `{} init_db` to init the database",
            env!("CARGO_CRATE_NAME")
        );
        return Err(e);
    }

    runtime.spawn(async move {
        let config = ClientConfig::default();
        let (incoming, client) = TwitchClient::new(config);
        let process_shutdown = CancellationToken::new();
        let shutdown = process_shutdown.clone();

        for ch in channels {
            event!(Level::INFO, "Joining channel {}", ch);
            client.join(ch).expect("Failed to join channel");
        }

        tokio::spawn(interupt_handler(shutdown));

        sync::process_messages(incoming, db_send, process_shutdown).await;
    });

    db::db_tasks(&db, db_recv)?;

    Ok(ExitCode::SUCCESS)
}

/// Forces program to exit if interupt is triggered multiple
/// times.
async fn interupt_handler(shutdown: CancellationToken) {
    use tokio::time::Instant;
    let mut interupt_called = None;

    loop {
        ctrl_c().await.expect("Failure in listening for event");
        shutdown.cancel();
        let seconds_since_interupt = Instant::now()
            .duration_since(*interupt_called.get_or_insert_with(Instant::now))
            .as_secs();
        if seconds_since_interupt > 15 {
            event!(Level::WARN, "Closing abnormally");
            std::process::exit(1);
        }
    }
}
