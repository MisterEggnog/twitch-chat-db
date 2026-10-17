use std::mem;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;
use twitch_irc::message::{PrivmsgMessage, ServerMessage};

use crate::DbTask;
use crate::MSG_BUFFER_SIZE;
use crate::Message;

pub async fn process_messages(
    mut recv: UnboundedReceiver<ServerMessage>,
    db_tasks: UnboundedSender<DbTask>,
    timeout_write: Duration,
    shutdown: CancellationToken,
) {
    tokio::spawn(trim_db(db_tasks.clone()));

    let mut message_array = Vec::with_capacity(MSG_BUFFER_SIZE);
    let mut timeout = TimeOut::new();

    'main: loop {
        tokio::select! {
            irc_result = recv.recv() => {
                if handle_irc_message(
                        irc_result,
                        &mut message_array,
                        &db_tasks,
                        &mut timeout,
                        timeout_write).await
                    .is_none() {
                    break 'main;
                }
            },
            _ = shutdown.cancelled() => break 'main,
            // TODO Call close on recv then drain the rest of it
        }
    }
    if !message_array.is_empty() {
        let _ = db_tasks.send(DbTask::Write(message_array));
    }
}

async fn handle_irc_message(
    msg: Option<ServerMessage>,
    message_array: &mut Vec<Message>,
    db_tasks: &UnboundedSender<DbTask>,
    timeout: &mut TimeOut,
    wait_amt: Duration,
) -> Option<()> {
    let msg = msg?;

    match msg {
        ServerMessage::Privmsg(msg) => {
            process_irc(msg, message_array, db_tasks).await?;
            timeout.reset();
        }
        ServerMessage::Pong(_) => {
            if timeout.time_since() >= wait_amt {
                write_irc(message_array, db_tasks).await;
            }
        }
        _ => timeout.reset(),
    }

    Some(())
}

/// Return None if failed to write
async fn process_irc(
    msg: PrivmsgMessage,
    message_array: &mut Vec<Message>,
    db_tasks: &UnboundedSender<DbTask>,
) -> Option<()> {
    message_array.push(Message::new(msg));

    if message_array.len() == message_array.capacity() {
        write_irc(message_array, db_tasks).await?;
    }

    Some(())
}

async fn write_irc(
    message_array: &mut Vec<Message>,
    db_tasks: &UnboundedSender<DbTask>,
) -> Option<()> {
    let package = mem::replace(message_array, Vec::with_capacity(MSG_BUFFER_SIZE));
    // TODO Use a oneshot to return this array
    db_tasks.send(DbTask::Write(package)).ok()?;
    Some(())
}

async fn trim_db(db_tasks: UnboundedSender<DbTask>) {
    use std::time::Duration;
    use tokio::time::interval;
    let mut interval = interval(Duration::from_hours(48));

    // We need to make this a weak reference, otherwise this function can
    // keep this channel alive indefinitely.
    let weak = db_tasks.downgrade();
    mem::drop(db_tasks);

    // First tick runs immediately, ignore it.
    interval.tick().await;
    loop {
        interval.tick().await;
        let strong = match weak.upgrade() {
            Some(s) => s,
            None => break,
        };

        if strong.send(DbTask::TrimMessages).is_err() {
            break;
        }
    }
}

fn is_pong(msg: ServerMessage) -> bool {
    match msg {
        ServerMessage::Pong(_) => true,
        _ => false,
    }
}

struct TimeOut(Instant);

impl TimeOut {
    fn new() -> Self {
        TimeOut(Instant::now())
    }

    fn reset(&mut self) {
        let _ = mem::replace(&mut self.0, Instant::now());
    }

    fn time_since(&self) -> Duration {
        self.0.elapsed()
    }
}

#[tokio::test]
async fn process_messages_terminates() {
    use std::time::Duration;
    use tokio::sync::mpsc::unbounded_channel;
    use tokio::time::timeout;
    let shutdown = CancellationToken::new();
    let (_irc_send, irc_receive) = unbounded_channel();
    let (db_send, _db_receive) = unbounded_channel();

    shutdown.cancel();
    let process = process_messages(irc_receive, db_send, Default::default(), shutdown);
    assert!(timeout(Duration::from_mins(1), process).await.is_ok());
}

#[test]
fn time_out_sleep() {
    // Based on example in standard library
    use std::thread::sleep;
    let time_out = TimeOut::new();
    let hundred_millis = Duration::from_millis(100);
    sleep(hundred_millis);
    assert!(time_out.time_since() >= hundred_millis);
}

#[test]
fn reset_time_out() {
    use std::thread::sleep;
    let mut time_out = TimeOut::new();
    let fifty_millis = Duration::from_millis(50);
    sleep(fifty_millis);
    time_out.reset();
    sleep(fifty_millis);
    assert!(time_out.time_since() >= fifty_millis);
}

#[cfg(test)]
const PRIVMSG: &str = "@room-id=910;user-id=8;display-name=7;badge-info=;badges=;color=;emotes=;tmi-sent-ts=666;id=7 :bread!bread!bread@bread.tmi.twitch.tv PRIVMSG #bread :bread bread bread";
#[cfg(test)]
const PONG: &str = ":tmi.twitch.tv PONG tmi.twitch.tv tmi.twitch.tv";

#[test]
fn is_pong_message_works() -> anyhow::Result<()> {
    use twitch_irc::message::IRCMessage;
    let pong_msg: ServerMessage = IRCMessage::parse(PONG)?.try_into()?;
    assert!(is_pong(pong_msg));

    let other_msg: ServerMessage = IRCMessage::parse(PRIVMSG)?.try_into()?;
    assert!(!is_pong(other_msg));

    Ok(())
}

#[tokio::test]
async fn flushs_buffer_after_pongs() -> anyhow::Result<()> {
    use std::iter;
    use std::time::Duration;
    use tokio::sync::mpsc::unbounded_channel;
    use tokio::time::timeout;
    use twitch_irc::message::{IRCMessage, PrivmsgMessage};

    let shutdown = CancellationToken::new();
    let (task_send, mut task_recv) = unbounded_channel();
    let (irc_send, irc_recv) = unbounded_channel();

    let pong_msg: ServerMessage = IRCMessage::parse(PONG)?.try_into()?;
    let priv_msg: ServerMessage = IRCMessage::parse(PRIVMSG)?.try_into()?;
    irc_send
        .send(priv_msg.clone())
        .expect("channel should not be closed yet");

    let expected: PrivmsgMessage = IRCMessage::parse(PRIVMSG)?.try_into()?;
    let expected = Message::new(expected);
    let expected = vec![expected];

    let repeat_pongs = tokio::spawn(async move {
        for msg in iter::repeat(pong_msg) {
            if irc_send.send(msg).is_err() {
                break;
            }
            tokio::task::yield_now().await;
        }
    });
    let processing = process_messages(
        irc_recv,
        task_send,
        Duration::from_millis(100),
        shutdown.clone(),
    );
    let processing = tokio::spawn(processing);

    let task = timeout(Duration::from_mins(1), task_recv.recv())
        .await
        .expect("process_messages timed out");
    let task = task.expect("channel should not be closed");
    let task = match task {
        DbTask::Write(msgs) => msgs,
        _ => panic!("Other task received: {:?}", task),
    };
    mem::drop(task_recv);
    shutdown.cancel();
    let (_, _) = tokio::join!(repeat_pongs, processing);

    assert_eq!(expected, task);

    Ok(())
}
