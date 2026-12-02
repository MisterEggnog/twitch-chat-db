use std::mem;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;
use twitch_irc::message::{PrivmsgMessage, ServerMessage};

use crate::DbTask;
use crate::MSG_BUFFER_SIZE;
use crate::Message;
use crate::config_get;

pub async fn process_messages(
    mut recv: UnboundedReceiver<ServerMessage>,
    db_tasks: UnboundedSender<DbTask>,
    shutdown: CancellationToken,
) {
    tokio::spawn(trim_db(db_tasks.clone(), Duration::from_hours(48)));

    let buf_size = config_get().msg_buffer_size.unwrap_or(MSG_BUFFER_SIZE);
    let mut message_array = Vec::with_capacity(buf_size);
    let mut timeout = ResetTimer::new();
    let timeout_write = Duration::from_mins(30);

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
    timeout: &mut ResetTimer,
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
    let buf_size = config_get().msg_buffer_size.unwrap_or(MSG_BUFFER_SIZE);
    let package = mem::replace(message_array, Vec::with_capacity(buf_size));
    // TODO Use a oneshot to return this array
    db_tasks.send(DbTask::Write(package)).ok()?;
    Some(())
}

async fn trim_db(db_tasks: UnboundedSender<DbTask>, period: Duration) {
    use tokio::time::interval;
    let mut interval = interval(period);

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

struct ResetTimer(Instant);

impl ResetTimer {
    fn new() -> Self {
        ResetTimer(Instant::now())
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
    let process = process_messages(irc_receive, db_send, shutdown);
    assert!(timeout(Duration::from_mins(1), process).await.is_ok());
}

#[test]
fn time_out_sleep() {
    // Based on example in standard library
    use std::thread::sleep;
    let time_out = ResetTimer::new();
    let hundred_millis = Duration::from_millis(100);
    sleep(hundred_millis);
    assert!(time_out.time_since() >= hundred_millis);
}

#[test]
fn reset_time_out() {
    use std::thread::sleep;
    let mut time_out = ResetTimer::new();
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

#[tokio::test]
async fn flushs_buffer_after_pongs() -> anyhow::Result<()> {
    use std::iter;
    use std::time::Duration;
    use tokio::sync::mpsc::unbounded_channel;
    use tokio::time::timeout;
    use twitch_irc::message::IRCMessage;

    let (task_send, mut task_recv) = unbounded_channel();

    let pong_msg: ServerMessage = IRCMessage::parse(PONG)?.try_into()?;

    let mut msgs = vec![Message::default()];
    let mut timer = ResetTimer::new();
    let timeout_amt = Duration::from_millis(100);
    let repeat_pongs = tokio::spawn(async move {
        for msg in iter::repeat(pong_msg) {
            if handle_irc_message(Some(msg), &mut msgs, &task_send, &mut timer, timeout_amt)
                .await
                .is_none()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    });

    let expected = vec![Message::default()];

    let task = timeout(Duration::from_mins(1), task_recv.recv())
        .await
        .expect("process_messages timed out");
    mem::drop(task_recv);
    repeat_pongs.abort();

    let task = task.expect("channel should not be closed");
    let task = match task {
        DbTask::Write(msgs) => msgs,
        _ => panic!("Other task received: {:?}", task),
    };
    assert_eq!(expected, task);

    let _ = repeat_pongs.await;
    Ok(())
}

#[tokio::test]
async fn trim_task_sends_after_period() {
    use tokio::sync::mpsc::unbounded_channel;

    let (send, mut recv) = unbounded_channel();
    let period = Duration::from_millis(50);

    tokio::spawn(trim_db(send.clone(), period));

    let result = recv.recv().await.expect("recv should not be closed yet");
    assert_eq!(result, DbTask::TrimMessages);
}
