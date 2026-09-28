use std::mem;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_util::sync::CancellationToken;
use twitch_irc::message::ServerMessage;

use crate::DbTask;
use crate::MSG_BUFFER_SIZE;
use crate::Message;

pub async fn process_messages(
    mut recv: UnboundedReceiver<ServerMessage>,
    db_tasks: UnboundedSender<DbTask>,
    shutdown: CancellationToken,
) {
    let mut message_array = Vec::with_capacity(MSG_BUFFER_SIZE);

    'main: loop {
        tokio::select! {
            irc_result = recv.recv() => {
                if irc_result
                    .map(|m| process_irc(m, &mut message_array, &db_tasks))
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

/// Return None if failed to write
fn process_irc(
    msg: ServerMessage,
    message_array: &mut Vec<Message>,
    db_tasks: &UnboundedSender<DbTask>,
) -> Option<()> {
    if let ServerMessage::Privmsg(msg) = msg {
        message_array.push(Message::new(msg));
    }
    if message_array.len() == message_array.capacity() {
        let package = mem::replace(message_array, Vec::with_capacity(MSG_BUFFER_SIZE));
        // TODO Use a oneshot to return this array
        db_tasks.send(DbTask::Write(package)).ok()?;
    }

    Some(())
}

#[tokio::test]
async fn process_messages_terminates() {
    use std::time::Duration;
    use tokio::sync::mpsc::unbounded_channel;
    use tokio::time::sleep;
    let shutdown = CancellationToken::new();
    let (_irc_send, irc_receive) = unbounded_channel();
    let (db_send, _db_receive) = unbounded_channel();

    let timeout = sleep(Duration::from_mins(1));

    shutdown.cancel();
    tokio::select! {
        _ = process_messages(irc_receive, db_send, shutdown) => (),
        _ = timeout => panic!("Task did not shutdown"),
    }
}
