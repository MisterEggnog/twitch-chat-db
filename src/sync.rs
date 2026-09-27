use std::mem;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use twitch_irc::message::ServerMessage;

use crate::DbTask;
use crate::MSG_BUFFER_SIZE;
use crate::Message;

pub async fn process_messages(
    mut recv: UnboundedReceiver<ServerMessage>,
    db_tasks: UnboundedSender<DbTask>,
) {
    let mut message_array = Vec::with_capacity(MSG_BUFFER_SIZE);

    while let Some(msg) = recv.recv().await {
        if let ServerMessage::Privmsg(msg) = msg {
            message_array.push(Message::new(msg));
        }
        if message_array.len() == message_array.capacity() {
            let package = mem::replace(&mut message_array, Vec::with_capacity(MSG_BUFFER_SIZE));
            // TODO Use a oneshot to return this array
            if db_tasks.send(DbTask::WriteMessages(package)).is_err() {
                return;
            }
        }
    }
    if !message_array.is_empty() {
        let _ = db_tasks.send(DbTask::WriteMessages(message_array));
        //db::write_messages(&message_array);
    }
}
