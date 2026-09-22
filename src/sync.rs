use crate::Message;
use std::mem;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tracing::{Level, event};
use twitch_irc::message::ServerMessage;

use crate::MSG_BUFFER_SIZE;

pub async fn process_messages(
    mut recv: UnboundedReceiver<ServerMessage>,
    db_tasks: UnboundedSender<Vec<Message>>,
) {
    let mut message_array = Vec::with_capacity(MSG_BUFFER_SIZE);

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
            let package = mem::replace(&mut message_array, Vec::with_capacity(MSG_BUFFER_SIZE));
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
