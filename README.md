# twitch-chat-db
This is a program that writes twitch irc messages to a database.

This program listens to a twitch channel or channels irc & write those messages
to a database. It also will delete messages more than 48 hours old, (this is
unfortunately hard coded.) Currently it does not respect clearing chat or
deleting messages, this will be implemented at some point in the future. This is
also intended to be configurable, more options for that will be coming down the
pipeline.

## Implementation details
This program makes high usage of async, tokio, & the sqlite library.

## License Info
This Source Code Form is subject to the terms of the Mozilla Public
License, v. 2.0. If a copy of the MPL was not distributed with this
file, You can obtain one at https://mozilla.org/MPL/2.0/.
