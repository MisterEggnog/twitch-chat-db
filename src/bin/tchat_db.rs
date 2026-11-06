use std::process::ExitCode;
use twitch_chat_db::main_int;
fn main() -> anyhow::Result<ExitCode> {
    tracing_subscriber::fmt::init();
    main_int()
}
