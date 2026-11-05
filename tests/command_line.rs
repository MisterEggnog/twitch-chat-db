use std::fs;
use std::process::Command;
use tempfile::tempdir;

use twitch_chat_db::CONFIG_FILE;
use twitch_chat_db::db;

#[test]
fn inits_db() -> anyhow::Result<()> {
    let tmp_dir = tempdir()?;
    let db_file = tmp_dir.path().join("msg.db");
    let config_str = format!("channels = \"\"\ndb=\"{}\"", db_file.display());
    let config_file = tmp_dir.path().join(CONFIG_FILE);
    fs::write(config_file, config_str)?;

    let output = Command::new(env!("CARGO_BIN_EXE_tchat_db"))
        .current_dir(tmp_dir.path())
        .arg("init_db")
        .output()
        .expect("Cargo should give the path to the binary");

    let stdout = str::from_utf8(&output.stdout)?;
    let stderr = str::from_utf8(&output.stderr)?;
    assert!(
        output.status.success(),
        "Program should have accepted an init_db subcommand\n`{}`\n`{}`",
        stdout,
        stderr
    );

    let result = db::check_database(&db_file);
    assert!(result.is_ok(), "{:?}", result);

    Ok(())
}
