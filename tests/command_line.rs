use std::fs;
use std::path::Path;
use std::process::{Command, Output};
use tempfile::tempdir;

use twitch_chat_db::CONFIG_FILE;
use twitch_chat_db::db;

fn run_program(working_dir: &Path, arg: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_twitch_chat_db"))
        .current_dir(working_dir)
        .arg(arg)
        .output()
        .expect("Cargo should give the path to the binary")
}

#[test]
fn inits_db() -> anyhow::Result<()> {
    let tmp_dir = tempdir()?;
    let db_file = tmp_dir.path().join("msg.db");
    let config_str = format!("channels = \"\"\ndb=\"{}\"", db_file.display());
    let config_file = tmp_dir.path().join(CONFIG_FILE);
    fs::write(config_file, config_str)?;

    let output = run_program(tmp_dir.path(), "init_db");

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

#[test]
fn print_sample_toml() -> anyhow::Result<()> {
    let tmp_dir = tempdir()?;
    let output = run_program(tmp_dir.path(), "config_toml");

    let stdout = str::from_utf8(&output.stdout)?;
    let stderr = str::from_utf8(&output.stderr)?;
    assert!(
        output.status.success(),
        "Program should have accepted a config_toml subcommand\n`{}`\n`{}`",
        stdout,
        stderr
    );
    let expected_toml = include_str!("../twitch_chat_db.toml_sample");
    assert_eq!(stdout, expected_toml);

    Ok(())
}
