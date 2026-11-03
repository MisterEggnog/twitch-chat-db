use std::fs;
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

    // Run program in tmp_dir

    let result = db::check_database(&db_file);
    assert!(result.is_ok(), "{:?}", result);

    Ok(())
}
