use anyhow::Context;
use serde::de;
use serde::{Deserialize, Deserializer};
use std::env;
use std::ffi::OsString;
use std::fmt;
use std::fs::read_to_string;
use std::io;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use tracing::{Level, event};

use crate::CONFIG_FILE;

#[derive(Deserialize, Debug, Default)]
pub struct Setup {
    #[serde(deserialize_with = "string_or_strings")]
    pub channels: Vec<String>,
    pub db: PathBuf,
    #[serde(default)]
    pub config: Configuration,
}

#[derive(Deserialize, Debug, Default)]
pub struct Configuration {
    pub async_threads: Option<usize>,
    pub msg_buffer_size: Option<usize>,
}

/// Return contents of file or None if file does not exist
fn read_string_if_file_exists(file: &Path) -> io::Result<Option<String>> {
    let string = read_to_string(file);
    match string {
        Ok(s) => Ok(Some(s)),
        Err(e) => {
            if e.kind() == io::ErrorKind::NotFound {
                Ok(None)
            } else {
                Err(e)
            }
        }
    }
}

pub enum CmdResult {
    /// Valid arg, program should exit afterwards
    Terminate,
    Continue,
    /// Init db then exit
    InitDb,
}

pub fn handle_cmd_args(mut args: impl Iterator<Item = OsString>) -> CmdResult {
    args.next()
        .expect("Commandline args has at least 1 argument");
    let mut result = CmdResult::Continue;
    for item in args {
        if item == "--help" || item == "-h" {
            println!(
                "\
{bin} [OPTIONS] <config_toml|init_db>

Write chat messages to a database. More information about configuring this
program can be found in the sample configuration file.

Subcommands:
  config_toml
    Print the sample config file to standard out.
  init_db
    Inits the db pointed to in the loaded config file.
Normally you do not need to invoke a subcommand.

Options:
  -h, --help: Print this help message

This Source Code Form is subject to the terms of the
Mozilla Public License, v. 2.0. If a copy of the MPL was not distributed with
this file, You can obtain one at
  https://mozilla.org/MPL/2.0/.

Source code can be found at {repo}",
                bin = env!("CARGO_CRATE_NAME"),
                repo = env!("CARGO_PKG_REPOSITORY")
            );
            result = CmdResult::Terminate;
            break;
        } else if item == "config_toml" {
            print!(include_str!("../twitch_chat_db.toml_sample"));
            result = CmdResult::Terminate;
        } else if item == "init_db" {
            result = CmdResult::InitDb;
            break;
        } else {
            if item.to_string_lossy().starts_with('-') {
                panic!("{} is not an argument", item.display());
            } else {
                panic!("{} is not a subcommand", item.display());
            }
        }
    }
    result
}

pub fn find_config_str() -> io::Result<Option<String>> {
    // TODO use etcetera to find config file in user location
    let cwd_config = env::current_dir()?.join(CONFIG_FILE);

    if let Some(s) = read_string_if_file_exists(&cwd_config)? {
        event!(Level::INFO, "Found config file in {}", cwd_config.display(),);
        Ok(Some(s))
    } else {
        Ok(None)
    }
}

pub fn get_config() -> anyhow::Result<Setup> {
    let s = find_config_str().context("Failure in reading config file")?;
    let conf = if let Some(s) = s {
        toml::from_str(&s)?
    } else {
        event!(Level::INFO, "No config file found, using default");
        Default::default()
    };
    Ok(conf)
}

#[allow(unused)]
fn string_or_strings<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: Deserializer<'de>,
{
    struct StringOrVec(PhantomData<Vec<String>>);

    impl<'de> de::Visitor<'de> for StringOrVec {
        type Value = Vec<String>;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("string or list of strings")
        }

        fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
        where
            E: de::Error,
        {
            Ok(vec![value.to_owned()])
        }

        fn visit_seq<S>(self, visitor: S) -> Result<Self::Value, S::Error>
        where
            S: de::SeqAccess<'de>,
        {
            Deserialize::deserialize(de::value::SeqAccessDeserializer::new(visitor))
        }
    }

    deserializer.deserialize_any(StringOrVec(PhantomData))
}

#[test]
fn deserialize_channels() -> anyhow::Result<()> {
    let single = r#"channels = "low"
db = "welp""#;
    let conf = toml::from_str::<Setup>(single)?;
    assert_eq!(conf.channels, ["low"]);

    let double = r#"channels = ["low", "high"]
db = "hah""#;
    let conf = toml::from_str::<Setup>(double)?;
    assert_eq!(conf.channels, ["low", "high"]);

    Ok(())
}

#[test]
#[should_panic(expected = "not an argument")]
fn panic_for_unknown_arg() {
    let args = ["program", "--POGCHAMP"].map(OsString::from);
    let _ = handle_cmd_args(args.into_iter());
}

#[test]
#[should_panic(expected = "not a subcommand")]
fn panic_for_unknown_subcommand() {
    let args = ["program", "POGCHAMP"].map(OsString::from);
    let _ = handle_cmd_args(args.into_iter());
}

#[test]
fn returns_init_db_with_subcommand() {
    let args = ["p", "init_db"].map(OsString::from);
    let result = handle_cmd_args(args.into_iter());
    assert!(matches!(result, CmdResult::InitDb));
}

#[test]
fn continue_no_args() {
    use std::iter::once;
    let arg = OsString::from("program");
    let result = handle_cmd_args(once(arg));
    assert!(matches!(result, CmdResult::Continue));
}

#[test]
fn none_if_file_doesnt_exit() -> anyhow::Result<()> {
    use tempfile::TempDir;
    let temp_dir = TempDir::new()?;
    let not_file = temp_dir.path().to_owned();
    let not_file = not_file.join("abba");
    assert!(!not_file.exists());

    let result = read_string_if_file_exists(not_file.as_path())?;
    assert!(result.is_none());

    Ok(())
}
