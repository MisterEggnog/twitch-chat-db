use std::io::{read_to_string, stdin};
use toml::Table;

fn main() -> anyhow::Result<()> {
    let table = read_to_string(stdin())?;
    let table = table.parse::<Table>()?;
    println!("{:#?}", table);

    Ok(())
}
