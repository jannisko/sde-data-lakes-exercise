use std::fs::create_dir_all;
use std::path::Path;

use serde_json::Value;
use tungstenite::{Message, connect};

fn main() {
    let lake = Path::new("lake");
    create_dir_all(lake).unwrap();

    let (mut socket, _) = connect("wss://jetstream1.us-east.bsky.network/subscribe").unwrap();

    loop {
        let Message::Text(text) = socket.read().unwrap() else {
            continue;
        };
        let event: Value = serde_json::from_str(&text).unwrap();

        println!("{}", event.as_str().unwrap());
    }
}
