use std::collections::HashMap;
use std::fs::create_dir_all;
use std::path::Path;

use serde_json::Value;
use tungstenite::{Message, connect};

fn main() {
    let lake = Path::new("lake");
    create_dir_all(lake).unwrap();

    let (mut socket, _) = connect("wss://jetstream1.us-east.bsky.network/subscribe").unwrap();

    loop {
        let mut counts: HashMap<String, usize> = HashMap::new();

        for _ in 0..1000 {
            let Message::Text(text) = socket.read().unwrap() else {
                continue;
            };
            let event: Value = serde_json::from_str(&text).unwrap();
            if event["kind"] != "commit" {
                continue;
            }

            let collection = event["commit"]["collection"].as_str().unwrap();
            *counts.entry(collection.to_string()).or_default() += 1;
        }

        let total: usize = counts.values().sum();
        let mut sorted: Vec<(String, usize)> = counts.into_iter().collect();
        sorted.sort_by_key(|(_, count)| std::cmp::Reverse(*count));

        for (collection, count) in sorted.iter().take(5) {
            println!("{collection}: {:.1}%", 100.0 * *count as f64 / total as f64);
        }
        println!();
    }
}
